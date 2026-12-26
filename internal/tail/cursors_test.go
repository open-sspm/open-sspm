package tail

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/golang-migrate/migrate/v4"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-sspm/open-sspm/internal/db/gen"
	"github.com/open-sspm/open-sspm/internal/testdb"
)

func TestNextWatermarkNeverMovesBackward(t *testing.T) {
	t.Parallel()

	prev := time.Date(2026, 5, 1, 10, 0, 0, 0, time.UTC)
	attempted := time.Date(2026, 5, 1, 10, 5, 0, 0, time.UTC)

	tests := []struct {
		name        string
		prev        pgtype.Timestamptz
		batchMax    time.Time
		attemptedAt time.Time
		want        time.Time
	}{
		{
			name:        "initial empty poll uses attemptedAt",
			prev:        pgtype.Timestamptz{},
			batchMax:    time.Time{},
			attemptedAt: attempted,
			want:        attempted,
		},
		{
			name:        "overlap-only delayed batch does not move cursor backward",
			prev:        pgtype.Timestamptz{Time: prev, Valid: true},
			batchMax:    prev.Add(-2 * time.Minute),
			attemptedAt: attempted,
			want:        prev,
		},
		{
			name:        "newer batch advances cursor to max event timestamp",
			prev:        pgtype.Timestamptz{Time: prev, Valid: true},
			batchMax:    prev.Add(3 * time.Minute),
			attemptedAt: attempted,
			want:        prev.Add(3 * time.Minute),
		},
		{
			name:        "empty poll advances cursor to attemptedAt",
			prev:        pgtype.Timestamptz{Time: prev, Valid: true},
			batchMax:    time.Time{},
			attemptedAt: attempted,
			want:        attempted,
		},
		{
			name:        "empty poll with backward clock skew keeps previous cursor",
			prev:        pgtype.Timestamptz{Time: prev, Valid: true},
			batchMax:    time.Time{},
			attemptedAt: prev.Add(-1 * time.Minute),
			want:        prev,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if got := NextWatermark(tt.prev, tt.batchMax, tt.attemptedAt); !got.Equal(tt.want) {
				t.Fatalf("NextWatermark() = %s, want %s", got.Format(time.RFC3339), tt.want.Format(time.RFC3339))
			}
		})
	}
}

func TestEnsureCursorStateDoesNotOverwriteConcurrentCommit(t *testing.T) {
	t.Parallel()

	testdb.WithDatabase(t, testdb.Options{NamePrefix: "opensspm_tail_cursor"}, func(ctx context.Context, pool *pgxpool.Pool, migrator *migrate.Migrate) {
		testdb.MigrateUp(t, migrator)

		q := gen.New(pool)
		key := CursorKey{
			SourceKind: "okta",
			SourceName: "acme.okta.com",
			Resource:   "system_log",
			CursorKind: "watermark_overlap",
		}
		watermark := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)

		// Deterministic TOCTOU test:
		// 1. Insert real cursor progress inside an uncommitted transaction so the
		//    row does not yet exist to READ COMMITTED readers, while Postgres holds
		//    a unique-key lock on (source_kind, source_name, resource).
		tx, err := pool.Begin(ctx)
		if err != nil {
			t.Fatalf("pool.Begin(): %v", err)
		}
		defer func() {
			_ = tx.Rollback(ctx)
		}()
		qtx := gen.New(tx)
		if err := qtx.UpsertConnectorCursorState(ctx, gen.UpsertConnectorCursorStateParams{
			SourceKind:          key.SourceKind,
			SourceName:          key.SourceName,
			Resource:            key.Resource,
			CursorKind:          key.CursorKind,
			CursorJson:          []byte(`{"cursor":"advanced"}`),
			Watermark:           pgtype.Timestamptz{Time: watermark, Valid: true},
			LastProviderEventID: "evt-100",
			NeedsFullResync:     true,
		}); err != nil {
			t.Fatalf("qtx.UpsertConnectorCursorState(): %v", err)
		}

		// 2. Run ensureCursorState concurrently. Under the old SELECT+UPSERT code,
		//    SELECT saw ErrNoRows and UPSERT blocked on tx's lock, then clobbered
		//    the row once tx committed. With INSERT ... ON CONFLICT DO NOTHING,
		//    it blocks on tx's lock and becomes a no-op once tx commits.
		initDone := make(chan error, 1)
		go func() {
			initDone <- ensureCursorState(ctx, q, key)
		}()

		// Wait until ensureCursorState is actively blocked on tx's lock.
		deadline := time.Now().Add(5 * time.Second)
		blocked := false
		for time.Now().Before(deadline) {
			var waiting int
			if err := pool.QueryRow(ctx, `
				SELECT count(*)
				FROM pg_stat_activity
				WHERE datname = current_database()
				  AND pid <> pg_backend_pid()
				  AND wait_event_type = 'Lock'
				  AND query ILIKE '%connector_cursor_state%'
			`).Scan(&waiting); err != nil {
				t.Fatalf("query pg_stat_activity: %v", err)
			}
			if waiting > 0 {
				blocked = true
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		if !blocked {
			t.Fatal("timed out waiting for ensureCursorState to block on uncommitted cursor insert")
		}

		// 3. Commit the real cursor progress and verify ensureCursorState preserves it.
		if err := tx.Commit(ctx); err != nil {
			t.Fatalf("tx.Commit(): %v", err)
		}
		if err := <-initDone; err != nil {
			t.Fatalf("ensureCursorState(): %v", err)
		}

		got, err := q.GetConnectorCursorState(ctx, gen.GetConnectorCursorStateParams{
			SourceKind: key.SourceKind,
			SourceName: key.SourceName,
			Resource:   key.Resource,
		})
		if err != nil {
			t.Fatalf("GetConnectorCursorState(): %v", err)
		}
		var cursorPayload map[string]string
		if err := json.Unmarshal(got.CursorJson, &cursorPayload); err != nil {
			t.Fatalf("json.Unmarshal(CursorJson): %v", err)
		}
		if cursorPayload["cursor"] != "advanced" ||
			!got.Watermark.Valid || !got.Watermark.Time.Equal(watermark) ||
			got.LastProviderEventID != "evt-100" || !got.NeedsFullResync {
			t.Fatalf("ensureCursorState overwrote committed cursor: %+v", got)
		}
	})
}
