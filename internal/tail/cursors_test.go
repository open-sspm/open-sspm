package tail

import (
	"context"
	"encoding/json"
	"sync"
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

func TestEnsureCursorStateDoesNotOverwriteExistingCursor(t *testing.T) {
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
		if err := q.UpsertConnectorCursorState(ctx, gen.UpsertConnectorCursorStateParams{
			SourceKind:          key.SourceKind,
			SourceName:          key.SourceName,
			Resource:            key.Resource,
			CursorKind:          key.CursorKind,
			CursorJson:          []byte(`{"cursor":"abc"}`),
			Watermark:           pgtype.Timestamptz{Time: watermark, Valid: true},
			LastProviderEventID: "evt-99",
			NeedsFullResync:     true,
		}); err != nil {
			t.Fatalf("UpsertConnectorCursorState(): %v", err)
		}

		// Directly exercise the write path (InitConnectorCursorState via ensureCursorState)
		// against an already-populated row AND concurrently with WithLockedCursor updates.
		// Unlike the old SELECT-then-UPSERT implementation, ON CONFLICT DO NOTHING must
		// never overwrite committed cursor progress.
		if err := ensureCursorState(ctx, q, key); err != nil {
			t.Fatalf("ensureCursorState(): %v", err)
		}

		store := NewCursorStore(pool)
		var wg sync.WaitGroup
		errCh := make(chan error, 16)
		for range 8 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for range 5 {
					if err := ensureCursorState(ctx, q, key); err != nil {
						errCh <- err
						return
					}
				}
			}()
		}
		if err := store.WithLockedCursor(ctx, key, func(ctx context.Context, qtx *gen.Queries, state gen.ConnectorCursorState) error {
			return qtx.UpsertConnectorCursorState(ctx, gen.UpsertConnectorCursorStateParams{
				SourceKind:          key.SourceKind,
				SourceName:          key.SourceName,
				Resource:            key.Resource,
				CursorKind:          key.CursorKind,
				CursorJson:          []byte(`{"cursor":"advanced"}`),
				Watermark:           pgtype.Timestamptz{Time: watermark.Add(time.Minute), Valid: true},
				LastProviderEventID: "evt-100",
				NeedsFullResync:     true,
			})
		}); err != nil {
			t.Fatalf("WithLockedCursor(): %v", err)
		}
		wg.Wait()
		close(errCh)
		for err := range errCh {
			t.Fatalf("concurrent ensureCursorState(): %v", err)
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
			!got.Watermark.Valid || !got.Watermark.Time.Equal(watermark.Add(time.Minute)) ||
			got.LastProviderEventID != "evt-100" || !got.NeedsFullResync {
			t.Fatalf("ensureCursorState overwrote existing cursor: %+v", got)
		}
	})
}
