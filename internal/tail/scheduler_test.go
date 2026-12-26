package tail

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang-migrate/migrate/v4"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-sspm/open-sspm/internal/db/gen"
	"github.com/open-sspm/open-sspm/internal/testdb"
)

type wakeQueryCounter struct{ count int }

func (c *wakeQueryCounter) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	c.count++
	return ctx
}

func (*wakeQueryCounter) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func TestSchedulerCoalescesTailWakeupsBySourceResource(t *testing.T) {
	testdb.WithDatabase(t, testdb.Options{NamePrefix: "tail_scheduler"}, func(ctx context.Context, pool *pgxpool.Pool, migrator *migrate.Migrate) {
		testdb.MigrateUp(t, migrator)

		var queries wakeQueryCounter
		var notifications int
		cfg := pool.Config().ConnConfig
		cfg.Tracer = &queries
		cfg.OnNotification = func(*pgconn.PgConn, *pgconn.Notification) { notifications++ }
		conn, err := pgx.ConnectConfig(ctx, cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close(ctx)
		// Listen on the waking connection so self-notifications arrive before Exec returns.
		if _, err := conn.Exec(ctx, "LISTEN open_sspm_sync_jobs_tail"); err != nil {
			t.Fatal(err)
		}

		scheduler := NewScheduler(gen.New(conn))
		wakeup := Wakeup{
			SourceKind: "Okta",
			SourceName: "example.okta.com",
			Resource:   "system_log",
			Reason:     "push_wakeup",
			Priority:   10,
		}
		checkWake := func(label string, wantCreated bool, wantQueries, wantNotifications int) {
			t.Helper()
			queries.count, notifications = 0, 0
			created, err := scheduler.Wake(ctx, wakeup)
			if err != nil {
				t.Fatalf("%s: %v", label, err)
			}
			t.Logf("%s: created=%t queries=%d notifications=%d", label, created, queries.count, notifications)
			if created != wantCreated {
				t.Errorf("%s: created = %t, want %t", label, created, wantCreated)
			}
			if queries.count != wantQueries || notifications != wantNotifications {
				t.Errorf("%s: got %d queries and %d notifications, want %d and %d", label, queries.count, notifications, wantQueries, wantNotifications)
			}
		}

		checkWake("first wake", true, 2, 1)
		wakeup.SourceKind = "okta"
		checkWake("duplicate wake", false, 1, 0)
		wakeup.Resource = "users"
		checkWake("distinct resource", true, 2, 1)

		wakeup.Resource = "system_log"
		for _, status := range []string{"claimed", "running", "succeeded", "failed"} {
			tag, err := pool.Exec(ctx, `
				UPDATE sync_jobs SET status = $1,
				  finished_at = CASE WHEN $1 IN ('succeeded', 'failed') THEN now() END
				WHERE lane = 'tail' AND connector_kind = 'okta'
				  AND source_name = 'example.okta.com' AND resource = 'system_log'
				  AND status IN ('pending', 'claimed', 'running')
			`, status)
			if err != nil || tag.RowsAffected() != 1 {
				t.Fatalf("set status %s: %v, %v", status, tag, err)
			}
			if status == "claimed" || status == "running" {
				checkWake(status, false, 1, 0)
			} else {
				checkWake(status, true, 2, 1)
			}
		}

		// An unrelated ID collision must not look like a coalesced wake.
		var existingID pgtype.UUID
		if err := pool.QueryRow(ctx, "SELECT id FROM sync_jobs WHERE resource = 'users'").Scan(&existingID); err != nil {
			t.Fatal(err)
		}
		_, err = gen.New(conn).CreateTailSyncJob(ctx, gen.CreateTailSyncJobParams{
			ID: existingID, ConnectorKind: "okta", SourceName: wakeup.SourceName, Resource: "other",
			AvailableAt: pgtype.Timestamptz{Time: time.Now(), Valid: true}, Payload: []byte("{}"),
		})
		var dbErr *pgconn.PgError
		if !errors.As(err, &dbErr) || dbErr.Code != "23505" || dbErr.ConstraintName != "sync_jobs_pkey" {
			t.Fatalf("duplicate job ID: %v, want primary key violation", err)
		}

		canceled, cancel := context.WithCancel(ctx)
		cancel()
		notifications = 0
		if created, err := scheduler.Wake(canceled, wakeup); created || !errors.Is(err, context.Canceled) || notifications != 0 {
			t.Fatalf("canceled wake: created=%t err=%v notifications=%d", created, err, notifications)
		}
	})
}

func TestSchedulerCoalescesConcurrentWakeups(t *testing.T) {
	testdb.WithDatabase(t, testdb.Options{NamePrefix: "tail_scheduler"}, func(ctx context.Context, pool *pgxpool.Pool, migrator *migrate.Migrate) {
		testdb.MigrateUp(t, migrator)

		scheduler := NewScheduler(gen.New(pool))
		wakeup := Wakeup{SourceKind: "okta", SourceName: "example.okta.com", Resource: "system_log"}
		start := make(chan struct{})
		var winners atomic.Int32
		var wg sync.WaitGroup
		for range 8 {
			wg.Go(func() {
				<-start
				created, err := scheduler.Wake(ctx, wakeup)
				if err != nil {
					t.Errorf("concurrent wake: %v", err)
				}
				if created {
					winners.Add(1)
				}
			})
		}
		close(start)
		wg.Wait()
		if got := winners.Load(); got != 1 {
			t.Errorf("wakes reporting creation = %d, want 1", got)
		}
		var count int
		if err := pool.QueryRow(ctx, "SELECT count(*) FROM sync_jobs WHERE lane = 'tail'").Scan(&count); err != nil {
			t.Fatal(err)
		}
		if count != 1 {
			t.Errorf("tail jobs = %d, want 1", count)
		}
	})
}

func TestUpsertConnectorCursorStatePreservesSuccessfulRunOnHeartbeat(t *testing.T) {
	testdb.WithDatabase(t, testdb.Options{NamePrefix: "tail_cursor"}, func(ctx context.Context, pool *pgxpool.Pool, migrator *migrate.Migrate) {
		testdb.MigrateUp(t, migrator)

		q := gen.New(pool)
		now := time.Now().UTC().Truncate(time.Second)
		var runID int64
		if err := pool.QueryRow(ctx, `
			INSERT INTO sync_runs (source_kind, source_name, status, started_at, finished_at, message)
			VALUES ('okta', 'example.okta.com', 'success', $1, $2, '')
			RETURNING id
		`, now.Add(-time.Minute), now).Scan(&runID); err != nil {
			t.Fatalf("insert sync run: %v", err)
		}

		if err := q.UpsertConnectorCursorState(ctx, gen.UpsertConnectorCursorStateParams{
			SourceKind:          "okta",
			SourceName:          "example.okta.com",
			Resource:            "system_log",
			CursorKind:          "log_cursor",
			CursorJson:          []byte(`{"phase":"success"}`),
			LastSuccessAt:       pgtype.Timestamptz{Time: now, Valid: true},
			LastAttemptAt:       pgtype.Timestamptz{Time: now, Valid: true},
			LastRunID:           pgtype.Int8{Int64: runID, Valid: true},
			LastProviderEventID: "evt-1",
			NeedsFullResync:     false,
		}); err != nil {
			t.Fatalf("initial UpsertConnectorCursorState(): %v", err)
		}

		heartbeatAt := now.Add(30 * time.Second)
		if err := q.UpsertConnectorCursorState(ctx, gen.UpsertConnectorCursorStateParams{
			SourceKind:          "okta",
			SourceName:          "example.okta.com",
			Resource:            "system_log",
			CursorKind:          "log_cursor",
			CursorJson:          []byte(`{"phase":"heartbeat"}`),
			LastAttemptAt:       pgtype.Timestamptz{Time: heartbeatAt, Valid: true},
			LastError:           "",
			LastProviderEventID: "evt-1",
			NeedsFullResync:     false,
		}); err != nil {
			t.Fatalf("heartbeat UpsertConnectorCursorState(): %v", err)
		}

		state, err := q.GetConnectorCursorState(ctx, gen.GetConnectorCursorStateParams{
			SourceKind: "okta",
			SourceName: "example.okta.com",
			Resource:   "system_log",
		})
		if err != nil {
			t.Fatalf("GetConnectorCursorState(): %v", err)
		}
		if !state.LastSuccessAt.Valid || !state.LastSuccessAt.Time.Equal(now) {
			t.Fatalf("last_success_at = %+v, want %s", state.LastSuccessAt, now)
		}
		if !state.LastRunID.Valid || state.LastRunID.Int64 != runID {
			t.Fatalf("last_run_id = %+v, want %d", state.LastRunID, runID)
		}
		if !state.LastAttemptAt.Valid || !state.LastAttemptAt.Time.Equal(heartbeatAt) {
			t.Fatalf("last_attempt_at = %+v, want %s", state.LastAttemptAt, heartbeatAt)
		}
	})
}

func TestCursorStoreInitializesAndLocksCursorState(t *testing.T) {
	testdb.WithDatabase(t, testdb.Options{NamePrefix: "tail_cursor"}, func(ctx context.Context, pool *pgxpool.Pool, migrator *migrate.Migrate) {
		testdb.MigrateUp(t, migrator)

		store := NewCursorStore(pool)
		err := store.WithLockedCursor(ctx, CursorKey{
			SourceKind: "okta",
			SourceName: "example.okta.com",
			Resource:   "system_log",
			CursorKind: "log_cursor",
		}, func(ctx context.Context, q *gen.Queries, state gen.ConnectorCursorState) error {
			if state.SourceKind != "okta" || state.SourceName != "example.okta.com" || state.Resource != "system_log" {
				t.Fatalf("state = %+v, want okta/example/system_log", state)
			}
			return q.UpsertConnectorCursorState(ctx, gen.UpsertConnectorCursorStateParams{
				SourceKind:      state.SourceKind,
				SourceName:      state.SourceName,
				Resource:        state.Resource,
				CursorKind:      state.CursorKind,
				CursorJson:      []byte(`{}`),
				LastError:       "test",
				NeedsFullResync: true,
			})
		})
		if err != nil {
			t.Fatalf("WithLockedCursor(): %v", err)
		}

		var needsFull bool
		if err := pool.QueryRow(ctx, `
			SELECT needs_full_resync
			FROM connector_cursor_state
			WHERE source_kind = 'okta'
			  AND source_name = 'example.okta.com'
			  AND resource = 'system_log'
		`).Scan(&needsFull); err != nil {
			t.Fatalf("select cursor state: %v", err)
		}
		if !needsFull {
			t.Fatal("expected cursor state update made under lock to commit")
		}
	})
}
