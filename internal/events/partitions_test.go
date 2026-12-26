package events

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/golang-migrate/migrate/v4"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-sspm/open-sspm/internal/records"
	"github.com/open-sspm/open-sspm/internal/testdb"
)

func TestPartitionManagerMaintainCreatesFutureAndDropsExpired(t *testing.T) {
	testdb.WithDatabase(t, testdb.Options{NamePrefix: "event_partitions"}, func(ctx context.Context, pool *pgxpool.Pool, migrator *migrate.Migrate) {
		testdb.MigrateUp(t, migrator)

		manager := NewPartitionManager(pool)
		oldDay := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
		now := time.Date(2026, 5, 16, 10, 0, 0, 0, time.UTC)
		if err := manager.EnsureDailyPartitions(ctx, oldDay, oldDay); err != nil {
			t.Fatalf("EnsureDailyPartitions(oldDay) error = %v", err)
		}

		result, err := manager.MaintainDailyPartitions(ctx, PartitionMaintenanceConfig{
			Now:           func() time.Time { return now },
			FutureDays:    2,
			RetentionDays: 30,
		})
		if err != nil {
			t.Fatalf("MaintainDailyPartitions() error = %v", err)
		}
		if result.Dropped != 2 {
			t.Fatalf("Dropped = %d, want old events and event_targets partitions", result.Dropped)
		}
		assertPartitionExists(t, ctx, pool, "events_20260516")
		assertPartitionExists(t, ctx, pool, "event_targets_20260518")
		assertPartitionMissing(t, ctx, pool, "events_20260101")
		assertPartitionMissing(t, ctx, pool, "event_targets_20260101")
	})
}

func TestPartitionManagerRetiresReferencedEventsAtomically(t *testing.T) {
	testdb.WithDatabase(t, testdb.Options{NamePrefix: "event_retention"}, func(ctx context.Context, pool *pgxpool.Pool, migrator *migrate.Migrate) {
		testdb.MigrateUp(t, migrator)
		manager := NewPartitionManager(pool)
		cutoff := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
		if err := manager.EnsureDailyPartitions(ctx, cutoff.AddDate(0, 0, -1), cutoff); err != nil {
			t.Fatal(err)
		}

		exec := func(query string, args ...any) {
			t.Helper()
			if _, err := pool.Exec(ctx, query, args...); err != nil {
				t.Fatal(err)
			}
		}
		writer := NewWriter(pool)
		seed := func(key string, at time.Time) {
			t.Helper()
			result, err := writer.WriteEvent(ctx, records.EventRecord{
				Source:          records.SourceRef{Kind: "okta", Name: "example.okta.com"},
				Channel:         "event_hook",
				ProviderEventID: key,
				DedupeKeyValue:  key,
				EventType:       "user.lifecycle.create",
				Category:        "identity",
				OccurredAt:      at,
				Targets:         []records.TargetRef{{Kind: "user", ID: key}},
				Raw:             map[string]any{"uuid": key},
			}, WriteOptions{ReceivedAt: at})
			if err != nil {
				t.Fatal(err)
			}
			exec(`
				INSERT INTO findings (finding_key, status, source_kind, source_name, policy_id, event_received_at, event_id)
				VALUES ($1, 'open', 'okta', 'example.okta.com', 'access', $2, $3)
			`, key, result.ReceivedAt, result.EventID)
			exec(`
				INSERT INTO finding_events (finding_key, event_key, event_type, source_event_received_at, source_event_id)
				VALUES ($1, 'created', 'created', $2, $3)
			`, key, result.ReceivedAt, result.EventID)
		}
		seed("old", cutoff.Add(-time.Second))
		seed("keep", cutoff)

		check := func(want int) {
			t.Helper()
			for label, query := range map[string]string{
				"events":             `SELECT count(*) FROM events`,
				"targets":            `SELECT count(*) FROM event_targets`,
				"queue":              `SELECT count(*) FROM event_evaluation_queue`,
				"finding references": `SELECT count(*) FROM findings WHERE event_id IS NOT NULL AND event_received_at IS NOT NULL`,
				"history references": `SELECT count(*) FROM finding_events WHERE source_event_id IS NOT NULL AND source_event_received_at IS NOT NULL`,
			} {
				var count int
				if err := pool.QueryRow(ctx, query).Scan(&count); err != nil {
					t.Fatal(err)
				}
				if count != want {
					t.Errorf("%s count = %d, want %d", label, count, want)
				}
			}
		}
		check(2)
		// A dependency must block the drop without losing the targets or references.
		exec(`CREATE VIEW hold_old_events AS SELECT id FROM events_20260101`)
		if dropped, err := manager.DropExpiredDailyPartitions(ctx, cutoff); err == nil || dropped != 0 {
			t.Fatalf("blocked drop = (%d, %v), want no committed drops and an error", dropped, err)
		}
		check(2)
		assertPartitionExists(t, ctx, pool, "event_targets_20260101")
		exec(`DROP VIEW hold_old_events`)
		if dropped, err := manager.DropExpiredDailyPartitions(ctx, cutoff.Add(time.Hour)); err != nil || dropped != 2 {
			t.Fatalf("drop = (%d, %v), want both expired partitions", dropped, err)
		}
		check(1)
		assertPartitionExists(t, ctx, pool, "events_20260102")
		assertPartitionExists(t, ctx, pool, "event_targets_20260102")
		var kept bool
		if err := pool.QueryRow(ctx, `
			SELECT EXISTS (
				SELECT 1 FROM findings f JOIN finding_events h USING (finding_key)
				WHERE f.finding_key = 'old' AND f.status = 'open'
				  AND f.event_id IS NULL AND f.event_received_at IS NULL
				  AND h.source_event_id IS NULL AND h.source_event_received_at IS NULL
			)
		`).Scan(&kept); err != nil || !kept {
			t.Fatalf("old finding and history preserved without dangling references = %t, %v", kept, err)
		}
		// Dropping the old day must leave the parent foreign key in force.
		_, err := pool.Exec(ctx, `
			INSERT INTO event_targets (event_received_at, event_id, ordinal, target_kind)
			VALUES ($1, gen_random_uuid(), 0, 'user')
		`, cutoff)
		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) || pgErr.Code != "23503" {
			t.Fatalf("insert target without an event: %v, want foreign key violation", err)
		}
		if dropped, err := manager.DropExpiredDailyPartitions(ctx, cutoff); err != nil || dropped != 0 {
			t.Fatalf("retry = (%d, %v), want no more expired partitions", dropped, err)
		}
	})
}

func TestPartitionManagerConcurrentRetention(t *testing.T) {
	testdb.WithDatabase(t, testdb.Options{NamePrefix: "event_retention_workers"}, func(ctx context.Context, pool *pgxpool.Pool, migrator *migrate.Migrate) {
		testdb.MigrateUp(t, migrator)
		manager := NewPartitionManager(pool)
		day := time.Date(2026, 3, 26, 0, 0, 0, 0, time.UTC)
		cutoff := day.AddDate(0, 0, 2)
		if err := manager.EnsureDailyPartitions(ctx, day, cutoff); err != nil {
			t.Fatal(err)
		}
		// Older maintenance could drop the targets before failing on the events.
		if _, err := pool.Exec(ctx, "DROP TABLE event_targets_20260326"); err != nil {
			t.Fatal(err)
		}

		// The spring clock change falls between now and the UTC retention boundary.
		paris, err := time.LoadLocation("Europe/Paris")
		if err != nil {
			t.Fatal(err)
		}
		now := time.Date(2026, 3, 29, 23, 30, 0, 0, time.UTC).In(paris)
		cfg := PartitionMaintenanceConfig{Now: func() time.Time { return now }, FutureDays: 1, RetentionDays: 1}

		type result struct {
			n   int
			err error
		}
		const workers = 4
		results := make(chan result, workers)
		start := make(chan struct{})
		for range workers {
			go func() {
				<-start
				out, err := manager.MaintainDailyPartitions(ctx, cfg)
				results <- result{out.Dropped, err}
			}()
		}
		close(start)
		total := 0
		for range workers {
			r := <-results
			if r.err != nil {
				t.Error(r.err)
			}
			total += r.n
		}
		if total != 3 {
			t.Fatalf("dropped %d partitions across workers, want 3", total)
		}
		assertPartitionMissing(t, ctx, pool, "events_20260326")
		assertPartitionMissing(t, ctx, pool, "events_20260327")
		assertPartitionMissing(t, ctx, pool, "event_targets_20260327")
		assertPartitionExists(t, ctx, pool, "events_20260328")
		assertPartitionExists(t, ctx, pool, "event_targets_20260328")

		// Zero cutoff must be rejected rather than defaulting to today and dropping all history (BUG064).
		if dropped, err := manager.DropExpiredDailyPartitions(ctx, time.Time{}); err == nil || dropped != 0 {
			t.Fatalf("DropExpiredDailyPartitions(zero) = (%d, %v), want (0, error)", dropped, err)
		}
		assertPartitionExists(t, ctx, pool, "events_20260328")
	})
}

func assertPartitionExists(t *testing.T, ctx context.Context, pool *pgxpool.Pool, name string) {
	t.Helper()
	var exists bool
	if err := pool.QueryRow(ctx, "SELECT to_regclass($1) IS NOT NULL", name).Scan(&exists); err != nil {
		t.Fatalf("query partition %s: %v", name, err)
	}
	if !exists {
		t.Fatalf("partition %s does not exist", name)
	}
}

func assertPartitionMissing(t *testing.T, ctx context.Context, pool *pgxpool.Pool, name string) {
	t.Helper()
	var exists bool
	if err := pool.QueryRow(ctx, "SELECT to_regclass($1) IS NOT NULL", name).Scan(&exists); err != nil {
		t.Fatalf("query partition %s: %v", name, err)
	}
	if exists {
		t.Fatalf("partition %s exists, want missing", name)
	}
}
