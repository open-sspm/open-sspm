package events

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/golang-migrate/migrate/v4"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-sspm/open-sspm/internal/records"
	"github.com/open-sspm/open-sspm/internal/testdb"
)

func TestEventDedupeHashPrefersStableSourceID(t *testing.T) {
	id := int64(42)
	withNameA := EventDedupeHash(records.SourceRef{Kind: "Okta", ID: &id, Name: "a.example"}, "provider:1")
	withNameB := EventDedupeHash(records.SourceRef{Kind: "okta", ID: &id, Name: "b.example"}, "provider:1")
	if string(withNameA) != string(withNameB) {
		t.Fatal("expected source id to provide stable dedupe identity")
	}

	withoutID := EventDedupeHash(records.SourceRef{Kind: "okta", Name: "b.example"}, "provider:1")
	if string(withNameA) == string(withoutID) {
		t.Fatal("expected source name fallback to differ from source id identity")
	}
}

func TestWriteEventRejectsUnconfiguredWriterAndMissingRawPayload(t *testing.T) {
	writer := NewWriter(nil)
	if _, err := writer.WriteEvent(context.Background(), records.EventRecord{}, WriteOptions{}); err == nil || !strings.Contains(err.Error(), "not configured") {
		t.Fatalf("WriteEvent(nil db) err = %v, want not configured error", err)
	}

	_, err := normalizeEventRecord(records.EventRecord{
		Source:          records.SourceRef{Kind: "okta", Name: "example.okta.com"},
		Channel:         "event_hook",
		ProviderEventID: "evt-1",
		DedupeKeyValue:  "provider:evt-1",
		EventType:       "user.lifecycle.create",
		Category:        "identity",
		Action:          "create",
		OccurredAt:      time.Date(2026, 5, 16, 12, 0, 0, 0, time.UTC),
	}, WriteOptions{})
	if err == nil || !strings.Contains(err.Error(), "raw payload is required") {
		t.Fatalf("normalizeEventRecord(missing raw) err = %v, want raw payload is required", err)
	}
}

func TestWriteEventInsertsOnceAndPreservesTargets(t *testing.T) {
	testdb.WithDatabase(t, testdb.Options{NamePrefix: "events_writer"}, func(ctx context.Context, pool *pgxpool.Pool, migrator *migrate.Migrate) {
		testdb.MigrateUp(t, migrator)

		writer := NewWriter(pool)
		record := records.EventRecord{
			Source: records.SourceRef{
				Kind: "okta",
				Name: "example.okta.com",
			},
			Channel:         "event_hook",
			ProviderEventID: "evt-1",
			DedupeKeyValue:  "provider:evt-1",
			EventType:       "user.lifecycle.create",
			Category:        "identity",
			Action:          "create",
			OccurredAt:      time.Date(2026, 5, 16, 12, 0, 0, 0, time.UTC),
			Actor: records.ActorRef{
				Kind:  "user",
				ID:    "00u-admin",
				Email: "admin@example.com",
			},
			Targets: []records.TargetRef{
				{Kind: "user", ID: "00u-1", Email: "user1@example.com"},
				{Kind: "group", ID: "00g-1", Name: "Admins"},
			},
			Raw: map[string]any{"uuid": "evt-1"},
		}

		first, err := writer.WriteEvent(ctx, record, WriteOptions{})
		if err != nil {
			t.Fatalf("first write failed: %v", err)
		}
		if !first.Inserted {
			t.Fatal("expected first write to insert")
		}
		second, err := writer.WriteEvent(ctx, record, WriteOptions{})
		if err != nil {
			t.Fatalf("duplicate write failed: %v", err)
		}
		if second.Inserted {
			t.Fatal("expected duplicate write to be deduped")
		}
		if first.EventID != second.EventID {
			t.Fatal("expected duplicate result to return original event id")
		}

		assertQueuedEvents(t, ctx, pool, first)

		var eventCount, targetCount, duplicateCount int64
		if err := pool.QueryRow(ctx, "SELECT count(*) FROM events").Scan(&eventCount); err != nil {
			t.Fatalf("count events: %v", err)
		}
		if err := pool.QueryRow(ctx, "SELECT count(*) FROM event_targets").Scan(&targetCount); err != nil {
			t.Fatalf("count event targets: %v", err)
		}
		if err := pool.QueryRow(ctx, "SELECT duplicate_count FROM event_dedupe_keys WHERE event_id = $1", first.EventID).Scan(&duplicateCount); err != nil {
			t.Fatalf("get duplicate count: %v", err)
		}
		if eventCount != 1 {
			t.Fatalf("events count = %d, want 1", eventCount)
		}
		if targetCount != 2 {
			t.Fatalf("event targets count = %d, want 2", targetCount)
		}
		if duplicateCount != 1 {
			t.Fatalf("duplicate count = %d, want 1", duplicateCount)
		}
	})
}

func TestWriteEventConcurrentDuplicatesReturnOriginalEvent(t *testing.T) {
	testdb.WithDatabase(t, testdb.Options{NamePrefix: "events_writer_concurrent"}, func(ctx context.Context, pool *pgxpool.Pool, migrator *migrate.Migrate) {
		testdb.MigrateUp(t, migrator)

		record := records.EventRecord{
			Source:          records.SourceRef{Kind: "okta", Name: "example.okta.com"},
			Channel:         "event_hook",
			ProviderEventID: "evt-concurrent",
			DedupeKeyValue:  "provider:evt-concurrent",
			EventType:       "user.authentication.sso",
			Category:        "discovery.idp_sso",
			Action:          "user.authentication.sso",
			OccurredAt:      time.Date(2026, 5, 16, 12, 0, 0, 0, time.UTC),
			Raw:             map[string]any{"uuid": "evt-concurrent"},
		}

		const writers = 8
		results := make([]WriteResult, writers)
		errs := make([]error, writers)
		var wg sync.WaitGroup
		for i := range writers {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				results[idx], errs[idx] = NewWriter(pool).WriteEvent(ctx, record, WriteOptions{})
			}(i)
		}
		wg.Wait()

		var inserted int
		eventID := results[0].EventID
		for i, err := range errs {
			if err != nil {
				t.Fatalf("WriteEvent(%d) err = %v", i, err)
			}
			if results[i].Inserted {
				inserted++
				eventID = results[i].EventID
			}
		}
		if inserted != 1 {
			t.Fatalf("inserted = %d, want 1", inserted)
		}
		for i, result := range results {
			if result.EventID != eventID {
				t.Fatalf("result %d event id = %s, want %s", i, result.EventID, eventID)
			}
		}

		assertQueuedEvents(t, ctx, pool, results[0])

		var eventCount, duplicateCount int64
		if err := pool.QueryRow(ctx, "SELECT count(*) FROM events").Scan(&eventCount); err != nil {
			t.Fatalf("count events: %v", err)
		}
		if err := pool.QueryRow(ctx, "SELECT duplicate_count FROM event_dedupe_keys WHERE event_id = $1", eventID).Scan(&duplicateCount); err != nil {
			t.Fatalf("get duplicate count: %v", err)
		}
		if eventCount != 1 {
			t.Fatalf("events count = %d, want 1", eventCount)
		}
		if duplicateCount != writers-1 {
			t.Fatalf("duplicate count = %d, want %d", duplicateCount, writers-1)
		}
	})
}

func assertQueuedEvents(t *testing.T, ctx context.Context, pool *pgxpool.Pool, want ...WriteResult) {
	t.Helper()
	var count int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM event_evaluation_queue").Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != len(want) {
		t.Fatalf("queue size = %d, want %d", count, len(want))
	}
	for _, event := range want {
		var queued bool
		err := pool.QueryRow(ctx, `
			SELECT q.status = 'queued' AND q.available_at = e.normalized_at AND q.updated_at = e.normalized_at
			FROM event_evaluation_queue q
			JOIN events e ON (e.received_at, e.id) = (q.event_received_at, q.event_id)
			WHERE q.event_received_at = $1 AND q.event_id = $2`, event.ReceivedAt, event.EventID).Scan(&queued)
		if err != nil || !queued {
			t.Fatalf("event %s at %s queued with transaction timestamps = %t, err = %v", event.EventID, event.ReceivedAt, queued, err)
		}
	}
}

func writerRecord(key string) records.EventRecord {
	return records.EventRecord{
		Source:         records.SourceRef{Kind: "okta", Name: "example.okta.com"},
		Channel:        "event_hook",
		DedupeKeyValue: key,
		EventType:      "user.lifecycle.create",
		Category:       "identity",
		Targets:        []records.TargetRef{{Kind: "user", ID: key}},
		Raw:            map[string]any{"uuid": key},
	}
}

func TestWriteEventsQueuesOnlyFreshEvents(t *testing.T) {
	testdb.WithDatabase(t, testdb.Options{NamePrefix: "events_writer_mixed"}, func(ctx context.Context, pool *pgxpool.Pool, migrator *migrate.Migrate) {
		testdb.MigrateUp(t, migrator)
		writer := NewWriter(pool)
		at := time.Now().UTC().Truncate(time.Microsecond)
		previous, err := writer.WriteEvent(ctx, writerRecord("old"), WriteOptions{ReceivedAt: at.Add(-time.Hour)})
		if err != nil {
			t.Fatal(err)
		}
		batch := []records.EventRecord{writerRecord("a"), writerRecord("old"), writerRecord("a"), writerRecord("b")}
		got, err := writer.WriteEvents(ctx, batch, WriteOptions{ReceivedAt: at})
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != 4 || !got[0].Inserted || got[1].Inserted || got[2].Inserted || !got[3].Inserted {
			t.Fatalf("expected fresh, duplicate, duplicate, fresh, got %+v", got)
		}
		if got[1].EventID != previous.EventID || !got[1].ReceivedAt.Equal(previous.ReceivedAt) ||
			got[2].EventID != got[0].EventID || !got[2].ReceivedAt.Equal(got[0].ReceivedAt) || got[0].EventID == got[3].EventID {
			t.Fatalf("unexpected event keys for mixed batch: %+v", got)
		}
		assertQueuedEvents(t, ctx, pool, previous, got[0], got[3])
		var targets, duplicates int
		err = pool.QueryRow(ctx, `
			SELECT count(*), sum(d.duplicate_count)
			FROM event_targets t JOIN event_dedupe_keys d USING (event_received_at, event_id)
			WHERE t.target_id = d.dedupe_key`).Scan(&targets, &duplicates)
		if err != nil || targets != 3 || duplicates != 2 {
			t.Fatalf("matched targets = %d, duplicates = %d, want 3 and 2, err = %v", targets, duplicates, err)
		}
	})
}

func TestWriteEventsRollsBackOnTargetFailureAfterEnqueue(t *testing.T) {
	testdb.WithDatabase(t, testdb.Options{NamePrefix: "events_writer_rollback"}, func(ctx context.Context, pool *pgxpool.Pool, migrator *migrate.Migrate) {
		testdb.MigrateUp(t, migrator)
		_, err := pool.Exec(ctx, `
			CREATE FUNCTION reject_queued_target() RETURNS trigger LANGUAGE plpgsql AS $$
			BEGIN
				IF EXISTS (SELECT FROM event_evaluation_queue
					WHERE event_received_at = NEW.event_received_at AND event_id = NEW.event_id) THEN
					RAISE EXCEPTION 'target failed after enqueue';
				END IF;
				RETURN NEW;
			END $$;
			CREATE TRIGGER reject_queued_target BEFORE INSERT ON event_targets
			FOR EACH ROW WHEN (NEW.target_id = 'fail') EXECUTE FUNCTION reject_queued_target();`)
		if err != nil {
			t.Fatal(err)
		}
		writer := NewWriter(pool)
		batch := []records.EventRecord{writerRecord("ok"), writerRecord("fail")}
		for _, input := range [][]records.EventRecord{batch[1:], batch} {
			_, err := writer.WriteEvents(ctx, input, WriteOptions{})
			if err == nil || !strings.Contains(err.Error(), "target failed after enqueue") {
				t.Fatalf("write %d events: expected target failure after enqueue, got %v", len(input), err)
			}
			var rows int
			err = pool.QueryRow(ctx, `
				SELECT (SELECT count(*) FROM event_dedupe_keys) + (SELECT count(*) FROM events)
				     + (SELECT count(*) FROM event_targets) + (SELECT count(*) FROM event_evaluation_queue)`).Scan(&rows)
			if err != nil || rows != 0 {
				t.Fatalf("rows after rollback = %d, want 0, err = %v", rows, err)
			}
		}
	})
}

// Partition maintenance locks events before it needs a conflicting lock on
// the queue. A cached insert waiting for events must not already own the queue.
func TestWriterLocksEventsBeforeQueue(t *testing.T) {
	testdb.WithDatabase(t, testdb.Options{NamePrefix: "events_lock_order"}, func(ctx context.Context, pool *pgxpool.Pool, migrator *migrate.Migrate) {
		testdb.MigrateUp(t, migrator)
		for _, mode := range []string{"force_custom_plan", "force_generic_plan"} {
			for _, size := range []int{1, 2} {
				t.Run(fmt.Sprintf("%s/%d", mode, size), func(t *testing.T) {
					conn, err := pool.Acquire(ctx)
					if err != nil {
						t.Fatal(err)
					}
					defer conn.Release()
					if _, err := conn.Exec(ctx, "SET plan_cache_mode = "+mode); err != nil {
						t.Fatal(err)
					}
					writer := NewWriter(conn)
					write := func(prefix string) error {
						batch := []records.EventRecord{writerRecord(prefix + "a"), writerRecord(prefix + "b")}
						_, err := writer.WriteEvents(ctx, batch[:size], WriteOptions{})
						return err
					}
					if err := write(t.Name() + "warm"); err != nil {
						t.Fatal(err)
					}
					pid := conn.Conn().PgConn().PID()
					lock, err := pool.Begin(ctx)
					if err != nil {
						t.Fatal(err)
					}
					if _, err := lock.Exec(ctx, "LOCK TABLE ONLY events IN ACCESS EXCLUSIVE MODE"); err != nil {
						_ = lock.Rollback(ctx)
						t.Fatal(err)
					}
					done := make(chan error, 1)
					key := t.Name() + "cached"
					go func() { done <- write(key) }()
					defer func() {
						_ = lock.Rollback(ctx)
						if err := <-done; err != nil {
							t.Error(err)
						}
					}()
					deadline := time.Now().Add(5 * time.Second)
					for time.Now().Before(deadline) {
						var waiting, ownsQueue bool
						err := lock.QueryRow(ctx, `
							SELECT EXISTS(SELECT FROM pg_locks WHERE pid=$1 AND relation='events'::regclass AND NOT granted),
							       EXISTS(SELECT FROM pg_locks WHERE pid=$1 AND relation='event_evaluation_queue'::regclass
							              AND mode='RowExclusiveLock' AND granted)`, int64(pid)).Scan(&waiting, &ownsQueue)
						if err != nil {
							t.Fatal(err)
						}
						if waiting {
							if ownsQueue {
								t.Error("writer locked the queue before events")
							}
							return
						}
						time.Sleep(10 * time.Millisecond)
					}
					t.Fatal("writer never waited for events")
				})
			}
		}
	})
}
