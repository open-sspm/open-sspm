package evaluator

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/golang-migrate/migrate/v4"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-sspm/open-sspm/internal/db/gen"
	canonevents "github.com/open-sspm/open-sspm/internal/events"
	"github.com/open-sspm/open-sspm/internal/records"
	"github.com/open-sspm/open-sspm/internal/testdb"
)

func TestEventQueueProcessorDeadLettersAfterMaxAttempts(t *testing.T) {
	testdb.WithDatabase(t, testdb.Options{NamePrefix: "event_evaluation_queue_dead"}, func(ctx context.Context, pool *pgxpool.Pool, migrator *migrate.Migrate) {
		testdb.MigrateUp(t, migrator)

		writeResult := writeQueuedTestEvent(t, ctx, pool, "evt-poison", "system.event", "okta.system_log")

		q := gen.New(pool)
		if _, err := pool.Exec(ctx, `
			UPDATE event_evaluation_queue
			SET attempts = 1
			WHERE event_received_at = $1
			  AND event_id = $2
		`, writeResult.ReceivedAt, writeResult.EventID); err != nil {
			t.Fatalf("seed attempts: %v", err)
		}

		evaluator, err := NewEventEvaluator([]EventRule{{
			ID:       "event.poison",
			Severity: SeverityLow,
			Title:    "Poison event",
			Match:    func(EventInput) (bool, error) { return false, errors.New("poison event") },
		}})
		if err != nil {
			t.Fatalf("NewEventEvaluator() err = %v", err)
		}
		processor, err := NewEventQueueProcessor(q, EventQueueProcessorConfig{
			ClaimedBy:   "test",
			MaxAttempts: 2,
			Evaluator:   evaluator,
		})
		if err != nil {
			t.Fatalf("NewEventQueueProcessor() err = %v", err)
		}

		result, err := processor.ProcessQueued(ctx, 10)
		if err != nil {
			t.Fatalf("ProcessQueued() err = %v", err)
		}
		if result.Claimed != 1 || result.Dead != 1 || result.Retried != 0 || result.Processed != 0 {
			t.Fatalf("result = %+v, want claimed=1 dead=1", result)
		}

		var status, lastError string
		var attempts int32
		if err := pool.QueryRow(ctx, `
			SELECT status, attempts, last_error
			FROM event_evaluation_queue
			WHERE event_received_at = $1
			  AND event_id = $2
		`, writeResult.ReceivedAt, writeResult.EventID).Scan(&status, &attempts, &lastError); err != nil {
			t.Fatalf("load queue row: %v", err)
		}
		if status != "dead" || attempts != 2 || lastError == "" {
			t.Fatalf("queue row = (status=%q attempts=%d last_error=%q), want dead/2/non-empty", status, attempts, lastError)
		}
	})
}

func TestEventQueueProcessorRenewsLeaseWhileProcessingSlowEvent(t *testing.T) {
	testdb.WithDatabase(t, testdb.Options{NamePrefix: "event_evaluation_queue_heartbeat"}, func(ctx context.Context, pool *pgxpool.Pool, migrator *migrate.Migrate) {
		testdb.MigrateUp(t, migrator)

		writeQueuedTestEvent(t, ctx, pool, "evt-slow-eval", "app.oauth2.signon", "discovery.oauth_grant")

		evaluator, err := NewEventEvaluator([]EventRule{{
			ID:       "event.slow",
			Severity: SeverityLow,
			Title:    "Slow event",
			Match: func(EventInput) (bool, error) {
				time.Sleep(1500 * time.Millisecond)
				return true, nil
			},
		}})
		if err != nil {
			t.Fatalf("NewEventEvaluator() err = %v", err)
		}
		processor, err := NewEventQueueProcessor(gen.New(pool), EventQueueProcessorConfig{
			ClaimedBy: "test",
			Lease:     time.Second,
			Evaluator: evaluator,
		})
		if err != nil {
			t.Fatalf("NewEventQueueProcessor() err = %v", err)
		}

		result, err := processor.ProcessQueued(ctx, 10)
		if err != nil {
			t.Fatalf("ProcessQueued() err = %v", err)
		}
		if result.Claimed != 1 || result.Processed != 1 || result.LeaseLost != 0 {
			t.Fatalf("result = %+v, want claimed=1 processed=1 lease_lost=0", result)
		}
	})
}

func TestEventQueueProcessorDoesNotMarkExpiredLease(t *testing.T) {
	testdb.WithDatabase(t, testdb.Options{NamePrefix: "event_evaluation_queue_lease"}, func(ctx context.Context, pool *pgxpool.Pool, migrator *migrate.Migrate) {
		testdb.MigrateUp(t, migrator)

		writeResult := writeQueuedTestEvent(t, ctx, pool, "evt-expired-lease", "app.oauth2.signon", "discovery.oauth_grant")

		q := gen.New(pool)
		rows, err := q.ClaimEventEvaluations(ctx, gen.ClaimEventEvaluationsParams{
			ClaimedBy:    "test",
			LeaseSeconds: 1,
			LimitRows:    10,
		})
		if err != nil {
			t.Fatalf("ClaimEventEvaluations() err = %v", err)
		}
		if len(rows) != 1 {
			t.Fatalf("claimed rows = %d, want 1", len(rows))
		}
		if _, err := pool.Exec(ctx, `
			UPDATE event_evaluation_queue
			SET lease_until = clock_timestamp() - interval '1 second'
			WHERE event_received_at = $1
			  AND event_id = $2
		`, writeResult.ReceivedAt, writeResult.EventID); err != nil {
			t.Fatalf("expire lease: %v", err)
		}

		updated, err := q.MarkEventEvaluationsProcessedBulk(ctx, gen.MarkEventEvaluationsProcessedBulkParams{
			Ids:       []int64{rows[0].ID},
			ClaimedBy: "test",
		})
		if err != nil {
			t.Fatalf("MarkEventEvaluationsProcessedBulk() err = %v", err)
		}
		if updated != 0 {
			t.Fatalf("processed rows = %d, want 0 for expired lease", updated)
		}

		processor, err := NewEventQueueProcessor(q, EventQueueProcessorConfig{ClaimedBy: "test"})
		if err != nil {
			t.Fatalf("NewEventQueueProcessor() err = %v", err)
		}
		claim := newEventEvaluationClaim(q, rows, "test", time.Second)
		_, marked, err := processor.markFailedRowWithClaim(ctx, claim, rows[0], errors.New("evaluation failed"))
		if err != nil {
			t.Fatalf("markFailedRowWithClaim() err = %v", err)
		}
		if marked {
			t.Fatal("markFailedRowWithClaim() marked an expired lease")
		}
	})
}

func writeQueuedTestEvent(t *testing.T, ctx context.Context, pool *pgxpool.Pool, providerEventID, eventType, category string) canonevents.WriteResult {
	t.Helper()

	res, err := canonevents.NewWriter(pool).WriteEvent(ctx, records.EventRecord{
		Source:          records.SourceRef{Kind: "okta", Name: "example.okta.com"},
		Channel:         "event_hook",
		ProviderEventID: providerEventID,
		DedupeKeyValue:  "provider:" + providerEventID,
		EventType:       eventType,
		Category:        category,
		Action:          eventType,
		OccurredAt:      time.Date(2026, time.May, 16, 12, 0, 0, 0, time.UTC),
		Raw:             map[string]any{"uuid": providerEventID},
	}, canonevents.WriteOptions{})
	if err != nil {
		t.Fatalf("WriteEvent() err = %v", err)
	}
	return res
}
