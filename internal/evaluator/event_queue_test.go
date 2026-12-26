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

type failingRowSignalSink struct {
	onSignal func(ctx context.Context, signal EventSignal) (bool, error)
}

func (s failingRowSignalSink) WriteEventSignal(ctx context.Context, signal EventSignal) (bool, error) {
	return s.onSignal(ctx, signal)
}

type batchRowSignalSink struct {
	onSignal func(ctx context.Context, signal EventSignal) (bool, error)
	onBatch  func(ctx context.Context, signals []EventSignal) (int, error)
}

func (s batchRowSignalSink) WriteEventSignal(ctx context.Context, signal EventSignal) (bool, error) {
	return s.onSignal(ctx, signal)
}

func (s batchRowSignalSink) WriteEventSignals(ctx context.Context, signals []EventSignal) (int, error) {
	return s.onBatch(ctx, signals)
}

func TestEventEvaluationClaimPreservesActiveIDsOnError(t *testing.T) {
	testdb.WithDatabase(t, testdb.Options{NamePrefix: "event_eval_claim_err"}, func(ctx context.Context, pool *pgxpool.Pool, migrator *migrate.Migrate) {
		testdb.MigrateUp(t, migrator)

		writeQueuedTestEvent(t, ctx, pool, "evt-claim-err", "app.oauth2.signon", "discovery.oauth_grant")
		q := gen.New(pool)
		rows, err := q.ClaimEventEvaluations(ctx, gen.ClaimEventEvaluationsParams{
			ClaimedBy:    "test",
			LeaseSeconds: 30,
			LimitRows:    10,
		})
		if err != nil || len(rows) != 1 {
			t.Fatalf("ClaimEventEvaluations() = (%d, %v), want 1", len(rows), err)
		}
		claim := newEventEvaluationClaim(q, rows, "test", 30*time.Second)

		canceledCtx, cancel := context.WithCancel(ctx)
		cancel()

		if _, err := claim.MarkProcessedBulk(canceledCtx, []int64{rows[0].ID}); err == nil {
			t.Fatal("MarkProcessedBulk(canceled) err = nil, want error")
		}
		if claim.ActiveCount() != 1 {
			t.Fatalf("ActiveCount after MarkProcessedBulk error = %d, want 1", claim.ActiveCount())
		}
		if _, err := claim.MarkDead(canceledCtx, rows[0].ID, "boom"); err == nil {
			t.Fatal("MarkDead(canceled) err = nil, want error")
		}
		if claim.ActiveCount() != 1 {
			t.Fatalf("ActiveCount after MarkDead error = %d, want 1", claim.ActiveCount())
		}
		if _, err := claim.MarkRetry(canceledCtx, rows[0].ID, time.Now().Add(time.Minute), "boom"); err == nil {
			t.Fatal("MarkRetry(canceled) err = nil, want error")
		}
		if claim.ActiveCount() != 1 {
			t.Fatalf("ActiveCount after MarkRetry error = %d, want 1", claim.ActiveCount())
		}
	})
}

func TestEventQueueProcessorLeaseLossDuringFailedRowDoesNotFlushProcessedRows(t *testing.T) {
	testdb.WithDatabase(t, testdb.Options{NamePrefix: "event_eval_lease_fail"}, func(ctx context.Context, pool *pgxpool.Pool, migrator *migrate.Migrate) {
		testdb.MigrateUp(t, migrator)

		// Use the production BatchEventSignalSink path so row 2 fails evaluation and enters
		// recordFailedRow directly after the heartbeat has canceled processCtx with
		// errEventEvaluationLeaseLost (BUG062).
		ev1 := writeQueuedTestEvent(t, ctx, pool, "evt-ok-first", "app.oauth2.signon", "discovery.oauth_grant")
		ev2 := writeQueuedTestEvent(t, ctx, pool, "evt-fail-second", "app.oauth2.signon", "discovery.oauth_grant")

		evaluator, err := NewEventEvaluator([]EventRule{{
			ID:       "event.test",
			Severity: SeverityLow,
			Title:    "Test event",
			Match: func(in EventInput) (bool, error) {
				if in.ProviderEventID == "evt-fail-second" {
					// Steal row 2's lease while leaving row 1's lease intact so the 500ms
					// heartbeat detects lease loss and cancels processCtx before Match returns.
					if _, err := pool.Exec(ctx, `
						UPDATE event_evaluation_queue
						SET claimed_by = 'other-worker'
						WHERE event_received_at = $1 AND event_id = $2
					`, ev2.ReceivedAt, ev2.EventID); err != nil {
						return false, err
					}
					time.Sleep(800 * time.Millisecond)
					return false, errors.New("row 2 evaluation failed after lease loss")
				}
				return true, nil
			},
		}})
		if err != nil {
			t.Fatalf("NewEventEvaluator() err = %v", err)
		}

		processor, err := NewEventQueueProcessor(gen.New(pool), EventQueueProcessorConfig{
			ClaimedBy: "worker-a",
			Lease:     time.Second,
			Evaluator: evaluator,
			SignalSink: batchRowSignalSink{
				onSignal: func(context.Context, EventSignal) (bool, error) { return true, nil },
				onBatch:  func(_ context.Context, signals []EventSignal) (int, error) { return len(signals), nil },
			},
		})
		if err != nil {
			t.Fatalf("NewEventQueueProcessor() err = %v", err)
		}

		result, err := processor.ProcessQueued(ctx, 10)
		if err != nil {
			t.Fatalf("ProcessQueued() err = %v, want nil on lease-loss stop", err)
		}
		if result.Processed != 0 || result.LeaseLost != 2 {
			t.Fatalf("result = %+v, want Processed=0 LeaseLost=2", result)
		}

		var status1 string
		if err := pool.QueryRow(ctx, `
			SELECT status FROM event_evaluation_queue
			WHERE event_received_at = $1 AND event_id = $2
		`, ev1.ReceivedAt, ev1.EventID).Scan(&status1); err != nil {
			t.Fatalf("load row 1 status: %v", err)
		}
		if status1 == "processed" {
			t.Fatalf("row 1 status = %q, want not processed after lease loss", status1)
		}
	})
}

func TestEventQueueProcessorFlushPartialCountsPartialLeaseLoss(t *testing.T) {
	testdb.WithDatabase(t, testdb.Options{NamePrefix: "event_eval_partial_loss"}, func(ctx context.Context, pool *pgxpool.Pool, migrator *migrate.Migrate) {
		testdb.MigrateUp(t, migrator)

		ev1 := writeQueuedTestEvent(t, ctx, pool, "evt-partial-1", "app.oauth2.signon", "discovery.oauth_grant")
		writeQueuedTestEvent(t, ctx, pool, "evt-partial-2", "app.oauth2.signon", "discovery.oauth_grant")

		// Inject a DB failure ONLY when marking row 2 for retry so recordFailedRow enters
		// flushPartialProcessed(nil) while row 1's lease has been stolen.
		if _, err := pool.Exec(ctx, `
			CREATE OR REPLACE FUNCTION fail_injected_queue_mark() RETURNS trigger AS $$
			BEGIN
				IF NEW.last_error LIKE '%force-db-mark-fail%' THEN
					RAISE EXCEPTION 'injected mark failure';
				END IF;
				RETURN NEW;
			END;
			$$ LANGUAGE plpgsql;
			CREATE TRIGGER trg_fail_injected_queue_mark
			BEFORE UPDATE ON event_evaluation_queue
			FOR EACH ROW EXECUTE FUNCTION fail_injected_queue_mark();
		`); err != nil {
			t.Fatalf("install mark failure trigger: %v", err)
		}

		evaluator, err := NewEventEvaluator([]EventRule{{
			ID:       "event.partial",
			Severity: SeverityLow,
			Title:    "Partial flush test",
			Match: func(in EventInput) (bool, error) {
				if in.ProviderEventID == "evt-partial-2" {
					if _, err := pool.Exec(ctx, `
						UPDATE event_evaluation_queue
						SET claimed_by = 'other-worker'
						WHERE event_received_at = $1 AND event_id = $2
					`, ev1.ReceivedAt, ev1.EventID); err != nil {
						return false, err
					}
					return false, errors.New("force-db-mark-fail")
				}
				return true, nil
			},
		}})
		if err != nil {
			t.Fatalf("NewEventEvaluator() err = %v", err)
		}

		processor, err := NewEventQueueProcessor(gen.New(pool), EventQueueProcessorConfig{
			ClaimedBy:  "worker-a",
			Lease:      30 * time.Second,
			Evaluator:  evaluator,
			SignalSink: failingRowSignalSink{onSignal: func(context.Context, EventSignal) (bool, error) { return true, nil }},
		})
		if err != nil {
			t.Fatalf("NewEventQueueProcessor() err = %v", err)
		}

		result, err := processor.ProcessQueued(ctx, 10)
		if err == nil {
			t.Fatalf("ProcessQueued() err = nil, want injected mark failure")
		}
		if result.Processed != 0 || result.LeaseLost != 1 {
			t.Fatalf("result = %+v, want Processed=0 LeaseLost=1 from flushPartialProcessed", result)
		}
	})
}
