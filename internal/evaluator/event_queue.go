package evaluator

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/open-sspm/open-sspm/internal/db"
	"github.com/open-sspm/open-sspm/internal/db/gen"
	"github.com/open-sspm/open-sspm/internal/timing"
)

const defaultEventEvaluationLease = 5 * time.Minute
const defaultEventEvaluationMaxAttempts int32 = 10

var errEventEvaluationLeaseLost = errors.New("event evaluation lease lost")

type EventQueueProcessor struct {
	q           *gen.Queries
	evaluator   *EventEvaluator
	signalSink  EventSignalSink
	claimedBy   string
	lease       time.Duration
	maxAttempts int32
}

type EventQueueProcessorConfig struct {
	ClaimedBy   string
	Lease       time.Duration
	MaxAttempts int32
	Evaluator   *EventEvaluator
	SignalSink  EventSignalSink
}

type EventQueueProcessResult struct {
	Claimed   int
	Processed int
	Retried   int
	Dead      int
	LeaseLost int
	Signals   int
	Findings  int
}

type EventSignal struct {
	EventReceivedAt pgtype.Timestamptz
	EventID         pgtype.UUID
	SourceKind      string
	SourceName      string
	EntityKind      string
	EntityID        string
	EntityName      string
	Signal          RiskSignal
	Output          []byte
	OutputMap       map[string]any
	EvaluatedAt     time.Time
}

type EventSignalSink interface {
	WriteEventSignal(context.Context, EventSignal) (bool, error)
}

// BatchEventSignalSink is an optional interface an EventSignalSink can
// implement to persist a batch of signals in bulk instead of per-signal writes.
type BatchEventSignalSink interface {
	WriteEventSignals(context.Context, []EventSignal) (int, error)
}

func NewEventQueueProcessor(q *gen.Queries, cfg EventQueueProcessorConfig) (*EventQueueProcessor, error) {
	if q == nil {
		return nil, errors.New("event evaluator queue processor requires queries")
	}
	evaluator := cfg.Evaluator
	if evaluator == nil {
		var err error
		evaluator, err = NewEventEvaluator(nil)
		if err != nil {
			return nil, err
		}
	}
	claimedBy := strings.TrimSpace(cfg.ClaimedBy)
	if claimedBy == "" {
		claimedBy = "event-evaluator/" + uuid.NewString()
	}
	lease := cfg.Lease
	if lease <= 0 {
		lease = defaultEventEvaluationLease
	}
	maxAttempts := cfg.MaxAttempts
	if maxAttempts <= 0 {
		maxAttempts = defaultEventEvaluationMaxAttempts
	}
	return &EventQueueProcessor{
		q:           q,
		evaluator:   evaluator,
		signalSink:  cfg.SignalSink,
		claimedBy:   claimedBy,
		lease:       lease,
		maxAttempts: maxAttempts,
	}, nil
}

func (p *EventQueueProcessor) ProcessQueued(ctx context.Context, limit int32) (EventQueueProcessResult, error) {
	if p == nil || p.q == nil || p.evaluator == nil {
		return EventQueueProcessResult{}, errors.New("event evaluator queue processor is not configured")
	}
	if limit <= 0 {
		limit = 100
	}
	rows, err := p.q.ClaimEventEvaluations(ctx, gen.ClaimEventEvaluationsParams{
		ClaimedBy:    p.claimedBy,
		LeaseSeconds: timing.DurationSecondsCeil(p.lease),
		LimitRows:    limit,
	})
	if err != nil {
		return EventQueueProcessResult{}, fmt.Errorf("claim event evaluations: %w", err)
	}
	result := EventQueueProcessResult{Claimed: len(rows)}
	if len(rows) == 0 {
		return result, nil
	}
	claim := newEventEvaluationClaim(p.q, rows, p.claimedBy, p.lease)
	processCtx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	stopHeartbeat := timing.StartLeaseHeartbeat(processCtx, timing.LeaseHeartbeatInterval(p.lease, defaultEventEvaluationLease), claim.RenewActive, func(err error) {
		cancel(err)
	})
	defer stopHeartbeat()

	// Batch-fetch all claimed events in a single query (without raw/envelope JSONB).
	receivedAts := make([]pgtype.Timestamptz, len(rows))
	eventIDs := make([]pgtype.UUID, len(rows))
	for i, row := range rows {
		receivedAts[i] = row.EventReceivedAt
		eventIDs[i] = row.EventID
	}
	loadedEvents, err := p.q.ListEventsForEvaluationByKeys(processCtx, gen.ListEventsForEvaluationByKeysParams{
		ReceivedAts: receivedAts,
		Ids:         eventIDs,
	})
	if err != nil {
		if ctxErr := timing.ContextCauseError(processCtx); ctxErr != nil {
			return finishEventQueueLeaseStop(result, claim, ctxErr)
		}
		return result, fmt.Errorf("batch load events for evaluation: %w", err)
	}
	eventsByKey := make(map[eventEvalKey]gen.ListEventsForEvaluationByKeysRow, len(loadedEvents))
	for _, ev := range loadedEvents {
		eventsByKey[makeEventEvalKey(ev.ReceivedAt, ev.ID)] = ev
	}

	processedIDs := make([]int64, 0, len(rows))
	var pendingSignals, pendingFindings int
	flushPartialProcessed := func(stopErr error) {
		if len(processedIDs) == 0 || errors.Is(stopErr, errEventEvaluationLeaseLost) || ctx.Err() != nil {
			return
		}
		updated, markErr := claim.MarkProcessedBulk(ctx, processedIDs)
		if markErr != nil {
			slog.Warn("failed to flush partially processed event evaluations", "count", len(processedIDs), "err", markErr)
		} else {
			result.Processed += int(updated)
			if lost := len(processedIDs) - int(updated); lost > 0 {
				result.LeaseLost += lost
			}
			if updated > 0 {
				result.Signals += pendingSignals
				result.Findings += pendingFindings
			}
		}
		processedIDs = processedIDs[:0]
		pendingSignals = 0
		pendingFindings = 0
	}

	recordFailedRow := func(row gen.EventEvaluationQueue, cause error) (leaseStop error, hardErr error) {
		dead, marked, markErr := p.markFailedRowWithClaim(processCtx, claim, row, cause)
		if markErr != nil {
			if ctxErr := timing.ContextCauseError(processCtx); ctxErr != nil {
				flushPartialProcessed(ctxErr)
				return ctxErr, nil
			}
			flushPartialProcessed(nil)
			return nil, errors.Join(cause, markErr)
		}
		if !marked {
			result.LeaseLost++
			return nil, nil
		}
		if dead {
			result.Dead++
		} else {
			result.Retried++
		}
		return nil, nil
	}

	if batchSink, ok := p.signalSink.(BatchEventSignalSink); ok {
		type evaluatedRow struct {
			row     gen.EventEvaluationQueue
			signals []EventSignal
		}
		evaluated := make([]evaluatedRow, 0, len(rows))
		allSignals := make([]EventSignal, 0, len(rows))
		for _, row := range rows {
			if err := timing.ContextCauseError(processCtx); err != nil {
				return finishEventQueueLeaseStop(result, claim, err)
			}
			ev, found := eventsByKey[makeEventEvalKey(row.EventReceivedAt, row.EventID)]
			var (
				sigs    []EventSignal
				evalErr error
			)
			if !found {
				evalErr = fmt.Errorf("load event for evaluation: %w", pgx.ErrNoRows)
			} else {
				sigs, evalErr = p.evaluateRowWithEvent(row, ev)
			}
			if evalErr != nil {
				if leaseStop, err := recordFailedRow(row, evalErr); leaseStop != nil {
					return finishEventQueueLeaseStop(result, claim, leaseStop)
				} else if err != nil {
					return result, err
				}
				continue
			}
			evaluated = append(evaluated, evaluatedRow{row: row, signals: sigs})
			allSignals = append(allSignals, sigs...)
		}

		batchOK := true
		if len(allSignals) > 0 {
			written, writeErr := batchSink.WriteEventSignals(processCtx, allSignals)
			if writeErr != nil {
				if ctxErr := timing.ContextCauseError(processCtx); ctxErr != nil {
					return finishEventQueueLeaseStop(result, claim, ctxErr)
				}
				slog.Warn("bulk event signal write failed, falling back to per-row writes", "signals", len(allSignals), "err", writeErr)
				batchOK = false
			} else {
				pendingFindings += written
			}
		}
		if batchOK {
			for _, item := range evaluated {
				processedIDs = append(processedIDs, item.row.ID)
				pendingSignals += len(item.signals)
			}
		} else {
			// Fall back to per-row writes to isolate any failing signal.
			for _, item := range evaluated {
				if err := timing.ContextCauseError(processCtx); err != nil {
					flushPartialProcessed(err)
					return finishEventQueueLeaseStop(result, claim, err)
				}
				rowFindings, procErr := p.writeSignalsPerRow(processCtx, item.signals)
				if err := timing.ContextCauseError(processCtx); err != nil {
					flushPartialProcessed(err)
					return finishEventQueueLeaseStop(result, claim, err)
				}
				if procErr != nil {
					if leaseStop, err := recordFailedRow(item.row, procErr); leaseStop != nil {
						return finishEventQueueLeaseStop(result, claim, leaseStop)
					} else if err != nil {
						return result, err
					}
					continue
				}
				processedIDs = append(processedIDs, item.row.ID)
				pendingSignals += len(item.signals)
				pendingFindings += rowFindings
			}
		}
	} else {
		for _, row := range rows {
			if err := timing.ContextCauseError(processCtx); err != nil {
				flushPartialProcessed(err)
				return finishEventQueueLeaseStop(result, claim, err)
			}
			ev, found := eventsByKey[makeEventEvalKey(row.EventReceivedAt, row.EventID)]
			var (
				rowResult eventQueueRowResult
				procErr   error
			)
			if !found {
				procErr = fmt.Errorf("load event for evaluation: %w", pgx.ErrNoRows)
			} else {
				rowResult, procErr = p.processRowWithEvent(processCtx, row, ev)
			}
			if err := timing.ContextCauseError(processCtx); err != nil {
				flushPartialProcessed(err)
				return finishEventQueueLeaseStop(result, claim, err)
			}
			if procErr != nil {
				if leaseStop, err := recordFailedRow(row, procErr); leaseStop != nil {
					return finishEventQueueLeaseStop(result, claim, leaseStop)
				} else if err != nil {
					return result, err
				}
				continue
			}
			processedIDs = append(processedIDs, row.ID)
			pendingSignals += rowResult.Signals
			pendingFindings += rowResult.Findings
		}
	}
	if len(processedIDs) > 0 {
		updated, err := claim.MarkProcessedBulk(processCtx, processedIDs)
		if err != nil {
			if ctxErr := timing.ContextCauseError(processCtx); ctxErr != nil {
				return finishEventQueueLeaseStop(result, claim, ctxErr)
			}
			return result, fmt.Errorf("mark event evaluations processed: %w", err)
		}
		result.Processed += int(updated)
		if lost := len(processedIDs) - int(updated); lost > 0 {
			result.LeaseLost += lost
		}
		if updated > 0 {
			result.Signals += pendingSignals
			result.Findings += pendingFindings
		}
	}
	return result, nil
}

func (p *EventQueueProcessor) markFailedRowWithClaim(ctx context.Context, claim *eventEvaluationClaim, row gen.EventEvaluationQueue, cause error) (bool, bool, error) {
	lastError := truncateQueueError(cause)
	if row.Attempts >= p.maxAttempts {
		updated, markErr := claim.MarkDead(ctx, row.ID, lastError)
		if markErr != nil {
			return false, false, fmt.Errorf("mark event evaluation dead: %w", markErr)
		}
		return true, updated > 0, nil
	}
	updated, markErr := claim.MarkRetry(ctx, row.ID, time.Now().Add(time.Minute), lastError)
	if markErr != nil {
		return false, false, fmt.Errorf("mark event evaluation retry: %w", markErr)
	}
	return false, updated > 0, nil
}

type eventEvaluationClaim struct {
	q         *gen.Queries
	claimedBy string
	lease     time.Duration
	mu        sync.Mutex
	active    map[int64]struct{}
}

func newEventEvaluationClaim(q *gen.Queries, rows []gen.EventEvaluationQueue, claimedBy string, lease time.Duration) *eventEvaluationClaim {
	active := make(map[int64]struct{}, len(rows))
	for _, row := range rows {
		if row.ID > 0 {
			active[row.ID] = struct{}{}
		}
	}
	return &eventEvaluationClaim{
		q:         q,
		claimedBy: strings.TrimSpace(claimedBy),
		lease:     lease,
		active:    active,
	}
}

func (c *eventEvaluationClaim) RenewActive(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	ids := c.activeIDsLocked()
	if len(ids) == 0 {
		return nil
	}
	renewed, err := c.q.RenewEventEvaluationLease(ctx, gen.RenewEventEvaluationLeaseParams{
		Ids:          ids,
		ClaimedBy:    c.claimedBy,
		LeaseSeconds: timing.DurationSecondsCeil(c.lease),
	})
	if err != nil {
		return fmt.Errorf("renew event evaluation lease: %w", err)
	}
	if renewed != int64(len(ids)) {
		return errEventEvaluationLeaseLost
	}
	return nil
}

func (c *eventEvaluationClaim) MarkProcessedBulk(ctx context.Context, ids []int64) (int64, error) {
	if len(ids) == 0 {
		return 0, nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	updated, err := c.q.MarkEventEvaluationsProcessedBulk(ctx, gen.MarkEventEvaluationsProcessedBulkParams{
		Ids:       ids,
		ClaimedBy: c.claimedBy,
	})
	if err == nil {
		for _, id := range ids {
			c.releaseLocked(id)
		}
	}
	return updated, err
}

func (c *eventEvaluationClaim) MarkDead(ctx context.Context, id int64, lastError string) (int64, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	updated, err := c.q.MarkEventEvaluationDead(ctx, gen.MarkEventEvaluationDeadParams{
		LastError: lastError,
		ID:        id,
		ClaimedBy: c.claimedBy,
	})
	if err == nil {
		c.releaseLocked(id)
	}
	return updated, err
}

func (c *eventEvaluationClaim) MarkRetry(ctx context.Context, id int64, availableAt time.Time, lastError string) (int64, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	updated, err := c.q.MarkEventEvaluationRetry(ctx, gen.MarkEventEvaluationRetryParams{
		AvailableAt: pgtype.Timestamptz{Time: availableAt.UTC(), Valid: true},
		LastError:   lastError,
		ID:          id,
		ClaimedBy:   c.claimedBy,
	})
	if err == nil {
		c.releaseLocked(id)
	}
	return updated, err
}

func (c *eventEvaluationClaim) ActiveCount() int {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.active)
}

func (c *eventEvaluationClaim) releaseLocked(id int64) {
	delete(c.active, id)
}

func (c *eventEvaluationClaim) activeIDsLocked() []int64 {
	ids := make([]int64, 0, len(c.active))
	for id := range c.active {
		ids = append(ids, id)
	}
	return ids
}

func finishEventQueueLeaseStop(result EventQueueProcessResult, claim *eventEvaluationClaim, err error) (EventQueueProcessResult, error) {
	if errors.Is(err, errEventEvaluationLeaseLost) {
		result.LeaseLost += claim.ActiveCount()
		return result, nil
	}
	return result, err
}

type eventQueueRowResult struct {
	Signals  int
	Findings int
}

type eventEvalKey struct {
	receivedAtUnixNano int64
	id                 [16]byte
}

func makeEventEvalKey(receivedAt pgtype.Timestamptz, id pgtype.UUID) eventEvalKey {
	var nanos int64
	if receivedAt.Valid {
		nanos = receivedAt.Time.UTC().UnixNano()
	}
	return eventEvalKey{
		receivedAtUnixNano: nanos,
		id:                 id.Bytes,
	}
}

func (p *EventQueueProcessor) evaluateRowWithEvent(row gen.EventEvaluationQueue, event gen.ListEventsForEvaluationByKeysRow) ([]EventSignal, error) {
	now := time.Now().UTC()
	result, err := p.evaluator.Evaluate(eventInputFromEvalRow(event, now))
	if err != nil {
		return nil, err
	}
	if len(result.Signals) == 0 {
		return nil, nil
	}
	entityKind := eventEvalEntityKind(event)
	entityID := eventEvalEntityID(event)
	entityName := eventEvalEntityName(event)
	signals := make([]EventSignal, 0, len(result.Signals))
	for _, signal := range result.Signals {
		signals = append(signals, EventSignal{
			EventReceivedAt: row.EventReceivedAt,
			EventID:         row.EventID,
			SourceKind:      event.SourceKind,
			SourceName:      event.SourceName,
			EntityKind:      entityKind,
			EntityID:        entityID,
			EntityName:      entityName,
			Signal:          signal,
			OutputMap: map[string]any{
				"pipeline": "canonical_event",
				"signal":   signal,
			},
			EvaluatedAt: now,
		})
	}
	return signals, nil
}

func (p *EventQueueProcessor) processRowWithEvent(ctx context.Context, row gen.EventEvaluationQueue, event gen.ListEventsForEvaluationByKeysRow) (eventQueueRowResult, error) {
	signals, err := p.evaluateRowWithEvent(row, event)
	if err != nil {
		return eventQueueRowResult{}, err
	}
	rowResult := eventQueueRowResult{Signals: len(signals)}
	if len(signals) == 0 || p.signalSink == nil {
		return rowResult, nil
	}
	written, err := p.writeSignalsPerRow(ctx, signals)
	rowResult.Findings = written
	return rowResult, err
}

func (p *EventQueueProcessor) writeSignalsPerRow(ctx context.Context, signals []EventSignal) (int, error) {
	findings := 0
	for _, sig := range signals {
		written, err := p.signalSink.WriteEventSignal(ctx, sig)
		if err != nil {
			return findings, fmt.Errorf("write event finding %s: %w", sig.Signal.ID, err)
		}
		if written {
			findings++
		}
	}
	return findings, nil
}

func eventInputFromEvalRow(event gen.ListEventsForEvaluationByKeysRow, evaluatedAt time.Time) EventInput {
	return EventInput{
		SourceKind:       event.SourceKind,
		SourceName:       event.SourceName,
		Channel:          event.Channel,
		ProviderEventID:  event.ProviderEventID,
		EventType:        event.EventType,
		Category:         event.Category,
		Action:           event.Action,
		Outcome:          event.Outcome,
		Severity:         int64(event.Severity),
		ActorKind:        event.ActorKind,
		ActorID:          event.ActorID,
		ActorEmail:       event.ActorEmail,
		ActorDisplayName: event.ActorDisplayName,
		TargetKind:       event.TargetKind,
		TargetID:         event.TargetID,
		TargetName:       event.TargetName,
		OccurredAt:       db.TimeFromPG(event.OccurredAt),
		EvaluatedAt:      evaluatedAt,
	}
}

func eventEvalEntityKind(event gen.ListEventsForEvaluationByKeysRow) string {
	if value := strings.TrimSpace(event.TargetKind); value != "" {
		return value
	}
	return "event"
}

func eventEvalEntityID(event gen.ListEventsForEvaluationByKeysRow) string {
	if value := strings.TrimSpace(event.TargetID); value != "" {
		return value
	}
	return strings.TrimSpace(event.ProviderEventID)
}

func eventEvalEntityName(event gen.ListEventsForEvaluationByKeysRow) string {
	if value := strings.TrimSpace(event.TargetName); value != "" {
		return value
	}
	return strings.TrimSpace(event.EventType)
}

func truncateQueueError(err error) string {
	if err == nil {
		return ""
	}
	msg := strings.TrimSpace(err.Error())
	const limit = 2048
	if len(msg) <= limit {
		return msg
	}
	return msg[:limit]
}
