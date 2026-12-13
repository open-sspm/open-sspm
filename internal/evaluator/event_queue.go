package evaluator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/open-sspm/open-sspm/internal/db/gen"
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
		LeaseSeconds: durationSecondsCeil(p.lease),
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
	stopHeartbeat := startEventEvaluationLeaseHeartbeat(processCtx, claim, eventEvaluationHeartbeatInterval(p.lease), func(err error) {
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
		if ctxErr := eventQueueContextError(processCtx); ctxErr != nil {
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
		if updated, markErr := claim.MarkProcessedBulk(ctx, processedIDs); markErr == nil {
			result.Processed += int(updated)
			if updated > 0 {
				result.Signals += pendingSignals
				result.Findings += pendingFindings
			}
		}
		processedIDs = processedIDs[:0]
		pendingSignals = 0
		pendingFindings = 0
	}

	if batchSink, ok := p.signalSink.(BatchEventSignalSink); ok {
		type evaluatedRow struct {
			row     gen.EventEvaluationQueue
			signals []EventSignal
		}
		evaluated := make([]evaluatedRow, 0, len(rows))
		allSignals := make([]EventSignal, 0, len(rows))
		for _, row := range rows {
			if err := eventQueueContextError(processCtx); err != nil {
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
				dead, marked, markErr := p.markFailedRowWithClaim(processCtx, claim, row, evalErr)
				if markErr != nil {
					return result, errors.Join(evalErr, markErr)
				}
				if !marked {
					result.LeaseLost++
					continue
				}
				if dead {
					result.Dead++
				} else {
					result.Retried++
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
				if ctxErr := eventQueueContextError(processCtx); ctxErr != nil {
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
				if err := eventQueueContextError(processCtx); err != nil {
					flushPartialProcessed(err)
					return finishEventQueueLeaseStop(result, claim, err)
				}
				var (
					rowFindings int
					procErr     error
				)
				for _, sig := range item.signals {
					written, err := p.signalSink.WriteEventSignal(processCtx, sig)
					if err != nil {
						procErr = fmt.Errorf("write event finding %s: %w", sig.Signal.ID, err)
						break
					}
					if written {
						rowFindings++
					}
				}
				if err := eventQueueContextError(processCtx); err != nil {
					flushPartialProcessed(err)
					return finishEventQueueLeaseStop(result, claim, err)
				}
				if procErr != nil {
					dead, marked, markErr := p.markFailedRowWithClaim(processCtx, claim, item.row, procErr)
					if markErr != nil {
						flushPartialProcessed(nil)
						return result, errors.Join(procErr, markErr)
					}
					if !marked {
						result.LeaseLost++
						continue
					}
					if dead {
						result.Dead++
					} else {
						result.Retried++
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
			if err := eventQueueContextError(processCtx); err != nil {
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
			if err := eventQueueContextError(processCtx); err != nil {
				flushPartialProcessed(err)
				return finishEventQueueLeaseStop(result, claim, err)
			}
			if procErr != nil {
				dead, marked, markErr := p.markFailedRowWithClaim(processCtx, claim, row, procErr)
				if markErr != nil {
					flushPartialProcessed(nil)
					return result, errors.Join(procErr, markErr)
				}
				if !marked {
					result.LeaseLost++
					continue
				}
				if dead {
					result.Dead++
				} else {
					result.Retried++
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
			if ctxErr := eventQueueContextError(processCtx); ctxErr != nil {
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
	if c == nil {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	ids := c.activeIDsLocked()
	if len(ids) == 0 {
		return nil
	}
	renewed, err := c.q.RenewEventEvaluationLease(ctx, gen.RenewEventEvaluationLeaseParams{
		Ids:          ids,
		ClaimedBy:    c.claimedBy,
		LeaseSeconds: durationSecondsCeil(c.lease),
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
	for _, id := range ids {
		c.releaseLocked(id)
	}
	return updated, err
}

func (c *eventEvaluationClaim) MarkProcessed(ctx context.Context, id int64) (int64, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	updated, err := c.q.MarkEventEvaluationProcessed(ctx, gen.MarkEventEvaluationProcessedParams{
		ID:        id,
		ClaimedBy: c.claimedBy,
	})
	c.releaseLocked(id)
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
	c.releaseLocked(id)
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
	c.releaseLocked(id)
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
	if c == nil || id <= 0 {
		return
	}
	delete(c.active, id)
}

func (c *eventEvaluationClaim) activeIDsLocked() []int64 {
	ids := make([]int64, 0, len(c.active))
	for id := range c.active {
		ids = append(ids, id)
	}
	return ids
}

func startEventEvaluationLeaseHeartbeat(ctx context.Context, claim *eventEvaluationClaim, interval time.Duration, onLost func(error)) func() {
	if claim == nil || interval <= 0 {
		return func() {}
	}
	hbCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-hbCtx.Done():
				return
			case <-ticker.C:
			}
			timeout := max(interval, time.Second)
			renewCtx, renewCancel := context.WithTimeout(hbCtx, timeout)
			err := claim.RenewActive(renewCtx)
			renewCancel()
			if hbCtx.Err() != nil {
				return
			}
			if err != nil {
				if onLost != nil {
					onLost(err)
				}
				return
			}
		}
	}()
	return func() {
		cancel()
		<-done
	}
}

func eventEvaluationHeartbeatInterval(lease time.Duration) time.Duration {
	if lease <= 0 {
		lease = defaultEventEvaluationLease
	}
	interval := lease / 2
	if interval <= 0 {
		interval = time.Second
	}
	if interval > time.Minute {
		return time.Minute
	}
	return interval
}

func eventQueueContextError(ctx context.Context) error {
	if err := ctx.Err(); err == nil {
		return nil
	}
	if cause := context.Cause(ctx); cause != nil && !errors.Is(cause, context.Canceled) {
		return cause
	}
	return ctx.Err()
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
	for _, sig := range signals {
		written, err := p.signalSink.WriteEventSignal(ctx, sig)
		if err != nil {
			return rowResult, fmt.Errorf("write event finding %s: %w", sig.Signal.ID, err)
		}
		if written {
			rowResult.Findings++
		}
	}
	return rowResult, nil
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
		OccurredAt:       timestamptzTime(event.OccurredAt),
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

func timestamptzTime(value pgtype.Timestamptz) time.Time {
	if !value.Valid {
		return time.Time{}
	}
	return value.Time.UTC()
}

func eventEntityKind(event gen.Event) string {
	if value := strings.TrimSpace(event.TargetKind); value != "" {
		return value
	}
	return "event"
}

func eventEntityID(event gen.Event) string {
	if value := strings.TrimSpace(event.TargetID); value != "" {
		return value
	}
	return strings.TrimSpace(event.ProviderEventID)
}

func eventEntityName(event gen.Event) string {
	if value := strings.TrimSpace(event.TargetName); value != "" {
		return value
	}
	return strings.TrimSpace(event.EventType)
}

func durationSecondsCeil(d time.Duration) int64 {
	if d <= 0 {
		return 0
	}
	seconds := int64(d / time.Second)
	if d%time.Second != 0 {
		seconds++
	}
	if seconds < 1 {
		return 1
	}
	return seconds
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

func mustEvaluationOutputJSON(value any) []byte {
	b, err := json.Marshal(value)
	if err != nil {
		return []byte("{}")
	}
	return b
}
