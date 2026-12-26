package inbox

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/open-sspm/open-sspm/internal/timing"
)

type Handler interface {
	ProcessInboxDelivery(context.Context, Delivery) (ProcessResult, error)
}

// BatchDeliveryOutcome holds the per-delivery result from BatchHandler.
type BatchDeliveryOutcome struct {
	Result ProcessResult
	Err    error
}

// BatchHandler is optionally implemented by handlers that can process a batch
// of claimed deliveries more efficiently than one at a time.
type BatchHandler interface {
	ProcessInboxBatch(context.Context, []Delivery) []BatchDeliveryOutcome
}

type ProcessStatus string

const (
	ProcessStatusProcessed ProcessStatus = "processed"
	ProcessStatusIgnored   ProcessStatus = "ignored"
	ProcessStatusDead      ProcessStatus = "dead"
)

type ProcessResult struct {
	Status         ProcessStatus
	DecodedSummary map[string]any
	IgnoreReason   string
	LastError      string
}

type ProcessorConfig struct {
	BatchSize     int32
	LeaseOwner    string
	LeaseTTL      time.Duration
	RetryDelay    time.Duration
	MaxRetryDelay time.Duration
	MaxAttempts   int32
}

type Processor struct {
	store   *Store
	handler Handler
	cfg     ProcessorConfig
}

type RunOnceResult struct {
	Claimed   int
	Processed int
	Ignored   int
	Dead      int
	Retried   int
}

func NewProcessor(store *Store, handler Handler, cfg ProcessorConfig) *Processor {
	return &Processor{store: store, handler: handler, cfg: cfg.normalized()}
}

func (p *Processor) RunOnce(ctx context.Context) (RunOnceResult, error) {
	if p == nil || p.store == nil || p.handler == nil {
		return RunOnceResult{}, errors.New("event inbox processor is not configured")
	}
	deliveries, err := p.store.ClaimQueued(ctx, p.cfg.BatchSize, p.cfg.LeaseOwner, p.cfg.LeaseTTL)
	if err != nil {
		return RunOnceResult{}, err
	}
	out := RunOnceResult{Claimed: len(deliveries)}
	if len(deliveries) == 0 {
		return out, nil
	}
	claim := newProcessingClaim(p.store, deliveries, p.cfg.LeaseOwner, p.cfg.LeaseTTL)
	processCtx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	stopHeartbeat := timing.StartLeaseHeartbeat(processCtx, timing.LeaseHeartbeatInterval(p.cfg.LeaseTTL, 5*time.Minute), claim.RenewActive, func(err error) {
		cancel(err)
	})
	defer stopHeartbeat()

	var errs []error
	if batchHandler, ok := p.handler.(BatchHandler); ok && len(deliveries) > 1 {
		if err := timing.ContextCauseError(processCtx); err != nil {
			return out, err
		}
		outcomes := batchHandler.ProcessInboxBatch(processCtx, deliveries)
		if lost := timing.ContextCauseError(processCtx); lost != nil {
			return out, lost
		}
		processedIDs := make([]int64, 0, len(deliveries))
		processedSummaries := make([]map[string]any, 0, len(deliveries))
		for idx, delivery := range deliveries {
			var outcome BatchDeliveryOutcome
			if idx < len(outcomes) {
				outcome = outcomes[idx]
			} else {
				outcome = BatchDeliveryOutcome{
					Err: fmt.Errorf("inbox batch handler omitted outcome for delivery %d", delivery.ID),
				}
			}
			processed, outcomeErr, leaseLost := p.handleDeliveryOutcome(processCtx, claim, delivery, outcome.Result, outcome.Err, &out)
			if outcomeErr != nil {
				errs = append(errs, outcomeErr)
			}
			if leaseLost != nil {
				cancel(leaseLost)
				return out, errors.Join(errs...)
			}
			if processed {
				processedIDs = append(processedIDs, delivery.ID)
				processedSummaries = append(processedSummaries, outcome.Result.DecodedSummary)
			}
		}
		if len(processedIDs) > 0 {
			if err := claim.MarkProcessedBulk(processCtx, processedIDs, processedSummaries); err != nil {
				errs = append(errs, err)
				if errors.Is(err, ErrLeaseLost) {
					cancel(err)
				}
			} else {
				out.Processed += len(processedIDs)
			}
		}
		return out, errors.Join(errs...)
	}
	for _, delivery := range deliveries {
		if err := timing.ContextCauseError(processCtx); err != nil {
			errs = append(errs, err)
			break
		}
		result, err := p.handler.ProcessInboxDelivery(processCtx, delivery)
		if lost := timing.ContextCauseError(processCtx); lost != nil {
			errs = append(errs, lost)
			break
		}
		processed, outcomeErr, leaseLost := p.handleDeliveryOutcome(processCtx, claim, delivery, result, err, &out)
		if outcomeErr != nil {
			errs = append(errs, outcomeErr)
		}
		if leaseLost != nil {
			cancel(leaseLost)
			break
		}
		if !processed {
			continue
		}
		if err := claim.MarkProcessed(processCtx, delivery.ID, result.DecodedSummary); err != nil {
			errs = append(errs, err)
			if errors.Is(err, ErrLeaseLost) {
				cancel(err)
				break
			}
			continue
		}
		out.Processed++
	}
	return out, errors.Join(errs...)
}

func (p *Processor) handleDeliveryOutcome(ctx context.Context, claim *processingClaim, delivery Delivery, result ProcessResult, err error, out *RunOnceResult) (processed bool, outcomeErr error, leaseLost error) {
	if err != nil {
		deadLettered, markErr := p.retryOrDead(ctx, claim, delivery, err)
		if markErr != nil {
			if errors.Is(markErr, ErrLeaseLost) {
				return false, errors.Join(err, markErr), markErr
			}
			return false, errors.Join(err, markErr), nil
		}
		if deadLettered {
			out.Dead++
		} else {
			out.Retried++
		}
		return false, nil, nil
	}
	switch result.normalizedStatus() {
	case ProcessStatusIgnored:
		if err := claim.MarkIgnored(ctx, delivery.ID, result.IgnoreReason, result.DecodedSummary); err != nil {
			if errors.Is(err, ErrLeaseLost) {
				return false, err, err
			}
			return false, err, nil
		}
		out.Ignored++
		return false, nil, nil
	case ProcessStatusDead:
		msg := strings.TrimSpace(result.LastError)
		if msg == "" {
			msg = "delivery rejected by processor"
		}
		if err := claim.MarkDead(ctx, delivery.ID, msg); err != nil {
			if errors.Is(err, ErrLeaseLost) {
				return false, err, err
			}
			return false, err, nil
		}
		out.Dead++
		return false, nil, nil
	default:
		return true, nil, nil
	}
}

func (p *Processor) retryOrDead(ctx context.Context, claim *processingClaim, delivery Delivery, cause error) (bool, error) {
	msg := "processing failed"
	if cause != nil && strings.TrimSpace(cause.Error()) != "" {
		msg = cause.Error()
	}
	maxAttempts := p.maxAttempts(delivery)
	if maxAttempts > 0 && delivery.AttemptCount >= maxAttempts {
		return true, claim.MarkDead(ctx, delivery.ID, msg)
	}
	return false, claim.MarkRetry(ctx, delivery.ID, time.Now().Add(timing.ExponentialBackoff(int(delivery.AttemptCount), p.cfg.RetryDelay, p.cfg.MaxRetryDelay)), msg)
}

func (p *Processor) maxAttempts(delivery Delivery) int32 {
	if p.cfg.MaxAttempts > 0 {
		return p.cfg.MaxAttempts
	}
	return delivery.MaxAttempts
}

func (r ProcessResult) normalizedStatus() ProcessStatus {
	switch r.Status {
	case ProcessStatusIgnored, ProcessStatusDead:
		return r.Status
	default:
		return ProcessStatusProcessed
	}
}

func (c ProcessorConfig) normalized() ProcessorConfig {
	if c.BatchSize <= 0 {
		c.BatchSize = 100
	}
	c.LeaseOwner = strings.TrimSpace(c.LeaseOwner)
	if c.LeaseOwner == "" {
		c.LeaseOwner = "event-inbox-processor"
	}
	if c.LeaseTTL <= 0 {
		c.LeaseTTL = 5 * time.Minute
	}
	if c.RetryDelay <= 0 {
		c.RetryDelay = 30 * time.Second
	}
	if c.MaxRetryDelay <= 0 {
		c.MaxRetryDelay = 15 * time.Minute
	}
	if c.MaxRetryDelay < c.RetryDelay {
		c.MaxRetryDelay = c.RetryDelay
	}
	return c
}

func (s ProcessStatus) String() string {
	return string(s)
}

func (r RunOnceResult) String() string {
	return fmt.Sprintf("claimed=%d processed=%d ignored=%d dead=%d retried=%d", r.Claimed, r.Processed, r.Ignored, r.Dead, r.Retried)
}

type processingClaim struct {
	store      *Store
	leaseOwner string
	leaseTTL   time.Duration
	mu         sync.Mutex
	active     map[int64]struct{}
}

func newProcessingClaim(store *Store, deliveries []Delivery, leaseOwner string, leaseTTL time.Duration) *processingClaim {
	active := make(map[int64]struct{}, len(deliveries))
	for _, delivery := range deliveries {
		if delivery.ID > 0 {
			active[delivery.ID] = struct{}{}
		}
	}
	return &processingClaim{
		store:      store,
		leaseOwner: strings.TrimSpace(leaseOwner),
		leaseTTL:   leaseTTL,
		active:     active,
	}
}

func (c *processingClaim) RenewActive(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	ids := c.activeIDsLocked()
	if len(ids) == 0 {
		return nil
	}
	return c.store.RenewLease(ctx, c.leaseOwner, ids, c.leaseTTL)
}

func (c *processingClaim) MarkProcessed(ctx context.Context, id int64, summary map[string]any) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	err := c.store.MarkProcessed(ctx, c.leaseOwner, []int64{id}, summary)
	c.releaseLocked(id)
	return err
}

func (c *processingClaim) MarkProcessedBulk(ctx context.Context, ids []int64, summaries []map[string]any) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	err := c.store.MarkProcessedBulk(ctx, c.leaseOwner, ids, summaries)
	for _, id := range ids {
		c.releaseLocked(id)
	}
	return err
}

func (c *processingClaim) MarkIgnored(ctx context.Context, id int64, reason string, summary map[string]any) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	err := c.store.MarkIgnored(ctx, c.leaseOwner, []int64{id}, reason, summary)
	c.releaseLocked(id)
	return err
}

func (c *processingClaim) MarkDead(ctx context.Context, id int64, lastError string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	err := c.store.MarkDead(ctx, c.leaseOwner, []int64{id}, lastError)
	c.releaseLocked(id)
	return err
}

func (c *processingClaim) MarkRetry(ctx context.Context, id int64, availableAt time.Time, lastError string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	err := c.store.MarkRetry(ctx, c.leaseOwner, []int64{id}, availableAt, lastError)
	c.releaseLocked(id)
	return err
}

func (c *processingClaim) releaseLocked(id int64) {
	delete(c.active, id)
}

func (c *processingClaim) activeIDsLocked() []int64 {
	ids := make([]int64, 0, len(c.active))
	for id := range c.active {
		ids = append(ids, id)
	}
	return ids
}
