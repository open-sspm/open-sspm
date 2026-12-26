package tail

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-sspm/open-sspm/internal/connectors/capabilities"
	"github.com/open-sspm/open-sspm/internal/connectors/registry"
	"github.com/open-sspm/open-sspm/internal/db/gen"
	canonevents "github.com/open-sspm/open-sspm/internal/events"
	"github.com/open-sspm/open-sspm/internal/records"
)

const (
	watermarkOverlapCursorKind   = string(capabilities.CursorKindWatermarkOverlap)
	defaultWatermarkTailLookback = 15 * time.Minute
)

var watermarkErrorCommitTimeout = 5 * time.Second

type tailSyncError struct {
	kind string
	err  error
}

func (e *tailSyncError) Error() string {
	return e.err.Error()
}

func (e *tailSyncError) Unwrap() error {
	return e.err
}

func wrapTailSyncError(kind string, err error) error {
	if err == nil {
		return nil
	}
	return &tailSyncError{kind: kind, err: err}
}

func tailSyncErrorKind(err error) string {
	var syncErr *tailSyncError
	if errors.As(err, &syncErr) && strings.TrimSpace(syncErr.kind) != "" {
		return syncErr.kind
	}
	return registry.SyncErrorKindUnknown
}

// WatermarkStats summarizes one watermark-overlap tail execution.
type WatermarkStats struct {
	Fetched    int
	Written    int
	Duplicates int
	Ignored    int
	Since      time.Time
	Watermark  time.Time
}

// WatermarkEventResult is the normalized output of converting one provider event.
type WatermarkEventResult struct {
	ProviderEventID string
	OccurredAt      time.Time
	Record          records.EventRecord
	Ignore          bool
}

// WatermarkTailSpec parameterizes a connector's watermark-overlap tail run.
type WatermarkTailSpec[E any] struct {
	SourceKind      string
	SourceName      string
	Resource        string
	Channel         string
	DefaultLookback time.Duration
	Overlap         time.Duration
	TrackIgnored    bool
	Disabled        bool

	Label            string
	ResourceErrLabel string
	Stage            string
	StartMessage     string
	ListErrPrefix    string
	WriteErrPrefix   string
	CompleteFormat   string
	LogCompleteMsg   string

	List       func(ctx context.Context, since time.Time) ([]E, error)
	Convert    func(event E) (WatermarkEventResult, error)
	WriteBatch func(ctx context.Context, pool *pgxpool.Pool, batch []records.EventRecord) ([]canonevents.WriteResult, error)
}

// RunWatermarkTail executes the full sync-run lifecycle for a watermark-overlap tail resource.
func RunWatermarkTail[E any](ctx context.Context, q *gen.Queries, pool *pgxpool.Pool, report func(registry.Event), spec WatermarkTailSpec[E]) error {
	if q == nil {
		return fmt.Errorf("%s tail requires queries", spec.Label)
	}
	if pool == nil {
		return fmt.Errorf("%s tail requires database pool", spec.Label)
	}
	if spec.Disabled {
		return nil
	}

	resource := spec.Resource
	if scopedResource, ok := registry.ResourceScopeFromContext(ctx); ok {
		if scopedResource != spec.Resource {
			return fmt.Errorf("%s tail resource %q is not supported", spec.ResourceErrLabel, scopedResource)
		}
		resource = scopedResource
	}
	spec.Resource = resource

	emit := func(ev registry.Event) {
		if report != nil {
			report(ev)
		}
	}

	started := time.Now()
	runID, err := registry.StartSyncRunWithMode(ctx, q, spec.SourceKind, spec.SourceName, registry.RunModeTail)
	if err != nil {
		return err
	}

	emit(registry.Event{Source: spec.SourceKind, Stage: spec.Stage, Current: 0, Total: 1, Message: spec.StartMessage})
	stats, err := TailWatermarkWithCursor(ctx, pool, runID, spec)
	if err != nil {
		emit(registry.Event{Source: spec.SourceKind, Stage: spec.Stage, Current: 1, Total: 1, Message: err.Error(), Err: err})
		return registry.FailSyncRun(ctx, q, runID, err, tailSyncErrorKind(err))
	}

	duration := time.Since(started)
	counts := map[string]int{
		"fetched":    stats.Fetched,
		"written":    stats.Written,
		"duplicates": stats.Duplicates,
	}
	if spec.TrackIgnored {
		counts["ignored"] = stats.Ignored
	}
	statsPayload := registry.MarshalJSON(map[string]any{
		"counts":      counts,
		"duration_ms": duration.Milliseconds(),
		"resource":    resource,
		"since":       formatWatermarkTailTime(stats.Since),
		"watermark":   formatWatermarkTailTime(stats.Watermark),
	})
	if err := q.MarkSyncRunSuccess(ctx, gen.MarkSyncRunSuccessParams{ID: runID, Stats: statsPayload}); err != nil {
		return registry.FailSyncRun(ctx, q, runID, err, registry.SyncErrorKindDB)
	}
	emit(registry.Event{
		Source:  spec.SourceKind,
		Stage:   spec.Stage,
		Current: 1,
		Total:   1,
		Message: fmt.Sprintf(spec.CompleteFormat, stats.Fetched, stats.Since.Format(time.RFC3339)),
	})
	if spec.TrackIgnored {
		slog.Info(spec.LogCompleteMsg, "source", spec.SourceName, "fetched", stats.Fetched, "written", stats.Written, "duplicates", stats.Duplicates, "ignored", stats.Ignored)
	} else {
		slog.Info(spec.LogCompleteMsg, "source", spec.SourceName, "fetched", stats.Fetched, "written", stats.Written, "duplicates", stats.Duplicates)
	}
	return nil
}

// TailWatermarkWithCursor fetches, converts, writes, and checkpoints one watermark-overlap tail poll.
func TailWatermarkWithCursor[E any](ctx context.Context, pool *pgxpool.Pool, runID int64, spec WatermarkTailSpec[E]) (WatermarkStats, error) {
	var stats WatermarkStats
	if pool == nil {
		return stats, errors.New("watermark tail requires database pool")
	}
	if spec.List == nil {
		return stats, errors.New("watermark tail requires list callback")
	}
	if spec.Convert == nil {
		return stats, errors.New("watermark tail requires convert callback")
	}

	cursorKey := CursorKey{
		SourceKind: spec.SourceKind,
		SourceName: spec.SourceName,
		Resource:   spec.Resource,
		CursorKind: watermarkOverlapCursorKind,
	}
	store := NewCursorStore(pool)
	state, err := store.GetOrInitCursor(ctx, cursorKey)
	if err != nil {
		return stats, wrapTailSyncError(registry.SyncErrorKindDB, err)
	}

	attemptedAt := time.Now().UTC()
	since := watermarkTailSince(state, attemptedAt, spec.DefaultLookback, spec.Overlap)
	stats.Since = since

	commitError := func(cause error) (WatermarkStats, error) {
		lockParentCtx := ctx
		if lockParentCtx.Err() != nil {
			lockParentCtx = context.WithoutCancel(ctx)
		}
		lockCtx, cancelErrCtx := context.WithTimeout(lockParentCtx, watermarkErrorCommitTimeout)
		defer cancelErrCtx()
		if lockErr := store.WithLockedCursor(lockCtx, cursorKey, func(txCtx context.Context, qtx *gen.Queries, latest gen.ConnectorCursorState) error {
			return updateWatermarkTailCursorError(txCtx, qtx, spec.SourceKind, latest, runID, attemptedAt, cause)
		}); lockErr != nil {
			return stats, fmt.Errorf("%w (record cursor error: %v)", cause, lockErr)
		}
		return stats, cause
	}

	events, err := spec.List(ctx, since)
	if err != nil {
		return commitError(wrapTailSyncError(registry.SyncErrorKindAPI, fmt.Errorf("%s since %s: %w", spec.ListErrPrefix, since.Format(time.RFC3339), err)))
	}

	writeBatch := spec.WriteBatch
	if writeBatch == nil {
		writeBatch = writeCanonicalEventsBatch
	}

	flushBatch := func(batch []records.EventRecord) error {
		if len(batch) == 0 {
			return nil
		}
		results, err := writeBatch(ctx, pool, batch)
		if err != nil {
			return wrapTailSyncError(registry.SyncErrorKindDB, fmt.Errorf("%s: %w", spec.WriteErrPrefix, err))
		}
		for _, res := range results {
			if res.Inserted {
				stats.Written++
			} else {
				stats.Duplicates++
			}
		}
		return nil
	}

	stats.Fetched = len(events)
	var (
		batchMax     time.Time
		lastID       string
		lastIDAt     time.Time
		recordsBatch = make([]records.EventRecord, 0, len(events))
	)
	for _, event := range events {
		converted, err := spec.Convert(event)
		if err != nil {
			_ = flushBatch(recordsBatch)
			return commitError(wrapTailSyncError(registry.SyncErrorKindUnknown, err))
		}
		occurredAt := converted.OccurredAt.UTC()
		if !occurredAt.IsZero() && (batchMax.IsZero() || occurredAt.After(batchMax)) {
			batchMax = occurredAt
		}
		if id := strings.TrimSpace(converted.ProviderEventID); id != "" {
			if lastID == "" || occurredAt.After(lastIDAt) || occurredAt.Equal(lastIDAt) {
				lastID = id
				lastIDAt = occurredAt
			}
		}
		if converted.Ignore {
			stats.Ignored++
			continue
		}
		recordsBatch = append(recordsBatch, converted.Record)
	}

	if err := flushBatch(recordsBatch); err != nil {
		return commitError(err)
	}

	if err := store.WithLockedCursor(ctx, cursorKey, func(lockCtx context.Context, qtx *gen.Queries, latest gen.ConnectorCursorState) error {
		watermark := NextWatermark(latest.Watermark, batchMax, attemptedAt)
		stats.Watermark = watermark
		return updateWatermarkTailCursorSuccess(lockCtx, qtx, spec, latest, runID, attemptedAt, watermark, lastID, stats)
	}); err != nil {
		return stats, wrapTailSyncError(registry.SyncErrorKindDB, err)
	}
	return stats, nil
}

func writeCanonicalEventsBatch(ctx context.Context, pool *pgxpool.Pool, batch []records.EventRecord) ([]canonevents.WriteResult, error) {
	writer := canonevents.NewWriter(pool)
	return writer.WriteEvents(ctx, batch, canonevents.WriteOptions{})
}

func watermarkTailSince(state gen.ConnectorCursorState, now time.Time, defaultLookback, overlap time.Duration) time.Time {
	now = now.UTC()
	if state.Watermark.Valid && !state.Watermark.Time.IsZero() {
		return state.Watermark.Time.UTC().Add(-overlap)
	}
	if defaultLookback <= 0 {
		defaultLookback = defaultWatermarkTailLookback
	}
	return now.Add(-defaultLookback)
}

func updateWatermarkTailCursorSuccess[E any](
	ctx context.Context,
	q *gen.Queries,
	spec WatermarkTailSpec[E],
	state gen.ConnectorCursorState,
	runID int64,
	attemptedAt, watermark time.Time,
	lastProviderEventID string,
	stats WatermarkStats,
) error {
	params := watermarkTailCursorParams(spec.SourceKind, state)
	params.LastAttemptAt = pgtype.Timestamptz{Time: attemptedAt.UTC(), Valid: true}
	params.LastSuccessAt = pgtype.Timestamptz{Time: time.Now().UTC(), Valid: true}
	params.LastErrorAt = pgtype.Timestamptz{}
	params.LastError = ""
	params.LastRunID = pgtype.Int8{Int64: runID, Valid: runID != 0}
	params.LastProviderEventID = strings.TrimSpace(lastProviderEventID)
	params.Watermark = pgtype.Timestamptz{Time: watermark.UTC(), Valid: !watermark.IsZero()}
	cursorPayload := map[string]any{
		"channel":         spec.Channel,
		"overlap_seconds": int(spec.Overlap.Seconds()),
		"fetched":         stats.Fetched,
		"written":         stats.Written,
		"duplicates":      stats.Duplicates,
		"since":           formatWatermarkTailTime(stats.Since),
		"watermark":       formatWatermarkTailTime(watermark),
	}
	if spec.TrackIgnored {
		cursorPayload["ignored"] = stats.Ignored
	}
	params.CursorJson = registry.MarshalJSON(cursorPayload)
	params.NeedsFullResync = false
	return q.UpsertConnectorCursorState(ctx, params)
}

func updateWatermarkTailCursorError(
	ctx context.Context,
	q *gen.Queries,
	sourceKind string,
	state gen.ConnectorCursorState,
	runID int64,
	attemptedAt time.Time,
	err error,
) error {
	params := watermarkTailCursorParams(sourceKind, state)
	params.LastAttemptAt = pgtype.Timestamptz{Time: attemptedAt.UTC(), Valid: true}
	params.LastErrorAt = pgtype.Timestamptz{Time: time.Now().UTC(), Valid: true}
	params.LastError = truncateTailMessage(err)
	params.LastRunID = pgtype.Int8{Int64: runID, Valid: runID != 0}
	return q.UpsertConnectorCursorState(ctx, params)
}

func watermarkTailCursorParams(sourceKind string, state gen.ConnectorCursorState) gen.UpsertConnectorCursorStateParams {
	cursorJSON := state.CursorJson
	if len(cursorJSON) == 0 {
		cursorJSON = []byte(`{}`)
	}
	return gen.UpsertConnectorCursorStateParams{
		SourceKind:          sourceKind,
		SourceID:            state.SourceID,
		SourceName:          strings.TrimSpace(state.SourceName),
		Resource:            strings.TrimSpace(state.Resource),
		CursorKind:          watermarkOverlapCursorKind,
		CursorJson:          cursorJSON,
		Watermark:           state.Watermark,
		CursorExpiresAt:     state.CursorExpiresAt,
		LastSuccessAt:       state.LastSuccessAt,
		LastAttemptAt:       state.LastAttemptAt,
		LastErrorAt:         state.LastErrorAt,
		LastError:           strings.TrimSpace(state.LastError),
		LastRunID:           state.LastRunID,
		LastProviderEventID: strings.TrimSpace(state.LastProviderEventID),
		NeedsFullResync:     state.NeedsFullResync,
	}
}

func formatWatermarkTailTime(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.UTC().Format(time.RFC3339Nano)
}

func truncateTailMessage(err error) string {
	if err == nil {
		return ""
	}
	msg := strings.TrimSpace(err.Error())
	const limit = 2048
	if len(msg) <= limit {
		return msg
	}
	cut := limit
	for cut > 0 && !utf8.RuneStart(msg[cut]) {
		cut--
	}
	return msg[:cut]
}
