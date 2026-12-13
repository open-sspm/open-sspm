package oktaingest

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-sspm/open-sspm/internal/connectors/configstore"
	oktaconnector "github.com/open-sspm/open-sspm/internal/connectors/okta"
	"github.com/open-sspm/open-sspm/internal/connectors/registry"
	"github.com/open-sspm/open-sspm/internal/db/gen"
	genericinbox "github.com/open-sspm/open-sspm/internal/ingest/inbox"
	"github.com/open-sspm/open-sspm/internal/ingest/recorddispatch"
	"github.com/open-sspm/open-sspm/internal/metrics"
	"github.com/open-sspm/open-sspm/internal/records"
)

type EventInboxHandler struct {
	q    *gen.Queries
	pool *pgxpool.Pool
}

func NewEventInboxHandler(q *gen.Queries, pool *pgxpool.Pool) EventInboxHandler {
	return EventInboxHandler{q: q, pool: pool}
}

func (h EventInboxHandler) ProcessInboxBatch(ctx context.Context, deliveries []genericinbox.Delivery) []genericinbox.BatchDeliveryOutcome {
	outcomes := make([]genericinbox.BatchDeliveryOutcome, len(deliveries))
	if len(deliveries) == 0 {
		return outcomes
	}

	type preparedDelivery struct {
		index            int
		started          time.Time
		delivery         genericinbox.Delivery
		sourceName       string
		channel          string
		event            oktaconnector.SystemLogEvent
		record           records.EventRecord
		hasDiscovery     bool
		refreshKind      string
		discoverySources int
		discoveryEvents  int
	}
	type sourceGroup struct {
		sourceName      string
		items           []preparedDelivery
		discoveryEvents []oktaconnector.SystemLogEvent
		refreshCounts   map[string]int64
	}

	groupsBySource := make(map[string]*sourceGroup, 2)
	sourceOrder := make([]string, 0, 2)
	now := time.Now().UTC()

	for idx, delivery := range deliveries {
		sourceKind := strings.TrimSpace(delivery.Source.Kind)
		sourceName := strings.TrimSpace(delivery.Source.Name)
		channel := strings.TrimSpace(delivery.Channel)
		if !strings.EqualFold(sourceKind, configstore.KindOkta) {
			outcomes[idx] = genericinbox.BatchDeliveryOutcome{
				Result: genericinbox.ProcessResult{
					Status:       genericinbox.ProcessStatusIgnored,
					IgnoreReason: "delivery source is not Okta",
				},
			}
			continue
		}
		started := time.Now()
		finishOutcome := func(res genericinbox.ProcessResult) genericinbox.BatchDeliveryOutcome {
			status := genericinbox.ProcessStatusProcessed.String()
			switch res.Status {
			case genericinbox.ProcessStatusIgnored:
				status = genericinbox.ProcessStatusIgnored.String()
			case genericinbox.ProcessStatusDead:
				status = genericinbox.ProcessStatusDead.String()
			}
			observeEventInboxDeliveryProcessed(sourceName, channel, status, started)
			return genericinbox.BatchDeliveryOutcome{Result: res}
		}
		if sourceName == "" {
			outcomes[idx] = finishOutcome(genericinbox.ProcessResult{
				Status:    genericinbox.ProcessStatusDead,
				LastError: "Okta delivery source name is required",
			})
			continue
		}
		if !oktaconnector.IsPushChannel(channel) {
			outcomes[idx] = finishOutcome(genericinbox.ProcessResult{
				Status:    genericinbox.ProcessStatusDead,
				LastError: "unknown Okta event inbox channel",
			})
			continue
		}
		event, err := oktaconnector.MapSystemLogEventJSON(delivery.RawBody)
		if err != nil {
			outcomes[idx] = finishOutcome(genericinbox.ProcessResult{
				Status:    genericinbox.ProcessStatusDead,
				LastError: "invalid Okta System Log event JSON",
			})
			continue
		}
		if !oktaconnector.ShouldIngestEventInboxEvent(event) {
			outcomes[idx] = finishOutcome(genericinbox.ProcessResult{
				Status:       genericinbox.ProcessStatusIgnored,
				IgnoreReason: "event is not discovery or state-refresh evidence",
				DecodedSummary: map[string]any{
					"event_id":   strings.TrimSpace(event.ID),
					"event_type": strings.TrimSpace(event.EventType),
				},
			})
			continue
		}

		_, hasDiscoverySignal := oktaconnector.DiscoverySignalKind(event)
		refreshKind, hasRefreshSignal := oktaconnector.StateRefreshSignalKind(event)
		// Check whether a discovery-only event produces any normalized rows (e.g., has app id/name).
		hasApp := strings.TrimSpace(event.AppID) != "" || strings.TrimSpace(event.AppName) != ""
		producesDiscovery := hasDiscoverySignal && hasApp
		if !producesDiscovery && !hasRefreshSignal {
			outcomes[idx] = finishOutcome(genericinbox.ProcessResult{
				Status:       genericinbox.ProcessStatusIgnored,
				IgnoreReason: "event did not normalize to discovery or state-refresh evidence",
				DecodedSummary: map[string]any{
					"event_id":   strings.TrimSpace(event.ID),
					"event_type": strings.TrimSpace(event.EventType),
				},
			})
			continue
		}

		canonicalRec, err := oktaconnector.CanonicalEventRecord(sourceName, channel, event)
		if err != nil {
			outcomes[idx] = genericinbox.BatchDeliveryOutcome{Err: err}
			continue
		}

		g, ok := groupsBySource[sourceName]
		if !ok {
			g = &sourceGroup{
				sourceName:    sourceName,
				refreshCounts: make(map[string]int64),
			}
			groupsBySource[sourceName] = g
			sourceOrder = append(sourceOrder, sourceName)
		}
		item := preparedDelivery{
			index:        idx,
			started:      started,
			delivery:     delivery,
			sourceName:   sourceName,
			channel:      channel,
			event:        event,
			record:       canonicalRec,
			hasDiscovery: producesDiscovery,
			refreshKind:  refreshKind,
		}
		if producesDiscovery {
			item.discoverySources = 1
			item.discoveryEvents = 1
			g.discoveryEvents = append(g.discoveryEvents, event)
		}
		if hasRefreshSignal {
			g.refreshCounts[refreshKind]++
		}
		g.items = append(g.items, item)
	}

	dispatcher := recorddispatch.NewEventDispatcher(h.pool)
	for _, sourceName := range sourceOrder {
		g := groupsBySource[sourceName]
		failGroup := func(cause error) {
			if len(g.items) > 1 && ctx.Err() == nil {
				slog.Warn("okta event inbox batch failed, falling back to per-delivery processing", "source_name", sourceName, "count", len(g.items), "err", cause)
				for _, item := range g.items {
					res, err := h.ProcessInboxDelivery(ctx, item.delivery)
					outcomes[item.index] = genericinbox.BatchDeliveryOutcome{Result: res, Err: err}
				}
				return
			}
			for _, item := range g.items {
				outcomes[item.index] = genericinbox.BatchDeliveryOutcome{Err: cause}
			}
		}

		sources, normalizedEvents := oktaconnector.NormalizeDiscoveryEvents(g.discoveryEvents, sourceName, now)
		hasDiscoveryRows := len(sources) > 0 || len(normalizedEvents) > 0
		hasStateRefresh := len(g.refreshCounts) > 0

		runStarted := time.Now()
		runID, err := startOktaEventInboxSyncRun(ctx, h.q, sourceName)
		if err != nil {
			failGroup(err)
			continue
		}
		failRun := func(cause error) {
			_ = registry.FailSyncRun(ctx, h.q, runID, cause, registry.SyncErrorKindDB)
			failGroup(cause)
		}

		eventRecords := make([]records.EventRecord, len(g.items))
		for i, item := range g.items {
			eventRecords[i] = item.record
		}
		if _, err := dispatcher.DispatchEvents(ctx, eventRecords); err != nil {
			failRun(fmt.Errorf("dispatch canonical Okta event inbox batch: %w", err))
			continue
		}
		if err := enqueueOktaSystemLogTail(ctx, h.q, sourceName, len(g.items)); err != nil {
			failRun(err)
			continue
		}
		if hasDiscoveryRows {
			if err := dispatchOktaDiscoveryEvidenceRecords(ctx, h.q, sourceName, runID, sources, normalizedEvents); err != nil {
				failRun(err)
				continue
			}
		}
		if hasStateRefresh {
			if err := enqueueOktaFullSync(ctx, h.pool, sourceName); err != nil {
				failRun(err)
				continue
			}
		}
		if err := finalizeOktaEventInboxRun(ctx, h.q, h.pool, runID, sourceName, time.Since(runStarted), hasDiscoveryRows, g.refreshCounts); err != nil {
			failRun(err)
			continue
		}

		for _, item := range g.items {
			var itemRefresh map[string]int64
			if item.refreshKind != "" {
				itemRefresh = oktaStateRefreshRunCounts(map[string]int64{item.refreshKind: 1})
			} else {
				itemRefresh = map[string]int64{}
			}
			observeEventInboxDeliveryProcessed(item.sourceName, item.channel, genericinbox.ProcessStatusProcessed.String(), item.started)
			outcomes[item.index] = genericinbox.BatchDeliveryOutcome{
				Result: genericinbox.ProcessResult{
					Status: genericinbox.ProcessStatusProcessed,
					DecodedSummary: map[string]any{
						"sync_run_id":         runID,
						"event_id":            strings.TrimSpace(item.event.ID),
						"event_type":          strings.TrimSpace(item.event.EventType),
						"discovery_sources":   item.discoverySources,
						"discovery_events":    item.discoveryEvents,
						"state_refresh":       itemRefresh,
						"source_kind":         configstore.KindOkta,
						"source_name":         item.sourceName,
						"channel":             item.channel,
						"external_event_id":   strings.TrimSpace(item.delivery.ExternalEventID),
						"delivery_dedupe_key": strings.TrimSpace(item.delivery.DedupeKey),
					},
				},
			}
		}
	}

	return outcomes
}

func (h EventInboxHandler) ProcessInboxDelivery(ctx context.Context, delivery genericinbox.Delivery) (genericinbox.ProcessResult, error) {
	sourceKind := strings.TrimSpace(delivery.Source.Kind)
	sourceName := strings.TrimSpace(delivery.Source.Name)
	channel := strings.TrimSpace(delivery.Channel)
	if !strings.EqualFold(sourceKind, configstore.KindOkta) {
		return genericinbox.ProcessResult{
			Status:       genericinbox.ProcessStatusIgnored,
			IgnoreReason: "delivery source is not Okta",
		}, nil
	}
	started := time.Now()
	finish := func(result genericinbox.ProcessResult) (genericinbox.ProcessResult, error) {
		status := genericinbox.ProcessStatusProcessed.String()
		switch result.Status {
		case genericinbox.ProcessStatusIgnored:
			status = genericinbox.ProcessStatusIgnored.String()
		case genericinbox.ProcessStatusDead:
			status = genericinbox.ProcessStatusDead.String()
		}
		observeEventInboxDeliveryProcessed(sourceName, channel, status, started)
		return result, nil
	}
	if sourceName == "" {
		return finish(genericinbox.ProcessResult{
			Status:    genericinbox.ProcessStatusDead,
			LastError: "Okta delivery source name is required",
		})
	}
	if !oktaconnector.IsPushChannel(channel) {
		return finish(genericinbox.ProcessResult{
			Status:    genericinbox.ProcessStatusDead,
			LastError: "unknown Okta event inbox channel",
		})
	}

	event, err := oktaconnector.MapSystemLogEventJSON(delivery.RawBody)
	if err != nil {
		return finish(genericinbox.ProcessResult{
			Status:    genericinbox.ProcessStatusDead,
			LastError: "invalid Okta System Log event JSON",
		})
	}
	if !oktaconnector.ShouldIngestEventInboxEvent(event) {
		return finish(genericinbox.ProcessResult{
			Status:       genericinbox.ProcessStatusIgnored,
			IgnoreReason: "event is not discovery or state-refresh evidence",
			DecodedSummary: map[string]any{
				"event_id":   strings.TrimSpace(event.ID),
				"event_type": strings.TrimSpace(event.EventType),
			},
		})
	}

	discoveryEvents := []oktaconnector.SystemLogEvent{}
	if _, ok := oktaconnector.DiscoverySignalKind(event); ok {
		discoveryEvents = append(discoveryEvents, event)
	}
	refreshCounts := make(map[string]int64)
	if kind, ok := oktaconnector.StateRefreshSignalKind(event); ok {
		refreshCounts[kind] = 1
	}

	sources, normalizedEvents := oktaconnector.NormalizeDiscoveryEvents(discoveryEvents, sourceName, time.Now().UTC())
	hasDiscoveryRows := len(sources) > 0 || len(normalizedEvents) > 0
	hasStateRefresh := len(refreshCounts) > 0
	if !hasDiscoveryRows && !hasStateRefresh {
		return finish(genericinbox.ProcessResult{
			Status:       genericinbox.ProcessStatusIgnored,
			IgnoreReason: "event did not normalize to discovery or state-refresh evidence",
			DecodedSummary: map[string]any{
				"event_id":   strings.TrimSpace(event.ID),
				"event_type": strings.TrimSpace(event.EventType),
			},
		})
	}

	runStarted := time.Now()
	runID, err := startOktaEventInboxSyncRun(ctx, h.q, sourceName)
	if err != nil {
		return genericinbox.ProcessResult{}, err
	}
	failRun := func(cause error) {
		_ = registry.FailSyncRun(ctx, h.q, runID, cause, registry.SyncErrorKindDB)
	}

	if err := dispatchOktaEventInboxRecord(ctx, h.pool, sourceName, channel, event); err != nil {
		failRun(err)
		return genericinbox.ProcessResult{}, err
	}
	if err := enqueueOktaSystemLogTail(ctx, h.q, sourceName, 1); err != nil {
		failRun(err)
		return genericinbox.ProcessResult{}, err
	}
	if hasDiscoveryRows {
		if err := dispatchOktaDiscoveryEvidenceRecords(ctx, h.q, sourceName, runID, sources, normalizedEvents); err != nil {
			failRun(err)
			return genericinbox.ProcessResult{}, err
		}
	}
	if hasStateRefresh {
		if err := enqueueOktaFullSync(ctx, h.pool, sourceName); err != nil {
			failRun(err)
			return genericinbox.ProcessResult{}, err
		}
	}
	if err := finalizeOktaEventInboxRun(ctx, h.q, h.pool, runID, sourceName, time.Since(runStarted), hasDiscoveryRows, refreshCounts); err != nil {
		failRun(err)
		return genericinbox.ProcessResult{}, err
	}

	return finish(genericinbox.ProcessResult{
		Status: genericinbox.ProcessStatusProcessed,
		DecodedSummary: map[string]any{
			"sync_run_id":         runID,
			"event_id":            strings.TrimSpace(event.ID),
			"event_type":          strings.TrimSpace(event.EventType),
			"discovery_sources":   len(sources),
			"discovery_events":    len(normalizedEvents),
			"state_refresh":       oktaStateRefreshRunCounts(refreshCounts),
			"source_kind":         configstore.KindOkta,
			"source_name":         sourceName,
			"channel":             channel,
			"external_event_id":   strings.TrimSpace(delivery.ExternalEventID),
			"delivery_dedupe_key": strings.TrimSpace(delivery.DedupeKey),
		},
	})
}

func dispatchOktaEventInboxRecord(ctx context.Context, pool *pgxpool.Pool, sourceName, channel string, event oktaconnector.SystemLogEvent) error {
	dispatcher := recorddispatch.NewEventDispatcher(pool)
	record, err := oktaconnector.CanonicalEventRecord(sourceName, channel, event)
	if err != nil {
		return err
	}
	if _, err := dispatcher.DispatchEvent(ctx, record); err != nil {
		return fmt.Errorf("dispatch canonical Okta event inbox event %s: %w", event.ID, err)
	}
	return nil
}

func observeEventInboxDeliveryProcessed(sourceName, channel, status string, started time.Time) {
	sourceName = strings.TrimSpace(sourceName)
	if sourceName == "" {
		sourceName = "unknown"
	}
	channel = strings.TrimSpace(channel)
	if channel == "" {
		channel = "unknown"
	}
	metrics.EventInboxDeliveriesProcessedTotal.WithLabelValues(configstore.KindOkta, sourceName, channel, status).Inc()
	if !started.IsZero() {
		metrics.EventInboxProcessingDuration.WithLabelValues(configstore.KindOkta, sourceName, channel).Observe(time.Since(started).Seconds())
	}
}
