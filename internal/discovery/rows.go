package discovery

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/open-sspm/open-sspm/internal/db/gen"
	"github.com/open-sspm/open-sspm/internal/metrics"
)

type SourceRow struct {
	CanonicalKey     string
	SourceAppID      string
	SourceAppName    string
	SourceAppDomain  string
	SourceVendorName string
	SourceCategory   string
	SeenAt           time.Time
}

type EventRow struct {
	CanonicalKey     string
	SignalKind       string
	EventExternalID  string
	SourceAppID      string
	SourceAppName    string
	SourceAppDomain  string
	SourceVendorName string
	SourceCategory   string
	ActorExternalID  string
	ActorEmail       string
	ActorDisplayName string
	ObservedAt       time.Time
	Scopes           []string
	RawJSON          []byte
}

type WriteRowsParams struct {
	SourceKind string
	SourceName string
	RunID      int64
	Sources    []SourceRow
	Events     []EventRow
	Report     func(ProgressEvent)
}

type ProgressEvent struct {
	Source  string
	Stage   string
	Current int64
	Total   int64
	Message string
}

const discoveryBulkChunkSize = 2000

var emptyJSONObject = []byte("{}")

func WriteRows(ctx context.Context, q *gen.Queries, params WriteRowsParams) error {
	sourceKind := strings.TrimSpace(params.SourceKind)
	sourceName := strings.TrimSpace(params.SourceName)
	if q == nil {
		return fmt.Errorf("write discovery rows for %s/%s: queries is nil", sourceKind, sourceName)
	}

	total := len(params.Sources) + len(params.Events)
	report(params.Report, ProgressEvent{
		Source:  sourceKind,
		Stage:   "write-discovery",
		Current: 0,
		Total:   int64(total),
		Message: fmt.Sprintf("writing %d discovery records", total),
	})

	estApps := max(len(params.Sources), min(len(params.Events), 256))
	appMeta := make(map[string]AppMetadata, estApps)
	firstSeenByKey := make(map[string]time.Time, estApps)
	lastSeenByKey := make(map[string]time.Time, estApps)
	updateSeen := func(key string, seenAt time.Time) {
		if seenAt.Before(firstSeenByKey[key]) {
			firstSeenByKey[key] = seenAt
		}
		if seenAt.After(lastSeenByKey[key]) {
			lastSeenByKey[key] = seenAt
		}
	}
	recordMeta := func(key string, seenAt time.Time, appID, appName, appDomain, vendorName, category string) {
		if key == "" {
			return
		}
		if existing, ok := appMeta[key]; ok {
			updateSeen(key, seenAt)
			if existing.Category != "" {
				return
			}
			// Only recompute category if existing had empty category and this row differs.
			if strings.TrimSpace(category) == "" &&
				strings.TrimSpace(appDomain) == existing.Domain &&
				strings.TrimSpace(appName) == existing.DisplayName &&
				strings.TrimSpace(vendorName) == existing.VendorName {
				return
			}
			sample := BuildMetadata(CanonicalInput{
				SourceKind:       sourceKind,
				SourceName:       sourceName,
				SourceAppID:      appID,
				SourceAppName:    appName,
				SourceDomain:     appDomain,
				SourceVendorName: vendorName,
				SourceCategory:   category,
			})
			if sample.Category != "" {
				existing.Category = sample.Category
				appMeta[key] = existing
			}
			return
		}
		meta := BuildMetadata(CanonicalInput{
			SourceKind:       sourceKind,
			SourceName:       sourceName,
			SourceAppID:      appID,
			SourceAppName:    appName,
			SourceDomain:     appDomain,
			SourceVendorName: vendorName,
			SourceCategory:   category,
		})
		meta.CanonicalKey = key
		appMeta[key] = meta
		firstSeenByKey[key] = seenAt
		lastSeenByKey[key] = seenAt
	}

	for _, source := range params.Sources {
		recordMeta(source.CanonicalKey, source.SeenAt, source.SourceAppID, source.SourceAppName, source.SourceAppDomain, source.SourceVendorName, source.SourceCategory)
	}
	for _, event := range params.Events {
		recordMeta(event.CanonicalKey, event.ObservedAt, event.SourceAppID, event.SourceAppName, event.SourceAppDomain, event.SourceVendorName, event.SourceCategory)
	}

	if len(appMeta) > 0 {
		canonicalKeys := make([]string, 0, len(appMeta))
		displayNames := make([]string, 0, len(appMeta))
		primaryDomains := make([]string, 0, len(appMeta))
		vendorNames := make([]string, 0, len(appMeta))
		categories := make([]string, 0, len(appMeta))
		firstSeenAts := make([]pgtype.Timestamptz, 0, len(appMeta))
		lastSeenAts := make([]pgtype.Timestamptz, 0, len(appMeta))
		for key, meta := range appMeta {
			firstSeenAt := firstSeenByKey[key]
			lastSeenAt := lastSeenByKey[key]
			canonicalKeys = append(canonicalKeys, key)
			displayNames = append(displayNames, meta.DisplayName)
			primaryDomains = append(primaryDomains, meta.Domain)
			vendorNames = append(vendorNames, meta.VendorName)
			categories = append(categories, meta.Category)
			firstSeenAts = append(firstSeenAts, pgTimestamptz(firstSeenAt))
			lastSeenAts = append(lastSeenAts, pgTimestamptz(lastSeenAt))
		}
		for start := 0; start < len(canonicalKeys); start += discoveryBulkChunkSize {
			end := min(start+discoveryBulkChunkSize, len(canonicalKeys))
			if _, err := q.UpsertSaaSAppsBulk(ctx, gen.UpsertSaaSAppsBulkParams{
				CanonicalKeys:  canonicalKeys[start:end],
				DisplayNames:   displayNames[start:end],
				PrimaryDomains: primaryDomains[start:end],
				VendorNames:    vendorNames[start:end],
				Categories:     categories[start:end],
				FirstSeenAts:   firstSeenAts[start:end],
				LastSeenAts:    lastSeenAts[start:end],
			}); err != nil {
				return fmt.Errorf("upsert saas apps: %w", err)
			}
		}
	}

	written := 0
	if len(params.Sources) > 0 {
		if err := writeSourceRows(ctx, q, params, sourceKind, sourceName); err != nil {
			return err
		}
		written += len(params.Sources)
		report(params.Report, ProgressEvent{
			Source:  sourceKind,
			Stage:   "write-discovery",
			Current: int64(written),
			Total:   int64(total),
			Message: fmt.Sprintf("sources %d/%d", written, total),
		})
	}

	if len(params.Events) > 0 {
		if err := writeEventRows(ctx, q, params, sourceKind, sourceName); err != nil {
			return err
		}
		written += len(params.Events)
		report(params.Report, ProgressEvent{
			Source:  sourceKind,
			Stage:   "write-discovery",
			Current: int64(written),
			Total:   int64(total),
			Message: fmt.Sprintf("events %d/%d", written, total),
		})
	}

	if written == 0 {
		report(params.Report, ProgressEvent{
			Source:  sourceKind,
			Stage:   "write-discovery",
			Current: 0,
			Total:   0,
			Message: "no discovery records to write",
		})
	}
	return nil
}

func writeSourceRows(ctx context.Context, q *gen.Queries, params WriteRowsParams, sourceKind, sourceName string) error {
	canonicalKeys := make([]string, 0, len(params.Sources))
	sourceAppIDs := make([]string, 0, len(params.Sources))
	sourceAppNames := make([]string, 0, len(params.Sources))
	sourceAppDomains := make([]string, 0, len(params.Sources))
	seenAts := make([]pgtype.Timestamptz, 0, len(params.Sources))
	for _, source := range params.Sources {
		canonicalKeys = append(canonicalKeys, source.CanonicalKey)
		sourceAppIDs = append(sourceAppIDs, source.SourceAppID)
		sourceAppNames = append(sourceAppNames, source.SourceAppName)
		sourceAppDomains = append(sourceAppDomains, source.SourceAppDomain)
		seenAts = append(seenAts, pgTimestamptz(source.SeenAt))
	}
	for start := 0; start < len(canonicalKeys); start += discoveryBulkChunkSize {
		end := min(start+discoveryBulkChunkSize, len(canonicalKeys))
		if _, err := q.UpsertSaaSAppSourcesBulkBySource(ctx, gen.UpsertSaaSAppSourcesBulkBySourceParams{
			SourceKind:       sourceKind,
			SourceName:       sourceName,
			SeenInRunID:      params.RunID,
			CanonicalKeys:    canonicalKeys[start:end],
			SourceAppIds:     sourceAppIDs[start:end],
			SourceAppNames:   sourceAppNames[start:end],
			SourceAppDomains: sourceAppDomains[start:end],
			SeenAts:          seenAts[start:end],
		}); err != nil {
			return fmt.Errorf("upsert saas app sources: %w", err)
		}
	}
	return nil
}

func writeEventRows(ctx context.Context, q *gen.Queries, params WriteRowsParams, sourceKind, sourceName string) error {
	canonicalKeys := make([]string, 0, len(params.Events))
	signalKinds := make([]string, 0, len(params.Events))
	eventExternalIDs := make([]string, 0, len(params.Events))
	sourceAppIDs := make([]string, 0, len(params.Events))
	sourceAppNames := make([]string, 0, len(params.Events))
	sourceAppDomains := make([]string, 0, len(params.Events))
	actorExternalIDs := make([]string, 0, len(params.Events))
	actorEmails := make([]string, 0, len(params.Events))
	actorDisplayNames := make([]string, 0, len(params.Events))
	observedAts := make([]pgtype.Timestamptz, 0, len(params.Events))
	scopesJSONs := make([][]byte, 0, len(params.Events))
	rawJSONs := make([][]byte, 0, len(params.Events))
	ingestedBySignal := map[string]int{}
	for _, event := range params.Events {
		canonicalKeys = append(canonicalKeys, event.CanonicalKey)
		signalKinds = append(signalKinds, event.SignalKind)
		eventExternalIDs = append(eventExternalIDs, event.EventExternalID)
		sourceAppIDs = append(sourceAppIDs, event.SourceAppID)
		sourceAppNames = append(sourceAppNames, event.SourceAppName)
		sourceAppDomains = append(sourceAppDomains, event.SourceAppDomain)
		actorExternalIDs = append(actorExternalIDs, event.ActorExternalID)
		actorEmails = append(actorEmails, event.ActorEmail)
		actorDisplayNames = append(actorDisplayNames, event.ActorDisplayName)
		observedAts = append(observedAts, pgTimestamptz(event.ObservedAt))
		scopesJSONs = append(scopesJSONs, ScopesJSON(event.Scopes))
		rawJSONs = append(rawJSONs, normalizeJSON(event.RawJSON))
		ingestedBySignal[event.SignalKind]++
	}
	for start := 0; start < len(canonicalKeys); start += discoveryBulkChunkSize {
		end := min(start+discoveryBulkChunkSize, len(canonicalKeys))
		if _, err := q.UpsertSaaSAppEventsBulkBySource(ctx, gen.UpsertSaaSAppEventsBulkBySourceParams{
			SourceKind:        sourceKind,
			SourceName:        sourceName,
			SeenInRunID:       params.RunID,
			CanonicalKeys:     canonicalKeys[start:end],
			SignalKinds:       signalKinds[start:end],
			EventExternalIds:  eventExternalIDs[start:end],
			SourceAppIds:      sourceAppIDs[start:end],
			SourceAppNames:    sourceAppNames[start:end],
			SourceAppDomains:  sourceAppDomains[start:end],
			ActorExternalIds:  actorExternalIDs[start:end],
			ActorEmails:       actorEmails[start:end],
			ActorDisplayNames: actorDisplayNames[start:end],
			ObservedAts:       observedAts[start:end],
			ScopesJsons:       scopesJSONs[start:end],
			RawJsons:          rawJSONs[start:end],
		}); err != nil {
			return fmt.Errorf("upsert saas app events: %w", err)
		}
	}
	for signalKind, count := range ingestedBySignal {
		metrics.DiscoveryEventsIngestedTotal.WithLabelValues(sourceKind, signalKind).Add(float64(count))
	}
	return nil
}

func report(report func(ProgressEvent), event ProgressEvent) {
	if report != nil {
		report(event)
	}
}

func pgTimestamptz(t time.Time) pgtype.Timestamptz {
	if t.IsZero() {
		return pgtype.Timestamptz{}
	}
	return pgtype.Timestamptz{Time: t, Valid: true}
}

func normalizeJSON(b []byte) []byte {
	if len(b) == 0 {
		return emptyJSONObject
	}
	return b
}
