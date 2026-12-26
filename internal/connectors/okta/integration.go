package okta

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-sspm/open-sspm/internal/connectors/configstore"
	"github.com/open-sspm/open-sspm/internal/connectors/registry"
	"github.com/open-sspm/open-sspm/internal/db/gen"
	"github.com/open-sspm/open-sspm/internal/discovery"
	"github.com/open-sspm/open-sspm/internal/ingest/recorddispatch"
	"github.com/open-sspm/open-sspm/internal/records"
	"github.com/open-sspm/open-sspm/internal/rules/datasets"
	"github.com/open-sspm/open-sspm/internal/rules/engine"
	"github.com/open-sspm/open-sspm/internal/tail"
)

type OktaIntegration struct {
	client                 *Client
	sourceName             string
	workers                int
	discoveryEnabled       bool
	discoveryPollerEnabled bool
	systemLogLister        func(context.Context, time.Time) ([]SystemLogEvent, error)
	lastRunID              int64
}

func NewOktaIntegrationWithDiscoveryPolling(client *Client, sourceName string, workers int, discoveryEnabled, discoveryPollerEnabled bool) *OktaIntegration {
	if workers < 1 {
		workers = 3
	}
	return &OktaIntegration{
		client:                 client,
		sourceName:             strings.TrimSpace(sourceName),
		workers:                workers,
		discoveryEnabled:       discoveryEnabled,
		discoveryPollerEnabled: discoveryPollerEnabled,
	}
}

func (i *OktaIntegration) Kind() string { return "okta" }
func (i *OktaIntegration) Name() string { return i.sourceName }
func (i *OktaIntegration) Role() registry.IntegrationRole {
	return registry.RoleIdP
}

func (i *OktaIntegration) SupportsRunMode(mode registry.RunMode) bool {
	if i == nil {
		return false
	}
	switch mode.Normalize() {
	case registry.RunModeDiscovery:
		return i.client != nil && i.discoveryEnabled && i.discoveryPollerEnabled
	case registry.RunModeTail:
		return i.client != nil || i.systemLogLister != nil
	default:
		return i.client != nil
	}
}

func (i *OktaIntegration) InitEvents() []registry.Event {
	return []registry.Event{
		{Source: "okta", Stage: "list-users", Current: 0, Total: 1, Message: "listing users"},
		{Source: "okta", Stage: "sync-users", Current: 0, Total: registry.UnknownTotal, Message: "syncing users"},
		{Source: "okta", Stage: "sync-groups", Current: 0, Total: registry.UnknownTotal, Message: "syncing groups"},
		{Source: "okta", Stage: "sync-app-assignments", Current: 0, Total: registry.UnknownTotal, Message: "syncing app assignments"},
		{Source: "okta", Stage: "sync-app-group-assignments", Current: 0, Total: registry.UnknownTotal, Message: "syncing app group assignments"},
		{Source: "okta", Stage: "list-discovery-events", Current: 0, Total: 1, Message: "listing discovery events"},
		{Source: "okta", Stage: "normalize-discovery", Current: 0, Total: 1, Message: "normalizing discovery events"},
		{Source: "okta", Stage: "write-discovery", Current: 0, Total: registry.UnknownTotal, Message: "writing discovery data"},
		{Source: "okta", Stage: "evaluate-rules", Current: 0, Total: 1, Message: "evaluating rulesets"},
	}
}

func (i *OktaIntegration) Run(ctx context.Context, q *gen.Queries, pool *pgxpool.Pool, report func(registry.Event), mode registry.RunMode) error {
	switch mode.Normalize() {
	case registry.RunModeDiscovery:
		if !i.SupportsRunMode(registry.RunModeDiscovery) {
			return nil
		}
		return i.runDiscovery(ctx, q, pool, report)
	case registry.RunModeTail:
		if !i.SupportsRunMode(registry.RunModeTail) {
			return nil
		}
		return i.runSystemLogTail(ctx, q, pool, report)
	default:
		return i.runFull(ctx, q, pool, report)
	}
}

func (i *OktaIntegration) runFull(ctx context.Context, q *gen.Queries, pool *pgxpool.Pool, report func(registry.Event)) error {
	if i.client == nil {
		return fmt.Errorf("okta API token is required for full sync")
	}
	started := time.Now()
	runID, err := registry.StartSyncRun(ctx, q, "okta", i.sourceName)
	if err != nil {
		return err
	}
	i.lastRunID = runID

	emitter := recorddispatch.NewDispatcher(nil, recorddispatch.NewOktaStateProjector(q, runID))
	if err := beginOktaSnapshot(ctx, emitter, i.sourceName, records.ResourceIdentity, runID); err != nil {
		return registry.FailSyncRun(ctx, q, runID, err, registry.SyncErrorKindDB)
	}
	users, err := i.client.ListUsers(ctx)
	if err != nil {
		err = fmt.Errorf("okta list users (/api/v1/users): %w", err)
		report(registry.Event{Source: "okta", Stage: "list-users", Message: err.Error(), Err: err})
		return registry.FailSyncRun(ctx, q, runID, err, registry.SyncErrorKindAPI)
	}
	report(registry.Event{Source: "okta", Stage: "list-users", Current: 1, Total: 1, Message: fmt.Sprintf("found %d users", len(users))})
	report(registry.Event{Source: "okta", Stage: "sync-users", Current: 0, Total: int64(len(users)), Message: fmt.Sprintf("syncing %d users", len(users))})

	if err := i.syncOktaAccountsRecords(ctx, emitter, report, users); err != nil {
		report(registry.Event{Source: "okta", Stage: "sync-users", Message: err.Error(), Err: err})
		return registry.FailSyncRun(ctx, q, runID, err, registry.SyncErrorKindDB)
	}

	if err := beginOktaSnapshot(ctx, emitter, i.sourceName, records.ResourceGroup, runID); err != nil {
		return registry.FailSyncRun(ctx, q, runID, err, registry.SyncErrorKindDB)
	}
	if err := i.syncOktaGroupsRecords(ctx, emitter, report); err != nil {
		report(registry.Event{Source: "okta", Stage: "sync-groups", Message: err.Error(), Err: err})
		return registry.FailSyncRun(ctx, q, runID, err, registry.SyncErrorKindDB)
	}

	if err := beginOktaSnapshot(ctx, emitter, i.sourceName, records.ResourceApplication, runID); err != nil {
		return registry.FailSyncRun(ctx, q, runID, err, registry.SyncErrorKindDB)
	}
	if err := beginOktaSnapshot(ctx, emitter, i.sourceName, records.ResourceEntitlement, runID); err != nil {
		return registry.FailSyncRun(ctx, q, runID, err, registry.SyncErrorKindDB)
	}
	appIDs, err := i.syncOktaAppAssignmentsRecords(ctx, emitter, report)
	if err != nil {
		report(registry.Event{Source: "okta", Stage: "sync-app-assignments", Message: err.Error(), Err: err})
		return registry.FailSyncRun(ctx, q, runID, err, registry.SyncErrorKindDB)
	}

	if err := i.syncOktaAppGroupAssignmentsRecords(ctx, emitter, report, appIDs); err != nil {
		report(registry.Event{Source: "okta", Stage: "sync-app-group-assignments", Message: err.Error(), Err: err})
		return registry.FailSyncRun(ctx, q, runID, err, registry.SyncErrorKindDB)
	}

	if err := finalizeOktaRecordSnapshots(ctx, q, pool, runID, i.sourceName, time.Since(started)); err != nil {
		return registry.FailSyncRun(ctx, q, runID, err, registry.SyncErrorKindDB)
	}

	slog.Info("okta sync complete", "users", len(users))
	return nil
}

func (i *OktaIntegration) runDiscovery(ctx context.Context, q *gen.Queries, pool *pgxpool.Pool, report func(registry.Event)) error {
	if i.client == nil {
		return fmt.Errorf("okta API token is required for discovery polling")
	}
	started := time.Now()
	runID, err := registry.StartSyncRunWithMode(ctx, q, "okta", i.sourceName, registry.RunModeDiscovery)
	if err != nil {
		return err
	}
	emitter := recorddispatch.NewDispatcher(nil, recorddispatch.NewOktaStateProjector(q, runID))
	if err := i.syncDiscoveryRecords(ctx, q, emitter, report); err != nil {
		report(registry.Event{Source: "okta", Stage: "write-discovery", Message: err.Error(), Err: err})
		return registry.FailSyncRun(ctx, q, runID, err, registry.SyncErrorKindUnknown)
	}
	if err := registry.FinalizeDiscoveryRunWithHooks(ctx, q, pool, runID, "okta", i.sourceName, time.Since(started), nil, func(ctx context.Context, qtx *gen.Queries) error {
		return i.seedOktaAutoBindings(ctx, qtx)
	}); err != nil {
		return registry.FailSyncRun(ctx, q, runID, err, registry.SyncErrorKindDB)
	}
	slog.Info("okta discovery sync complete", "source", i.sourceName)
	return nil
}

const (
	SystemLogTailResource            = "system_log"
	SystemLogTailChannel             = "system_log_tail"
	oktaSystemLogTailDefaultLookback = 15 * time.Minute
	oktaSystemLogTailOverlap         = 2 * time.Minute
)

func (i *OktaIntegration) systemLogTailSpec() tail.WatermarkTailSpec[SystemLogEvent] {
	spec := tail.WatermarkTailSpec[SystemLogEvent]{
		SourceKind:       configstore.KindOkta,
		Resource:         SystemLogTailResource,
		Channel:          SystemLogTailChannel,
		DefaultLookback:  oktaSystemLogTailDefaultLookback,
		Overlap:          oktaSystemLogTailOverlap,
		TrackIgnored:     true,
		Disabled:         i == nil,
		Label:            "okta system log",
		ResourceErrLabel: "okta",
		Stage:            "tail-system-log",
		StartMessage:     "tailing Okta System Log",
		ListErrPrefix:    "okta list system log events",
		WriteErrPrefix:   "write canonical Okta tail events",
		CompleteFormat:   "tailed %d events since %s",
		LogCompleteMsg:   "okta system log tail complete",
		WriteBatch: func(ctx context.Context, pool *pgxpool.Pool, batch []records.EventRecord) (tail.WatermarkBatchResult, error) {
			dispatcher := recorddispatch.NewEventDispatcher(pool)
			results, err := dispatcher.DispatchEvents(ctx, batch)
			if err != nil {
				return tail.WatermarkBatchResult{}, err
			}
			var out tail.WatermarkBatchResult
			for _, res := range results {
				if res.Inserted {
					out.Written++
				} else {
					out.Duplicates++
				}
			}
			return out, nil
		},
	}
	if i != nil {
		spec.SourceName = i.sourceName
		spec.List = i.listSystemLogEventsSince
		spec.Convert = func(event SystemLogEvent) (tail.WatermarkEventResult, error) {
			res := tail.WatermarkEventResult{
				ProviderEventID: event.ID,
				OccurredAt:      event.Published,
			}
			if !oktaTailShouldWriteEvent(event) {
				res.Ignore = true
				return res, nil
			}
			record, err := CanonicalEventRecord(i.sourceName, SystemLogTailChannel, event)
			if err != nil {
				return tail.WatermarkEventResult{}, err
			}
			res.Record = record
			return res, nil
		}
	}
	return spec
}

func (i *OktaIntegration) runSystemLogTail(ctx context.Context, q *gen.Queries, pool *pgxpool.Pool, report func(registry.Event)) error {
	return tail.RunWatermarkTail(ctx, q, pool, report, i.systemLogTailSpec())
}

func (i *OktaIntegration) tailSystemLogWithCursor(ctx context.Context, pool *pgxpool.Pool, runID int64, resource string) (tail.WatermarkStats, error) {
	spec := i.systemLogTailSpec()
	if resource != "" {
		spec.Resource = resource
	}
	return tail.TailWatermarkWithCursor(ctx, pool, runID, spec)
}

func (i *OktaIntegration) listSystemLogEventsSince(ctx context.Context, since time.Time) ([]SystemLogEvent, error) {
	if i.systemLogLister != nil {
		return i.systemLogLister(ctx, since)
	}
	if i.client == nil {
		return nil, errors.New("okta API token is required for system log tail")
	}
	return i.client.ListSystemLogEventsSince(ctx, since)
}

func oktaTailShouldWriteEvent(event SystemLogEvent) bool {
	if strings.TrimSpace(event.ID) == "" {
		return false
	}
	return ShouldIngestEventInboxEvent(event)
}

func (i *OktaIntegration) EvaluateCompliance(ctx context.Context, q *gen.Queries, pool *pgxpool.Pool, report func(registry.Event)) error {
	if i == nil {
		return nil
	}

	runID := i.lastRunID
	if runID == 0 {
		return nil
	}

	oktaProvider := &datasets.OktaProvider{
		Client:  i.client,
		BaseURL: i.client.BaseURL,
		Token:   i.client.Token,
	}
	router := datasets.RouterProvider{
		Okta: oktaProvider,
	}
	e := engine.Engine{
		Q:        q,
		DB:       pool,
		Datasets: router,
		Now:      time.Now,
	}
	if err := e.Run(ctx, engine.Context{
		ScopeKind:   "connector_instance",
		SourceKind:  "okta",
		SourceName:  i.sourceName,
		SyncRunID:   &runID,
		EvaluatedAt: time.Now(),
	}); err != nil {
		err = fmt.Errorf("okta ruleset evaluations: %w", err)
		slog.Error("okta ruleset evaluations failed", "err", err)
		report(registry.Event{Source: "okta", Stage: "evaluate-rules", Current: 1, Total: 1, Message: err.Error(), Err: err})
		return err
	}

	report(registry.Event{Source: "okta", Stage: "evaluate-rules", Current: 1, Total: 1, Message: "evaluations complete"})
	return nil
}

func NormalizeDiscoveryEvents(events []SystemLogEvent, sourceName string, now time.Time) ([]discovery.SourceRow, []discovery.EventRow) {
	sourceByID := make(map[string]discovery.SourceRow, len(events))
	normalizedEvents := make([]discovery.EventRow, 0, len(events))
	type metaCacheKey struct {
		appID     string
		appName   string
		appDomain string
	}
	metaCache := make(map[metaCacheKey]discovery.AppMetadata, min(len(events), 64))

	for _, event := range events {
		sourceAppID := strings.TrimSpace(event.AppID)
		if sourceAppID == "" {
			sourceAppID = strings.TrimSpace(event.AppName)
		}
		if sourceAppID == "" {
			continue
		}

		sourceAppName := strings.TrimSpace(event.AppName)
		if sourceAppName == "" {
			sourceAppName = sourceAppID
		}
		sourceAppDomain := strings.TrimSpace(event.AppDomain)
		signalKind, ok := DiscoverySignalKind(event)
		if !ok {
			continue
		}

		observedAt := event.Published.UTC()
		if observedAt.IsZero() {
			observedAt = now
		}

		mk := metaCacheKey{appID: sourceAppID, appName: sourceAppName, appDomain: sourceAppDomain}
		metadata, ok := metaCache[mk]
		if !ok {
			metadata = discovery.BuildMetadata(discovery.CanonicalInput{
				SourceKind:    "okta",
				SourceName:    sourceName,
				SourceAppID:   sourceAppID,
				SourceAppName: sourceAppName,
				SourceDomain:  sourceAppDomain,
			})
			if metadata.VendorName == "" {
				metadata = discovery.BuildMetadata(discovery.CanonicalInput{
					SourceKind:       "okta",
					SourceName:       sourceName,
					SourceAppID:      sourceAppID,
					SourceAppName:    sourceAppName,
					SourceDomain:     sourceAppDomain,
					SourceVendorName: sourceAppName,
				})
			}
			metaCache[mk] = metadata
		}

		current := sourceByID[sourceAppID]
		if current.SourceAppID == "" || observedAt.After(current.SeenAt) {
			sourceByID[sourceAppID] = discovery.SourceRow{
				CanonicalKey:     metadata.CanonicalKey,
				SourceAppID:      sourceAppID,
				SourceAppName:    sourceAppName,
				SourceAppDomain:  metadata.Domain,
				SourceVendorName: metadata.VendorName,
				SourceCategory:   metadata.Category,
				SeenAt:           observedAt,
			}
		}

		normalizedEvents = append(normalizedEvents, discovery.EventRow{
			CanonicalKey:     metadata.CanonicalKey,
			SignalKind:       signalKind,
			EventExternalID:  strings.TrimSpace(event.ID),
			SourceAppID:      sourceAppID,
			SourceAppName:    sourceAppName,
			SourceAppDomain:  metadata.Domain,
			SourceVendorName: metadata.VendorName,
			SourceCategory:   metadata.Category,
			ActorExternalID:  strings.TrimSpace(event.ActorID),
			ActorEmail:       strings.ToLower(strings.TrimSpace(event.ActorEmail)),
			ActorDisplayName: strings.TrimSpace(event.ActorName),
			ObservedAt:       observedAt,
			Scopes:           discovery.NormalizeScopes(event.GrantedScopes),
			RawJSON:          registry.NormalizeJSON(event.RawJSON),
		})
	}

	sourceRows := make([]discovery.SourceRow, 0, len(sourceByID))
	for _, sourceRow := range sourceByID {
		sourceRows = append(sourceRows, sourceRow)
	}
	return sourceRows, normalizedEvents
}

// DiscoverySignalKind recognizes only the event types we treat as real access
// evidence. Other app-tagged events (e.g. policy.lifecycle.update,
// user.session.start, partner application.user_membership.* variants) are
// intentionally dropped — the prior catch-all-to-IDPSSO behavior produced too
// much incidental signal once Okta event inbox delivery broadened the input stream.
func DiscoverySignalKind(event SystemLogEvent) (string, bool) {
	normalizedEventType := strings.ToLower(strings.TrimSpace(event.EventType))
	hasApp := strings.TrimSpace(event.AppID) != "" || strings.TrimSpace(event.AppName) != ""
	if !hasApp {
		return "", false
	}
	if isApplicationMembershipEvent(normalizedEventType) {
		return discovery.SignalKindAssignment, true
	}
	switch normalizedEventType {
	case "user.authentication.sso", "app.oauth2.signon":
		return discovery.SignalKindIDPSSO, true
	}
	if strings.Contains(normalizedEventType, "oauth") ||
		strings.Contains(normalizedEventType, "grant") ||
		strings.Contains(normalizedEventType, "consent") {
		return discovery.SignalKindOAuth, true
	}
	return "", false
}

func StateRefreshSignalKind(event SystemLogEvent) (string, bool) {
	normalizedEventType := strings.ToLower(strings.TrimSpace(event.EventType))
	switch {
	case isApplicationMembershipEvent(normalizedEventType):
		return "app_assignment", true
	case isGroupMembershipEvent(normalizedEventType):
		return "group_membership", true
	case strings.HasPrefix(normalizedEventType, "user.lifecycle.") || strings.HasPrefix(normalizedEventType, "user.account."):
		return "user", true
	case strings.HasPrefix(normalizedEventType, "group.lifecycle."):
		return "group", true
	case strings.HasPrefix(normalizedEventType, "application.lifecycle.") || strings.HasPrefix(normalizedEventType, "app.lifecycle."):
		return "app", true
	default:
		return "", false
	}
}

func ShouldIngestEventInboxEvent(event SystemLogEvent) bool {
	if _, ok := DiscoverySignalKind(event); ok {
		return true
	}
	_, ok := StateRefreshSignalKind(event)
	return ok
}

func isApplicationMembershipEvent(eventType string) bool {
	switch eventType {
	case "application.user_membership.add", "application.user_membership.remove", "application.user_membership.update":
		return true
	default:
		return false
	}
}

func isGroupMembershipEvent(eventType string) bool {
	switch eventType {
	case "group.user_membership.add", "group.user_membership.remove", "group.user_membership.update":
		return true
	default:
		return false
	}
}

func (i *OktaIntegration) seedOktaAutoBindings(ctx context.Context, q *gen.Queries) error {
	rows, err := q.ListMappedOktaDiscoveryAppsBySource(ctx, i.sourceName)
	if err != nil {
		return fmt.Errorf("list okta discovery auto-bind candidates: %w", err)
	}
	if len(rows) == 0 {
		return nil
	}

	connectorSourceByKind := map[string]string{}
	if src := resolveAutoBindConnectorSource(ctx, q, configstore.KindGitHub, func(raw []byte) string {
		cfg, err := configstore.DecodeGitHubConfig(raw)
		if err != nil {
			return ""
		}
		cfg = cfg.Normalized()
		if cfg.Validate() != nil {
			return ""
		}
		return strings.TrimSpace(cfg.Org)
	}); src != "" {
		connectorSourceByKind[configstore.KindGitHub] = src
	}
	if src := resolveAutoBindConnectorSource(ctx, q, configstore.KindDatadog, func(raw []byte) string {
		cfg, err := configstore.DecodeDatadogConfig(raw)
		if err != nil {
			return ""
		}
		cfg = cfg.Normalized()
		if cfg.Validate() != nil {
			return ""
		}
		return strings.TrimSpace(cfg.Site)
	}); src != "" {
		connectorSourceByKind[configstore.KindDatadog] = src
	}

	bindings := make([]gen.UpsertSaaSAppBindingParams, 0, len(rows))
	for _, row := range rows {
		connectorKind := strings.ToLower(strings.TrimSpace(row.IntegrationKind))
		connectorSource := strings.TrimSpace(connectorSourceByKind[connectorKind])
		if connectorSource == "" {
			continue
		}
		bindings = append(bindings, gen.UpsertSaaSAppBindingParams{
			SaasAppID:           row.SaasAppID,
			ConnectorKind:       connectorKind,
			ConnectorSourceName: connectorSource,
			BindingSource:       "auto",
			Confidence:          0.8,
			IsPrimary:           false,
			CreatedByAuthUserID: pgtype.Int8{},
		})
	}

	return registry.UpsertAndRecomputeSaaSAppBindings(ctx, q, bindings)
}

func resolveAutoBindConnectorSource(ctx context.Context, q *gen.Queries, kind string, extract func([]byte) string) string {
	cfgRow, err := q.GetConnectorConfig(ctx, kind)
	if err != nil || !cfgRow.Enabled {
		return ""
	}
	secretRows, err := q.ListConnectorSecretsByKind(ctx, kind)
	if err != nil {
		return ""
	}
	secretPresence := configstore.SecretPresenceByKind(secretRows)
	resolvedRaw, err := configstore.ResolveConfigWithSecretPresence(kind, cfgRow.Config, secretPresence[kind])
	if err != nil {
		return ""
	}
	return extract(resolvedRaw)
}
