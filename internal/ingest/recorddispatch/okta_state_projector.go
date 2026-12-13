package recorddispatch

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/open-sspm/open-sspm/internal/connectors/registry"
	"github.com/open-sspm/open-sspm/internal/db/gen"
	"github.com/open-sspm/open-sspm/internal/discovery"
	"github.com/open-sspm/open-sspm/internal/records"
)

const oktaProjectorBulkChunkSize = 1000

type OktaStateProjector struct {
	q      *gen.Queries
	runID  int64
	counts map[string]int64
}

func NewOktaStateProjector(q *gen.Queries, runID int64) *OktaStateProjector {
	return &OktaStateProjector{q: q, runID: runID, counts: make(map[string]int64)}
}

func (p *OktaStateProjector) Counts() map[string]int64 {
	out := make(map[string]int64)
	if p == nil {
		return out
	}
	maps.Copy(out, p.counts)
	return out
}

func (p *OktaStateProjector) addCount(key string, value int64) {
	if p.counts == nil {
		p.counts = make(map[string]int64)
	}
	p.counts[key] += value
}

func (p *OktaStateProjector) UpsertState(ctx context.Context, record records.StateUpsert) error {
	if p == nil || p.q == nil {
		return errors.New("okta state projector is not configured")
	}
	if p.runID <= 0 {
		return errors.New("okta state projector run id is required")
	}
	if strings.TrimSpace(record.SourceKind()) != "okta" {
		return fmt.Errorf("okta state projector cannot project source kind %q", record.SourceKind())
	}

	switch payload := record.Payload.(type) {
	case records.IdentityPayload:
		return p.upsertIdentity(ctx, record, payload)
	case records.GroupPayload:
		return p.upsertGroup(ctx, record, payload)
	case records.ApplicationPayload:
		return p.upsertApplication(ctx, record, payload)
	case records.EntitlementPayload:
		return p.upsertEntitlement(ctx, record, payload)
	case records.DiscoveryEvidencePayload:
		return p.upsertDiscoveryEvidence(ctx, record, payload)
	default:
		return fmt.Errorf("unsupported okta state payload %T", record.Payload)
	}
}

func (p *OktaStateProjector) UpsertStates(ctx context.Context, batch []records.StateUpsert) error {
	if p == nil || p.q == nil {
		return errors.New("okta state projector is not configured")
	}
	if p.runID <= 0 {
		return errors.New("okta state projector run id is required")
	}
	if len(batch) == 0 {
		return nil
	}

	type sourceBatch struct {
		accounts         []registry.SourceAccountRow
		groupExternalIDs []string
		groupNames       []string
		groupTypes       []string
		groupRawJSONs    [][]byte
		appExternalIDs   []string
		appLabels        []string
		appNames         []string
		appStatuses      []string
		appSignOnModes   []string
		appRawJSONs      [][]byte
		entitlements     []registry.EntitlementRow
		discoverySources []discovery.SourceRow
		discoveryEvents  []discovery.EventRow
	}

	bySource := make(map[string]*sourceBatch, 2)
	sourceOrder := make([]string, 0, 2)
	getBatch := func(sourceName string) *sourceBatch {
		if sb, ok := bySource[sourceName]; ok {
			return sb
		}
		sb := &sourceBatch{}
		bySource[sourceName] = sb
		sourceOrder = append(sourceOrder, sourceName)
		return sb
	}

	for _, record := range batch {
		if strings.TrimSpace(record.SourceKind()) != "okta" {
			return fmt.Errorf("okta state projector cannot project source kind %q", record.SourceKind())
		}
		sb := getBatch(record.SourceName())
		switch payload := record.Payload.(type) {
		case records.IdentityPayload:
			sb.accounts = append(sb.accounts, identityAccountRow(payload))
		case records.GroupPayload:
			env := payload.ToEnvelope()
			raw := payloadRaw(env)
			sb.groupExternalIDs = append(sb.groupExternalIDs, strings.TrimSpace(payload.ExternalID))
			sb.groupNames = append(sb.groupNames, strings.TrimSpace(payload.DisplayName))
			sb.groupTypes = append(sb.groupTypes, strings.TrimSpace(payload.Type))
			sb.groupRawJSONs = append(sb.groupRawJSONs, raw)
			sb.accounts = append(sb.accounts, groupAccountRow(payload, env, raw))
		case records.ApplicationPayload:
			sb.appExternalIDs = append(sb.appExternalIDs, strings.TrimSpace(payload.ExternalID))
			sb.appLabels = append(sb.appLabels, strings.TrimSpace(payload.DisplayName))
			sb.appNames = append(sb.appNames, strings.TrimSpace(payload.Name))
			sb.appStatuses = append(sb.appStatuses, strings.TrimSpace(payload.Status))
			sb.appSignOnModes = append(sb.appSignOnModes, strings.TrimSpace(payload.SignOnMode))
			sb.appRawJSONs = append(sb.appRawJSONs, payloadRaw(payload.ToEnvelope()))
		case records.EntitlementPayload:
			row, err := entitlementRowFromPayload(payload)
			if err != nil {
				return err
			}
			sb.entitlements = append(sb.entitlements, row)
		case records.DiscoveryEvidencePayload:
			switch strings.TrimSpace(payload.Kind) {
			case records.DiscoveryEvidenceKindSource:
				sb.discoverySources = append(sb.discoverySources, discoverySourceRow(record, payload))
			case records.DiscoveryEvidenceKindEvent:
				sb.discoveryEvents = append(sb.discoveryEvents, discoveryEventRow(record, payload))
			default:
				return fmt.Errorf("unsupported okta discovery evidence kind %q", payload.Kind)
			}
		default:
			return fmt.Errorf("unsupported okta state payload %T", record.Payload)
		}
	}

	for _, sourceName := range sourceOrder {
		sb := bySource[sourceName]
		// 1. Write accounts first (identities + group accounts) because entitlements reference accounts.
		for start := 0; start < len(sb.accounts); start += oktaProjectorBulkChunkSize {
			end := min(start+oktaProjectorBulkChunkSize, len(sb.accounts))
			if _, err := registry.WriteSourceAccountRows(ctx, p.q, registry.WriteSourceAccountRowsParams{
				SourceKind: "okta",
				SourceName: sourceName,
				RunID:      p.runID,
				Rows:       sb.accounts[start:end],
			}); err != nil {
				return err
			}
		}
		// 2. Write Okta groups.
		for start := 0; start < len(sb.groupExternalIDs); start += oktaProjectorBulkChunkSize {
			end := min(start+oktaProjectorBulkChunkSize, len(sb.groupExternalIDs))
			if _, err := p.q.UpsertOktaGroupsBulk(ctx, gen.UpsertOktaGroupsBulkParams{
				SeenInRunID: p.runID,
				SourceKind:  "okta",
				SourceName:  sourceName,
				ExternalIds: sb.groupExternalIDs[start:end],
				Names:       sb.groupNames[start:end],
				Types:       sb.groupTypes[start:end],
				RawJsons:    sb.groupRawJSONs[start:end],
			}); err != nil {
				return err
			}
		}
		// 3. Write Okta apps.
		for start := 0; start < len(sb.appExternalIDs); start += oktaProjectorBulkChunkSize {
			end := min(start+oktaProjectorBulkChunkSize, len(sb.appExternalIDs))
			if _, err := p.q.UpsertOktaAppsBulk(ctx, gen.UpsertOktaAppsBulkParams{
				SeenInRunID: p.runID,
				SourceKind:  "okta",
				SourceName:  sourceName,
				ExternalIds: sb.appExternalIDs[start:end],
				Labels:      sb.appLabels[start:end],
				Names:       sb.appNames[start:end],
				Statuses:    sb.appStatuses[start:end],
				SignOnModes: sb.appSignOnModes[start:end],
				RawJsons:    sb.appRawJSONs[start:end],
			}); err != nil {
				return err
			}
		}
		// 4. Write entitlements.
		for start := 0; start < len(sb.entitlements); start += oktaProjectorBulkChunkSize {
			end := min(start+oktaProjectorBulkChunkSize, len(sb.entitlements))
			if _, err := registry.WriteEntitlementRows(ctx, p.q, registry.WriteEntitlementRowsParams{
				SourceKind: "okta",
				SourceName: sourceName,
				RunID:      p.runID,
				Rows:       sb.entitlements[start:end],
			}); err != nil {
				return err
			}
		}
		// 5. Write discovery evidence.
		if len(sb.discoverySources) > 0 || len(sb.discoveryEvents) > 0 {
			if err := discovery.WriteRows(ctx, p.q, discovery.WriteRowsParams{
				SourceKind: "okta",
				SourceName: sourceName,
				RunID:      p.runID,
				Sources:    sb.discoverySources,
				Events:     sb.discoveryEvents,
			}); err != nil {
				return err
			}
		}
	}
	return nil
}

func (p *OktaStateProjector) DeleteState(ctx context.Context, record records.StateDelete) error {
	if p == nil || p.q == nil {
		return errors.New("okta state projector is not configured")
	}
	if record.Resource != records.ResourceIdentity {
		return fmt.Errorf("okta state delete for %s is not implemented", record.Resource)
	}
	key := strings.TrimSpace(record.Key)
	if key == "" {
		key = strings.TrimSpace(record.ProviderID)
	}
	if key == "" {
		return errors.New("okta state delete key or provider id is required")
	}
	sourceName := record.SourceName()
	if sourceName == "" {
		return errors.New("okta state delete source name is required")
	}
	_, err := p.q.ExpireSourceAccountsByExternalIDs(ctx, gen.ExpireSourceAccountsByExternalIDsParams{
		ExpiredRunID: p.runID,
		SourceKind:   "okta",
		SourceName:   sourceName,
		ExternalIds:  []string{key},
	})
	return err
}

func (p *OktaStateProjector) BeginSnapshot(context.Context, records.SnapshotBegin) error {
	return nil
}

func (p *OktaStateProjector) CompleteSnapshot(ctx context.Context, record records.SnapshotComplete) error {
	if p == nil || p.q == nil {
		return errors.New("okta state projector is not configured")
	}
	if p.runID <= 0 {
		return errors.New("okta state projector run id is required")
	}
	if !record.Complete {
		return nil
	}

	runID := registry.PgInt8(p.runID)
	switch record.Resource {
	case records.ResourceIdentity:
		observed, err := p.q.PromoteSourceAccountsSeenInRun(ctx, gen.PromoteSourceAccountsSeenInRunParams{
			LastObservedRunID: runID,
			SourceKind:        "okta",
			SourceName:        record.SourceName(),
		})
		if err != nil {
			return err
		}
		p.addCount("source_accounts_observed", observed)
		if record.ExpireAbsent {
			expired, err := p.q.ExpireSourceAccountsNotSeenInRun(ctx, gen.ExpireSourceAccountsNotSeenInRunParams{
				ExpiredRunID: runID,
				SourceKind:   "okta",
				SourceName:   record.SourceName(),
			})
			p.addCount("source_accounts_expired", expired)
			return err
		}
	case records.ResourceGroup:
		observed, err := p.q.PromoteOktaGroupsSeenInRunBySource(ctx, gen.PromoteOktaGroupsSeenInRunBySourceParams{
			LastObservedRunID: p.runID,
			SourceKind:        "okta",
			SourceName:        record.SourceName(),
		})
		if err != nil {
			return err
		}
		p.addCount("okta_groups_observed", observed)
		if record.ExpireAbsent {
			expired, err := p.q.ExpireOktaGroupsNotSeenInRunBySource(ctx, gen.ExpireOktaGroupsNotSeenInRunBySourceParams{
				ExpiredRunID: p.runID,
				SourceKind:   "okta",
				SourceName:   record.SourceName(),
			})
			if err != nil {
				return err
			}
			p.addCount("okta_groups_expired", expired)
		}
	case records.ResourceApplication:
		observed, err := p.q.PromoteOktaAppsSeenInRunBySource(ctx, gen.PromoteOktaAppsSeenInRunBySourceParams{
			LastObservedRunID: p.runID,
			SourceKind:        "okta",
			SourceName:        record.SourceName(),
		})
		if err != nil {
			return err
		}
		p.addCount("okta_apps_observed", observed)
		if record.ExpireAbsent {
			expired, err := p.q.ExpireOktaAppsNotSeenInRunBySource(ctx, gen.ExpireOktaAppsNotSeenInRunBySourceParams{
				ExpiredRunID: p.runID,
				SourceKind:   "okta",
				SourceName:   record.SourceName(),
			})
			p.addCount("okta_apps_expired", expired)
			return err
		}
	case records.ResourceEntitlement:
		observed, err := p.q.PromoteEntitlementsSeenInRunBySource(ctx, gen.PromoteEntitlementsSeenInRunBySourceParams{
			LastObservedRunID: runID,
			SourceKind:        "okta",
			SourceName:        record.SourceName(),
		})
		if err != nil {
			return err
		}
		p.addCount("entitlements_observed", observed)
		if record.ExpireAbsent {
			expired, err := p.q.ExpireEntitlementsNotSeenInRunBySource(ctx, gen.ExpireEntitlementsNotSeenInRunBySourceParams{
				ExpiredRunID: runID,
				SourceKind:   "okta",
				SourceName:   record.SourceName(),
			})
			p.addCount("entitlements_expired", expired)
			return err
		}
	case records.ResourceDiscoveryEvidence:
		observed, err := p.q.PromoteSaaSAppSourcesSeenInRunBySource(ctx, gen.PromoteSaaSAppSourcesSeenInRunBySourceParams{
			LastObservedRunID: p.runID,
			SourceKind:        "okta",
			SourceName:        record.SourceName(),
		})
		if err != nil {
			return err
		}
		p.addCount("saas_app_sources_observed", observed)
		observed, err = p.q.PromoteSaaSAppEventsSeenInRunBySource(ctx, gen.PromoteSaaSAppEventsSeenInRunBySourceParams{
			LastObservedRunID: p.runID,
			SourceKind:        "okta",
			SourceName:        record.SourceName(),
		})
		if err != nil {
			return err
		}
		p.addCount("saas_app_events_observed", observed)
		if record.ExpireAbsent {
			expired, err := p.q.ExpireSaaSAppSourcesNotSeenInRunBySource(ctx, gen.ExpireSaaSAppSourcesNotSeenInRunBySourceParams{
				ExpiredRunID: p.runID,
				SourceKind:   "okta",
				SourceName:   record.SourceName(),
			})
			if err != nil {
				return err
			}
			p.addCount("saas_app_sources_expired", expired)
			expired, err = p.q.ExpireSaaSAppEventsNotSeenInRunBySource(ctx, gen.ExpireSaaSAppEventsNotSeenInRunBySourceParams{
				ExpiredRunID: p.runID,
				SourceKind:   "okta",
				SourceName:   record.SourceName(),
			})
			p.addCount("saas_app_events_expired", expired)
			return err
		}
	default:
		return fmt.Errorf("unsupported okta snapshot resource %s", record.Resource)
	}
	return nil
}

func identityAccountRow(payload records.IdentityPayload) registry.SourceAccountRow {
	return registry.SourceAccountRow{
		ExternalID:      payload.ExternalID,
		Email:           payload.Email,
		DisplayName:     payload.DisplayName,
		AccountKind:     stringAttr(payload.ProviderAttrs, "account_kind", registry.AccountKindHuman),
		EntityCategory:  stringAttr(payload.ProviderAttrs, "entity_category", registry.EntityCategoryUser),
		RawJSON:         payloadRaw(payload.ToEnvelope()),
		LastLoginAt:     timestamptzAttr(payload.ProviderAttrs, "last_login_at"),
		LastLoginIP:     stringAttr(payload.ProviderAttrs, "last_login_ip", ""),
		LastLoginRegion: stringAttr(payload.ProviderAttrs, "last_login_region", ""),
	}
}

func groupAccountRow(payload records.GroupPayload, env records.ResourceEnvelope, raw []byte) registry.SourceAccountRow {
	display := strings.TrimSpace(payload.DisplayName)
	if display == "" {
		display = strings.TrimSpace(payload.ExternalID)
	}
	var groupRaw []byte
	if len(env.Raw) > 0 {
		m := make(map[string]any, len(env.Raw)+1)
		maps.Copy(m, env.Raw)
		m["entity_category"] = registry.EntityCategoryGroup
		groupRaw = jsonBytes(m)
	} else {
		groupRaw = registry.WithEntityCategory(raw, registry.EntityCategoryGroup)
	}
	return registry.SourceAccountRow{
		ExternalID:     oktaGroupAccountExternalID(payload.ExternalID),
		DisplayName:    display,
		AccountKind:    registry.AccountKindService,
		EntityCategory: registry.EntityCategoryGroup,
		RawJSON:        groupRaw,
	}
}

func entitlementRowFromPayload(payload records.EntitlementPayload) (registry.EntitlementRow, error) {
	switch strings.TrimSpace(payload.Kind) {
	case records.EntitlementKindOktaGroupMembership:
		permission := strings.TrimSpace(payload.Permission)
		if permission == "" {
			permission = "member"
		}
		return registry.EntitlementRow{
			AccountExternalID: strings.TrimSpace(payload.Subject.ExternalID),
			Kind:              "group_membership",
			Resource:          oktaGroupAccountExternalID(payload.Target.ExternalID),
			Permission:        permission,
			RawJSON:           jsonBytes(payload.ToEnvelope()),
		}, nil
	case records.EntitlementKindOktaAppUserAssignment:
		return registry.EntitlementRow{
			AccountExternalID: strings.TrimSpace(payload.Subject.ExternalID),
			Kind:              "application_assignment",
			Resource:          strings.TrimSpace(payload.Target.ExternalID),
			Permission:        strings.TrimSpace(payload.Scope),
			RawJSON:           jsonBytes(payload.ToEnvelope()),
		}, nil
	case records.EntitlementKindOktaAppGroupAssignment:
		return registry.EntitlementRow{
			AccountExternalID: oktaGroupAccountExternalID(payload.Subject.ExternalID),
			Kind:              "application_assignment",
			Resource:          strings.TrimSpace(payload.Target.ExternalID),
			Permission:        strconv.Itoa(payload.Priority),
			RawJSON:           jsonBytes(payload.ToEnvelope()),
		}, nil
	default:
		return registry.EntitlementRow{}, fmt.Errorf("unsupported okta entitlement kind %q", payload.Kind)
	}
}

func discoverySourceRow(record records.StateUpsert, payload records.DiscoveryEvidencePayload) discovery.SourceRow {
	return discovery.SourceRow{
		CanonicalKey:     strings.TrimSpace(payload.CanonicalKey),
		SourceAppID:      strings.TrimSpace(payload.SourceAppID),
		SourceAppName:    strings.TrimSpace(payload.SourceAppName),
		SourceAppDomain:  strings.TrimSpace(payload.SourceAppDomain),
		SourceVendorName: strings.TrimSpace(payload.SourceVendorName),
		SourceCategory:   strings.TrimSpace(payload.SourceCategory),
		SeenAt:           observedAt(record.ObservedAt, payload.ObservedAt),
	}
}

func discoveryEventRow(record records.StateUpsert, payload records.DiscoveryEvidencePayload) discovery.EventRow {
	return discovery.EventRow{
		CanonicalKey:     strings.TrimSpace(payload.CanonicalKey),
		SignalKind:       strings.TrimSpace(payload.SignalKind),
		EventExternalID:  strings.TrimSpace(payload.EventExternalID),
		SourceAppID:      strings.TrimSpace(payload.SourceAppID),
		SourceAppName:    strings.TrimSpace(payload.SourceAppName),
		SourceAppDomain:  strings.TrimSpace(payload.SourceAppDomain),
		SourceVendorName: strings.TrimSpace(payload.SourceVendorName),
		SourceCategory:   strings.TrimSpace(payload.SourceCategory),
		ActorExternalID:  strings.TrimSpace(payload.ActorExternalID),
		ActorEmail:       strings.TrimSpace(payload.ActorEmail),
		ActorDisplayName: strings.TrimSpace(payload.ActorDisplayName),
		ObservedAt:       observedAt(record.ObservedAt, payload.ObservedAt),
		Scopes:           payload.Scopes,
		RawJSON:          payloadRaw(payload.ToEnvelope()),
	}
}

func (p *OktaStateProjector) upsertIdentity(ctx context.Context, record records.StateUpsert, payload records.IdentityPayload) error {
	return p.upsertAccount(ctx, record.SourceName(), identityAccountRow(payload))
}

func (p *OktaStateProjector) upsertGroup(ctx context.Context, record records.StateUpsert, payload records.GroupPayload) error {
	env := payload.ToEnvelope()
	raw := payloadRaw(env)
	if _, err := p.q.UpsertOktaGroupsBulk(ctx, gen.UpsertOktaGroupsBulkParams{
		SeenInRunID: p.runID,
		SourceKind:  "okta",
		SourceName:  record.SourceName(),
		ExternalIds: []string{strings.TrimSpace(payload.ExternalID)},
		Names:       []string{strings.TrimSpace(payload.DisplayName)},
		Types:       []string{strings.TrimSpace(payload.Type)},
		RawJsons:    [][]byte{raw},
	}); err != nil {
		return err
	}
	return p.upsertAccount(ctx, record.SourceName(), groupAccountRow(payload, env, raw))
}

func (p *OktaStateProjector) upsertApplication(ctx context.Context, record records.StateUpsert, payload records.ApplicationPayload) error {
	_, err := p.q.UpsertOktaAppsBulk(ctx, gen.UpsertOktaAppsBulkParams{
		SeenInRunID: p.runID,
		SourceKind:  "okta",
		SourceName:  record.SourceName(),
		ExternalIds: []string{strings.TrimSpace(payload.ExternalID)},
		Labels:      []string{strings.TrimSpace(payload.DisplayName)},
		Names:       []string{strings.TrimSpace(payload.Name)},
		Statuses:    []string{strings.TrimSpace(payload.Status)},
		SignOnModes: []string{strings.TrimSpace(payload.SignOnMode)},
		RawJsons:    [][]byte{payloadRaw(payload.ToEnvelope())},
	})
	return err
}

func (p *OktaStateProjector) upsertEntitlement(ctx context.Context, record records.StateUpsert, payload records.EntitlementPayload) error {
	switch strings.TrimSpace(payload.Kind) {
	case records.EntitlementKindOktaGroupMembership:
		return p.upsertGroupMembership(ctx, record.SourceName(), payload)
	case records.EntitlementKindOktaAppUserAssignment:
		return p.upsertAppUserAssignment(ctx, record.SourceName(), payload)
	case records.EntitlementKindOktaAppGroupAssignment:
		return p.upsertAppGroupAssignment(ctx, record.SourceName(), payload)
	default:
		return fmt.Errorf("unsupported okta entitlement kind %q", payload.Kind)
	}
}

func (p *OktaStateProjector) upsertDiscoveryEvidence(ctx context.Context, record records.StateUpsert, payload records.DiscoveryEvidencePayload) error {
	params := discovery.WriteRowsParams{
		SourceKind: "okta",
		SourceName: record.SourceName(),
		RunID:      p.runID,
	}
	switch strings.TrimSpace(payload.Kind) {
	case records.DiscoveryEvidenceKindSource:
		params.Sources = []discovery.SourceRow{{
			CanonicalKey:     strings.TrimSpace(payload.CanonicalKey),
			SourceAppID:      strings.TrimSpace(payload.SourceAppID),
			SourceAppName:    strings.TrimSpace(payload.SourceAppName),
			SourceAppDomain:  strings.TrimSpace(payload.SourceAppDomain),
			SourceVendorName: strings.TrimSpace(payload.SourceVendorName),
			SourceCategory:   strings.TrimSpace(payload.SourceCategory),
			SeenAt:           observedAt(record.ObservedAt, payload.ObservedAt),
		}}
	case records.DiscoveryEvidenceKindEvent:
		params.Events = []discovery.EventRow{{
			CanonicalKey:     strings.TrimSpace(payload.CanonicalKey),
			SignalKind:       strings.TrimSpace(payload.SignalKind),
			EventExternalID:  strings.TrimSpace(payload.EventExternalID),
			SourceAppID:      strings.TrimSpace(payload.SourceAppID),
			SourceAppName:    strings.TrimSpace(payload.SourceAppName),
			SourceAppDomain:  strings.TrimSpace(payload.SourceAppDomain),
			SourceVendorName: strings.TrimSpace(payload.SourceVendorName),
			SourceCategory:   strings.TrimSpace(payload.SourceCategory),
			ActorExternalID:  strings.TrimSpace(payload.ActorExternalID),
			ActorEmail:       strings.TrimSpace(payload.ActorEmail),
			ActorDisplayName: strings.TrimSpace(payload.ActorDisplayName),
			ObservedAt:       observedAt(record.ObservedAt, payload.ObservedAt),
			Scopes:           payload.Scopes,
			RawJSON:          payloadRaw(payload.ToEnvelope()),
		}}
	default:
		return fmt.Errorf("unsupported okta discovery evidence kind %q", payload.Kind)
	}
	return discovery.WriteRows(ctx, p.q, params)
}

func observedAt(fallback, preferred time.Time) time.Time {
	if !preferred.IsZero() {
		return preferred.UTC()
	}
	if !fallback.IsZero() {
		return fallback.UTC()
	}
	return time.Now().UTC()
}

func (p *OktaStateProjector) upsertGroupMembership(ctx context.Context, sourceName string, payload records.EntitlementPayload) error {
	permission := strings.TrimSpace(payload.Permission)
	if permission == "" {
		permission = "member"
	}
	_, err := registry.WriteEntitlementRows(ctx, p.q, registry.WriteEntitlementRowsParams{
		SourceKind: "okta",
		SourceName: sourceName,
		RunID:      p.runID,
		Rows: []registry.EntitlementRow{{
			AccountExternalID: strings.TrimSpace(payload.Subject.ExternalID),
			Kind:              "group_membership",
			Resource:          oktaGroupAccountExternalID(payload.Target.ExternalID),
			Permission:        permission,
			RawJSON:           jsonBytes(payload.ToEnvelope()),
		}},
	})
	return err
}

func (p *OktaStateProjector) upsertAppUserAssignment(ctx context.Context, sourceName string, payload records.EntitlementPayload) error {
	_, err := registry.WriteEntitlementRows(ctx, p.q, registry.WriteEntitlementRowsParams{
		SourceKind: "okta",
		SourceName: sourceName,
		RunID:      p.runID,
		Rows: []registry.EntitlementRow{{
			AccountExternalID: strings.TrimSpace(payload.Subject.ExternalID),
			Kind:              "application_assignment",
			Resource:          strings.TrimSpace(payload.Target.ExternalID),
			Permission:        strings.TrimSpace(payload.Scope),
			RawJSON:           jsonBytes(payload.ToEnvelope()),
		}},
	})
	return err
}

func (p *OktaStateProjector) upsertAppGroupAssignment(ctx context.Context, sourceName string, payload records.EntitlementPayload) error {
	_, err := registry.WriteEntitlementRows(ctx, p.q, registry.WriteEntitlementRowsParams{
		SourceKind: "okta",
		SourceName: sourceName,
		RunID:      p.runID,
		Rows: []registry.EntitlementRow{{
			AccountExternalID: oktaGroupAccountExternalID(payload.Subject.ExternalID),
			Kind:              "application_assignment",
			Resource:          strings.TrimSpace(payload.Target.ExternalID),
			Permission:        strconv.Itoa(payload.Priority),
			RawJSON:           jsonBytes(payload.ToEnvelope()),
		}},
	})
	return err
}

func (p *OktaStateProjector) upsertGroupAccount(ctx context.Context, sourceName string, payload records.GroupPayload) error {
	display := strings.TrimSpace(payload.DisplayName)
	if display == "" {
		display = strings.TrimSpace(payload.ExternalID)
	}
	return p.upsertAccount(ctx, sourceName, registry.SourceAccountRow{
		ExternalID:     oktaGroupAccountExternalID(payload.ExternalID),
		DisplayName:    display,
		AccountKind:    registry.AccountKindService,
		EntityCategory: registry.EntityCategoryGroup,
		RawJSON:        registry.WithEntityCategory(payloadRaw(payload.ToEnvelope()), registry.EntityCategoryGroup),
	})
}

func (p *OktaStateProjector) upsertAccount(ctx context.Context, sourceName string, row registry.SourceAccountRow) error {
	_, err := registry.WriteSourceAccountRows(ctx, p.q, registry.WriteSourceAccountRowsParams{
		SourceKind: "okta",
		SourceName: sourceName,
		RunID:      p.runID,
		Rows:       []registry.SourceAccountRow{row},
	})
	return err
}

func payloadRaw(envelope records.ResourceEnvelope) []byte {
	if len(envelope.Raw) > 0 {
		return jsonBytes(envelope.Raw)
	}
	return jsonBytes(envelope)
}

func jsonBytes(value any) []byte {
	if value == nil {
		return []byte("{}")
	}
	b, err := json.Marshal(value)
	if err != nil || len(b) == 0 {
		return []byte("{}")
	}
	return b
}

func stringAttr(attrs map[string]any, key, fallback string) string {
	if attrs == nil {
		return fallback
	}
	if v, ok := attrs[key].(string); ok && strings.TrimSpace(v) != "" {
		return strings.TrimSpace(v)
	}
	return fallback
}

func timestamptzAttr(attrs map[string]any, key string) pgtype.Timestamptz {
	if attrs == nil {
		return pgtype.Timestamptz{}
	}
	switch v := attrs[key].(type) {
	case time.Time:
		if !v.IsZero() {
			return pgtype.Timestamptz{Time: v.UTC(), Valid: true}
		}
	case *time.Time:
		if v != nil && !v.IsZero() {
			return pgtype.Timestamptz{Time: v.UTC(), Valid: true}
		}
	case string:
		if parsed, err := time.Parse(time.RFC3339, strings.TrimSpace(v)); err == nil {
			return pgtype.Timestamptz{Time: parsed.UTC(), Valid: true}
		}
	}
	return pgtype.Timestamptz{}
}

func oktaGroupAccountExternalID(groupID string) string {
	groupID = strings.TrimSpace(groupID)
	if groupID == "" {
		return ""
	}
	if strings.HasPrefix(groupID, "group:") {
		return groupID
	}
	return "group:" + groupID
}
