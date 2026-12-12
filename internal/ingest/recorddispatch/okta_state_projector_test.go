package recorddispatch

import (
	"context"
	"testing"
	"time"

	"github.com/golang-migrate/migrate/v4"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-sspm/open-sspm/internal/connectors/registry"
	"github.com/open-sspm/open-sspm/internal/db/gen"
	"github.com/open-sspm/open-sspm/internal/records"
	"github.com/open-sspm/open-sspm/internal/testdb"
)

func TestOktaStateProjectorProjectsNamedOktaTargets(t *testing.T) {
	testdb.WithDatabase(t, testdb.Options{NamePrefix: "okta_state_projector"}, func(ctx context.Context, pool *pgxpool.Pool, migrator *migrate.Migrate) {
		testdb.MigrateUp(t, migrator)
		q := gen.New(pool)
		source := records.SourceRef{Kind: "okta", Name: "example.okta.com"}
		dispatcher := newOktaTestDispatcher(t, ctx, q, source.Name)
		observedAt := time.Date(2026, time.May, 20, 12, 0, 0, 0, time.UTC)

		upsertStates(t, ctx, dispatcher,
			records.StateUpsert{
				Source:         source,
				Resource:       records.ResourceIdentity,
				Key:            "00u1",
				DedupeKeyValue: "state:identity:00u1",
				Payload: records.IdentityPayload{
					ExternalID:  "00u1",
					Email:       "alice@example.com",
					DisplayName: "Alice",
					Status:      "ACTIVE",
					ProviderAttrs: map[string]any{
						"account_kind":    registry.AccountKindHuman,
						"entity_category": registry.EntityCategoryUser,
					},
				},
			},
			records.StateUpsert{
				Source:         source,
				Resource:       records.ResourceGroup,
				Key:            "00g1",
				DedupeKeyValue: "state:group:00g1",
				Payload:        records.GroupPayload{ExternalID: "00g1", DisplayName: "Engineering", Type: "OKTA_GROUP"},
			},
			records.StateUpsert{
				Source:         source,
				Resource:       records.ResourceApplication,
				Key:            "0oa1",
				DedupeKeyValue: "state:app:0oa1",
				Payload:        records.ApplicationPayload{ExternalID: "0oa1", DisplayName: "Payroll", Name: "payroll", Status: "ACTIVE", SignOnMode: "SAML_2_0"},
			},
			records.StateUpsert{
				Source:         source,
				Resource:       records.ResourceEntitlement,
				Key:            "group_membership:00u1:00g1",
				DedupeKeyValue: "state:entitlement:group_membership:00u1:00g1",
				Payload: records.EntitlementPayload{
					ExternalID: "group_membership:00u1:00g1",
					Kind:       records.EntitlementKindOktaGroupMembership,
					Subject:    records.ResourceRef{Resource: records.ResourceIdentity, ExternalID: "00u1"},
					Target:     records.ResourceRef{Resource: records.ResourceGroup, ExternalID: "00g1", DisplayName: "Engineering"},
					Permission: "member",
				},
			},
			records.StateUpsert{
				Source:         source,
				Resource:       records.ResourceEntitlement,
				Key:            "00u1:0oa1",
				DedupeKeyValue: "state:entitlement:00u1:0oa1",
				Payload: records.EntitlementPayload{
					ExternalID: "00u1:0oa1",
					Kind:       records.EntitlementKindOktaAppUserAssignment,
					Subject:    records.ResourceRef{Resource: records.ResourceIdentity, ExternalID: "00u1"},
					Target:     records.ResourceRef{Resource: records.ResourceApplication, ExternalID: "0oa1", DisplayName: "Payroll"},
					Scope:      "USER",
					Profile:    map[string]any{"appUserName": "alice.payroll"},
				},
			},
			records.StateUpsert{
				Source:         source,
				Resource:       records.ResourceDiscoveryEvidence,
				Key:            "source:0oa1",
				DedupeKeyValue: "state:discovery:source:0oa1",
				ObservedAt:     observedAt,
				Payload: records.DiscoveryEvidencePayload{
					ExternalID:       "source:0oa1",
					Kind:             records.DiscoveryEvidenceKindSource,
					CanonicalKey:     "okta_app:example.okta.com:0oa1",
					SourceAppID:      "0oa1",
					SourceAppName:    "Payroll",
					SourceAppDomain:  "payroll.example.com",
					SourceVendorName: "Payroll",
					SourceCategory:   "finance",
					ObservedAt:       observedAt,
				},
			},
			records.StateUpsert{
				Source:         source,
				Resource:       records.ResourceDiscoveryEvidence,
				Key:            "event:idp_sso:evt1",
				DedupeKeyValue: "state:discovery:event:evt1",
				ObservedAt:     observedAt,
				Payload: records.DiscoveryEvidencePayload{
					ExternalID:       "event:idp_sso:evt1",
					Kind:             records.DiscoveryEvidenceKindEvent,
					CanonicalKey:     "okta_app:example.okta.com:0oa1",
					SignalKind:       "idp_sso",
					EventExternalID:  "evt1",
					SourceAppID:      "0oa1",
					SourceAppName:    "Payroll",
					SourceAppDomain:  "payroll.example.com",
					ActorExternalID:  "00u1",
					ActorEmail:       "alice@example.com",
					ActorDisplayName: "Alice",
					ObservedAt:       observedAt,
					Raw:              map[string]any{"uuid": "evt1"},
				},
			},
		)

		completeSnapshots(t, ctx, dispatcher, source, true, true, "snapshot_complete:",
			records.ResourceIdentity,
			records.ResourceGroup,
			records.ResourceApplication,
			records.ResourceEntitlement,
			records.ResourceDiscoveryEvidence,
		)

		assertActiveOktaAccounts(t, ctx, pool, source.Name, 2)
		assertCount(t, ctx, pool, "okta_groups", `SELECT count(*) FROM okta_groups WHERE expired_at IS NULL AND last_observed_run_id IS NOT NULL`, 1)
		assertCount(t, ctx, pool, "okta_apps", `SELECT count(*) FROM okta_apps WHERE expired_at IS NULL AND last_observed_run_id IS NOT NULL`, 1)
		assertCount(t, ctx, pool, "entitlements", `SELECT count(*) FROM entitlements e JOIN accounts a ON a.id = e.app_user_id WHERE a.source_kind = 'okta' AND a.source_name = $1 AND e.expired_at IS NULL AND e.last_observed_run_id IS NOT NULL`, 2, source.Name)
		assertCount(t, ctx, pool, "group membership entitlements", `
			SELECT count(*) FROM entitlements e JOIN accounts a ON a.id = e.app_user_id
			WHERE a.source_kind = 'okta' AND a.source_name = $1 AND a.external_id = '00u1'
			  AND e.kind = 'group_membership' AND e.resource = 'group:00g1' AND e.permission = 'member'
			  AND e.expired_at IS NULL AND e.last_observed_run_id IS NOT NULL
		`, 1, source.Name)
		assertCount(t, ctx, pool, "app assignment entitlements", `
			SELECT count(*) FROM entitlements e JOIN accounts a ON a.id = e.app_user_id
			WHERE a.source_kind = 'okta' AND a.source_name = $1 AND a.external_id = '00u1'
			  AND e.kind = 'application_assignment' AND e.resource = '0oa1' AND e.permission = 'USER'
			  AND e.raw_json #>> '{attributes,target,display_name}' = 'Payroll'
			  AND e.raw_json #>> '{attributes,profile,appUserName}' = 'alice.payroll'
			  AND e.expired_at IS NULL AND e.last_observed_run_id IS NOT NULL
		`, 1, source.Name)
		assertCount(t, ctx, pool, "saas_app_sources", `SELECT count(*) FROM saas_app_sources WHERE source_kind = 'okta' AND source_name = $1 AND expired_at IS NULL AND last_observed_run_id IS NOT NULL`, 1, source.Name)
		assertCount(t, ctx, pool, "saas_app_events", `SELECT count(*) FROM saas_app_events WHERE source_kind = 'okta' AND source_name = $1 AND expired_at IS NULL AND last_observed_run_id IS NOT NULL`, 1, source.Name)
	})
}

func TestOktaStateProjectorSnapshotExpirationRequiresCompleteExpireAbsent(t *testing.T) {
	testdb.WithDatabase(t, testdb.Options{NamePrefix: "okta_snapshot_contract"}, func(ctx context.Context, pool *pgxpool.Pool, migrator *migrate.Migrate) {
		testdb.MigrateUp(t, migrator)
		q := gen.New(pool)
		source := records.SourceRef{Kind: "okta", Name: "example.okta.com"}

		dispatcher1 := newOktaTestDispatcher(t, ctx, q, source.Name)
		upsertStates(t, ctx, dispatcher1, identityState(source, "00u-old"))
		completeSnapshots(t, ctx, dispatcher1, source, true, true, "snapshot_complete:run1:", records.ResourceIdentity)

		dispatcher2 := newOktaTestDispatcher(t, ctx, q, source.Name)
		if err := dispatcher2.BeginSnapshot(ctx, records.SnapshotBegin{
			Source:         source,
			Resource:       records.ResourceIdentity,
			Scope:          records.FullScope{Resource: records.ResourceIdentity},
			StartedAt:      time.Now(),
			DedupeKeyValue: "snapshot_begin:identity:run2",
		}); err != nil {
			t.Fatalf("BeginSnapshot() err = %v", err)
		}
		assertActiveOktaAccounts(t, ctx, pool, source.Name, 1)

		completeSnapshots(t, ctx, dispatcher2, source, false, true, "snapshot_complete:false:", records.ResourceIdentity)
		assertActiveOktaAccounts(t, ctx, pool, source.Name, 1)

		completeSnapshots(t, ctx, dispatcher2, source, true, false, "snapshot_complete:no_expire:", records.ResourceIdentity)
		assertActiveOktaAccounts(t, ctx, pool, source.Name, 1)

		completeSnapshots(t, ctx, dispatcher2, source, true, true, "snapshot_complete:expire:", records.ResourceIdentity)
		assertActiveOktaAccounts(t, ctx, pool, source.Name, 0)
	})
}

func TestOktaStateProjectorExpiresStaleDiscoveryEvidenceOnCompleteExpireAbsent(t *testing.T) {
	testdb.WithDatabase(t, testdb.Options{NamePrefix: "okta_state_expire"}, func(ctx context.Context, pool *pgxpool.Pool, migrator *migrate.Migrate) {
		testdb.MigrateUp(t, migrator)
		q := gen.New(pool)
		source := records.SourceRef{Kind: "okta", Name: "example.okta.com"}
		staleObservedAt := time.Now().Add(-45 * 24 * time.Hour).UTC()

		dispatcher1 := newOktaTestDispatcher(t, ctx, q, source.Name)
		upsertStates(t, ctx, dispatcher1,
			records.StateUpsert{
				Source:         source,
				Resource:       records.ResourceDiscoveryEvidence,
				Key:            "source:0oa-stale",
				DedupeKeyValue: "state:discovery:source:0oa-stale",
				ObservedAt:     staleObservedAt,
				Payload: records.DiscoveryEvidencePayload{
					ExternalID:      "source:0oa-stale",
					Kind:            records.DiscoveryEvidenceKindSource,
					CanonicalKey:    "okta_app:example.okta.com:0oa-stale",
					SourceAppID:     "0oa-stale",
					SourceAppName:   "Stale app",
					SourceAppDomain: "stale.example.com",
					ObservedAt:      staleObservedAt,
				},
			},
			records.StateUpsert{
				Source:         source,
				Resource:       records.ResourceDiscoveryEvidence,
				Key:            "event:idp_sso:evt-stale",
				DedupeKeyValue: "state:discovery:event:evt-stale",
				ObservedAt:     staleObservedAt,
				Payload: records.DiscoveryEvidencePayload{
					ExternalID:      "event:idp_sso:evt-stale",
					Kind:            records.DiscoveryEvidenceKindEvent,
					CanonicalKey:    "okta_app:example.okta.com:0oa-stale",
					SignalKind:      "idp_sso",
					EventExternalID: "evt-stale",
					SourceAppID:     "0oa-stale",
					SourceAppName:   "Stale app",
					ObservedAt:      staleObservedAt,
				},
			},
		)
		completeSnapshots(t, ctx, dispatcher1, source, true, false, "snapshot_complete:seed:", records.ResourceDiscoveryEvidence)

		if _, err := pool.Exec(ctx, `UPDATE saas_app_sources SET last_observed_at = $1 WHERE source_kind = 'okta' AND source_name = $2`, staleObservedAt, source.Name); err != nil {
			t.Fatalf("age saas_app_sources err = %v", err)
		}
		const activeSourcesSQL = `SELECT count(*) FROM saas_app_sources WHERE source_kind = 'okta' AND source_name = $1 AND expired_at IS NULL AND last_observed_run_id IS NOT NULL`
		const activeEventsSQL = `SELECT count(*) FROM saas_app_events WHERE source_kind = 'okta' AND source_name = $1 AND expired_at IS NULL AND last_observed_run_id IS NOT NULL`
		assertCount(t, ctx, pool, "active discovery sources before expiration", activeSourcesSQL, 1, source.Name)
		assertCount(t, ctx, pool, "active discovery events before expiration", activeEventsSQL, 1, source.Name)

		dispatcher2 := newOktaTestDispatcher(t, ctx, q, source.Name)
		completeSnapshots(t, ctx, dispatcher2, source, true, true, "snapshot_complete:expire:", records.ResourceDiscoveryEvidence)
		assertCount(t, ctx, pool, "active discovery sources after expiration", activeSourcesSQL, 0, source.Name)
		assertCount(t, ctx, pool, "active discovery events after expiration", activeEventsSQL, 0, source.Name)
	})
}

func TestOktaStateProjectorSnapshotExpirationIsScopedToSource(t *testing.T) {
	testdb.WithDatabase(t, testdb.Options{NamePrefix: "okta_snapshot_source_scope"}, func(ctx context.Context, pool *pgxpool.Pool, migrator *migrate.Migrate) {
		testdb.MigrateUp(t, migrator)
		q := gen.New(pool)
		sourceA := records.SourceRef{Kind: "okta", Name: "a.okta.com"}
		sourceB := records.SourceRef{Kind: "okta", Name: "b.okta.com"}
		const sharedAppID = "0oa-shared"

		seedOktaStateSlice(t, ctx, q, sourceA, "a", sharedAppID)
		seedOktaStateSlice(t, ctx, q, sourceB, "b", sharedAppID)
		assertCount(t, ctx, pool, "shared apps across both sources before refresh", `
			SELECT count(*) FROM okta_apps
			WHERE external_id = $1 AND expired_at IS NULL AND last_observed_run_id IS NOT NULL
		`, 2, sharedAppID)

		dispatcher := newOktaTestDispatcher(t, ctx, q, sourceA.Name)
		upsertStates(t, ctx, dispatcher, identityState(sourceA, "00u-a-new"))
		completeSnapshots(t, ctx, dispatcher, sourceA, true, true, "snapshot_complete:source_a:",
			records.ResourceIdentity,
			records.ResourceGroup,
			records.ResourceApplication,
			records.ResourceEntitlement,
		)

		assertActiveOktaAccounts(t, ctx, pool, sourceA.Name, 1)
		assertActiveOktaAccounts(t, ctx, pool, sourceB.Name, 2)
		const activeEntitlementsSQL = `
			SELECT count(*) FROM entitlements e JOIN accounts a ON a.id = e.app_user_id
			WHERE a.source_kind = 'okta' AND a.source_name = $1 AND e.expired_at IS NULL
		`
		assertCount(t, ctx, pool, "sourceA generic entitlements", activeEntitlementsSQL, 0, sourceA.Name)
		assertCount(t, ctx, pool, "sourceB generic entitlements", activeEntitlementsSQL, 1, sourceB.Name)
		assertCount(t, ctx, pool, "sourceA active okta apps", `SELECT count(*) FROM okta_apps WHERE source_name = $1 AND external_id = $2 AND expired_at IS NULL`, 0, sourceA.Name, sharedAppID)
		assertCount(t, ctx, pool, "sourceB active okta apps", `SELECT count(*) FROM okta_apps WHERE source_name = $1 AND external_id = $2 AND expired_at IS NULL`, 1, sourceB.Name, sharedAppID)
		assertCount(t, ctx, pool, "active okta apps", `SELECT count(*) FROM okta_apps WHERE expired_at IS NULL`, 1)
		assertCount(t, ctx, pool, "sourceA active okta groups", `SELECT count(*) FROM okta_groups WHERE source_name = $1 AND expired_at IS NULL`, 0, sourceA.Name)
		assertCount(t, ctx, pool, "sourceB active okta groups", `SELECT count(*) FROM okta_groups WHERE source_name = $1 AND expired_at IS NULL`, 1, sourceB.Name)
	})
}

func TestOktaStateProjectorAppGroupAssignmentDoesNotClobberGroup(t *testing.T) {
	testdb.WithDatabase(t, testdb.Options{NamePrefix: "okta_app_group_assignment_group"}, func(ctx context.Context, pool *pgxpool.Pool, migrator *migrate.Migrate) {
		testdb.MigrateUp(t, migrator)
		q := gen.New(pool)
		source := records.SourceRef{Kind: "okta", Name: "example.okta.com"}
		dispatcher := newOktaTestDispatcher(t, ctx, q, source.Name)

		upsertStates(t, ctx, dispatcher,
			records.StateUpsert{
				Source:         source,
				Resource:       records.ResourceGroup,
				Key:            "00g1",
				DedupeKeyValue: "state:group:00g1",
				Payload:        records.GroupPayload{ExternalID: "00g1", DisplayName: "Engineering", Type: "OKTA_GROUP", Raw: map[string]any{"kind": "group"}},
			},
			appState(source, "0oa1"),
			records.StateUpsert{
				Source:         source,
				Resource:       records.ResourceEntitlement,
				Key:            "00g1:0oa1",
				DedupeKeyValue: "state:entitlement:00g1:0oa1",
				Payload: records.EntitlementPayload{
					ExternalID: "00g1:0oa1",
					Kind:       records.EntitlementKindOktaAppGroupAssignment,
					Subject:    records.ResourceRef{Resource: records.ResourceGroup, ExternalID: "00g1", DisplayName: "Engineering"},
					Target:     records.ResourceRef{Resource: records.ResourceApplication, ExternalID: "0oa1", DisplayName: "App 0oa1"},
					Priority:   1,
					Raw:        map[string]any{"kind": "assignment"},
				},
			},
		)

		var groupType, rawKind string
		if err := pool.QueryRow(ctx, `
			SELECT type, raw_json->>'kind' FROM okta_groups
			WHERE source_kind = 'okta' AND source_name = $1 AND external_id = '00g1'
		`, source.Name).Scan(&groupType, &rawKind); err != nil {
			t.Fatalf("query group err = %v", err)
		}
		if groupType != "OKTA_GROUP" || rawKind != "group" {
			t.Fatalf("group type/raw = %q/%q, want OKTA_GROUP/group", groupType, rawKind)
		}
	})
}

func newOktaTestDispatcher(t *testing.T, ctx context.Context, q *gen.Queries, sourceName string) *Dispatcher {
	t.Helper()
	runID, err := registry.StartSyncRun(ctx, q, "okta", sourceName)
	if err != nil {
		t.Fatalf("StartSyncRun(%s) err = %v", sourceName, err)
	}
	return NewDispatcher(nil, NewOktaStateProjector(q, runID))
}

func upsertStates(t *testing.T, ctx context.Context, dispatcher *Dispatcher, upserts ...records.StateUpsert) {
	t.Helper()
	for _, u := range upserts {
		if err := dispatcher.UpsertState(ctx, u); err != nil {
			t.Fatalf("UpsertState(%s/%s) err = %v", u.Resource, u.Key, err)
		}
	}
}

func completeSnapshots(t *testing.T, ctx context.Context, dispatcher *Dispatcher, source records.SourceRef, complete, expireAbsent bool, dedupePrefix string, resources ...records.ResourceName) {
	t.Helper()
	for _, resource := range resources {
		if err := dispatcher.CompleteSnapshot(ctx, records.SnapshotComplete{
			Source:         source,
			Resource:       resource,
			Scope:          records.FullScope{Resource: resource},
			Complete:       complete,
			ExpireAbsent:   expireAbsent,
			DedupeKeyValue: dedupePrefix + string(resource),
		}); err != nil {
			t.Fatalf("CompleteSnapshot(%s) err = %v", resource, err)
		}
	}
}

func seedOktaStateSlice(t *testing.T, ctx context.Context, q *gen.Queries, source records.SourceRef, suffix, appID string) {
	t.Helper()
	dispatcher := newOktaTestDispatcher(t, ctx, q, source.Name)
	groupID := "00g-" + suffix
	userID := "00u-" + suffix

	upsertStates(t, ctx, dispatcher,
		identityState(source, userID),
		groupState(source, groupID),
		appState(source, appID),
		appAssignmentState(source, userID, appID),
	)
	completeSnapshots(t, ctx, dispatcher, source, true, true, "snapshot_complete:seed:"+suffix+":",
		records.ResourceIdentity,
		records.ResourceGroup,
		records.ResourceApplication,
		records.ResourceEntitlement,
	)
}

func identityState(source records.SourceRef, externalID string) records.StateUpsert {
	return records.StateUpsert{
		Source:         source,
		Resource:       records.ResourceIdentity,
		Key:            externalID,
		DedupeKeyValue: "state:identity:" + externalID,
		Payload:        records.IdentityPayload{ExternalID: externalID, Email: externalID + "@example.com"},
	}
}

func groupState(source records.SourceRef, externalID string) records.StateUpsert {
	return records.StateUpsert{
		Source:         source,
		Resource:       records.ResourceGroup,
		Key:            externalID,
		DedupeKeyValue: "state:group:" + externalID,
		Payload:        records.GroupPayload{ExternalID: externalID, DisplayName: "Group " + externalID},
	}
}

func appState(source records.SourceRef, externalID string) records.StateUpsert {
	return records.StateUpsert{
		Source:         source,
		Resource:       records.ResourceApplication,
		Key:            externalID,
		DedupeKeyValue: "state:app:" + externalID,
		Payload:        records.ApplicationPayload{ExternalID: externalID, DisplayName: "App " + externalID, Status: "ACTIVE"},
	}
}

func appAssignmentState(source records.SourceRef, userID, appID string) records.StateUpsert {
	return records.StateUpsert{
		Source:         source,
		Resource:       records.ResourceEntitlement,
		Key:            userID + ":" + appID,
		DedupeKeyValue: "state:entitlement:" + userID + ":" + appID,
		Payload: records.EntitlementPayload{
			ExternalID: userID + ":" + appID,
			Kind:       records.EntitlementKindOktaAppUserAssignment,
			Subject:    records.ResourceRef{Resource: records.ResourceIdentity, ExternalID: userID},
			Target:     records.ResourceRef{Resource: records.ResourceApplication, ExternalID: appID, DisplayName: "App " + appID},
			Scope:      "USER",
		},
	}
}

func assertActiveOktaAccounts(t *testing.T, ctx context.Context, pool *pgxpool.Pool, sourceName string, want int) {
	t.Helper()
	assertCount(t, ctx, pool, "active okta accounts", `SELECT count(*) FROM accounts WHERE source_kind = 'okta' AND source_name = $1 AND expired_at IS NULL AND last_observed_run_id IS NOT NULL`, want, sourceName)
}

func assertCount(t *testing.T, ctx context.Context, pool *pgxpool.Pool, label, query string, want int, args ...any) {
	t.Helper()
	var got int
	if err := pool.QueryRow(ctx, query, args...).Scan(&got); err != nil {
		t.Fatalf("%s count query err = %v", label, err)
	}
	if got != want {
		t.Fatalf("%s count = %d, want %d", label, got, want)
	}
}
