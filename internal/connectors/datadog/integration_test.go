package datadog

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/golang-migrate/migrate/v4"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-sspm/open-sspm/internal/connectors/registry"
	"github.com/open-sspm/open-sspm/internal/db/gen"
	"github.com/open-sspm/open-sspm/internal/tail"
	"github.com/open-sspm/open-sspm/internal/testdb"
)

type stubDatadogAdapter struct {
	accounts            []Account
	roles               []Role
	auditEvents         []AuditEvent
	roleMembersByRoleID map[string][]string
	listAccountsErr     error
	listRolesErr        error
	listAuditEventsErr  error
	listRoleMembersErr  map[string]error
}

func (a stubDatadogAdapter) ListAccounts(context.Context) ([]Account, error) {
	return a.accounts, a.listAccountsErr
}

func (a stubDatadogAdapter) ListRoles(context.Context) ([]Role, error) {
	return a.roles, a.listRolesErr
}

func (a stubDatadogAdapter) ListRoleMembers(_ context.Context, roleID string) ([]string, error) {
	if err := a.listRoleMembersErr[roleID]; err != nil {
		return nil, err
	}
	return a.roleMembersByRoleID[roleID], nil
}

func (a stubDatadogAdapter) ListAuditEvents(context.Context, time.Time) ([]AuditEvent, error) {
	return a.auditEvents, a.listAuditEventsErr
}

func TestDatadogIntegrationRunWritesAccountsEntitlementsAndPreservesLinks(t *testing.T) {
	t.Parallel()

	withDatadogTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries) {
		seedRunID, err := registry.StartSyncRun(ctx, q, "seed", "seed")
		if err != nil {
			t.Fatalf("StartSyncRun(seed): %v", err)
		}

		var existingAccountID int64
		if err := pool.QueryRow(ctx, `
			INSERT INTO accounts (
				source_kind, source_name, external_id, email, display_name, status, account_kind, entity_category,
				raw_json, seen_in_run_id, seen_at, last_observed_run_id, last_observed_at, updated_at
			)
			VALUES (
				'datadog', 'datadoghq.com', 'u-1', 'reference@example.com', 'Reference Name', 'Inactive', 'human', 'user',
				'{"user_name":"Reference Name","status":"Inactive"}'::jsonb, $1, now(), $1, now(), now()
			)
			RETURNING id
		`, seedRunID).Scan(&existingAccountID); err != nil {
			t.Fatalf("insert existing datadog account: %v", err)
		}

		var identityID int64
		if err := pool.QueryRow(ctx, `
			INSERT INTO identities (kind, display_name, primary_email, created_at, updated_at)
			VALUES ('human', 'Alice Identity', 'alice@example.com', now(), now())
			RETURNING id
		`).Scan(&identityID); err != nil {
			t.Fatalf("insert identity: %v", err)
		}
		if _, err := pool.Exec(ctx, `
			INSERT INTO identity_accounts (identity_id, account_id, link_reason, confidence, created_at, updated_at)
			VALUES ($1, $2, 'seed', 1.0, now(), now())
		`, identityID, existingAccountID); err != nil {
			t.Fatalf("insert identity account link: %v", err)
		}
		if _, err := pool.Exec(ctx, `
			INSERT INTO entitlements (
				app_user_id, kind, resource, permission, raw_json,
				seen_in_run_id, seen_at, last_observed_run_id, last_observed_at, updated_at
			)
			VALUES (
				$1, 'datadog_role', 'datadog_role:admin', 'member',
				'{"role_id":"admin","role_name":"Reference Admin"}'::jsonb, $2, now(), $2, now(), now()
			)
		`, existingAccountID, seedRunID); err != nil {
			t.Fatalf("insert reference entitlement: %v", err)
		}

		adapter := stubDatadogAdapter{
			accounts: []Account{
				{
					ExternalID:     "u-1",
					Email:          "alice@example.com",
					DisplayName:    "Alice Example",
					Status:         "Active",
					AccountKind:    registry.AccountKindHuman,
					EntityCategory: registry.EntityCategoryUser,
					RawJSON:        []byte(`{"user_name":"Alice Example","status":"Active"}`),
				},
				{
					ExternalID:     "service_account:sa-1",
					Email:          "ci@example.com",
					DisplayName:    "CI Service Account",
					Status:         "Active",
					AccountKind:    registry.AccountKindService,
					EntityCategory: registry.EntityCategoryServiceAccount,
					RawJSON:        []byte(`{"name":"CI Service Account","email":"ci@example.com","status":"Active"}`),
				},
			},
			roles:               []Role{{ID: "admin", Name: "Admin", RawJSON: []byte(`{"name":"Admin"}`)}},
			roleMembersByRoleID: map[string][]string{"admin": {"u-1", "service_account:sa-1"}},
		}

		integration := NewDatadogIntegration(adapter, "datadoghq.com", 2)
		if err := integration.Run(ctx, q, pool, func(registry.Event) {}, registry.RunModeFull); err != nil {
			t.Fatalf("Run(): %v", err)
		}

		rows, err := q.ListSourceAccountsPageBySourceAndQueryWithEntitlementCounts(ctx, gen.ListSourceAccountsPageBySourceAndQueryWithEntitlementCountsParams{
			SourceKind: "datadog",
			SourceName: "datadoghq.com",
			PageLimit:  20,
		})
		if err != nil {
			t.Fatalf("ListSourceAccountsPageBySourceAndQueryWithEntitlementCounts(): %v", err)
		}
		if len(rows) != 3 {
			t.Fatalf("len(rows) = %d, want 3", len(rows))
		}

		byExternalID := make(map[string]gen.ListSourceAccountsPageBySourceAndQueryWithEntitlementCountsRow, len(rows))
		for _, row := range rows {
			byExternalID[row.ExternalID] = row
		}

		user := byExternalID["u-1"]
		if user.ID != existingAccountID || user.Email != "alice@example.com" || user.DisplayName != "Alice Example" ||
			user.Status != "Active" || user.EntityCategory != registry.EntityCategoryUser {
			t.Fatalf("unexpected user row: %+v (want id=%d)", user, existingAccountID)
		}

		link, err := q.GetIdentityAccountLinkByAccountID(ctx, existingAccountID)
		if err != nil {
			t.Fatalf("GetIdentityAccountLinkByAccountID(): %v", err)
		}
		if link.IdentityID != identityID || link.AccountID != existingAccountID {
			t.Fatalf("link = (%d, %d), want (%d, %d)", link.IdentityID, link.AccountID, identityID, existingAccountID)
		}

		serviceAccount := byExternalID["service_account:sa-1"]
		if serviceAccount.EntityCategory != registry.EntityCategoryServiceAccount || serviceAccount.AccountKind != registry.AccountKindService {
			t.Fatalf("unexpected service account row: %+v", serviceAccount)
		}
		if role := byExternalID["role:admin"]; role.EntityCategory != registry.EntityCategoryRole {
			t.Fatalf("role entity category = %q, want %q", role.EntityCategory, registry.EntityCategoryRole)
		}

		accountIDs := []int64{user.ID, serviceAccount.ID}
		ents, err := q.ListEntitlementsForAccountIDs(ctx, accountIDs)
		if err != nil {
			t.Fatalf("ListEntitlementsForAccountIDs(): %v", err)
		}
		if len(ents) != 2 {
			t.Fatalf("len(ents) = %d, want 2", len(ents))
		}
		entByAccountID := make(map[int64]gen.ListEntitlementsForAccountIDsRow, len(ents))
		for _, ent := range ents {
			entByAccountID[ent.AccountID] = ent
		}
		for _, accountID := range accountIDs {
			ent := entByAccountID[accountID]
			if ent.Kind != "datadog_role" || ent.Resource != "datadog_role:admin" {
				t.Fatalf("unexpected entitlement: %+v", ent)
			}
			var payload map[string]string
			if err := json.Unmarshal(ent.RawJson, &payload); err != nil {
				t.Fatalf("json.Unmarshal(ent.RawJson): %v", err)
			}
			if payload["role_id"] != "admin" || payload["role_name"] != "Admin" {
				t.Fatalf("unexpected entitlement payload: %#v", payload)
			}
		}

		recentRuns, err := q.ListRecentFinishedSyncRunsBySource(ctx, gen.ListRecentFinishedSyncRunsBySourceParams{
			SourceKind: "datadog",
			SourceName: "datadoghq.com",
			RunMode:    string(registry.RunModeFull),
			Limit:      1,
		})
		if err != nil {
			t.Fatalf("ListRecentFinishedSyncRunsBySource(): %v", err)
		}
		if len(recentRuns) != 1 || recentRuns[0].Status != "success" {
			t.Fatalf("recentRuns = %#v, want one successful run", recentRuns)
		}
	})
}

func TestDatadogIntegrationRunFailsWhenRoleMemberFetchFails(t *testing.T) {
	t.Parallel()

	withDatadogTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries) {
		adapter := stubDatadogAdapter{
			accounts: []Account{{
				ExternalID:     "u-1",
				Email:          "alice@example.com",
				DisplayName:    "alice@example.com",
				Status:         "Active",
				AccountKind:    registry.AccountKindHuman,
				EntityCategory: registry.EntityCategoryUser,
				RawJSON:        []byte(`{"user_name":"alice@example.com","status":"Active"}`),
			}},
			roles:              []Role{{ID: "admin", Name: "Admin", RawJSON: []byte(`{"name":"Admin"}`)}},
			listRoleMembersErr: map[string]error{"admin": errors.New("boom")},
		}

		integration := NewDatadogIntegration(adapter, "datadoghq.com", 1)
		if err := integration.Run(ctx, q, pool, func(registry.Event) {}, registry.RunModeFull); err == nil {
			t.Fatalf("Run() error = nil, want non-nil")
		}

		var activeAccountCount int
		if err := pool.QueryRow(ctx, `
			SELECT count(*)
			FROM accounts
			WHERE source_kind = 'datadog'
			  AND source_name = 'datadoghq.com'
			  AND expired_at IS NULL
			  AND last_observed_run_id IS NOT NULL
		`).Scan(&activeAccountCount); err != nil {
			t.Fatalf("count active datadog accounts: %v", err)
		}
		if activeAccountCount != 0 {
			t.Fatalf("active datadog accounts = %d, want 0", activeAccountCount)
		}

		recentRuns, err := q.ListRecentFinishedSyncRunsBySource(ctx, gen.ListRecentFinishedSyncRunsBySourceParams{
			SourceKind: "datadog",
			SourceName: "datadoghq.com",
			RunMode:    string(registry.RunModeFull),
			Limit:      1,
		})
		if err != nil {
			t.Fatalf("ListRecentFinishedSyncRunsBySource(): %v", err)
		}
		if len(recentRuns) != 1 || recentRuns[0].Status != registry.SyncStatusError || recentRuns[0].ErrorKind != registry.SyncErrorKindAPI {
			t.Fatalf("recentRuns = %#v, want single API error run", recentRuns)
		}
	})
}

func TestDatadogAuditTailWritesCanonicalEventsAndAdvancesCursor(t *testing.T) {
	withDatadogAuditTailRun(t, func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries, sourceName string, runID int64, occurredAt time.Time, baseEvent AuditEvent) {
		integration := NewDatadogIntegration(stubDatadogAdapter{auditEvents: []AuditEvent{baseEvent, baseEvent}}, sourceName, 1)

		stats, err := tail.TailWatermarkWithCursor(ctx, pool, runID, integration.auditTailSpec())
		if err != nil {
			t.Fatalf("TailWatermarkWithCursor() err = %v", err)
		}
		if stats.Fetched != 2 || stats.Written != 1 || stats.Duplicates != 1 {
			t.Fatalf("tail stats = %+v, want fetched=2 written=1 duplicates=1", stats)
		}

		var eventCount, targetCount int
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM events WHERE source_kind = 'datadog' AND source_name = $1`, sourceName).Scan(&eventCount); err != nil {
			t.Fatalf("count canonical events: %v", err)
		}
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM event_targets`).Scan(&targetCount); err != nil {
			t.Fatalf("count event targets: %v", err)
		}
		if eventCount != 1 || targetCount != 1 {
			t.Fatalf("counts = (events=%d, targets=%d), want (1, 1)", eventCount, targetCount)
		}

		cursor, err := q.GetConnectorCursorState(ctx, gen.GetConnectorCursorStateParams{
			SourceKind: "datadog",
			SourceName: sourceName,
			Resource:   DatadogAuditTailResource,
		})
		if err != nil {
			t.Fatalf("GetConnectorCursorState() err = %v", err)
		}
		if !cursor.Watermark.Valid || !cursor.Watermark.Time.Equal(occurredAt) ||
			!cursor.LastRunID.Valid || cursor.LastRunID.Int64 != runID || cursor.LastProviderEventID != "audit-1" {
			t.Fatalf("unexpected cursor state: %+v", cursor)
		}
	})
}

func TestDatadogAuditTailDoesNotAdvanceCursorAfterPartialWriteFailure(t *testing.T) {
	withDatadogAuditTailRun(t, func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries, sourceName string, runID int64, occurredAt time.Time, baseEvent AuditEvent) {
		good := baseEvent
		good.ID = "audit-good"
		good.RawJSON = []byte(`{"id":"audit-good","attributes":{"message":"role updated"}}`)
		bad := good
		bad.ID = "audit-bad"
		bad.Timestamp = occurredAt.Add(time.Minute)
		bad.RawJSON = []byte(`{`)
		integration := NewDatadogIntegration(stubDatadogAdapter{auditEvents: []AuditEvent{good, bad}}, sourceName, 1)

		stats, err := tail.TailWatermarkWithCursor(ctx, pool, runID, integration.auditTailSpec())
		if err == nil {
			t.Fatalf("TailWatermarkWithCursor() err = nil, want bad raw JSON error")
		}
		if stats.Fetched != 2 || stats.Written != 1 {
			t.Fatalf("tail stats = %+v, want fetched=2 written=1 before failure", stats)
		}

		var eventCount int
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM events WHERE source_kind = 'datadog' AND source_name = $1`, sourceName).Scan(&eventCount); err != nil {
			t.Fatalf("count canonical events: %v", err)
		}
		if eventCount != 1 {
			t.Fatalf("event count = %d, want first event to remain durable", eventCount)
		}

		cursor, err := q.GetConnectorCursorState(ctx, gen.GetConnectorCursorStateParams{
			SourceKind: "datadog",
			SourceName: sourceName,
			Resource:   DatadogAuditTailResource,
		})
		if err != nil {
			t.Fatalf("GetConnectorCursorState() err = %v", err)
		}
		if cursor.Watermark.Valid || cursor.LastSuccessAt.Valid || cursor.LastError == "" {
			t.Fatalf("unexpected failure cursor state: %+v", cursor)
		}
	})
}

func withDatadogAuditTailRun(t *testing.T, fn func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries, sourceName string, runID int64, occurredAt time.Time, baseEvent AuditEvent)) {
	t.Helper()

	withDatadogTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries) {
		sourceName := "datadoghq.com"
		runID, err := registry.StartSyncRunWithMode(ctx, q, "datadog", sourceName, registry.RunModeTail)
		if err != nil {
			t.Fatalf("StartSyncRun() err = %v", err)
		}
		occurredAt := time.Date(2026, time.May, 16, 12, 0, 0, 0, time.UTC)
		baseEvent := AuditEvent{
			ID:         "audit-1",
			Timestamp:  occurredAt,
			Action:     "role.updated",
			Message:    "role updated",
			Service:    "datadog",
			ActorEmail: "alice@example.com",
			ActorName:  "Alice",
			TargetID:   "role-1",
			TargetName: "Admins",
			Attributes: map[string]any{"evt.name": "role.updated"},
			RawJSON:    []byte(`{"id":"audit-1","attributes":{"message":"role updated"}}`),
		}
		fn(ctx, pool, q, sourceName, runID, occurredAt, baseEvent)
	})
}

func withDatadogTestDatabase(t *testing.T, fn func(context.Context, *pgxpool.Pool, *gen.Queries)) {
	t.Helper()

	testdb.WithDatabase(t, testdb.Options{
		DatabaseURLVars: []string{"TEST_DATABASE_URL"},
		NamePrefix:      "test_datadog",
		Timeout:         90 * time.Second,
	}, func(ctx context.Context, pool *pgxpool.Pool, migrator *migrate.Migrate) {
		testdb.MigrateUp(t, migrator)
		fn(ctx, pool, gen.New(pool))
	})
}
