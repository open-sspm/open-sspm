package gen

import (
	"context"
	"slices"
	"testing"

	"github.com/golang-migrate/migrate/v4"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-sspm/open-sspm/internal/testdb"
)

func TestGenericAccountQueriesFilterEntityCategory(t *testing.T) {
	t.Parallel()

	withEntityCategoryTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *Queries) {
		runID := insertSyncRun(t, ctx, pool, "seed", "seed")

		datadogLinkedID := insertAccount(t, ctx, pool, runID, accountSeed{SourceKind: "datadog", SourceName: "datadoghq.com", ExternalID: "dd-user-1", Email: "dd.user1@example.com", DisplayName: "Datadog User 1", Status: "active", AccountKind: "human", EntityCategory: "user", RawJSON: `{"status":"active"}`})
		insertAccount(t, ctx, pool, runID, accountSeed{SourceKind: "datadog", SourceName: "datadoghq.com", ExternalID: "dd-user-2", Email: "dd.user2@example.com", DisplayName: "Datadog User 2", Status: "inactive", AccountKind: "human", EntityCategory: "user", RawJSON: `{"status":"inactive"}`})
		insertAccount(t, ctx, pool, runID, accountSeed{SourceKind: "datadog", SourceName: "datadoghq.com", ExternalID: "service_account:sa-1", DisplayName: "DD Service", Status: "active", AccountKind: "service", EntityCategory: "service_account", RawJSON: `{"status":"active"}`})
		insertAccount(t, ctx, pool, runID, accountSeed{SourceKind: "datadog", SourceName: "datadoghq.com", ExternalID: "role:admin", DisplayName: "Admin Role", Status: "active", AccountKind: "service", EntityCategory: "role", RawJSON: `{"status":"active"}`})
		githubProvisionalID := insertAccount(t, ctx, pool, runID, accountSeed{SourceKind: "github", SourceName: "acme", ExternalID: "github-provisional", Email: "provisional@example.com", DisplayName: "GitHub Provisional", Status: "active", AccountKind: "human", EntityCategory: "user", RawJSON: `{"status":"active"}`})
		insertAccount(t, ctx, pool, runID, accountSeed{SourceKind: "github", SourceName: "acme", ExternalID: "team:platform", DisplayName: "Platform", Status: "active", AccountKind: "service", EntityCategory: "team", RawJSON: `{"status":"active"}`})

		insertIdentitySourceSetting(t, ctx, pool, "datadog", "datadoghq.com", true)
		identityID := insertIdentity(t, ctx, pool, "human", "dd.user1@example.com", "Datadog User 1")
		insertIdentityAccountLink(t, ctx, pool, identityID, datadogLinkedID)
		provisionalIdentityID := insertIdentity(t, ctx, pool, "human", "provisional@example.com", "GitHub Provisional")
		insertIdentityAccountLink(t, ctx, pool, provisionalIdentityID, githubProvisionalID)

		for _, tc := range []struct {
			sourceKind, sourceName string
			wantCount              int64
		}{
			{"datadog", "datadoghq.com", 2},
			{"github", "acme", 1},
		} {
			count, err := q.CountSourceAccountsBySourceAndQuery(ctx, CountSourceAccountsBySourceAndQueryParams{
				SourceKind: tc.sourceKind, SourceName: tc.sourceName, EntityCategory: "user",
			})
			if err != nil || count != tc.wantCount {
				t.Fatalf("CountSourceAccountsBySourceAndQuery(%s) = (%d, %v), want (%d, nil)", tc.sourceKind, count, err, tc.wantCount)
			}
			rows, err := q.ListSourceAccountsPageBySourceAndQueryWithEntitlementCounts(ctx, ListSourceAccountsPageBySourceAndQueryWithEntitlementCountsParams{
				SourceKind: tc.sourceKind, SourceName: tc.sourceName, EntityCategory: "user", PageLimit: 20,
			})
			if err != nil || len(rows) != int(tc.wantCount) {
				t.Fatalf("ListSourceAccountsPage(%s) = (len=%d, %v), want (%d, nil)", tc.sourceKind, len(rows), err, tc.wantCount)
			}
			for _, row := range rows {
				if row.EntityCategory != "user" {
					t.Fatalf("ListSourceAccountsPage(%s) included %s entity_category=%q", tc.sourceKind, row.ExternalID, row.EntityCategory)
				}
			}
		}

		configuredKinds := []string{"datadog", "github", "okta"}
		configuredNames := []string{"datadoghq.com", "acme", "acme.okta.com"}
		if got, err := q.CountSourceAccountsBySourceAndQuery(ctx, CountSourceAccountsBySourceAndQueryParams{SourceKind: "datadog", SourceName: "datadoghq.com"}); err != nil || got != 4 {
			t.Fatalf("CountSourceAccountsBySourceAndQuery(all datadog) = (%d, %v), want (4, nil)", got, err)
		}
		if got, err := q.GetSourceAccountMetricsBySource(ctx, GetSourceAccountMetricsBySourceParams{ConfiguredSourceKinds: configuredKinds, ConfiguredSourceNames: configuredNames, SourceKind: "datadog", SourceName: "datadoghq.com", EntityCategory: "user"}); err != nil || got.Total != 2 || got.Anchored != 1 || got.NeedsAnchor != 1 {
			t.Fatalf("GetSourceAccountMetricsBySource(user) = (%+v, %v), want (Total:2 Anchored:1 NeedsAnchor:1, nil)", got, err)
		}
		if got, err := q.GetSourceAccountMetricsBySource(ctx, GetSourceAccountMetricsBySourceParams{ConfiguredSourceKinds: configuredKinds, ConfiguredSourceNames: configuredNames, SourceKind: "datadog", SourceName: "datadoghq.com"}); err != nil || got.Total != 4 || got.Anchored != 1 || got.NeedsAnchor != 3 {
			t.Fatalf("GetSourceAccountMetricsBySource(all) = (%+v, %v), want (Total:4 Anchored:1 NeedsAnchor:3, nil)", got, err)
		}
		needsAnchorRows, err := q.ListSourceAccountsNeedingAnchorPageBySourceAndQuery(ctx, ListSourceAccountsNeedingAnchorPageBySourceAndQueryParams{
			ConfiguredSourceKinds: configuredKinds, ConfiguredSourceNames: configuredNames,
			SourceKind: "datadog", SourceName: "datadoghq.com", EntityCategory: "user", PageLimit: 20,
		})
		if err != nil || len(needsAnchorRows) != 1 || needsAnchorRows[0].ExternalID != "dd-user-2" || needsAnchorRows[0].TotalCount != 1 {
			t.Fatalf("ListSourceAccountsNeedingAnchorPageBySourceAndQuery(user) = (%v, %v), want [dd-user-2]", needsAnchorRows, err)
		}

		// Provisional identity link still needs an authoritative anchor until linked to an authoritative source.
		githubPage := ListSourceAccountsNeedingAnchorPageBySourceAndQueryParams{
			ConfiguredSourceKinds: configuredKinds, ConfiguredSourceNames: configuredNames,
			SourceKind: "github", SourceName: "acme", Query: "github-provisional", PageLimit: 20,
		}
		if got, err := q.ListSourceAccountsNeedingAnchorPageBySourceAndQuery(ctx, githubPage); err != nil || len(got) != 1 || got[0].ID != githubProvisionalID || got[0].TotalCount != 1 {
			t.Fatalf("provisional GitHub page = (%v, %v), want one provisional account", got, err)
		}
		oktaRunID := insertSyncRun(t, ctx, pool, "okta", "acme.okta.com")
		oktaAnchorID := insertAccount(t, ctx, pool, oktaRunID, accountSeed{SourceKind: "okta", SourceName: "acme.okta.com", ExternalID: "okta-anchor", Email: "provisional@example.com", DisplayName: "GitHub Provisional", Status: "active", AccountKind: "human", EntityCategory: "user", RawJSON: `{"status":"active"}`})
		insertIdentitySourceSetting(t, ctx, pool, "okta", "acme.okta.com", true)
		insertIdentityAccountLink(t, ctx, pool, provisionalIdentityID, oktaAnchorID)
		if got, err := q.ListSourceAccountsNeedingAnchorPageBySourceAndQuery(ctx, githubPage); err != nil || len(got) != 0 {
			t.Fatalf("anchored GitHub page = (%v, %v), want no accounts", got, err)
		}
		// Unconfigured/retired authoritative source must not count as a valid anchor (BUG151/BUG152).
		retiredKinds := []string{"datadog", "github"}
		retiredNames := []string{"datadoghq.com", "acme"}
		githubPage.ConfiguredSourceKinds, githubPage.ConfiguredSourceNames = retiredKinds, retiredNames
		if got, err := q.ListSourceAccountsNeedingAnchorPageBySourceAndQuery(ctx, githubPage); err != nil || len(got) != 1 || got[0].ID != githubProvisionalID || got[0].TotalCount != 1 {
			t.Fatalf("GitHub page with retired anchor = (%v, %v), want one provisional account", got, err)
		}
		if got, err := q.GetSourceAccountMetricsBySource(ctx, GetSourceAccountMetricsBySourceParams{ConfiguredSourceKinds: retiredKinds, ConfiguredSourceNames: retiredNames, SourceKind: "github", SourceName: "acme", EntityCategory: "user"}); err != nil || got.Anchored != 0 || got.NeedsAnchor != 1 {
			t.Fatalf("GetSourceAccountMetricsBySource(retired anchor) = (%+v, %v), want (Anchored:0 NeedsAnchor:1, nil)", got, err)
		}
		if got, err := q.GetManualLinkAccount(ctx, GetManualLinkAccountParams{ConfiguredSourceKinds: retiredKinds, ConfiguredSourceNames: retiredNames, AccountID: githubProvisionalID}); err != nil || got.ID != githubProvisionalID {
			t.Fatalf("GetManualLinkAccount(retired anchor) = (%+v, %v), want account %d", got, err, githubProvisionalID)
		}

		if got, err := q.CountSourceAccountsBySourceAndQueryAndState(ctx, CountSourceAccountsBySourceAndQueryAndStateParams{SourceKind: "datadog", SourceName: "datadoghq.com", EntityCategory: "user", State: "active"}); err != nil || got != 1 {
			t.Fatalf("CountSourceAccountsBySourceAndQueryAndState(user active) = (%d, %v), want (1, nil)", got, err)
		}
		activeUserRows, err := q.ListSourceAccountsPageBySourceAndQueryAndState(ctx, ListSourceAccountsPageBySourceAndQueryAndStateParams{
			SourceKind: "datadog", SourceName: "datadoghq.com", EntityCategory: "user", State: "active", PageLimit: 20,
		})
		if err != nil || len(activeUserRows) != 1 || activeUserRows[0].ExternalID != "dd-user-1" {
			t.Fatalf("ListSourceAccountsPageBySourceAndQueryAndState(user active) = (%v, %v), want [dd-user-1]", accountExternalIDs(activeUserRows), err)
		}
		if got, err := q.CountSourceAccountsBySourceAndQueryAndState(ctx, CountSourceAccountsBySourceAndQueryAndStateParams{SourceKind: "datadog", SourceName: "datadoghq.com", State: "active"}); err != nil || got != 3 {
			t.Fatalf("CountSourceAccountsBySourceAndQueryAndState(all active) = (%d, %v), want (3, nil)", got, err)
		}
	})
}

func TestSourceAccountsNeedingAnchorOrderAndLimit(t *testing.T) {
	t.Parallel()

	withEntityCategoryTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *Queries) {
		runID := insertSyncRun(t, ctx, pool, "github", "acme")
		add := func(externalID, displayName, email string) ListSourceAccountsNeedingAnchorPageBySourceAndQueryRow {
			t.Helper()
			id := insertAccount(t, ctx, pool, runID, accountSeed{
				SourceKind: "github", SourceName: "acme", ExternalID: externalID, DisplayName: displayName, Email: email,
				Status: "active", AccountKind: "human", EntityCategory: "user", RawJSON: "{}",
			})
			return ListSourceAccountsNeedingAnchorPageBySourceAndQueryRow{ID: id, DisplayName: displayName, Email: email, ExternalID: externalID, TotalCount: 3}
		}
		last := add("a", "Zoe", "a@example.com")
		second := add("b", "Alice", "z@example.com")
		first := add("c", "Alice", "b@example.com")
		params := ListSourceAccountsNeedingAnchorPageBySourceAndQueryParams{
			ConfiguredSourceKinds: []string{"github"}, ConfiguredSourceNames: []string{"acme"},
			SourceKind: "github", SourceName: "acme", EntityCategory: "user", PageLimit: 3, RequestedPage: 1,
		}
		want := []ListSourceAccountsNeedingAnchorPageBySourceAndQueryRow{first, second, last}
		if got, err := q.ListSourceAccountsNeedingAnchorPageBySourceAndQuery(ctx, params); err != nil || !slices.Equal(got, want) {
			t.Fatalf("ordered unlinked accounts = (%v, %v), want %v", got, err, want)
		}
		params.PageLimit = 0
		if got, err := q.ListSourceAccountsNeedingAnchorPageBySourceAndQuery(ctx, params); err != nil || len(got) != 0 {
			t.Fatalf("zero limit = (%v, %v), want no accounts", got, err)
		}
	})
}

func TestGoogleWorkspaceQueriesUseEntityCategoryColumn(t *testing.T) {
	t.Parallel()

	withEntityCategoryTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *Queries) {
		runID := insertSyncRun(t, ctx, pool, "seed", "seed")
		insertAccount(t, ctx, pool, runID, accountSeed{SourceKind: "google_workspace", SourceName: "C0123", ExternalID: "gw-user-1", Email: "user@example.com", DisplayName: "Workspace User", Status: "active", AccountKind: "human", EntityCategory: "user", RawJSON: `{"entity_category":"group","status":"active"}`})
		insertAccount(t, ctx, pool, runID, accountSeed{SourceKind: "google_workspace", SourceName: "C0123", ExternalID: "gw-group-1", Email: "team@example.com", DisplayName: "Workspace Group", Status: "active", AccountKind: "unknown", EntityCategory: "group", RawJSON: `{"entity_category":"user","status":"active"}`})

		groupCount, err := q.CountGoogleWorkspaceGroupsBySourceAndQuery(ctx, CountGoogleWorkspaceGroupsBySourceAndQueryParams{
			SourceKind: "google_workspace", SourceName: "C0123",
		})
		if err != nil || groupCount != 1 {
			t.Fatalf("CountGoogleWorkspaceGroupsBySourceAndQuery = (%d, %v), want (1, nil)", groupCount, err)
		}

		groupRows, err := q.ListGoogleWorkspaceGroupsPageBySourceAndQuery(ctx, ListGoogleWorkspaceGroupsPageBySourceAndQueryParams{
			SourceKind: "google_workspace", SourceName: "C0123", PageLimit: 20,
		})
		if err != nil || len(groupRows) != 1 || groupRows[0].ExternalID != "gw-group-1" {
			t.Fatalf("ListGoogleWorkspaceGroupsPageBySourceAndQuery = (%+v, %v), want only gw-group-1 despite conflicting raw JSON", groupRows, err)
		}
	})
}

func TestGoogleWorkspaceGroupPageUsesTrimmedNonblankMembershipIDs(t *testing.T) {
	t.Parallel()

	withEntityCategoryTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *Queries) {
		runID := insertSyncRun(t, ctx, pool, "google_workspace", "C0123")
		group := func(id, name string) int64 {
			return insertAccount(t, ctx, pool, runID, accountSeed{
				SourceKind: "google_workspace", SourceName: "C0123", ExternalID: id, DisplayName: name,
				Status: "active", AccountKind: "unknown", EntityCategory: "group", RawJSON: "{}",
			})
		}
		member := group("nested", "Alpha")
		group("\tstaff\u00a0", " Team ")
		group(" ", "team")
		group("other", "Zulu")
		insertEntitlement(t, ctx, pool, runID, member, "google_group_member", "google_group:staff", "owner")
		insertEntitlement(t, ctx, pool, runID, member, "google_group_member", "google_group:", "owner")

		rows, err := q.ListGoogleWorkspaceGroupsPageBySourceAndQuery(ctx, ListGoogleWorkspaceGroupsPageBySourceAndQueryParams{
			SourceKind: "google_workspace", SourceName: "C0123", PageOffset: 1, PageLimit: 2,
		})
		if err != nil || len(rows) != 2 || rows[0].ExternalID != "\tstaff\u00a0" || rows[1].ExternalID != " " {
			t.Fatalf("expected tied names in account ID order on the selected page, got %+v (%v)", rows, err)
		}
		if rows[0].MemberCount != 1 || rows[0].OwnerCount != 1 || rows[1].MemberCount != 0 {
			t.Fatalf("only the nonblank ID should match a membership, got %+v", rows)
		}
	})
}

func TestSourceAccountInventoryQueriesProjectEntitlementCounts(t *testing.T) {
	t.Parallel()

	withEntityCategoryTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *Queries) {
		runID := insertSyncRun(t, ctx, pool, "seed", "seed")
		userID := insertAccount(t, ctx, pool, runID, accountSeed{SourceKind: "entra", SourceName: "tenant-1", ExternalID: "entra-user-1", Email: "entra.user@example.com", DisplayName: "Entra User", Status: "active", AccountKind: "human", EntityCategory: "user", RawJSON: `{"status":"active"}`})
		insertEntitlement(t, ctx, pool, runID, userID, "entra_directory_role", "Directory Role A", "member")
		insertEntitlement(t, ctx, pool, runID, userID, "entra_directory_role", "Directory Role A", "eligible")
		insertEntitlement(t, ctx, pool, runID, userID, "entra_directory_role", "Directory Role B", "member")
		insertEntitlement(t, ctx, pool, runID, userID, "entra_directory_role", "   ", "ignored")
		insertEntitlement(t, ctx, pool, runID, userID, "entra_app_role", "Enterprise App A", "Reader")
		insertEntitlement(t, ctx, pool, runID, userID, "entra_app_role", "Enterprise App A", "Writer")
		insertEntitlement(t, ctx, pool, runID, userID, "entra_app_role", "Enterprise App B", "Reader")
		insertEntitlement(t, ctx, pool, runID, userID, "entra_app_role", "", "ignored")

		distinctRows, err := q.ListSourceAccountsPageBySourceAndQueryWithEntitlementCounts(ctx, ListSourceAccountsPageBySourceAndQueryWithEntitlementCountsParams{
			SourceKind: "entra", SourceName: "tenant-1", EntityCategory: "user", PageLimit: 20,
			DistinctResourceKind1: "entra_directory_role",
			DistinctResourceKind2: "entra_app_role",
		})
		if err != nil || len(distinctRows) != 1 {
			t.Fatalf("ListSourceAccountsPage(distinct) = (len=%d, %v), want (1, nil)", len(distinctRows), err)
		}
		if r := distinctRows[0]; r.DistinctResourceCount1 != 2 || r.DistinctResourceCount2 != 2 || r.EntitlementCount1 != 0 {
			t.Fatalf("distinct summary counts = (%d,%d,%d), want (2,2,0)", r.DistinctResourceCount1, r.DistinctResourceCount2, r.EntitlementCount1)
		}

		entitlementRows, err := q.ListSourceAccountsPageBySourceAndQueryWithEntitlementCounts(ctx, ListSourceAccountsPageBySourceAndQueryWithEntitlementCountsParams{
			SourceKind: "entra", SourceName: "tenant-1", EntityCategory: "user", PageLimit: 20,
			DistinctResourceKind1: "entra_directory_role",
			EntitlementKind1:      "entra_directory_role",
		})
		if err != nil || len(entitlementRows) != 1 {
			t.Fatalf("ListSourceAccountsPage(entitlement) = (len=%d, %v), want (1, nil)", len(entitlementRows), err)
		}
		if r := entitlementRows[0]; r.DistinctResourceCount1 != 2 || r.DistinctResourceCount2 != 0 || r.EntitlementCount1 != 3 {
			t.Fatalf("entitlement summary counts = (%d,%d,%d), want (2,0,3)", r.DistinctResourceCount1, r.DistinctResourceCount2, r.EntitlementCount1)
		}
	})
}

type accountSeed struct {
	SourceKind     string
	SourceName     string
	ExternalID     string
	Email          string
	DisplayName    string
	Status         string
	AccountKind    string
	EntityCategory string
	RawJSON        string
}

func withEntityCategoryTestDatabase(t *testing.T, fn func(context.Context, *pgxpool.Pool, *Queries)) {
	t.Helper()

	testdb.WithDatabase(t, testdb.Options{NamePrefix: "opensspm_entity_category"}, func(ctx context.Context, pool *pgxpool.Pool, migrator *migrate.Migrate) {
		testdb.MigrateUp(t, migrator)
		fn(ctx, pool, New(pool))
	})
}

func insertSyncRun(t *testing.T, ctx context.Context, pool *pgxpool.Pool, sourceKind, sourceName string) int64 {
	t.Helper()

	var id int64
	err := pool.QueryRow(ctx, `
		INSERT INTO sync_runs (source_kind, source_name, status, started_at, finished_at, message)
		VALUES ($1, $2, 'success', now(), now(), '')
		RETURNING id
	`, sourceKind, sourceName).Scan(&id)
	if err != nil {
		t.Fatalf("insert sync run: %v", err)
	}
	return id
}

func insertAccount(t *testing.T, ctx context.Context, pool *pgxpool.Pool, runID int64, seed accountSeed) int64 {
	t.Helper()

	var id int64
	err := pool.QueryRow(ctx, `
		INSERT INTO accounts (
			source_kind,
			source_name,
			external_id,
			email,
			display_name,
			status,
			account_kind,
			entity_category,
			raw_json,
			seen_in_run_id,
			seen_at,
			last_observed_run_id,
			last_observed_at,
			updated_at
		)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9::jsonb, $10, now(), $10, now(), now())
		RETURNING id
	`, seed.SourceKind, seed.SourceName, seed.ExternalID, seed.Email, seed.DisplayName, seed.Status, seed.AccountKind, seed.EntityCategory, seed.RawJSON, runID).Scan(&id)
	if err != nil {
		t.Fatalf("insert account %s/%s: %v", seed.SourceKind, seed.ExternalID, err)
	}
	return id
}

func insertIdentitySourceSetting(t *testing.T, ctx context.Context, pool *pgxpool.Pool, sourceKind, sourceName string, authoritative bool) {
	t.Helper()

	if _, err := pool.Exec(ctx, `
		INSERT INTO identity_source_settings (source_kind, source_name, is_authoritative, created_at, updated_at)
		VALUES ($1, $2, $3, now(), now())
		ON CONFLICT (source_kind, source_name) DO UPDATE SET
			is_authoritative = EXCLUDED.is_authoritative,
			updated_at = EXCLUDED.updated_at
	`, sourceKind, sourceName, authoritative); err != nil {
		t.Fatalf("insert identity source setting %s/%s: %v", sourceKind, sourceName, err)
	}
}

func insertIdentity(t *testing.T, ctx context.Context, pool *pgxpool.Pool, kind, email, displayName string) int64 {
	t.Helper()

	var id int64
	err := pool.QueryRow(ctx, `
		INSERT INTO identities (kind, display_name, primary_email, created_at, updated_at)
		VALUES ($1, $2, $3, now(), now())
		RETURNING id
	`, kind, displayName, email).Scan(&id)
	if err != nil {
		t.Fatalf("insert identity %s: %v", email, err)
	}
	return id
}

func insertIdentityAccountLink(t *testing.T, ctx context.Context, pool *pgxpool.Pool, identityID, accountID int64) {
	t.Helper()

	if _, err := pool.Exec(ctx, `
		INSERT INTO identity_accounts (identity_id, account_id, link_reason, confidence, created_at, updated_at)
		VALUES ($1, $2, 'seed', 1.0, now(), now())
	`, identityID, accountID); err != nil {
		t.Fatalf("insert identity account link %d/%d: %v", identityID, accountID, err)
	}
}

func insertEntitlement(t *testing.T, ctx context.Context, pool *pgxpool.Pool, runID, accountID int64, kind, resource, permission string) {
	t.Helper()

	if _, err := pool.Exec(ctx, `
		INSERT INTO entitlements (
			app_user_id,
			kind,
			resource,
			permission,
			raw_json,
			seen_in_run_id,
			seen_at,
			last_observed_run_id,
			last_observed_at,
			updated_at
		)
		VALUES ($1, $2, $3, $4, '{}'::jsonb, $5, now(), $5, now(), now())
	`, accountID, kind, resource, permission, runID); err != nil {
		t.Fatalf("insert entitlement %s/%s for account %d: %v", kind, resource, accountID, err)
	}
}

func accountExternalIDs(rows []Account) []string {
	ids := make([]string, 0, len(rows))
	for _, row := range rows {
		ids = append(ids, row.ExternalID)
	}
	slices.Sort(ids)
	return ids
}
