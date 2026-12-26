package handlers

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/labstack/echo/v5"
	"github.com/open-sspm/open-sspm/internal/connectors/configstore"
	"github.com/open-sspm/open-sspm/internal/db/gen"
)

func TestIdentityBacklinkForAccount(t *testing.T) {
	withCommandSearchTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, _ *gen.Queries, h *Handlers) {
		runID := insertCommandSearchSyncRun(t, ctx, pool, "okta", "example.okta.com")
		accountID := insertCommandSearchAccount(t, ctx, pool, runID, commandSearchAccountSeed{
			SourceKind: "okta", SourceName: "example.okta.com", ExternalID: "00u-alice",
			AccountKind: "human", EntityCategory: "user", Status: "ACTIVE", RawJSON: "{}",
		})
		check := func(wantHref, wantName string) {
			t.Helper()
			href, name := h.identityBacklinkForAccount(ctx, accountID)
			if href != wantHref || name != wantName {
				t.Fatalf("backlink = (%q, %q), want (%q, %q)", href, name, wantHref, wantName)
			}
		}
		check("", "")
		// Keep the identity ID distinct from the account ID.
		insertCommandSearchIdentity(t, ctx, pool, "human", "", "Unrelated")
		id := insertCommandSearchIdentity(t, ctx, pool, "human", "alice@example.com", " Alice ")
		insertCommandSearchIdentityAccountLink(t, ctx, pool, id, accountID)
		href := fmt.Sprintf("/identities/%d", id)
		check(href, "Alice")
		if _, err := pool.Exec(ctx, "UPDATE identities SET display_name = '' WHERE id = $1", id); err != nil {
			t.Fatal(err)
		}
		check(href, "alice@example.com")
		if _, err := pool.Exec(ctx, "UPDATE identities SET primary_email = '' WHERE id = $1", id); err != nil {
			t.Fatal(err)
		}
		check(href, fmt.Sprintf("Identity %d", id))

		// Shadow the identity on one connection to simulate a missing row, then a failed join.
		conn, err := pool.Acquire(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Release()
		h.Q = gen.New(conn)
		if _, err := conn.Exec(ctx, "CREATE TEMP TABLE identities (LIKE public.identities)"); err != nil {
			t.Fatal(err)
		}
		check(href, "")
		if _, err := conn.Exec(ctx, "ALTER TABLE pg_temp.identities RENAME COLUMN display_name TO unavailable"); err != nil {
			t.Fatal(err)
		}
		check(href, "")
	})
}

func TestHandleOktaAccountShowReadsAssignmentsFromGenericEntitlements(t *testing.T) {
	withCommandSearchTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries, h *Handlers) {
		upsertCommandSearchConnectorConfig(t, ctx, pool, configstore.KindOkta, true, configstore.OktaConfig{Domain: "example.okta.com"})
		runID := insertCommandSearchSyncRun(t, ctx, pool, configstore.KindOkta, "example.okta.com")
		insertCommandSearchOktaApp(t, ctx, q, runID, "direct-app", "Direct App", "direct", "active")
		insertCommandSearchOktaApp(t, ctx, q, runID, "group-app", "Group App", "group", "active")

		userID := insertCommandSearchAccount(t, ctx, pool, runID, commandSearchAccountSeed{
			SourceKind:     "okta",
			SourceName:     "example.okta.com",
			ExternalID:     "00u-alice",
			Email:          "alice@example.com",
			DisplayName:    "Alice Example",
			Status:         "ACTIVE",
			AccountKind:    "human",
			EntityCategory: "user",
			RawJSON:        `{"status":"ACTIVE"}`,
		})
		groupID := insertCommandSearchAccount(t, ctx, pool, runID, commandSearchAccountSeed{
			SourceKind:     "okta",
			SourceName:     "example.okta.com",
			ExternalID:     "group:00g-eng",
			DisplayName:    "Engineering",
			Status:         "ACTIVE",
			AccountKind:    "service",
			EntityCategory: "group",
			RawJSON:        `{"entity_category":"group"}`,
		})

		insertDashboardEntitlement(t, ctx, pool, runID, userID, "application_assignment", "direct-app", "USER", `{"attributes":{"profile":{"appUserName":"alice.direct"}}}`)
		insertDashboardEntitlement(t, ctx, pool, runID, userID, "application_assignment", "group-app", "GROUP", `{"attributes":{"profile":{"appUserName":"alice.group"}}}`)
		insertDashboardEntitlement(t, ctx, pool, runID, userID, "group_membership", "group:00g-eng", "member", `{"attributes":{"target":{"external_id":"00g-eng","display_name":"Engineering"}}}`)
		insertDashboardEntitlement(t, ctx, pool, runID, groupID, "application_assignment", "group-app", "1", `{"attributes":{"target":{"external_id":"group-app","display_name":"Group App"}}}`)

		c, rec := newTestContext(http.MethodGet, "http://example.com/accounts/okta/"+fmt.Sprint(userID))
		(*c).SetPath("/accounts/okta/:id")
		(*c).SetPathValues(echo.PathValues{{Name: "id", Value: fmt.Sprint(userID)}})

		if err := h.HandleOktaAccountShow(c); err != nil {
			t.Fatalf("HandleOktaAccountShow(): %v", err)
		}
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want %d; body=%s", rec.Code, http.StatusOK, rec.Body.String())
		}

		body := rec.Body.String()
		assertContains(t, body, "Alice Example")
		assertContains(t, body, "Engineering")
		assertContains(t, body, "Direct App")
		assertContains(t, body, "Group App")
		assertContains(t, body, "Direct")
		assertContains(t, body, "Group")
		assertContains(t, body, "appUserName: alice.direct")
		assertContains(t, body, "appUserName: alice.group")
		assertNotContains(t, body, "No apps assigned to this account.")

		// Group accounts must not be reachable via the Okta user account detail URL.
		groupCtx, groupRec := newTestContext(http.MethodGet, "http://example.com/accounts/okta/"+fmt.Sprint(groupID))
		groupCtx.SetPath("/accounts/okta/:id")
		groupCtx.SetPathValues(echo.PathValues{{Name: "id", Value: fmt.Sprint(groupID)}})
		if err := h.HandleOktaAccountShow(groupCtx); err != nil {
			t.Fatalf("HandleOktaAccountShow(group): %v", err)
		}
		if groupRec.Code != http.StatusNotFound {
			t.Fatalf("group detail status = %d, want 404", groupRec.Code)
		}
	})
}

func TestOktaMembershipLabelsFilterAndPreserveLastName(t *testing.T) {
	withCommandSearchTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries, _ *Handlers) {
		runID := insertCommandSearchSyncRun(t, ctx, pool, "okta", "example.okta.com")
		userID := insertCommandSearchAccount(t, ctx, pool, runID, commandSearchAccountSeed{
			SourceKind: "okta", SourceName: "example.okta.com", ExternalID: "00u-alice",
			AccountKind: "human", EntityCategory: "user", Status: "ACTIVE", RawJSON: "{}",
		})
		add := func(kind, resource, raw string) {
			t.Helper()
			insertDashboardEntitlement(t, ctx, pool, runID, userID, kind, resource, "member", raw)
		}
		add("group_membership", "group:eng", `{"attributes":{"target":{"display_name":"Old"}}}`)
		add("\u00a0group_membership\t\u3000", "group:eng", `{"attributes":{"target":{"display_name":"Engineering"}}}`)
		add("application_assignment", "0oa-payroll", "{}")
		add("Group_Membership", "group:wrong-case", "{}")
		add("group_membership", "group:expired", "{}")
		add("group_membership", "group:unobserved", "{}")
		otherID := insertCommandSearchAccount(t, ctx, pool, runID, commandSearchAccountSeed{
			SourceKind: "okta", SourceName: "example.okta.com", ExternalID: "00u-bob",
			AccountKind: "human", EntityCategory: "user", Status: "ACTIVE", RawJSON: "{}",
		})
		insertDashboardEntitlement(t, ctx, pool, runID, otherID, "group_membership", "group:other", "member", "{}")
		if _, err := pool.Exec(ctx, "UPDATE entitlements SET expired_at=now(), expired_run_id=$1 WHERE resource='group:expired'", runID); err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, "UPDATE entitlements SET last_observed_run_id=NULL, last_observed_at=NULL WHERE resource='group:unobserved'"); err != nil {
			t.Fatal(err)
		}

		rows, err := q.ListEntitlementLabelsForAccountIDs(ctx, gen.ListEntitlementLabelsForAccountIDsParams{
			AccountIds: []int64{userID}, Kind: "group_membership",
		})
		if err != nil {
			t.Fatal(err)
		}
		badges, names := oktaGroupBadgesFromEntitlements(rows)
		if len(rows) != 2 || len(badges) != 1 || names["eng"] != "Engineering" {
			t.Fatalf("want two live memberships and the last name, got %d rows and badges %+v", len(rows), badges)
		}
	})
}

func TestHandleDatadogUsersShowsUniqueSortedRoleLabels(t *testing.T) {
	withCommandSearchTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, _ *gen.Queries, h *Handlers) {
		upsertCommandSearchConnectorConfig(t, ctx, pool, configstore.KindDatadog, true, configstore.DatadogConfig{Site: "datadoghq.com", APIKey: "test-api", AppKey: "test-app"})
		runID := insertCommandSearchSyncRun(t, ctx, pool, configstore.KindDatadog, "datadoghq.com")
		userID := insertCommandSearchAccount(t, ctx, pool, runID, commandSearchAccountSeed{
			SourceKind: configstore.KindDatadog, SourceName: "datadoghq.com", ExternalID: "alice", DisplayName: "Alice Avery",
			AccountKind: "human", EntityCategory: "user", Status: "active", RawJSON: "{}",
		})
		add := func(kind, role, raw string) {
			t.Helper()
			insertDashboardEntitlement(t, ctx, pool, runID, userID, kind, "datadog_role:"+role, "member", raw)
		}
		add("datadog_role", "1", `{"role_name":"Viewer"}`)
		add("\vdatadog_role\u202f", "2", `{"role_id":"Admin"}`)
		add("datadog_role", "3", `{"role_name":" Viewer "}`)
		add("DATADOG_ROLE", "4", `{"role_name":"Excluded"}`)
		for _, site := range []string{"datadoghq.com", "datadoghq.eu"} {
			siteRun := runID
			role := "Observer"
			if site != "datadoghq.com" {
				siteRun = insertCommandSearchSyncRun(t, ctx, pool, configstore.KindDatadog, site)
				role = "RetiredSiteRole"
			}
			bobID := insertCommandSearchAccount(t, ctx, pool, siteRun, commandSearchAccountSeed{
				SourceKind: configstore.KindDatadog, SourceName: site, ExternalID: "bob", DisplayName: "Bob Bailey",
				AccountKind: "human", EntityCategory: "user", Status: "active", RawJSON: "{}",
			})
			insertDashboardEntitlement(t, ctx, pool, siteRun, bobID, "datadog_role", "datadog_role:5", "member", fmt.Sprintf(`{"role_name":%q}`, role))
		}

		c, rec := newTestContext(http.MethodGet, "http://example.com/accounts/datadog")
		if err := h.HandleDatadogUsers(c); err != nil {
			t.Fatal(err)
		}
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200", rec.Code)
		}
		// The newest user is first. Check both roles within the same list.
		firstBob := strings.Index(rec.Body.String(), "Bob Bailey")
		firstAlice := strings.Index(rec.Body.String(), "Alice Avery")
		if firstBob < 0 || firstAlice <= firstBob {
			t.Fatal("expected Bob before Alice in descending account ID order")
		}
		bob := rec.Body.String()[firstBob:firstAlice]
		alice, _, _ := strings.Cut(rec.Body.String()[firstAlice:], "Bob Bailey")
		assertContains(t, alice, "Admin, Viewer")
		assertNotContains(t, alice, "Observer")
		assertContains(t, bob, "Observer")
		assertNotContains(t, bob, "Admin")
		assertNotContains(t, bob, "Viewer")
		assertNotContains(t, rec.Body.String(), "RetiredSiteRole")
		assertNotContains(t, rec.Body.String(), "Viewer, Viewer")
		assertNotContains(t, rec.Body.String(), "Excluded")
	})
}

func TestWorkspaceGroupCountsAndLabelAreScopedToLiveSource(t *testing.T) {
	withCommandSearchTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries, _ *Handlers) {
		for _, customer := range []string{"tenant-one", "tenant-two"} {
			runID := insertCommandSearchSyncRun(t, ctx, pool, configstore.KindGoogleWorkspace, customer)
			seed := func(externalID, category string) int64 {
				return insertCommandSearchAccount(t, ctx, pool, runID, commandSearchAccountSeed{
					SourceKind: configstore.KindGoogleWorkspace, SourceName: customer, ExternalID: externalID,
					DisplayName: customer + " " + externalID, RawJSON: "{}", EntityCategory: category, Status: "active", AccountKind: "unknown",
				})
			}
			seed("staff", "group")
			seed("empty", "group")
			for _, role := range []string{"owner", "manager", "member"} {
				userID := seed(role, "user")
				insertDashboardEntitlement(t, ctx, pool, runID, userID, "google_group_member", "google_group:staff", role, "{}")
				if role == "owner" {
					insertDashboardEntitlement(t, ctx, pool, runID, userID, "google_group_member", "google_group:staff", " OWNER ", "{}")
				}
				if role == "manager" && customer == "tenant-one" {
					if _, err := pool.Exec(ctx, "UPDATE accounts SET expired_at=now(),expired_run_id=$2 WHERE id=$1", userID, runID); err != nil {
						t.Fatal(err)
					}
				}
			}
			nestedID := seed("nested", "group")
			insertDashboardEntitlement(t, ctx, pool, runID, nestedID, "google_group_member", "google_group:staff", "manager", "{}")
			insertDashboardEntitlement(t, ctx, pool, runID, nestedID, "google_group_member", "google_group:staff", "MANAGER", "{}")
			insertDashboardEntitlement(t, ctx, pool, runID, nestedID, "google_group_member", "google_group:empty", "owner", "{}")
			if _, err := pool.Exec(ctx, "UPDATE entitlements SET expired_at=now(),expired_run_id=$2 WHERE app_user_id=$1 AND resource='google_group:empty'", nestedID, runID); err != nil {
				t.Fatal(err)
			}
		}
		rows, err := q.ListGoogleWorkspaceGroupsPageBySourceAndQuery(ctx, gen.ListGoogleWorkspaceGroupsPageBySourceAndQueryParams{
			SourceKind: configstore.KindGoogleWorkspace, SourceName: "tenant-one", PageLimit: 20,
		})
		if err != nil || len(rows) != 3 || rows[0].ExternalID != "empty" || rows[1].ExternalID != "nested" || rows[2].ExternalID != "staff" {
			t.Fatalf("expected tenant one's groups in display order, got %+v (%v)", rows, err)
		}
		if empty := rows[0]; empty.MemberCount != 0 || empty.OwnerCount != 0 || empty.ManagerCount != 0 {
			t.Fatalf("expected expired membership to be excluded, got %+v", empty)
		}
		if staff := rows[2]; staff.MemberCount != 3 || staff.ManagerCount != 1 || staff.OwnerCount != 1 {
			t.Fatalf("expected tenant one's two live users and nested group counted once each, got %+v", staff)
		}
		label, err := q.GetGoogleWorkspaceGroupLabel(ctx, gen.GetGoogleWorkspaceGroupLabelParams{SourceName: "tenant-one", ExternalID: "staff"})
		if err != nil || label != "tenant-one staff" {
			t.Fatalf("group label = %q (%v)", label, err)
		}
	})
}

func TestHandleOktaAccountsScopesToConfiguredSourceAndExcludesGroups(t *testing.T) {
	withCommandSearchTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, _ *gen.Queries, h *Handlers) {
		upsertCommandSearchConnectorConfig(t, ctx, pool, configstore.KindOkta, true, configstore.OktaConfig{Domain: "acme.okta.com"})
		activeRunID := insertCommandSearchSyncRun(t, ctx, pool, configstore.KindOkta, "acme.okta.com")
		retiredRunID := insertCommandSearchSyncRun(t, ctx, pool, configstore.KindOkta, "retired.okta.com")

		insertCommandSearchAccount(t, ctx, pool, activeRunID, commandSearchAccountSeed{
			SourceKind:     "okta",
			SourceName:     "acme.okta.com",
			ExternalID:     "00u-alice",
			Email:          "alice@acme.example",
			DisplayName:    "Alice Active",
			Status:         "ACTIVE",
			AccountKind:    "human",
			EntityCategory: "user",
			RawJSON:        `{"status":"ACTIVE"}`,
		})
		unnamedID := insertCommandSearchAccount(t, ctx, pool, activeRunID, commandSearchAccountSeed{
			SourceKind:     "okta",
			SourceName:     "acme.okta.com",
			ExternalID:     "00u-unnamed",
			Status:         "SUSPENDED",
			AccountKind:    "human",
			EntityCategory: "user",
			RawJSON:        `{}`,
		})
		insertCommandSearchAccount(t, ctx, pool, activeRunID, commandSearchAccountSeed{
			SourceKind:     "okta",
			SourceName:     "acme.okta.com",
			ExternalID:     "group:00g-eng",
			DisplayName:    "Engineering Group Leak",
			Status:         "ACTIVE",
			AccountKind:    "service",
			EntityCategory: "group",
			RawJSON:        `{"entity_category":"group"}`,
		})
		retiredID := insertCommandSearchAccount(t, ctx, pool, retiredRunID, commandSearchAccountSeed{
			SourceKind:     "okta",
			SourceName:     "retired.okta.com",
			ExternalID:     "00u-retired",
			Email:          "retired@old.example",
			DisplayName:    "Retired Tenant User",
			Status:         "ACTIVE",
			AccountKind:    "human",
			EntityCategory: "user",
			RawJSON:        `{"status":"ACTIVE"}`,
		})

		c, rec := newTestContext(http.MethodGet, "http://example.com/accounts/okta")
		if err := h.HandleOktaAccounts(c); err != nil {
			t.Fatalf("HandleOktaAccounts(): %v", err)
		}
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want %d", rec.Code, http.StatusOK)
		}
		body := rec.Body.String()
		assertContains(t, body, "Alice Active")
		assertContains(t, body, "Account #"+fmt.Sprint(unnamedID))
		assertContains(t, body, "00u-unnamed")
		assertContains(t, body, "Suspended")
		assertContains(t, body, "/accounts/okta/"+fmt.Sprint(unnamedID))
		assertNotContains(t, body, "Engineering Group Leak")
		assertNotContains(t, body, "Retired Tenant User")

		// Direct detail URL for retired Okta tenant user must 404.
		retiredCtx, retiredRec := newTestContext(http.MethodGet, "http://example.com/accounts/okta/"+fmt.Sprint(retiredID))
		retiredCtx.SetPath("/accounts/okta/:id")
		retiredCtx.SetPathValues(echo.PathValues{{Name: "id", Value: fmt.Sprint(retiredID)}})
		if err := h.HandleOktaAccountShow(retiredCtx); err != nil {
			t.Fatalf("HandleOktaAccountShow(retired): %v", err)
		}
		if retiredRec.Code != http.StatusNotFound {
			t.Fatalf("retired detail status = %d, want 404", retiredRec.Code)
		}

		upsertCommandSearchConnectorConfig(t, ctx, pool, configstore.KindOkta, false, configstore.OktaConfig{Domain: "acme.okta.com"})
		c, rec = newTestContext(http.MethodGet, "http://example.com/accounts/okta")
		if err := h.HandleOktaAccounts(c); err != nil {
			t.Fatalf("HandleOktaAccounts(disabled): %v", err)
		}
		assertNotContains(t, rec.Body.String(), "Alice Active")
	})
}
