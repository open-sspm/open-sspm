package handlers

import (
	"context"
	"fmt"
	"math"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/labstack/echo/v5"
	"github.com/open-sspm/open-sspm/internal/connectors/configstore"
	"github.com/open-sspm/open-sspm/internal/db/gen"
)

func TestHandleOktaAppShowRedirectsIntegratedApps(t *testing.T) {
	withCommandSearchTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries, h *Handlers) {
		upsertCommandSearchConnectorConfig(t, ctx, pool, configstore.KindOkta, true, configstore.OktaConfig{Domain: "example.okta.com"})
		runID := insertCommandSearchSyncRun(t, ctx, pool, configstore.KindOkta, "example.okta.com")
		insertCommandSearchOktaApp(t, ctx, q, runID, "github-sso", "GitHub SSO", "GitHub SSO", "active")

		if err := q.UpsertIntegrationOktaAppMap(ctx, gen.UpsertIntegrationOktaAppMapParams{
			IntegrationKind:   configstore.KindGitHub,
			OktaSourceKind:    configstore.KindOkta,
			OktaSourceName:    "example.okta.com",
			OktaAppExternalID: "github-sso",
		}); err != nil {
			t.Fatalf("UpsertIntegrationOktaAppMap(): %v", err)
		}

		c, rec := newTestContext(http.MethodGet, "http://example.com/assigned-apps/example.okta.com/github-sso")
		(*c).SetPath("/assigned-apps/:sourceName/:externalID")
		(*c).SetPathValues(echo.PathValues{
			{Name: "sourceName", Value: "example.okta.com"},
			{Name: "externalID", Value: "github-sso"},
		})

		if err := h.HandleOktaAppShow(c); err != nil {
			t.Fatalf("HandleOktaAppShow(): %v", err)
		}
		if rec.Code != http.StatusSeeOther {
			t.Fatalf("status = %d, want %d", rec.Code, http.StatusSeeOther)
		}
		if location := rec.Header().Get(echo.HeaderLocation); location != "/accounts/github" {
			t.Fatalf("location = %q, want %q", location, "/accounts/github")
		}
		c, rec = newTestContext(http.MethodGet, "http://example.com/assigned-apps/example.okta.com/github-sso/assignments?q=Alex")
		c.SetPath("/assigned-apps/:sourceName/:externalID/assignments")
		c.SetPathValues(echo.PathValues{{Name: "sourceName", Value: "example.okta.com"}, {Name: "externalID", Value: "github-sso"}})
		if err := h.HandleOktaAppAssignments(c); err != nil || rec.Code != http.StatusOK {
			t.Fatalf("explicit assignments status=%d err=%v", rec.Code, err)
		}
		assertContains(t, rec.Body.String(), "GitHub SSO")
		assertContains(t, rec.Body.String(), "No assigned accounts found")
	})
}

func TestHandleOktaAppShowReadsAssignmentsFromGenericEntitlements(t *testing.T) {
	withCommandSearchTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries, h *Handlers) {
		upsertCommandSearchConnectorConfig(t, ctx, pool, configstore.KindOkta, true, configstore.OktaConfig{Domain: "example.okta.com"})
		runID := insertCommandSearchSyncRun(t, ctx, pool, configstore.KindOkta, "example.okta.com")
		insertCommandSearchOktaApp(t, ctx, q, runID, "payroll-app", "Payroll", "payroll", "active")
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
		insertDashboardEntitlement(t, ctx, pool, runID, userID, "application_assignment", "payroll-app", "GROUP", `{"attributes":{"profile":{"appUserName":"alice.payroll"}}}`)
		insertDashboardEntitlement(t, ctx, pool, runID, userID, "group_membership", "group:00g-eng", "member", `{"attributes":{"target":{"external_id":"00g-eng","display_name":"Engineering"}}}`)
		insertDashboardEntitlement(t, ctx, pool, runID, groupID, "application_assignment", "payroll-app", "1", `{"attributes":{"target":{"external_id":"payroll-app","display_name":"Payroll"}}}`)

		c, rec := newTestContext(http.MethodGet, "http://example.com/assigned-apps/example.okta.com/payroll-app")
		(*c).SetPath("/assigned-apps/:sourceName/:externalID")
		(*c).SetPathValues(echo.PathValues{
			{Name: "sourceName", Value: "example.okta.com"},
			{Name: "externalID", Value: "payroll-app"},
		})

		if err := h.HandleOktaAppShow(c); err != nil {
			t.Fatalf("HandleOktaAppShow(): %v", err)
		}
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want %d; body=%s", rec.Code, http.StatusOK, rec.Body.String())
		}

		body := rec.Body.String()
		assertContains(t, body, "Payroll")
		assertContains(t, body, "Alice Example")
		assertContains(t, body, "alice@example.com")
		assertContains(t, body, "Engineering")
		assertContains(t, body, "appUserName: alice.payroll")
		assertNotContains(t, body, "No Okta users are assigned to this app.")
	})
}

type oktaGrantingGroupQueries struct {
	gen.DBTX
	batches [][]int64
}

func (db *oktaGrantingGroupQueries) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	if strings.HasPrefix(sql, "-- name: ListOktaAppGrantingGroupsFromEntitlementsForAccounts ") {
		db.batches = append(db.batches, args[1].([]int64))
	}
	return db.DBTX.Query(ctx, sql, args...)
}

func TestHandleOktaAppShowGrantingGroupLookups(t *testing.T) {
	withCommandSearchTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries, h *Handlers) {
		const source = "example.okta.com"
		upsertCommandSearchConnectorConfig(t, ctx, pool, configstore.KindOkta, true, configstore.OktaConfig{Domain: source})
		runID := insertCommandSearchSyncRun(t, ctx, pool, configstore.KindOkta, source)
		insertCommandSearchOktaApp(t, ctx, q, runID, "payroll", "Payroll", "payroll", "active")
		assign := func(name string, scopes ...string) int64 {
			t.Helper()
			id := insertCommandSearchAccount(t, ctx, pool, runID, commandSearchAccountSeed{
				SourceKind: configstore.KindOkta, SourceName: source, ExternalID: name, DisplayName: name,
				Status: "ACTIVE", AccountKind: "human", EntityCategory: "user", RawJSON: "{}",
			})
			for _, scope := range scopes {
				insertDashboardEntitlement(t, ctx, pool, runID, id, "application_assignment", "payroll", scope, "{}")
			}
			return id
		}
		assign("Alice", "GROUP", "USER")
		bob := assign("Bob", " gRoUp ")
		assign("Carol", "OTHER")

		for _, tc := range []struct {
			name, query, wantText string
			wantBatches           [][]int64
		}{
			{"empty", "?q=missing", "No assigned accounts found", nil},
			{"direct", "?q=Alice", "assigned direct", nil},
			{"mixed", "", "(unknown)", [][]int64{{bob}}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				db := &oktaGrantingGroupQueries{DBTX: pool}
				h.Q = gen.New(db)
				c, rec := newTestContext(http.MethodGet, "http://example.com/assigned-apps/example.okta.com/payroll"+tc.query)
				c.SetPath("/assigned-apps/:sourceName/:externalID")
				c.SetPathValues(echo.PathValues{{Name: "sourceName", Value: source}, {Name: "externalID", Value: "payroll"}})
				if err := h.HandleOktaAppShow(c); err != nil || rec.Code != http.StatusOK {
					t.Fatalf("app show: status %d, err %v", rec.Code, err)
				}
				if !slices.EqualFunc(db.batches, tc.wantBatches, slices.Equal[[]int64]) {
					t.Errorf("granting group batches = %v, want %v", db.batches, tc.wantBatches)
				}
				assertContains(t, rec.Body.String(), tc.wantText)
			})
		}
	})
}

func TestHandleOktaAppAssignmentsClampsFilteredPages(t *testing.T) {
	withCommandSearchTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries, h *Handlers) {
		const source = "example.okta.com"
		upsertCommandSearchConnectorConfig(t, ctx, pool, configstore.KindOkta, true, configstore.OktaConfig{Domain: source})
		runID := insertCommandSearchSyncRun(t, ctx, pool, configstore.KindOkta, source)
		insertCommandSearchOktaApp(t, ctx, q, runID, "payroll", "Payroll", "payroll", "active")
		for _, limit := range []int32{0, 1} {
			rows, err := q.ListOktaAppAssignedAccountsFromEntitlementsPageByQuery(ctx, gen.ListOktaAppAssignedAccountsFromEntitlementsPageByQueryParams{
				SourceName: source, AppExternalID: "payroll", RequestedPage: 1, PageLimit: limit,
			})
			if err != nil || len(rows) != 0 {
				t.Errorf("empty app with limit %d returned %d rows, err = %v", limit, len(rows), err)
			}
		}
		assign := func(name, status, category string) int64 {
			t.Helper()
			id := insertCommandSearchAccount(t, ctx, pool, runID, commandSearchAccountSeed{
				SourceKind: configstore.KindOkta, SourceName: source, ExternalID: name, DisplayName: name,
				Status: status, AccountKind: "human", EntityCategory: category, RawJSON: "{}",
			})
			insertDashboardEntitlement(t, ctx, pool, runID, id, "application_assignment", "payroll", "GROUP", "{}")
			return id
		}
		for i := 1; i <= 40; i++ {
			assign(fmt.Sprintf("Staff %02d", i), "ACTIVE", "user")
		}
		last := assign("Staff 41", "ACTIVE", "unknown")
		insertDashboardEntitlement(t, ctx, pool, runID, last, "application_assignment", "payroll", " user ", `{"profile":{"appUserName":"winner"}}`)
		insertDashboardEntitlement(t, ctx, pool, runID, last, "application_assignment", "payroll", "USER", `{"profile":{"appUserName":"later"}}`)
		assign("Staff 42", "active", "user")
		assign(" GrOuP:Staff", "ACTIVE", "unknown")
		assign("Other", "ACTIVE", "user")

		for _, tc := range []struct {
			page         int
			want, absent string
		}{
			{2, "Showing 21–40 of 41", "Staff 41"},
			{math.MaxInt, "Showing 41–41 of 41", "Staff 40"},
		} {
			c, rec := newTestContext(http.MethodGet, "http://example.com/assigned-apps/"+source+"/payroll/assignments?state=active&q=staff&page="+strconv.Itoa(tc.page))
			c.SetPath("/assigned-apps/:sourceName/:externalID/assignments")
			c.SetPathValues(echo.PathValues{{Name: "sourceName", Value: source}, {Name: "externalID", Value: "payroll"}})
			if err := h.HandleOktaAppAssignments(c); err != nil || rec.Code != http.StatusOK {
				t.Fatalf("page %d: status %d, err %v", tc.page, rec.Code, err)
			}
			body := rec.Body.String()
			assertContains(t, body, tc.want)
			assertNotContains(t, body, tc.absent)
			if tc.page == math.MaxInt {
				assertContains(t, body, "appUserName: winner")
				assertNotContains(t, body, "appUserName: later")
			}
		}
	})
}

func TestHandleOktaAppShowRejectsNestedExternalIDs(t *testing.T) {
	c, rec := newTestContext(http.MethodGet, "http://example.com/assigned-apps/example.okta.com/nested/app")
	(*c).SetPath("/assigned-apps/:sourceName/:externalID")
	(*c).SetPathValues(echo.PathValues{
		{Name: "sourceName", Value: "example.okta.com"},
		{Name: "externalID", Value: "nested/app"},
	})

	h := &Handlers{}
	if err := h.HandleOktaAppShow(c); err != nil {
		t.Fatalf("HandleOktaAppShow(): %v", err)
	}
	if rec.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusNotFound)
	}
}

func TestHandleAppsResultsSkipStatusOptions(t *testing.T) {
	withCommandSearchTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries, h *Handlers) {
		upsertCommandSearchConnectorConfig(t, ctx, pool, configstore.KindOkta, true, configstore.OktaConfig{Domain: "example.okta.com"})
		runID := insertCommandSearchSyncRun(t, ctx, pool, configstore.KindOkta, "example.okta.com")
		insertCommandSearchOktaApp(t, ctx, q, runID, "payroll", "Payroll", "payroll", "ACTIVE")
		insertCommandSearchOktaApp(t, ctx, q, runID, "archive", "Archive", "archive", "INACTIVE")

		const target = "http://example.com/assigned-apps?status=ACTIVE"
		c, rec := newTestContext(http.MethodGet, target)
		c.Request().Header.Set("HX-Request", "true")
		c.Request().Header.Set("HX-Target", "apps-results")
		if err := h.HandleApps(c); err != nil || rec.Code != http.StatusOK {
			t.Fatalf("results status=%d err=%v", rec.Code, err)
		}
		assertContains(t, rec.Body.String(), "Payroll")
		assertNotContains(t, rec.Body.String(), "Archive")
		if len(h.oktaAppStatusesCache.entries) != 0 {
			t.Error("results fragment populated the status options cache")
		}

		// The full page still suggests statuses outside the filtered results.
		c, rec = newTestContext(http.MethodGet, target)
		if err := h.HandleApps(c); err != nil || rec.Code != http.StatusOK {
			t.Fatalf("full page status=%d err=%v", rec.Code, err)
		}
		assertContains(t, rec.Body.String(), "INACTIVE")
	})
}

func TestHandleAppsScopesToConfiguredOktaSource(t *testing.T) {
	withCommandSearchTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries, h *Handlers) {
		upsertCommandSearchConnectorConfig(t, ctx, pool, configstore.KindOkta, true, configstore.OktaConfig{Domain: "acme.okta.com"})
		activeRunID := insertCommandSearchSyncRun(t, ctx, pool, configstore.KindOkta, "acme.okta.com")
		retiredRunID := insertCommandSearchSyncRun(t, ctx, pool, configstore.KindOkta, "retired.okta.com")

		insertCommandSearchOktaAppForSource(t, ctx, q, activeRunID, "acme.okta.com", "active-app", "Active App", "active_app", "ACTIVE")
		insertCommandSearchOktaAppForSource(t, ctx, q, retiredRunID, "retired.okta.com", "retired-app", "Retired App", "retired_app", "INACTIVE")

		c, rec := newTestContext(http.MethodGet, "http://example.com/assigned-apps")
		if err := h.HandleApps(c); err != nil {
			t.Fatalf("HandleApps(): %v", err)
		}
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want %d", rec.Code, http.StatusOK)
		}
		body := rec.Body.String()
		assertContains(t, body, "Active App")
		assertNotContains(t, body, "Retired App")

		// Direct detail URL for retired Okta app must 404.
		detailCtx, detailRec := newTestContext(http.MethodGet, "http://example.com/assigned-apps/retired.okta.com/retired-app")
		detailCtx.SetPath("/assigned-apps/:sourceName/:externalID")
		detailCtx.SetPathValues(echo.PathValues{
			{Name: "sourceName", Value: "retired.okta.com"},
			{Name: "externalID", Value: "retired-app"},
		})
		if err := h.HandleOktaAppShow(detailCtx); err != nil {
			t.Fatalf("HandleOktaAppShow(retired): %v", err)
		}
		if detailRec.Code != http.StatusNotFound {
			t.Fatalf("retired detail status = %d, want 404", detailRec.Code)
		}

		// Disabling Okta must not leak previously synced rows.
		upsertCommandSearchConnectorConfig(t, ctx, pool, configstore.KindOkta, false, configstore.OktaConfig{Domain: "acme.okta.com"})
		c, rec = newTestContext(http.MethodGet, "http://example.com/assigned-apps")
		if err := h.HandleApps(c); err != nil {
			t.Fatalf("HandleApps(disabled): %v", err)
		}
		body = rec.Body.String()
		assertNotContains(t, body, "Active App")
		assertNotContains(t, body, "Retired App")
	})
}
