package handlers

import (
	"context"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/labstack/echo/v5"
	"github.com/open-sspm/open-sspm/internal/connectors/configstore"
	"github.com/open-sspm/open-sspm/internal/connectors/registry"
	"github.com/open-sspm/open-sspm/internal/db/gen"
)

func TestHandleGitHubAccountsNeedingAnchorRendersAccounts(t *testing.T) {
	withCommandSearchTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, _ *gen.Queries, h *Handlers) {
		upsertCommandSearchConnectorConfig(t, ctx, pool, configstore.KindGitHub, true, configstore.GitHubConfig{
			Org:   "acme",
			Token: "token-1",
		})

		runID := insertCommandSearchSyncRun(t, ctx, pool, configstore.KindGitHub, "acme")
		insertCommandSearchAccount(t, ctx, pool, runID, commandSearchAccountSeed{
			SourceKind:     configstore.KindGitHub,
			SourceName:     "acme",
			ExternalID:     "octocat",
			Email:          "octocat@example.com",
			DisplayName:    "Octocat",
			Status:         "active",
			AccountKind:    "human",
			EntityCategory: registry.EntityCategoryUser,
			RawJSON:        `{"login":"octocat"}`,
		})

		c, rec := newTestContext(http.MethodGet, "http://example.com/accounts/needs-anchor/github/acme")
		(*c).SetPath("/accounts/needs-anchor/github/:org")
		(*c).SetPathValues(echo.PathValues{{Name: "org", Value: "acme"}})

		if err := h.HandleGitHubAccountsNeedingAnchor(c); err != nil {
			t.Fatalf("HandleGitHubAccountsNeedingAnchor(): %v", err)
		}
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want %d; body=%s", rec.Code, http.StatusOK, rec.Body.String())
		}

		body := rec.Body.String()
		assertContains(t, body, "octocat")
		assertContains(t, body, "1 result")
		assertNotContains(t, body, "All GitHub accounts are linked to an identity.")
	})
}

func TestHandleGitHubAccountsNeedingAnchorPagination(t *testing.T) {
	withCommandSearchTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, _ *gen.Queries, h *Handlers) {
		upsertCommandSearchConnectorConfig(t, ctx, pool, configstore.KindGitHub, true, configstore.GitHubConfig{
			Org: "acme", Token: "token-1",
		})
		runID := insertCommandSearchSyncRun(t, ctx, pool, configstore.KindGitHub, "acme")
		render := func(query string) string {
			t.Helper()
			c, rec := newTestContext(http.MethodGet, "http://example.com/accounts/needs-anchor/github/acme?"+query)
			c.SetPath("/accounts/needs-anchor/github/:org")
			c.SetPathValues(echo.PathValues{{Name: "org", Value: "acme"}})
			if err := h.HandleGitHubAccountsNeedingAnchor(c); err != nil || rec.Code != http.StatusOK {
				t.Fatalf("render %q: status %d, err %v", query, rec.Code, err)
			}
			return rec.Body.String()
		}

		assertContains(t, render(""), "All GitHub accounts are linked to an identity.")
		addMember := func(i int, category string) {
			t.Helper()
			insertCommandSearchAccount(t, ctx, pool, runID, commandSearchAccountSeed{
				SourceKind: configstore.KindGitHub, SourceName: "acme", ExternalID: fmt.Sprintf("member%02d", i),
				DisplayName: "Member", Status: "active", AccountKind: "human", EntityCategory: category, RawJSON: "{}",
			})
		}
		// Equal display names and emails force the external ID tie-breaker.
		for i := 20; i > 0; i-- {
			addMember(i, "user")
		}
		assertContains(t, render("page=2"), "Showing 1–20 of 20")

		addMember(21, "unknown")
		first := render("q=member")
		assertContains(t, first, "Showing 1–20 of 21")
		assertContains(t, first, "member20")
		assertNotContains(t, first, "member21")

		last := render("q=member&page=" + strconv.Itoa(math.MaxInt))
		assertContains(t, last, "Result 21 of 21")
		assertContains(t, last, "member21")
		assertNotContains(t, last, "member20")

		for i := 22; i <= 41; i++ {
			addMember(i, "user")
		}
		middle := render("q=member&page=2")
		assertContains(t, middle, "Showing 21–40 of 41")
		assertContains(t, middle, "member21")
		assertContains(t, middle, "member40")
		assertNotContains(t, middle, "member20")
		assertNotContains(t, middle, "member41")

		empty := render("q=absent&page=99")
		assertContains(t, empty, "No unlinked GitHub accounts match the current search.")
		assertContains(t, empty, "Clear search")
	})
}

func TestHandleDatadogAccountsNeedingAnchorOnlyIncludesUsers(t *testing.T) {
	withCommandSearchTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, _ *gen.Queries, h *Handlers) {
		upsertCommandSearchConnectorConfig(t, ctx, pool, configstore.KindDatadog, true, configstore.DatadogConfig{
			Site:   "datadoghq.com",
			APIKey: "api-key",
			AppKey: "app-key",
		})

		runID := insertCommandSearchSyncRun(t, ctx, pool, configstore.KindDatadog, "datadoghq.com")
		insertCommandSearchAccount(t, ctx, pool, runID, commandSearchAccountSeed{
			SourceKind:     configstore.KindDatadog,
			SourceName:     "datadoghq.com",
			ExternalID:     "user-1",
			Email:          "alice@example.com",
			DisplayName:    "Alice",
			Status:         "active",
			AccountKind:    "human",
			EntityCategory: registry.EntityCategoryUser,
			RawJSON:        `{}`,
		})
		insertCommandSearchAccount(t, ctx, pool, runID, commandSearchAccountSeed{
			SourceKind:     configstore.KindDatadog,
			SourceName:     "datadoghq.com",
			ExternalID:     "service_account:sa-1",
			Email:          "deploy-bot@example.com",
			DisplayName:    "Deploy Bot",
			Status:         "active",
			AccountKind:    "service",
			EntityCategory: registry.EntityCategoryServiceAccount,
			RawJSON:        `{}`,
		})
		insertCommandSearchAccount(t, ctx, pool, runID, commandSearchAccountSeed{
			SourceKind:     configstore.KindDatadog,
			SourceName:     "datadoghq.com",
			ExternalID:     "role:admin",
			DisplayName:    "Datadog Admin",
			Status:         "active",
			AccountKind:    "service",
			EntityCategory: registry.EntityCategoryRole,
			RawJSON:        `{}`,
		})

		c, rec := newTestContext(http.MethodGet, "http://example.com/accounts/needs-anchor/datadog/datadoghq.com")
		(*c).SetPath("/accounts/needs-anchor/datadog/:site")
		(*c).SetPathValues(echo.PathValues{{Name: "site", Value: "datadoghq.com"}})

		if err := h.HandleDatadogAccountsNeedingAnchor(c); err != nil {
			t.Fatalf("HandleDatadogAccountsNeedingAnchor(): %v", err)
		}
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want %d; body=%s", rec.Code, http.StatusOK, rec.Body.String())
		}

		body := rec.Body.String()
		assertContains(t, body, "Alice")
		assertContains(t, body, "1 result")
		assertNotContains(t, body, "Deploy Bot")
		assertNotContains(t, body, "Datadog Admin")
	})
}

func TestSourceAccountsNeedingAnchorValidatesRouteParams(t *testing.T) {
	withCommandSearchTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, _ *gen.Queries, h *Handlers) {
		upsertCommandSearchConnectorConfig(t, ctx, pool, configstore.KindGitHub, true, configstore.GitHubConfig{
			Org:   "acme",
			Token: "token-1",
		})
		upsertCommandSearchConnectorConfig(t, ctx, pool, configstore.KindDatadog, true, configstore.DatadogConfig{
			Site:   "datadoghq.com",
			APIKey: "api-key",
			AppKey: "app-key",
		})

		cases := []struct {
			name    string
			url     string
			path    string
			param   string
			value   string
			handler func(*echo.Context) error
		}{
			{
				name:    "missing github org",
				url:     "http://example.com/accounts/needs-anchor/github/",
				path:    "/accounts/needs-anchor/github/:org",
				param:   "org",
				value:   "",
				handler: h.HandleGitHubAccountsNeedingAnchor,
			},
			{
				name:    "unknown github org",
				url:     "http://example.com/accounts/needs-anchor/github/other",
				path:    "/accounts/needs-anchor/github/:org",
				param:   "org",
				value:   "other",
				handler: h.HandleGitHubAccountsNeedingAnchor,
			},
			{
				name:    "unknown datadog site",
				url:     "http://example.com/accounts/needs-anchor/datadog/datadoghq.eu",
				path:    "/accounts/needs-anchor/datadog/:site",
				param:   "site",
				value:   "datadoghq.eu",
				handler: h.HandleDatadogAccountsNeedingAnchor,
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				c, rec := newTestContext(http.MethodGet, tc.url)
				(*c).SetPath(tc.path)
				(*c).SetPathValues(echo.PathValues{{Name: tc.param, Value: tc.value}})
				if err := tc.handler(c); err != nil {
					t.Fatalf("handler(): %v", err)
				}
				if rec.Code != http.StatusNotFound {
					t.Fatalf("status = %d, want %d", rec.Code, http.StatusNotFound)
				}
			})
		}
	})
}

func TestManualAccountLinkRequiresCurrentSourceAndAuthoritativeTarget(t *testing.T) {
	withCommandSearchTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries, h *Handlers) {
		upsertCommandSearchConnectorConfig(t, ctx, pool, "github", true, configstore.GitHubConfig{Org: "sample", Token: "sample"})
		upsertCommandSearchConnectorConfig(t, ctx, pool, "okta", true, configstore.OktaConfig{Domain: "sample.okta.com", Token: "sample"})
		seed := func(kind, name, external string) int64 {
			run := insertCommandSearchSyncRun(t, ctx, pool, kind, name)
			return insertCommandSearchAccount(t, ctx, pool, run, commandSearchAccountSeed{
				SourceKind: kind, SourceName: name, ExternalID: external, DisplayName: external,
				Status: "active", AccountKind: "human", EntityCategory: registry.EntityCategoryUser, RawJSON: "{}",
			})
		}
		source := seed("github", "sample", "octocat")
		other := seed("github", "other", "wrong-tenant")
		anchor := seed("okta", "sample.okta.com", "okta-1")
		person := insertCommandSearchIdentity(t, ctx, pool, "human", "alex@example.com", "Alex Lee")
		unconfirmed := insertCommandSearchIdentity(t, ctx, pool, "human", "alex2@example.com", "Alex Lee")
		insertCommandSearchIdentitySourceSetting(t, ctx, pool, "okta", "sample.okta.com", true)
		insertCommandSearchIdentityAccountLink(t, ctx, pool, person, anchor)
		insertCommandSearchIdentityAccountLink(t, ctx, pool, unconfirmed, source)
		otherPerson := insertCommandSearchIdentity(t, ctx, pool, "human", "other@example.com", "Other person")
		pending, err := q.UpsertIdentityMatchCandidate(ctx, gen.UpsertIdentityMatchCandidateParams{
			AccountID: source, CandidateIdentityID: otherPerson, ConfidenceBand: "conflict", Score: 40, MatchReason: "ambiguous_email", ResolverVersion: "test", ResolverFingerprint: "ambiguous-link",
		})
		if err != nil {
			t.Fatal(err)
		}
		id := func(value int64) string { return strconv.FormatInt(value, 10) }
		search := func(accountID int64) *httptest.ResponseRecorder {
			c, rec := newTestContext(http.MethodGet, "http://example.com/links/targets?q=Alex&account_id="+id(accountID))
			c.Request().Header.Set("HX-Request", "true")
			c.Request().Header.Set("HX-Target", "link-matches-"+id(accountID))
			if err := h.HandleLinkTargets(c); err != nil {
				t.Fatal(err)
			}
			return rec
		}
		if got := search(other).Code; got != http.StatusNotFound {
			t.Fatalf("other tenant status=%d", got)
		}
		body := search(source).Body.String()
		assertContains(t, body, "alex@example.com")
		assertContains(t, body, "Currently linked to")
		assertContains(t, body, "Link octocat to #"+id(person))
		assertNotContains(t, body, "alex2@example.com")
		post := func(target, previous int64, back string) string {
			form := url.Values{"account_id": {id(source)}, "identity_id": {id(target)}, "previous_identity_id": {id(previous)}, "back": {back}}
			c, rec := newTestContext(http.MethodPost, "http://example.com/links")
			req := httptest.NewRequest(http.MethodPost, "http://example.com/links", strings.NewReader(form.Encode()))
			req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationForm)
			c.SetRequest(req)
			if err := h.HandleCreateLink(c); err != nil {
				t.Fatal(err)
			}
			if rec.Code != http.StatusSeeOther {
				t.Fatalf("status=%d", rec.Code)
			}
			return rec.Header().Get(echo.HeaderLocation)
		}
		queue := "/accounts/needs-anchor/github/sample?page=2&q=octo"
		post(person, 0, queue)
		post(unconfirmed, unconfirmed, queue)
		if got, err := q.GetIdentityAccountLinkByAccountID(ctx, source); err != nil || got.IdentityID != unconfirmed || got.LinkReason == "manual" {
			t.Fatalf("stale or ineligible link changed: %+v %v", got, err)
		}
		if got, err := q.GetIdentityMatchCandidate(ctx, pending.ID); err != nil || got.Status != "pending" {
			t.Fatalf("invalid link closed the pending suggestion: %q, %v", got.Status, err)
		}
		if got := post(person, unconfirmed, queue); got != queue {
			t.Fatalf("return to filtered queue = %q", got)
		}
		if got, err := q.GetIdentityMatchCandidate(ctx, pending.ID); err != nil || got.Status != "superseded" {
			t.Fatalf("candidate after link: %q, %v", got.Status, err)
		}
		stale, rec := newResolutionCandidateActionContext(pending.ID, "accept", "", true)
		if err := h.HandleIdentityResolutionCandidateAccept(stale); err != nil || rec.Code != http.StatusConflict {
			t.Fatalf("stale acceptance status %d, %v", rec.Code, err)
		}
		if got, err := q.GetIdentityAccountLinkByAccountID(ctx, source); err != nil || got.IdentityID != person || got.LinkReason != "manual" {
			t.Fatalf("link = %+v %v", got, err)
		}
		if got := search(source).Code; got != http.StatusNotFound {
			t.Fatalf("already linked status=%d", got)
		}
	})
}
