package handlers

import (
	"context"
	"net/http"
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
		assertContains(t, body, "Showing 1-1 of 1")
		assertNotContains(t, body, "All GitHub accounts are linked to an identity.")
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
		assertContains(t, body, "Showing 1-1 of 1")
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
