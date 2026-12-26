package handlers

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/labstack/echo/v5"
	"github.com/labstack/echo/v5/middleware"
	"github.com/open-sspm/open-sspm/internal/auth"
	"github.com/open-sspm/open-sspm/internal/connectors/configstore"
	"github.com/open-sspm/open-sspm/internal/db/gen"
	"github.com/open-sspm/open-sspm/internal/http/authn"
)

type connectorReadLog struct {
	gen.DBTX
	names []string
}

func (db *connectorReadLog) record(sql string) {
	name, _, _ := strings.Cut(strings.TrimPrefix(sql, "-- name: "), " :")
	db.names = append(db.names, name)
}

func (db *connectorReadLog) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	db.record(sql)
	return db.DBTX.Query(ctx, sql, args...)
}

func (db *connectorReadLog) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	db.record(sql)
	return db.DBTX.QueryRow(ctx, sql, args...)
}

func TestConnectorDialogReads(t *testing.T) {
	withCommandSearchTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, _ *gen.Queries, h *Handlers) {
		upsertCommandSearchConnectorConfig(t, ctx, pool, configstore.KindGitHub, true, configstore.GitHubConfig{
			Org: "sample-org", Token: "synthetic-saved",
		})
		h.Registry.EnableStateCache(time.Minute)
		h.RulesetsCacheTTL = time.Minute
		db := &connectorReadLog{DBTX: pool}
		h.Q = gen.New(db)
		checkReads := func(label string, want ...string) {
			t.Helper()
			if !slices.Equal(db.names, want) {
				t.Errorf("%s reads = %v, want %v", label, db.names, want)
			}
			db.names = nil
		}
		get := func(kind string) string {
			t.Helper()
			path, render := "/settings/connectors?open=github", h.HandleConnectors
			if kind != "" {
				path, render = "/settings/connectors/"+kind+"/dialog", h.HandleConnectorDialog
			}
			c, rec := newTestContext(http.MethodGet, path)
			c.SetPathValues(echo.PathValues{{Name: "kind", Value: kind}})
			c.Set(middleware.DefaultCSRFConfig.ContextKey, "dialog-csrf")
			c.Set(authn.ContextKeyPrincipal, auth.Principal{Role: auth.RoleAdmin})
			if err := render(c); err != nil {
				t.Fatal(err)
			}
			if rec.Code != http.StatusOK {
				t.Fatalf("%s status = %d", path, rec.Code)
			}
			body := rec.Body.String()
			assertNotContains(t, body, "synthetic-saved")
			return body
		}
		// Prime the registry and layout caches before measuring each scenario.
		get("github")
		db.names = nil
		body := get("github")
		checkReads("GitHub without push")
		assertContains(t, body, "sample-org")
		assertContains(t, body, "****aved")
		assertContains(t, body, "dialog-csrf")

		upsertCommandSearchConnectorConfig(t, ctx, pool, configstore.KindOkta, true, configstore.OktaConfig{
			Domain: "sample.okta.com", EventHookEnabled: true, EventHookSecret: "synthetic-hook",
			EventInboxMode: configstore.OktaEventInboxModeEventHook,
		})
		h.Registry.InvalidateStateCache()
		get("github")
		db.names = nil
		body = get("github")
		checkReads("GitHub with push")
		assertContains(t, body, "GitHub configuration")
		body = get("okta")
		checkReads("Okta with push", "GetEventInboxStatusBySource")
		assertContains(t, body, "Waiting for events")
		assertNotContains(t, body, "synthetic-hook")
		body = get("")
		checkReads("full page", "ListIdentitySourceSettings", "GetEventInboxStatusBySource")
		assertContains(t, body, "GitHub configuration")
		assertContains(t, body, "Use Okta as identity source")
		assertContains(t, body, "Inbox: Waiting for events")

		rejectedSave := func(kind string, form url.Values) string {
			t.Helper()
			c, rec := newConnectorActionFormContext(http.MethodPost, "/settings/connectors/"+kind, kind, form)
			c.Request().Header.Set("HX-Request", "true")
			c.Set(middleware.DefaultCSRFConfig.ContextKey, "dialog-csrf")
			if err := h.HandleConnectorAction(c); err != nil {
				t.Fatal(err)
			}
			if rec.Code != http.StatusUnprocessableEntity {
				t.Fatalf("invalid %s status = %d", kind, rec.Code)
			}
			checkReads(kind+" save", "GetConnectorConfig", "ListConnectorSecretsByKind")
			body := rec.Body.String()
			assertContains(t, body, "dialog-csrf")
			assertNotContains(t, body, "synthetic-draft")
			assertNotContains(t, body, "****raft")
			return body
		}
		body = rejectedSave("github", url.Values{
			"enterprise": {"draft-enterprise"}, "token": {"synthetic-draft"},
		})
		assertContains(t, body, "draft-enterprise")
		assertContains(t, body, "****aved")
		assertNotContains(t, body, "synthetic-saved")

		if _, err := pool.Exec(ctx, "UPDATE connector_secrets SET ciphertext = decode('00', 'hex') WHERE kind='github'"); err != nil {
			t.Fatal(err)
		}
		h.Registry.InvalidateStateCache()
		body = get("github")
		assertContains(t, body, "Can’t read configuration")
		assertNotContains(t, body, "GitHub configuration")
		assertNotContains(t, body, "****aved")

		h.Cfg.ConnectorSecretKey = nil
		h.Registry.SetConnectorSecretKey(nil)
		get("vault")
		db.names = nil
		body = rejectedSave("vault", url.Values{
			"address": {"https://draft.example.com"}, "token": {"synthetic-draft"},
		})
		assertContains(t, body, "server has no encryption key")
		assertContains(t, body, "https://draft.example.com")
	})
}

func TestHandleConnectorSaveRefreshesSourceStateAndDiscoveryVisibility(t *testing.T) {
	withCommandSearchTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries, h *Handlers) {
		// Saving a connector preserves its enabled state. Start with a working
		// source and opt it into discovery through the configuration form.
		upsertCommandSearchConnectorConfig(t, ctx, pool, configstore.KindOkta, true, configstore.OktaConfig{Domain: "acme.okta.com", Token: "existing"})
		runID := insertCommandSearchSyncRun(t, ctx, pool, configstore.KindOkta, "acme.okta.com")
		insertCommandSearchDiscoveryApp(
			t,
			ctx,
			pool,
			q,
			runID,
			configstore.KindOkta,
			"acme.okta.com",
			"visible-after-save",
			"Visible After Save",
			"visible.example.com",
			"Example",
			"visible-after-save",
		)

		body := renderDiscoveryApps(t, h, "http://example.com/discovery/apps")
		assertNotContains(t, body, "Visible After Save")

		c, rec := newConnectorActionFormContext(http.MethodPost, "http://example.com/settings/connectors/okta", "okta", url.Values{
			"domain":            {"acme.okta.com"},
			"token":             {"token-1"},
			"discovery_enabled": {"true"},
		})

		if err := h.HandleConnectorAction(c); err != nil {
			t.Fatalf("HandleConnectorAction(save okta): %v", err)
		}
		if rec.Code != http.StatusSeeOther {
			t.Fatalf("status = %d, want %d; body=%s", rec.Code, http.StatusSeeOther, rec.Body.String())
		}

		var enabled, configured, discoveryEnabled bool
		if err := pool.QueryRow(ctx, `
			SELECT enabled, configured, discovery_enabled
			FROM connector_source_state
			WHERE source_kind = 'okta' AND source_name = 'acme.okta.com'
		`).Scan(&enabled, &configured, &discoveryEnabled); err != nil {
			t.Fatalf("select connector_source_state: %v", err)
		}
		if !enabled || !configured || !discoveryEnabled {
			t.Fatalf("connector_source_state = enabled=%v configured=%v discovery_enabled=%v", enabled, configured, discoveryEnabled)
		}

		body = renderDiscoveryApps(t, h, "http://example.com/discovery/apps")
		assertContains(t, body, "Visible After Save")
	})
}

func TestConnectorValidationKeepsModeAndPublicFieldsOnly(t *testing.T) {
	withCommandSearchTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries, h *Handlers) {
		upsertCommandSearchConnectorConfig(t, ctx, pool, configstore.KindVault, true, configstore.VaultConfig{Address: "https://vault.example.com", AuthType: configstore.VaultAuthTypeToken, Token: "existing-credential"})
		for _, hx := range []bool{false, true} {
			c, rec := newConnectorActionFormContext(http.MethodPost, "http://example.com/settings/connectors/vault", "vault", url.Values{
				"address":            {"https://new.example.com"},
				"namespace":          {"test-namespace"},
				"auth_type":          {"approle"},
				"approle_mount_path": {"custom-approle"},
				"approle_secret_id":  {"new-credential"},
			})
			if hx {
				c.Request().Header.Set("HX-Request", "true")
			}
			if err := h.HandleConnectorAction(c); err != nil {
				t.Fatal(err)
			}
			if hx && rec.Code != http.StatusUnprocessableEntity {
				t.Fatalf("invalid Vault config status = %d", rec.Code)
			}
			body := rec.Body.String()
			for _, want := range []string{"test-namespace", "custom-approle", "https://new.example.com", `value="approle" selected`, "Re-enter any new credentials", "removes the stored token"} {
				assertContains(t, body, want)
			}
			assertNotContains(t, body, "new-credential")
			assertNotContains(t, body, "existing-credential")
		}
	})
}

func TestHandleConnectorSaveHTMXReturnsToastAndOOBPanel(t *testing.T) {
	withCommandSearchTestDatabase(t, func(_ context.Context, _ *pgxpool.Pool, _ *gen.Queries, h *Handlers) {
		c, rec := newConnectorActionFormContext(http.MethodPost, "http://example.com/settings/connectors/okta", "okta", url.Values{
			"domain":            {"acme.okta.com"},
			"token":             {"token-1"},
			"discovery_enabled": {"true"},
		})
		c.Request().Header.Set("HX-Request", "true")

		if err := h.HandleConnectorAction(c); err != nil {
			t.Fatalf("HandleConnectorAction(save okta htmx): %v", err)
		}
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want %d; body=%s", rec.Code, http.StatusOK, rec.Body.String())
		}
		trigger := rec.Header().Get("HX-Trigger")
		if !strings.Contains(trigger, `"osspm:toast"`) || !strings.Contains(trigger, `"osspm:connectors-changed"`) {
			t.Fatalf("HX-Trigger = %q, want toast and connectors-changed", trigger)
		}
		body := rec.Body.String()
		assertContains(t, body, `id="connectors-panel"`)
		assertContains(t, body, `hx-swap-oob="outerHTML"`)
		assertNotContains(t, body, `<body`)
	})
}

func TestHandleConnectorInvalidToggleHTMXRerendersRow(t *testing.T) {
	withCommandSearchTestDatabase(t, func(_ context.Context, _ *pgxpool.Pool, _ *gen.Queries, h *Handlers) {
		cases := []struct {
			name            string
			target          string
			wildcard        string
			form            url.Values
			wantNotContains []string
		}{
			{
				name:            "toggle unconfigured connector",
				target:          "http://example.com/settings/connectors/okta/toggle",
				wildcard:        "okta/toggle",
				form:            url.Values{"enabled": {"true"}},
				wantNotContains: []string{`id="connector-okta-modal"`, `HX-Redirect`},
			},
			{
				name:            "authoritative toggle on unconfigured connector",
				target:          "http://example.com/settings/connectors/okta/authoritative",
				wildcard:        "okta/authoritative",
				form:            url.Values{"authoritative": {"true"}},
				wantNotContains: []string{`id="connector-okta-modal"`, `hx-post="/settings/connectors/okta"`},
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				c, rec := newConnectorActionFormContext(http.MethodPost, tc.target, tc.wildcard, tc.form)
				c.Request().Header.Set("HX-Request", "true")
				c.Request().Header.Set("HX-Target", "connector-row-okta")

				if err := h.HandleConnectorAction(c); err != nil {
					t.Fatalf("HandleConnectorAction(%s): %v", tc.wildcard, err)
				}
				if rec.Code != http.StatusUnprocessableEntity {
					t.Fatalf("status = %d, want %d; body=%s", rec.Code, http.StatusUnprocessableEntity, rec.Body.String())
				}
				if got := rec.Header().Get("HX-Retarget"); got != "" {
					t.Fatalf("HX-Retarget = %q, want empty", got)
				}
				if got := rec.Header().Get("HX-Reswap"); got != "" {
					t.Fatalf("HX-Reswap = %q, want empty", got)
				}
				if trigger := rec.Header().Get("HX-Trigger"); !strings.Contains(trigger, `"osspm:toast"`) {
					t.Fatalf("HX-Trigger = %q, want toast", trigger)
				}
				body := rec.Body.String()
				assertContains(t, body, `id="connector-row-okta"`)
				for _, bad := range tc.wantNotContains {
					assertNotContains(t, body, bad)
				}
			})
		}
	})
}

func TestHandleConnectorToggleRefreshesManagedStateThroughSourceState(t *testing.T) {
	withCommandSearchTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries, h *Handlers) {
		upsertCommandSearchConnectorConfig(t, ctx, pool, configstore.KindOkta, true, configstore.OktaConfig{
			Domain:           "acme.okta.com",
			Token:            "token-1",
			DiscoveryEnabled: true,
		})
		upsertCommandSearchConnectorConfig(t, ctx, pool, configstore.KindGitHub, true, configstore.GitHubConfig{
			Org:   "acme",
			Token: "github-token",
		})

		oktaRunID := insertCommandSearchSyncRun(t, ctx, pool, configstore.KindOkta, "acme.okta.com")
		_ = insertCommandSearchSyncRun(t, ctx, pool, configstore.KindGitHub, "acme")

		appID := insertCommandSearchDiscoveryApp(
			t,
			ctx,
			pool,
			q,
			oktaRunID,
			configstore.KindOkta,
			"acme.okta.com",
			"github-bound-app",
			"GitHub Bound App",
			"github.com",
			"GitHub",
			"github-bound-app",
		)
		upsertDiscoveryPrimaryBinding(t, ctx, q, appID, configstore.KindGitHub, "acme")

		before := getDiscoveryAppByIDForTest(t, ctx, q, h, appID)
		if before.ManagedState != "managed" || before.ManagedReason != "active_binding_fresh_sync" {
			t.Fatalf("before toggle posture = (%q, %q)", before.ManagedState, before.ManagedReason)
		}

		c, rec := newConnectorActionFormContext(http.MethodPost, "http://example.com/settings/connectors/github/toggle", "github/toggle", url.Values{
			"enabled": {"false"},
		})

		if err := h.HandleConnectorAction(c); err != nil {
			t.Fatalf("HandleConnectorAction(toggle github): %v", err)
		}
		if rec.Code != http.StatusSeeOther {
			t.Fatalf("status = %d, want %d; body=%s", rec.Code, http.StatusSeeOther, rec.Body.String())
		}

		var enabled bool
		if err := pool.QueryRow(ctx, `
			SELECT enabled
			FROM connector_source_state
			WHERE source_kind = 'github' AND source_name = 'acme'
		`).Scan(&enabled); err != nil {
			t.Fatalf("select connector_source_state github: %v", err)
		}
		if enabled {
			t.Fatalf("connector_source_state enabled = true, want false")
		}

		after := getDiscoveryAppByIDForTest(t, ctx, q, h, appID)
		if after.ManagedState != "unmanaged" || after.ManagedReason != "connector_disabled" {
			t.Fatalf("after toggle posture = (%q, %q)", after.ManagedState, after.ManagedReason)
		}
	})
}

func TestHandleSettingsUserDeleteDialogDoesNotOpenWhenForbidden(t *testing.T) {
	withCommandSearchTestDatabase(t, func(ctx context.Context, _ *pgxpool.Pool, q *gen.Queries, h *Handlers) {
		user, err := q.CreateAuthUser(ctx, gen.CreateAuthUserParams{
			Email:        "admin@example.com",
			PasswordHash: "test-password-hash",
			Role:         auth.RoleAdmin,
			IsActive:     true,
		})
		if err != nil {
			t.Fatalf("CreateAuthUser(): %v", err)
		}

		target := "http://example.com/settings/users/" + strconv.FormatInt(user.ID, 10) + "/delete"
		c, rec := newTestContext(http.MethodGet, target)
		c.SetPath("/settings/users/:id/delete")
		c.SetPathValues(echo.PathValues{{Name: "id", Value: strconv.FormatInt(user.ID, 10)}})
		c.Set(authn.ContextKeyPrincipal, auth.Principal{UserID: user.ID, Email: user.Email, Role: user.Role})
		c.Request().Header.Set("HX-Request", "true")

		if err := h.HandleSettingsUserDeleteDialog(c); err != nil {
			t.Fatalf("HandleSettingsUserDeleteDialog(): %v", err)
		}
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want %d; body=%s", rec.Code, http.StatusOK, rec.Body.String())
		}
		body := rec.Body.String()
		assertContains(t, body, "Delete not allowed")
		assertContains(t, body, "You cannot delete your own account.")
		assertNotContains(t, body, `id="settings-users-delete-modal"`)
		assertNotContains(t, body, "Delete account")
		if rec.Header().Get("HX-Retarget") != "#settings-users-panel" {
			t.Fatal("blocked delete must refresh the list with a message")
		}
	})
}

func newConnectorActionFormContext(method, target, wildcard string, values url.Values) (*echo.Context, *httptest.ResponseRecorder) {
	req := httptest.NewRequest(method, target, strings.NewReader(values.Encode()))
	req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationForm)
	rec := httptest.NewRecorder()
	e := echo.New()
	c := e.NewContext(req, rec)
	c.SetPath("/settings/connectors/*")
	c.SetPathValues(echo.PathValues{{Name: "*", Value: wildcard}})
	return c, rec
}
