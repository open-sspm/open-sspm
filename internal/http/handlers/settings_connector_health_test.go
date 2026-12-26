package handlers

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/labstack/echo/v5"
	"github.com/labstack/echo/v5/middleware"
	"github.com/open-sspm/open-sspm/internal/config"
	"github.com/open-sspm/open-sspm/internal/connectors/configstore"
	connregistry "github.com/open-sspm/open-sspm/internal/connectors/registry"
	"github.com/open-sspm/open-sspm/internal/db/gen"
)

func TestSizeConnectorHealthErrorMessage(t *testing.T) {
	cases := []struct {
		name                 string
		in                   string
		wantPreviewRunes     int
		wantFullRunes        int
		wantPreviewTruncated bool
		wantFullTruncated    bool
		wantNewline          bool
	}{
		{
			name: "empty message",
			in:   "   ",
		},
		{
			name:                 "preview truncation only",
			in:                   strings.Repeat("a", connectorHealthErrorPreviewRunes+5),
			wantPreviewRunes:     connectorHealthErrorPreviewRunes,
			wantFullRunes:        connectorHealthErrorPreviewRunes + 5,
			wantPreviewTruncated: true,
		},
		{
			name:                 "full truncation",
			in:                   strings.Repeat("b", connectorHealthErrorFullRunes+17),
			wantPreviewRunes:     connectorHealthErrorPreviewRunes,
			wantFullRunes:        connectorHealthErrorFullRunes,
			wantPreviewTruncated: true,
			wantFullTruncated:    true,
		},
		{
			name:                 "preserves utf8 and line breaks",
			in:                   "line 1\n" + strings.Repeat("界", connectorHealthErrorPreviewRunes+1),
			wantPreviewRunes:     connectorHealthErrorPreviewRunes,
			wantFullRunes:        len("line 1\n") + connectorHealthErrorPreviewRunes + 1,
			wantPreviewTruncated: true,
			wantNewline:          true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			preview, full, previewTruncated, fullTruncated := sizeConnectorHealthErrorMessage(tc.in)
			if !utf8.ValidString(preview) || !utf8.ValidString(full) {
				t.Fatalf("invalid UTF-8 in output: preview=%q full=%q", preview, full)
			}
			if got := utf8.RuneCountInString(preview); got != tc.wantPreviewRunes {
				t.Fatalf("preview rune count = %d, want %d", got, tc.wantPreviewRunes)
			}
			if got := utf8.RuneCountInString(full); got != tc.wantFullRunes {
				t.Fatalf("full rune count = %d, want %d", got, tc.wantFullRunes)
			}
			if previewTruncated != tc.wantPreviewTruncated || fullTruncated != tc.wantFullTruncated {
				t.Fatalf("truncation = (%v, %v), want (%v, %v)", previewTruncated, fullTruncated, tc.wantPreviewTruncated, tc.wantFullTruncated)
			}
			if tc.wantNewline && !strings.Contains(full, "\n") {
				t.Fatalf("expected line break to be preserved in full message")
			}
		})
	}
}

func TestConnectorHealthRequestedRollupKeys_IncludeVault(t *testing.T) {
	cfg := config.Config{
		SyncDiscoveryEnabled:  true,
		SyncInterval:          15 * time.Minute,
		SyncDiscoveryInterval: 30 * time.Minute,
	}
	states := []connregistry.ConnectorState{
		{
			Definition: testConnectorDefinition{kind: configstore.KindVault},
			Configured: true,
			SourceName: "prod-vault",
		},
		{
			Definition: testConnectorDefinition{kind: configstore.KindGoogleWorkspace},
			Configured: true,
			SourceName: "C0123",
			Config: configstore.GoogleWorkspaceConfig{
				DiscoveryEnabled: true,
			},
		},
	}

	keys := connectorHealthRequestedRollupKeys(cfg, states)
	if len(keys) != 3 {
		t.Fatalf("key count = %d, want 3", len(keys))
	}

	want := map[syncRollupKey]struct{}{
		{kind: configstore.KindVault, name: "prod-vault", mode: string(connregistry.RunModeFull)}:           {},
		{kind: configstore.KindGoogleWorkspace, name: "C0123", mode: string(connregistry.RunModeFull)}:      {},
		{kind: configstore.KindGoogleWorkspace, name: "C0123", mode: string(connregistry.RunModeDiscovery)}: {},
	}
	for _, key := range keys {
		if _, ok := want[key]; !ok {
			t.Fatalf("unexpected key = %#v", key)
		}
		delete(want, key)
	}
	if len(want) != 0 {
		t.Fatalf("missing keys = %#v", want)
	}
}

type stubConnectorHealthSyncRunner struct {
	err error
}

func (r stubConnectorHealthSyncRunner) RunOnce(context.Context) error {
	return r.err
}

func TestHandleConnectorHealthLoadsNavigationOnlyForPages(t *testing.T) {
	withCommandSearchTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, _ *gen.Queries, h *Handlers) {
		upsertCommandSearchConnectorConfig(t, ctx, pool, configstore.KindGitHub, true, configstore.GitHubConfig{
			Org: "acme", Token: "github-token",
		})
		h.Syncer = stubConnectorHealthSyncRunner{}
		h.RulesetsCacheTTL = time.Minute
		for _, tc := range []struct {
			name, hx, boosted, target string
			wantPage                  bool
		}{
			{"page", "", "", "", true},
			{"target without HX request", "", "", "connector-health-panel", true},
			{"panel", "true", "", "connector-health-panel", false},
			{"boosted", "true", "true", "connector-health-panel", true},
			{"other target", "true", "", "other", true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				navAccessed := false
				h.rulesetsCache.now = func() time.Time {
					navAccessed = true
					return time.Now()
				}
				c, rec := newTestContext(http.MethodGet, "/settings/connector-health")
				c.Request().Header.Set("HX-Request", tc.hx)
				c.Request().Header.Set("HX-Boosted", tc.boosted)
				c.Request().Header.Set("HX-Target", tc.target)
				c.Set(middleware.DefaultCSRFConfig.ContextKey, "health-csrf")
				if err := h.HandleConnectorHealth(c); err != nil {
					t.Fatal(err)
				}
				if rec.Code != http.StatusOK {
					t.Fatalf("status = %d, want 200", rec.Code)
				}
				body := rec.Body.String()
				assertContains(t, body, "GitHub has never synced")
				assertContains(t, body, `name="csrf" value="health-csrf"`)
				hasPage := strings.Contains(body, "Skip to main content")
				if navAccessed != tc.wantPage || hasPage != tc.wantPage {
					t.Fatalf("navigation accessed = %t, page rendered = %t, want both %t", navAccessed, hasPage, tc.wantPage)
				}
			})
		}
	})
}

func TestHandleConnectorHealthSyncHTMXReturnsPanelFragment(t *testing.T) {
	withCommandSearchTestDatabase(t, func(ctx context.Context, _ *pgxpool.Pool, _ *gen.Queries, h *Handlers) {
		upsertCommandSearchConnectorConfig(t, ctx, h.Pool, configstore.KindGitHub, true, configstore.GitHubConfig{
			Org:   "acme",
			Token: "github-token",
		})
		h.Syncer = stubConnectorHealthSyncRunner{}
		h.RulesetsCacheTTL = time.Minute

		c, rec := newConnectorHealthSyncFormContext(url.Values{
			"connector_kind": {configstore.KindGitHub},
			"source_name":    {"acme"},
		})
		c.Request().Header.Set("HX-Request", "true")
		c.Request().AddCookie(&http.Cookie{Name: flashToastCookieName, Value: "old"})
		c.Set(middleware.DefaultCSRFConfig.ContextKey, "health-csrf")

		if err := h.HandleConnectorHealthSync(c); err != nil {
			t.Fatalf("HandleConnectorHealthSync(): %v", err)
		}
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want %d; body=%s", rec.Code, http.StatusOK, rec.Body.String())
		}
		if got := rec.Header().Get("HX-Redirect"); got != "" {
			t.Fatalf("HX-Redirect = %q, want empty", got)
		}
		trigger := rec.Header().Get("HX-Trigger")
		if !strings.Contains(trigger, `"osspm:toast"`) || !strings.Contains(trigger, `"osspm:connector-health-changed"`) {
			t.Fatalf("HX-Trigger = %q, want toast and connector-health event", trigger)
		}
		body := rec.Body.String()
		assertContains(t, body, `name="csrf" value="health-csrf"`)
		if len(h.rulesetsCache.entries) != 0 {
			t.Fatal("sync fragment loaded navigation")
		}
		if cookies := rec.Result().Cookies(); len(cookies) != 1 || cookies[0].Name != flashToastCookieName || cookies[0].MaxAge >= 0 {
			t.Fatal("expected the previous flash toast to be consumed")
		}
		if !strings.Contains(body, `id="connector-health-panel"`) {
			t.Fatalf("body missing connector-health panel: %s", body)
		}
		if strings.Contains(body, `<body`) {
			t.Fatalf("body rendered full page instead of panel fragment")
		}
	})
}

func newConnectorHealthSyncFormContext(values url.Values) (*echo.Context, *httptest.ResponseRecorder) {
	req := httptest.NewRequest(http.MethodPost, "http://example.com/settings/connector-health/sync", strings.NewReader(values.Encode()))
	req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationForm)
	rec := httptest.NewRecorder()
	e := echo.New()
	c := e.NewContext(req, rec)
	c.SetPath("/settings/connector-health/sync")
	return c, rec
}

func TestConnectorHealthWarningsKeepDifferentSyncTimesSeparate(t *testing.T) {
	stale := connectorHealthResult{status: connectorHealthStale, needsAttention: true, lastSuccessLabel: "3d ago"}
	lanes := []connectorHealthLaneResult{
		{lane: connectorHealthLane{label: "Full"}, result: stale},
		{lane: connectorHealthLane{label: "Discovery"}, result: stale},
	}
	warnings, destructive := connectorHealthWarnings("Entra", lanes)
	if !destructive || len(warnings) != 1 || warnings[0] != "Entra last synced 3d ago (full and discovery)." {
		t.Fatal(warnings)
	}
	lanes[1].result.lastSuccessLabel = "4d ago"
	warnings, _ = connectorHealthWarnings("Entra", lanes)
	if len(warnings) != 2 || warnings[1] != "Entra last synced 4d ago (discovery)." {
		t.Fatal(warnings)
	}
}

func TestExpectedIntervalForSyncKindHonorsGoogleWorkspaceInterval(t *testing.T) {
	t.Parallel()

	cfg := config.Config{
		SyncInterval:                15 * time.Minute,
		SyncGoogleWorkspaceInterval: 45 * time.Minute,
	}
	if got := expectedIntervalForSyncKind(cfg, "google_workspace"); got != 45*time.Minute {
		t.Fatalf("expectedIntervalForSyncKind(google_workspace) = %v, want 45m", got)
	}
}
