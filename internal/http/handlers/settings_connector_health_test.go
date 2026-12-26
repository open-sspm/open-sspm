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

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/labstack/echo/v5"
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

type connectorHealthQueryCounter struct {
	gen.DBTX
	calls int
}

func (db *connectorHealthQueryCounter) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	db.calls++
	return db.DBTX.Query(ctx, sql, args...)
}

func TestHandleConnectorHealthErrorDetailsPairedLanes(t *testing.T) {
	withCommandSearchTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, _ *gen.Queries, h *Handlers) {
		_, err := pool.Exec(ctx, `
			INSERT INTO sync_runs (source_kind, source_name, run_mode, status, finished_at, message) VALUES
			  ('okta', 'acme', 'full', 'error', now() - interval '2 min', 'detail-old'),
			  ('okta', 'acme', 'full', 'error', now() - interval '1 min', 'detail-first'),
			  ('okta', 'acme', 'full', 'error', now() - interval '1 min', 'detail-second'),
			  ('entra', 'acme', 'discovery', 'error', now() - interval '1 min', 'detail-tied'),
			  ('entra', 'acme', 'discovery', 'canceled', now(), 'detail-newest'),
			  ('okta', 'acme', 'discovery', 'error', now(), 'detail-wrong-mode'),
			  ('entra', 'acme', 'full', 'error', now(), 'detail-wrong-kind'),
			  ('okta', 'other', 'full', 'error', now(), 'detail-wrong-name'),
			  ('okta', 'acme', 'full', 'success', now(), 'detail-success'),
			  ('okta', 'acme', 'full', 'running', NULL, 'detail-running')`)
		if err != nil {
			t.Fatal(err)
		}

		render := func(name string, wantCalls int) string {
			t.Helper()
			db := &connectorHealthQueryCounter{DBTX: pool}
			h.Q = gen.New(db)
			target := connectorHealthErrorDetailsURL([]string{"okta", "entra", "okta"},
				[]connregistry.RunMode{connregistry.RunModeFull, connregistry.RunModeDiscovery, connregistry.RunModeFull}, name, "Test")
			c, rec := newTestContext(http.MethodGet, target)
			if err := h.HandleConnectorHealthErrorDetails(c); err != nil || rec.Code != http.StatusOK {
				t.Fatalf("error details: status %d, err %v, body %s", rec.Code, err, rec.Body.String())
			}
			if db.calls != wantCalls {
				t.Fatalf("got %d queries, want %d", db.calls, wantCalls)
			}
			return rec.Body.String()
		}

		body := render("acme", 1)
		// Equal times follow request order, then descending run ID within each lane.
		want := []string{"detail-newest", "detail-second", "detail-first", "detail-tied", "detail-second"}
		if got := strings.Count(body, "detail-"); got != len(want) {
			t.Fatalf("got %d messages, want %d: %s", got, len(want), body)
		}
		for _, message := range want {
			_, rest, found := strings.Cut(body, message)
			if !found {
				t.Fatalf("expected %q next in %s", message, body)
			}
			body = rest
		}

		empty := render("empty", 2)
		if !strings.Contains(empty, "No failed runs") || strings.Count(empty, "Last successful sync Never") != 3 {
			t.Fatalf("missing per-lane fallback: %s", empty)
		}
	})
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

func TestHandleConnectorHealthSyncHTMXReturnsPanelFragment(t *testing.T) {
	withCommandSearchTestDatabase(t, func(ctx context.Context, _ *pgxpool.Pool, _ *gen.Queries, h *Handlers) {
		upsertCommandSearchConnectorConfig(t, ctx, h.Pool, configstore.KindGitHub, true, configstore.GitHubConfig{
			Org:   "acme",
			Token: "github-token",
		})
		h.Syncer = stubConnectorHealthSyncRunner{}

		c, rec := newConnectorHealthSyncFormContext(url.Values{
			"connector_kind": {configstore.KindGitHub},
			"source_name":    {"acme"},
		})
		c.Request().Header.Set("HX-Request", "true")
		c.Request().Header.Set("HX-Target", "connector-health-panel")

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
