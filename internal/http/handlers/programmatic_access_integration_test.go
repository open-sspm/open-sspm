package handlers

import (
	"context"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"golang.org/x/net/html"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/labstack/echo/v5"
	"github.com/open-sspm/open-sspm/internal/connectors/configstore"
	"github.com/open-sspm/open-sspm/internal/db/gen"
)

type assetCredentialQueryCounter struct {
	gen.DBTX
	reads atomic.Int32
}

func (db *assetCredentialQueryCounter) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	if strings.HasPrefix(sql, "-- name: ListCredentialArtifactCountsByAssetRef ") {
		db.reads.Add(1)
	}
	return db.DBTX.Query(ctx, sql, args...)
}

func TestHandleAppAssetsPaginatesAcrossConfiguredSources(t *testing.T) {
	withCommandSearchTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries, h *Handlers) {
		upsertCommandSearchConnectorConfig(t, ctx, pool, configstore.KindEntra, true, configstore.EntraConfig{
			TenantID:     "tenant-1",
			ClientID:     "client-1",
			ClientSecret: "secret-1",
		})
		upsertCommandSearchConnectorConfig(t, ctx, pool, configstore.KindGitHub, true, configstore.GitHubConfig{
			Org:   "acme",
			Token: "token-1",
		})

		entraRunID := insertCommandSearchSyncRun(t, ctx, pool, configstore.KindEntra, "tenant-1")
		githubRunID := insertCommandSearchSyncRun(t, ctx, pool, configstore.KindGitHub, "acme")

		for i := 1; i <= 11; i++ {
			insertCommandSearchAppAsset(
				t,
				ctx,
				q,
				entraRunID,
				configstore.KindEntra,
				"tenant-1",
				"entra_application",
				fmt.Sprintf("entra-asset-%02d", i),
				"",
				fmt.Sprintf("Asset %02d", i),
				"active",
			)
		}
		for i := 12; i <= 21; i++ {
			insertCommandSearchAppAsset(
				t,
				ctx,
				q,
				githubRunID,
				configstore.KindGitHub,
				"acme",
				"github_app",
				fmt.Sprintf("github-asset-%02d", i),
				"",
				fmt.Sprintf("Asset %02d", i),
				"active",
			)
		}

		insertNonHumanCredentialArtifact(t, ctx, pool, entraRunID, nonHumanCredentialArtifactSeed{
			SourceKind: configstore.KindEntra, SourceName: "tenant-1", AssetRefKind: "app_asset",
			AssetRefExternalID: "entra_application:entra-asset-01", CredentialKind: "token", ExternalID: "entra-token",
		})
		for _, token := range []string{"github-token-a", "github-token-b"} {
			insertNonHumanCredentialArtifact(t, ctx, pool, githubRunID, nonHumanCredentialArtifactSeed{
				SourceKind: configstore.KindGitHub, SourceName: "acme", AssetRefKind: "app_asset",
				AssetRefExternalID: "github-asset-20", CredentialKind: "token", ExternalID: token,
			})
		}

		db := &assetCredentialQueryCounter{DBTX: pool}
		h.Q = gen.New(db)
		c, rec := newTestContext(http.MethodGet, "http://example.com/app-assets")
		if err := h.HandleAppAssets(c); err != nil || rec.Code != http.StatusOK {
			t.Fatalf("first page: status %d, err %v", rec.Code, err)
		}
		// Check the labels and counts shown together in each mobile row.
		tokens := html.NewTokenizer(rec.Body)
		var asset, label string
		counts := make(map[string]string)
		for kind := tokens.Next(); kind != html.ErrorToken; kind = tokens.Next() {
			if kind != html.TextToken {
				continue
			}
			value := strings.TrimSpace(string(tokens.Text()))
			if value == "" {
				continue
			}
			if strings.HasPrefix(value, "Asset ") {
				asset = value
			} else if label == "Credentials" && asset != "" {
				counts[asset] = value
				asset = ""
			}
			label = value
		}
		for name, want := range map[string]string{"Asset 01": "1", "Asset 02": "0", "Asset 20": "2"} {
			if got := counts[name]; got != want {
				t.Errorf("%s credentials = %q, want %q", name, got, want)
			}
		}
		if got := db.reads.Load(); got != 1 {
			t.Fatalf("credential reads for two sources = %d, want 1", got)
		}

		c, rec = newTestContext(http.MethodGet, "http://example.com/app-assets?page=2")

		if err := h.HandleAppAssets(c); err != nil {
			t.Fatalf("HandleAppAssets(): %v", err)
		}
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want %d; body=%s", rec.Code, http.StatusOK, rec.Body.String())
		}

		body := rec.Body.String()
		assertContains(t, body, "Asset 21")
		assertContains(t, body, "Page 2 of 2")
		assertContains(t, body, "Result 21 of 21")
		assertContains(t, body, `href="/app-assets"`)
		assertNotContains(t, body, "Asset 01")
	})
}

func TestHandleAppAssetsRendersGoogleOAuthSlice(t *testing.T) {
	withCommandSearchTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries, h *Handlers) {
		upsertCommandSearchConnectorConfig(t, ctx, pool, configstore.KindGoogleWorkspace, true, configstore.GoogleWorkspaceConfig{
			CustomerID:          "C0123",
			DelegatedAdminEmail: "admin@example.com",
			AuthType:            configstore.GoogleWorkspaceAuthTypeADC,
			ServiceAccountEmail: "svc@example.com",
		})

		runID := insertCommandSearchSyncRun(t, ctx, pool, configstore.KindGoogleWorkspace, "C0123")
		needsReviewID := insertCommandSearchAppAsset(t, ctx, q, runID, configstore.KindGoogleWorkspace, "C0123", connectedAppAssetKindGoogle, "client-123.apps.googleusercontent.com", "", "OAuth Approval Client", "active")
		unreviewedID := insertCommandSearchAppAsset(t, ctx, q, runID, configstore.KindGoogleWorkspace, "C0123", connectedAppAssetKindGoogle, "client-456.apps.googleusercontent.com", "", "Shadow OAuth Client", "active")

		if _, err := q.UpsertAppAssetGovernance(ctx, gen.UpsertAppAssetGovernanceParams{
			AppAssetID:      needsReviewID,
			GovernanceState: "action_required",
		}); err != nil {
			t.Fatalf("UpsertAppAssetGovernance: %v", err)
		}

		target := "http://example.com/app-assets?source_kind=google_workspace&asset_kind=google_oauth_client&governance_state=action_required"
		c, rec := newTestContext(http.MethodGet, target)

		if err := h.HandleAppAssets(c); err != nil {
			t.Fatalf("HandleAppAssets(): %v", err)
		}
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want %d; body=%s", rec.Code, http.StatusOK, rec.Body.String())
		}

		body := rec.Body.String()
		assertContains(t, body, "OAuth apps")
		assertContains(t, body, "/app-assets/"+fmt.Sprint(needsReviewID))
		assertNotContains(t, body, "/app-assets/"+fmt.Sprint(unreviewedID))
		assertContains(t, body, "Action required")
		assertContains(t, body, "OAuth Approval Client")
	})
}

func TestHandleConnectedAppsRedirectPreservesUnavailableOAuthSlice(t *testing.T) {
	withCommandSearchTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, _ *gen.Queries, h *Handlers) {
		c, rec := newTestContext(http.MethodGet, "http://example.com/oauth-apps")

		if err := h.HandleConnectedApps(c); err != nil {
			t.Fatalf("HandleConnectedApps(): %v", err)
		}
		if rec.Code != http.StatusSeeOther {
			t.Fatalf("status = %d, want %d; body=%s", rec.Code, http.StatusSeeOther, rec.Body.String())
		}

		location := rec.Header().Get(echo.HeaderLocation)
		if location != "/app-assets?asset_kind=google_oauth_client&source_kind=google_workspace" {
			t.Fatalf("location = %q", location)
		}

		follow, followRec := newTestContext(http.MethodGet, "http://example.com"+location)
		if err := h.HandleAppAssets(follow); err != nil {
			t.Fatalf("HandleAppAssets(): %v", err)
		}
		if followRec.Code != http.StatusOK {
			t.Fatalf("status = %d, want %d; body=%s", followRec.Code, http.StatusOK, followRec.Body.String())
		}

		body := followRec.Body.String()
		assertContains(t, body, "OAuth apps")
		assertContains(t, body, connectorUnavailableMessage("Google Workspace", false, false))
		assertNotContains(t, body, "Configure and enable GitHub, Google Workspace, Microsoft Entra, or Vault connectors to populate app assets.")
	})
}

func TestHandleCredentialsHTMXReturnsResultsAndHintState(t *testing.T) {
	withCommandSearchTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, _ *gen.Queries, h *Handlers) {
		upsertCommandSearchConnectorConfig(t, ctx, pool, configstore.KindGitHub, true, configstore.GitHubConfig{
			Org:   "acme",
			Token: "token-1",
		})

		c, rec := newTestContext(http.MethodGet, "http://example.com/credentials?owner=me&q=alice&source_kind=github")
		(*c).Request().Header.Set("HX-Request", "true")
		(*c).Request().Header.Set("HX-Target", "credentials-results")

		if err := h.HandleCredentials(c); err != nil {
			t.Fatalf("HandleCredentials(): %v", err)
		}
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want %d; body=%s", rec.Code, http.StatusOK, rec.Body.String())
		}

		body := rec.Body.String()
		assertContains(t, body, `id="credentials-results"`)
		assertContains(t, body, `id="askbar-credentials-hints"`)
		assertContains(t, body, `hx-swap-oob="outerHTML"`)
		assertContains(t, body, `q=alice&amp;source_kind=github`)
		assertContains(t, body, `aria-current="page">owner:me`)
		assertNotContains(t, body, `data-osspm-askbar`)
		assertNotContains(t, body, "<!doctype html>")
	})
}

func TestCredentialAsset(t *testing.T) {
	withCommandSearchTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries, h *Handlers) {
		db := &resourceQueryCounter{DBTX: pool}
		h.Q = gen.New(db)
		check := func(ref string, reads int, want credentialAssetDetails) {
			t.Helper()
			db.reads = 0
			got, err := h.credentialAsset(ctx, " google_workspace ", " acme ", "app_asset", ref)
			if err != nil || db.reads != reads || got.Href != want.Href || got.Name != want.Name ||
				got.LikelyOwners != want.LikelyOwners || !slices.Equal(got.Owners, want.Owners) {
				t.Fatalf("%q: got %+v, %d reads, err=%v; want %+v, %d reads", ref, got, db.reads, err, want, reads)
			}
		}

		const ref = "google_oauth_client:client:1"
		check("unqualified", 0, credentialAssetDetails{})
		check(ref, 1, credentialAssetDetails{})
		run := insertCommandSearchSyncRun(t, ctx, pool, "google_workspace", "acme")
		exec := func(sql string, args ...any) {
			t.Helper()
			if _, err := pool.Exec(ctx, sql, args...); err != nil {
				t.Fatal(err)
			}
		}
		exec(`INSERT INTO app_assets (source_kind, source_name, asset_kind, external_id, last_observed_run_id, expired_at)
			VALUES ('google_workspace', 'other', 'google_oauth_client', 'client:1', $1, NULL),
			       ('other', 'acme', 'google_oauth_client', 'client:1', $1, NULL),
			       ('google_workspace', 'acme', 'google_oauth_client', 'expired', $1, now()),
			       ('google_workspace', 'acme', 'google_oauth_client', 'unseen', NULL, NULL)`, run)
		other := insertCommandSearchAppAsset(t, ctx, q, run, "google_workspace", "acme", "other", "client:1", "", "Other", "active")
		check("other:client:1", 1, credentialAssetDetails{Href: fmt.Sprintf("/app-assets/%d", other), Name: "Other"})
		check(ref, 1, credentialAssetDetails{})
		check("google_oauth_client:expired", 1, credentialAssetDetails{})
		check("google_oauth_client:unseen", 1, credentialAssetDetails{})

		id := insertCommandSearchAppAsset(t, ctx, q, run, "google_workspace", "acme", "google_oauth_client", "client:1", "", " Client ", "active")
		want := credentialAssetDetails{Href: fmt.Sprintf("/app-assets/%d", id), Name: "Client", LikelyOwners: true}
		check(ref, 1, want)
		exec(`INSERT INTO app_asset_owners (app_asset_id, owner_kind, owner_external_id, last_observed_run_id, expired_at)
			VALUES ($1, 'user', 'expired', $2, now()), ($1, 'user', 'unseen', NULL, NULL)`, id, run)
		check(ref, 1, want)

		exec(`INSERT INTO app_asset_owners (app_asset_id, owner_kind, owner_external_id, owner_display_name, owner_email, last_observed_run_id)
			VALUES ($1, 'user', 'Zulu', '', '', $2),
			       ($1, 'user', 'email', ' ', ' beta@example.test ', $2),
			       ($1, 'user', 'first', ' alpha ', 'ignored', $2),
			       ($1, 'user', 'second', 'ALPHA', '', $2),
			       ($1, 'user', 'third', 'ALPHA', '', $2),
			       ($1, 'user', '', '', '', $2)`, id, run)
		want.Owners = []string{"—", "alpha", "ALPHA", "ALPHA", "beta@example.test", "Zulu"}
		check(ref, 1, want)
	})
}

func TestCredentialAssetManyGoogleOwners(t *testing.T) {
	withCommandSearchTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries, h *Handlers) {
		run := insertCommandSearchSyncRun(t, ctx, pool, "google_workspace", "acme")
		id := insertCommandSearchAppAsset(t, ctx, q, run, "google_workspace", "acme", "google_oauth_client", "client", "", "Client", "active")
		_, err := pool.Exec(ctx, `INSERT INTO app_asset_owners (app_asset_id, owner_kind, owner_external_id, last_observed_run_id)
			SELECT $1, 'user', 'user-' || lpad(i::text, 4, '0'), $2 FROM generate_series(1000, 1, -1) i`, id, run)
		if err != nil {
			t.Fatal(err)
		}
		db := &resourceQueryCounter{DBTX: pool}
		h.Q = gen.New(db)
		asset, err := h.credentialAsset(ctx, "google_workspace", "acme", "google_oauth_client", "client")
		if err != nil || db.reads != 1 || !asset.LikelyOwners || len(asset.Owners) != 1000 {
			t.Fatalf("owners=%d likely=%v reads=%d err=%v", len(asset.Owners), asset.LikelyOwners, db.reads, err)
		}
		for i, owner := range asset.Owners {
			if want := fmt.Sprintf("user-%04d", i+1); owner != want {
				t.Fatalf("owner %d = %q, want %q", i, owner, want)
			}
		}
	})
}
