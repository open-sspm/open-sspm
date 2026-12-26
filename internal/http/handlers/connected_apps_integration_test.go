package handlers

import (
	"context"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/labstack/echo/v5"
	"github.com/open-sspm/open-sspm/internal/connectors/configstore"
	"github.com/open-sspm/open-sspm/internal/db/gen"
)

func TestHandleConnectedAppShowUsesLiveDiscoveryPosture(t *testing.T) {
	withCommandSearchTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries, h *Handlers) {
		upsertCommandSearchConnectorConfig(t, ctx, pool, configstore.KindGoogleWorkspace, true, configstore.GoogleWorkspaceConfig{
			CustomerID:          "C0123",
			DelegatedAdminEmail: "admin@example.com",
			AuthType:            configstore.GoogleWorkspaceAuthTypeADC,
			ServiceAccountEmail: "svc@example.com",
		})

		runID := insertCommandSearchSyncRun(t, ctx, pool, configstore.KindGoogleWorkspace, "C0123")
		appID := insertCommandSearchAppAsset(t, ctx, q, runID, configstore.KindGoogleWorkspace, "C0123", connectedAppAssetKindGoogle, "client-123.apps.googleusercontent.com", "", "OAuth Approval Client", "active")
		insertCommandSearchDiscoveryApp(
			t,
			ctx,
			pool,
			q,
			runID,
			configstore.KindGoogleWorkspace,
			"C0123",
			"orphaned-client",
			"Orphaned Client",
			"example.com",
			"Example",
			"client-123.apps.googleusercontent.com",
		)

		body := renderAppAssetShow(t, h, appID)
		assertContains(t, body, "Orphaned Client")
		assertContains(t, body, "Unmanaged")
		assertContains(t, body, "High")

		if _, err := pool.Exec(ctx, "UPDATE app_assets SET expired_at=now(), expired_run_id=$1 WHERE id=$2", runID, appID); err != nil {
			t.Fatal(err)
		}
		refreshHandlerReadModels(t, h)
		id := strconv.FormatInt(appID, 10)
		for path, handler := range map[string]func(*echo.Context) error{
			"/oauth-apps/": h.HandleConnectedAppShow,
			"/app-assets/": h.HandleAppAssetShow,
		} {
			c, rec := newTestContext(http.MethodGet, "http://example.com"+path+id)
			c.SetPath(path + ":id")
			c.SetPathValues(echo.PathValues{{Name: "id", Value: id}})
			if err := handler(c); err != nil || rec.Code != http.StatusNotFound {
				t.Fatalf("expired %s status=%d err=%v", path, rec.Code, err)
			}
		}
		c, rec := newTestContext(http.MethodGet, "http://example.com/app-assets?source_kind=google_workspace&asset_kind=google_oauth_client")
		if err := h.HandleAppAssets(c); err != nil || rec.Code != http.StatusOK {
			t.Fatalf("expired OAuth list status=%d err=%v", rec.Code, err)
		}
		assertNotContains(t, rec.Body.String(), "OAuth Approval Client")
	})
}

func TestHandleConnectedAppsRedirectNormalizesPreviousReviewState(t *testing.T) {
	h := &Handlers{}

	c, rec := newTestContext(http.MethodGet, "http://example.com/oauth-apps?review_state=needs_revocation&page=2&q=drive")

	if err := h.HandleConnectedApps(c); err != nil {
		t.Fatalf("HandleConnectedApps(): %v", err)
	}
	if rec.Code != http.StatusSeeOther {
		t.Fatalf("status = %d, want %d; body=%s", rec.Code, http.StatusSeeOther, rec.Body.String())
	}
	if got := rec.Header().Get(echo.HeaderLocation); got != "/app-assets?asset_kind=google_oauth_client&governance_state=action_required&page=2&q=drive&source_kind=google_workspace" {
		t.Fatalf("location = %q", got)
	}
}

func TestHandleConnectedAppShowRedirectsToCanonicalAppAsset(t *testing.T) {
	withCommandSearchTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries, h *Handlers) {
		runID := insertCommandSearchSyncRun(t, ctx, pool, configstore.KindGoogleWorkspace, "C0123")
		appID := insertCommandSearchAppAsset(t, ctx, q, runID, configstore.KindGoogleWorkspace, "C0123", connectedAppAssetKindGoogle, "client-123.apps.googleusercontent.com", "", "OAuth Approval Client", "active")

		target := "http://example.com/oauth-apps/" + strconv.FormatInt(appID, 10)
		c, rec := newTestContext(http.MethodGet, target)
		(*c).SetPath("/oauth-apps/:id")
		(*c).SetPathValues(echo.PathValues{{Name: "id", Value: strconv.FormatInt(appID, 10)}})

		if err := h.HandleConnectedAppShow(c); err != nil {
			t.Fatalf("HandleConnectedAppShow(%d): %v", appID, err)
		}
		if rec.Code != http.StatusSeeOther {
			t.Fatalf("status = %d, want %d; body=%s", rec.Code, http.StatusSeeOther, rec.Body.String())
		}
		if got := rec.Header().Get(echo.HeaderLocation); got != "/app-assets/"+strconv.FormatInt(appID, 10) {
			t.Fatalf("location = %q, want %q", got, "/app-assets/"+strconv.FormatInt(appID, 10))
		}
	})
}

func renderAppAssetShow(t *testing.T, h *Handlers, appID int64) string {
	t.Helper()
	refreshHandlerReadModels(t, h)

	target := "http://example.com/app-assets/" + strconv.FormatInt(appID, 10)
	c, rec := newTestContext(http.MethodGet, target)
	(*c).SetPath("/app-assets/:id")
	(*c).SetPathValues(echo.PathValues{{Name: "id", Value: strconv.FormatInt(appID, 10)}})

	if err := h.HandleAppAssetShow(c); err != nil {
		t.Fatalf("HandleAppAssetShow(%d): %v", appID, err)
	}
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d; body=%s", rec.Code, http.StatusOK, rec.Body.String())
	}
	return rec.Body.String()
}

type identityLookupTrace struct {
	single, bulk atomic.Int32
}

func (tr *identityLookupTrace) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	name, _, _ := strings.Cut(data.SQL, " :")
	switch name {
	case "-- name: GetIdentityBySourceAndExternalID", "-- name: FindUnambiguousIdentityByPrimaryEmail":
		tr.single.Add(1)
	case "-- name: FindIdentitiesBySourceAndExternalIDs", "-- name: FindUnambiguousIdentitiesByPrimaryEmails":
		tr.bulk.Add(1)
	}
	return ctx
}

func (*identityLookupTrace) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func TestHandleAppAssetShowIdentityLinks(t *testing.T) {
	for _, tc := range []struct{ source, asset, ref, credential string }{
		{configstore.KindEntra, "entra_application", "app_asset", "entra_client_secret"},
		{configstore.KindGoogleWorkspace, connectedAppAssetKindGoogle, connectedAppAssetKindGoogle, "google_oauth_grant"},
	} {
		t.Run(tc.asset, func(t *testing.T) {
			withCommandSearchTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries, h *Handlers) {
				var trace identityLookupTrace
				cfg := pool.Config()
				cfg.ConnConfig.Tracer = &trace
				traced, err := pgxpool.NewWithConfig(ctx, cfg)
				if err != nil {
					t.Fatal(err)
				}
				defer traced.Close()
				h.Q = gen.New(traced)

				run := insertCommandSearchSyncRun(t, ctx, pool, tc.source, "tenant")
				app := insertCommandSearchAppAsset(t, ctx, q, run, tc.source, "tenant", tc.asset, "client", "", "Client", "active")
				account := insertCommandSearchIdentity(t, ctx, pool, "human", "account@example.com", "Account")
				byEmail := insertCommandSearchIdentity(t, ctx, pool, "human", "email@example.com", "Email")
				for _, ext := range []string{"user-1", "email@example.com"} {
					id := insertCommandSearchAccount(t, ctx, pool, run, commandSearchAccountSeed{
						SourceKind: tc.source, SourceName: "tenant", ExternalID: ext, Status: "active",
						AccountKind: "human", EntityCategory: "user", RawJSON: "{}",
					})
					insertCommandSearchIdentityAccountLink(t, ctx, pool, account, id)
				}
				addOwner := func(ext, email string) {
					t.Helper()
					if _, err := q.UpsertAppAssetOwnersBulkBySource(ctx, gen.UpsertAppAssetOwnersBulkBySourceParams{
						SourceKind: tc.source, SourceName: "tenant", SeenInRunID: run,
						AssetKinds: []string{tc.asset}, AssetExternalIds: []string{"client"},
						OwnerKinds: []string{"user"}, OwnerExternalIds: []string{ext},
						OwnerDisplayNames: []string{"Owner"}, OwnerEmails: []string{email}, RawJsons: [][]byte{[]byte("{}")},
					}); err != nil {
						t.Fatal(err)
					}
					if _, err := q.PromoteAppAssetOwnersSeenInRunBySource(ctx, gen.PromoteAppAssetOwnersSeenInRunBySourceParams{
						SourceKind: tc.source, SourceName: "tenant", LastObservedRunID: run,
					}); err != nil {
						t.Fatal(err)
					}
				}
				addCredential := func(id, ext, label string) {
					t.Helper()
					insertNonHumanCredentialArtifact(t, ctx, pool, run, nonHumanCredentialArtifactSeed{
						SourceKind: tc.source, SourceName: "tenant", AssetRefKind: tc.ref, AssetRefExternalID: tc.asset + ":client",
						CredentialKind: tc.credential, ExternalID: id, DisplayName: id, Status: "active",
						CreatedByExternalID: ext, CreatedByDisplayName: label,
					})
				}
				check := func(stage string, wantSingle, wantBulk int32, links map[int64]int) string {
					t.Helper()
					body := renderAppAssetShow(t, h, app)
					single, bulk := trace.single.Swap(0), trace.bulk.Swap(0)
					if single != wantSingle || bulk != wantBulk {
						t.Errorf("%s: got %d single and %d bulk lookups, want %d and %d", stage, single, bulk, wantSingle, wantBulk)
					}
					total := 0
					for id, want := range links {
						total += want
						if got := strings.Count(body, fmt.Sprintf(`href="/identities/%d"`, id)); got != want {
							t.Errorf("%s identity %d: got %d links, want %d", stage, id, got, want)
						}
					}
					if got := strings.Count(body, `href="/identities/`); got != total {
						t.Errorf("%s got %d identity links, want %d", stage, got, total)
					}
					return body
				}

				check("empty", 0, 0, nil)
				addOwner(" USER-1 ", "email@example.com")
				check("owner", 1, 0, map[int64]int{account: 1})
				for i := range 8 {
					addCredential(fmt.Sprint(i), "user-1", "alternate@example.com")
				}
				check("repeated", 1, 0, map[int64]int{account: 9})

				fallback := insertCommandSearchIdentity(t, ctx, pool, "human", "fallback@example.com", "Fallback")
				addOwner("unknown", " EMAIL@example.com ")
				addCredential("priority", "EMAIL@example.com", "Account")
				addCredential("display", "missing", "Person <FALLBACK@example.com>")
				for _, label := range []string{"A", "B"} {
					insertCommandSearchIdentity(t, ctx, pool, "human", "shared@example.com", label)
				}
				addCredential("ambiguous", "other", "shared@example.com")
				addCredential("absent", "absent", "absent@example.com")
				body := check("mixed", 0, 2, map[int64]int{account: 9, byEmail: 2, fallback: 1})
				assertContains(t, body, "shared@example.com")
				assertContains(t, body, "absent@example.com")
			})
		})
	}
}
