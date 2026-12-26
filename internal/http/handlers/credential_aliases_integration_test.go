package handlers

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-sspm/open-sspm/internal/db/gen"
)

type credentialAliasCounter struct {
	gen.DBTX
	calls int
}

func (m *credentialAliasCounter) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	m.calls++
	return m.DBTX.Query(ctx, sql, args...)
}

func TestListCredentialArtifactsForAsset(t *testing.T) {
	withCommandSearchTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, _ *gen.Queries, h *Handlers) {
		meter := &credentialAliasCounter{DBTX: pool}
		h.Q = gen.New(meter)
		for _, tc := range []struct {
			source, kind, id string
		}{
			{"entra", "entra_application", "entra123"},
			{"github", "github_app", "github123"},
			{"google_workspace", "google_oauth_client", "oauth123"},
			{"entra", "", "legacy"},
		} {
			run := insertCommandSearchSyncRun(t, ctx, pool, tc.source, "acme")
			asset := gen.GetAppAssetByIDRow{SourceKind: tc.source, SourceName: " acme ", AssetKind: tc.kind, ExternalID: tc.id}
			qualified := tc.kind + ":" + tc.id
			if tc.kind == "" {
				qualified = tc.id
			}
			add := func(source, name, kind, ref, ext, display string) int64 {
				return insertNonHumanCredentialArtifact(t, ctx, pool, run, nonHumanCredentialArtifactSeed{
					SourceKind: source, SourceName: name, AssetRefKind: kind, AssetRefExternalID: ref,
					CredentialKind: "key", ExternalID: tc.id + ext, DisplayName: display,
				})
			}
			z := add(tc.source, "acme", "app_asset", qualified, "z", "Zebra")
			a := add(tc.source, "acme", "app_asset", tc.id, "a", "alpha")
			b := add(tc.source, "acme", "app_asset", qualified, "b", " ALPHA ")
			add(tc.source, "other", "app_asset", qualified, "wrongName", "wrong")
			add("other", "acme", "app_asset", tc.id, "wrongKind", "wrong")
			add(tc.source, "acme", "app_asset", tc.id+"x", "otherID", "wrong")
			add(tc.source, "acme", "google_oauth_client", tc.id, "cross", "wrong")
			expired := add(tc.source, "acme", "app_asset", qualified, "expired", "expired")
			unseen := add(tc.source, "acme", "app_asset", tc.id, "unobserved", "unobserved")
			if _, err := pool.Exec(ctx, "UPDATE credential_artifacts SET expired_at=now() WHERE id=$1", expired); err != nil {
				t.Fatal(err)
			}
			if _, err := pool.Exec(ctx, "UPDATE credential_artifacts SET last_observed_run_id=NULL WHERE id=$1", unseen); err != nil {
				t.Fatal(err)
			}
			if _, err := pool.Exec(ctx, "INSERT INTO credential_artifact_risk_read_models(credential_artifact_id,risk_level) VALUES($1,'high')", a); err != nil {
				t.Fatal(err)
			}
			ids := []int64{a, b, z}
			if tc.source == "google_workspace" {
				ids = append(ids, add(tc.source, "acme", tc.kind, qualified, "oauth", "zz"))
			}
			meter.calls = 0
			rows, err := h.listCredentialArtifactsForAsset(ctx, asset)
			if err != nil {
				t.Fatal(err)
			}
			if meter.calls != 1 || len(rows) != len(ids) {
				t.Fatalf("%s/%s got %d reads and %d rows, want one read and %d rows", tc.source, tc.kind, meter.calls, len(rows), len(ids))
			}
			for i, id := range ids {
				risk := "low"
				if i == 0 {
					risk = "high"
				}
				if rows[i].ID != id || rows[i].RiskLevel != risk {
					t.Fatalf("row %d: id=%d risk=%s, want id=%d risk=%s", i, rows[i].ID, rows[i].RiskLevel, id, risk)
				}
			}
		}
		meter.calls = 0
		rows, err := h.listCredentialArtifactsForAsset(ctx, gen.GetAppAssetByIDRow{})
		if rows != nil || err != nil || meter.calls != 0 {
			t.Fatal("empty refs should return nil with zero calls")
		}
	})
}

func TestCredentialAliasesMatchDistinctPairs(t *testing.T) {
	withCommandSearchTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries, _ *Handlers) {
		run := insertCommandSearchSyncRun(t, ctx, pool, "entra", "acme")
		for _, kind := range []string{"app_asset", "other"} {
			for _, id := range []string{"raw", "qualified"} {
				insertNonHumanCredentialArtifact(t, ctx, pool, run, nonHumanCredentialArtifactSeed{
					SourceKind: "entra", SourceName: "acme", AssetRefKind: kind, AssetRefExternalID: id,
					CredentialKind: "key", ExternalID: kind + id,
				})
			}
		}
		rows, err := q.ListCredentialArtifactsForAssetRefs(ctx, gen.ListCredentialArtifactsForAssetRefsParams{
			SourceKind: "entra", SourceName: "acme",
			AssetRefKinds:       []string{"app_asset", "other", "app_asset"},
			AssetRefExternalIds: []string{"qualified", "raw", "qualified"},
		})
		if err != nil {
			t.Fatal(err)
		}
		expected := map[string]bool{"app_assetqualified": true, "otherraw": true}
		if len(rows) != 2 {
			t.Fatalf("expected 2 rows, got %d", len(rows))
		}
		for _, r := range rows {
			if !expected[r.ExternalID] {
				t.Fatal("duplicate or crossed reference", r.ExternalID)
			}
			delete(expected, r.ExternalID)
		}
	})
}
