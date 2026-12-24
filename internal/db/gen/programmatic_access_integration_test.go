package gen

import (
	"context"
	"testing"
	"time"

	"github.com/golang-migrate/migrate/v4"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestListAppAssetsPageBySourcesAndQueryAndKindPaginatesGlobally(t *testing.T) {
	t.Parallel()

	withEntityCategoryTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *Queries, migrator *migrate.Migrate) {
		migrateUp(t, migrator)

		githubRunID := insertSyncRun(t, ctx, pool, "github", "acme")
		vaultRunID := insertSyncRun(t, ctx, pool, "vault", "prod")
		excludedRunID := insertSyncRun(t, ctx, pool, "entra", "tenant-1")

		insertAppAsset(t, ctx, pool, githubRunID, appAssetSeed{SourceKind: "github", SourceName: "acme", AssetKind: "repository", ExternalID: "repo-alpha", DisplayName: "Alpha"})
		insertAppAsset(t, ctx, pool, vaultRunID, appAssetSeed{SourceKind: "vault", SourceName: "prod", AssetKind: "secret_engine", ExternalID: "engine-alpha", DisplayName: "Alpha"})
		insertAppAsset(t, ctx, pool, githubRunID, appAssetSeed{SourceKind: "github", SourceName: "acme", AssetKind: "repository", ExternalID: "repo-beta", DisplayName: "Beta"})
		insertAppAsset(t, ctx, pool, excludedRunID, appAssetSeed{SourceKind: "entra", SourceName: "tenant-1", AssetKind: "service_principal", ExternalID: "sp-zeta", DisplayName: "Aardvark"})

		kinds, names := []string{"github", "vault"}, []string{"acme", "prod"}
		if count, err := q.CountAppAssetsBySourcesAndQueryAndKind(ctx, CountAppAssetsBySourcesAndQueryAndKindParams{
			ConfiguredSourceKinds: kinds, ConfiguredSourceNames: names,
		}); err != nil || count != 3 {
			t.Fatalf("CountAppAssetsBySourcesAndQueryAndKind() = (%d, %v), want (3, nil)", count, err)
		}

		firstPage, err := q.ListAppAssetsPageBySourcesAndQueryAndKind(ctx, ListAppAssetsPageBySourcesAndQueryAndKindParams{
			ConfiguredSourceKinds: kinds, ConfiguredSourceNames: names, PageLimit: 2,
		})
		if err != nil || len(firstPage) != 2 ||
			firstPage[0].SourceKind != "github" || firstPage[0].ExternalID != "repo-alpha" ||
			firstPage[1].SourceKind != "vault" || firstPage[1].ExternalID != "engine-alpha" {
			t.Fatalf("first page = (%+v, %v), want [github/repo-alpha vault/engine-alpha]", firstPage, err)
		}

		secondPage, err := q.ListAppAssetsPageBySourcesAndQueryAndKind(ctx, ListAppAssetsPageBySourcesAndQueryAndKindParams{
			ConfiguredSourceKinds: kinds, ConfiguredSourceNames: names, PageLimit: 2, PageOffset: 2,
		})
		if err != nil || len(secondPage) != 1 || secondPage[0].SourceKind != "github" || secondPage[0].ExternalID != "repo-beta" {
			t.Fatalf("second page = (%+v, %v), want [github/repo-beta]", secondPage, err)
		}
	})
}

func TestListCredentialArtifactsPageBySourcesAndQueryAndFiltersPaginatesGlobally(t *testing.T) {
	t.Parallel()

	withEntityCategoryTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *Queries, migrator *migrate.Migrate) {
		migrateUp(t, migrator)

		now := time.Now().UTC().Truncate(time.Second)
		githubRunID := insertSyncRun(t, ctx, pool, "github", "acme")
		vaultRunID := insertSyncRun(t, ctx, pool, "vault", "prod")
		excludedRunID := insertSyncRun(t, ctx, pool, "entra", "tenant-1")

		insertCredentialArtifact(t, ctx, pool, githubRunID, credentialArtifactSeed{SourceKind: "github", SourceName: "acme", AssetRefKind: "repository", AssetRefExternalID: "repo-1", CredentialKind: "github_pat_fine_grained", ExternalID: "pat-early", DisplayName: "Token Early", ExpiresAtSource: now.Add(24 * time.Hour)})
		insertCredentialArtifact(t, ctx, pool, githubRunID, credentialArtifactSeed{SourceKind: "github", SourceName: "acme", AssetRefKind: "repository", AssetRefExternalID: "repo-2", CredentialKind: "github_pat_fine_grained", ExternalID: "pat-alpha", DisplayName: "Token Shared", ExpiresAtSource: now.Add(48 * time.Hour)})
		insertCredentialArtifact(t, ctx, pool, vaultRunID, credentialArtifactSeed{SourceKind: "vault", SourceName: "prod", AssetRefKind: "secret_engine", AssetRefExternalID: "engine-1", CredentialKind: "vault_token", ExternalID: "vault-alpha", DisplayName: "Token Shared", ExpiresAtSource: now.Add(48 * time.Hour)})
		insertCredentialArtifact(t, ctx, pool, excludedRunID, credentialArtifactSeed{SourceKind: "entra", SourceName: "tenant-1", AssetRefKind: "application", AssetRefExternalID: "app-1", CredentialKind: "entra_client_secret", ExternalID: "secret-excluded", DisplayName: "Token Excluded", ExpiresAtSource: now.Add(12 * time.Hour)})

		evaluatedAt := validTimestamptz(now)
		kinds, names := []string{"github", "vault"}, []string{"acme", "prod"}
		if count, err := q.CountCredentialArtifactsBySourcesAndQueryAndFilters(ctx, CountCredentialArtifactsBySourcesAndQueryAndFiltersParams{
			EvaluatedAt: evaluatedAt, ConfiguredSourceKinds: kinds, ConfiguredSourceNames: names,
		}); err != nil || count != 3 {
			t.Fatalf("CountCredentialArtifactsBySourcesAndQueryAndFilters() = (%d, %v), want (3, nil)", count, err)
		}

		firstPage, err := q.ListCredentialArtifactsPageBySourcesAndQueryAndFilters(ctx, ListCredentialArtifactsPageBySourcesAndQueryAndFiltersParams{
			EvaluatedAt: evaluatedAt, ConfiguredSourceKinds: kinds, ConfiguredSourceNames: names, PageLimit: 2,
		})
		if err != nil || len(firstPage) != 2 ||
			firstPage[0].SourceKind != "github" || firstPage[0].ExternalID != "pat-early" ||
			firstPage[1].SourceKind != "github" || firstPage[1].ExternalID != "pat-alpha" {
			t.Fatalf("first page = (%+v, %v), want [github/pat-early github/pat-alpha]", firstPage, err)
		}

		secondPage, err := q.ListCredentialArtifactsPageBySourcesAndQueryAndFilters(ctx, ListCredentialArtifactsPageBySourcesAndQueryAndFiltersParams{
			EvaluatedAt: evaluatedAt, ConfiguredSourceKinds: kinds, ConfiguredSourceNames: names, PageLimit: 2, PageOffset: 2,
		})
		if err != nil || len(secondPage) != 1 || secondPage[0].SourceKind != "vault" || secondPage[0].ExternalID != "vault-alpha" {
			t.Fatalf("second page = (%+v, %v), want [vault/vault-alpha]", secondPage, err)
		}
	})
}

func TestCredentialArtifactCountUsesSameLineageRepresentativeAsList(t *testing.T) {
	t.Parallel()

	withEntityCategoryTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *Queries, migrator *migrate.Migrate) {
		migrateUp(t, migrator)

		now := time.Date(2026, 5, 15, 12, 0, 0, 0, time.UTC)
		evaluatedAt := validTimestamptz(now)
		runID := insertSyncRun(t, ctx, pool, "entra", "tenant-1")

		criticalID := insertCredentialArtifact(t, ctx, pool, runID, credentialArtifactSeed{SourceKind: "entra", SourceName: "tenant-1", AssetRefKind: "application", AssetRefExternalID: "app-1", CredentialKind: "entra_client_secret", ExternalID: "secret-2025", DisplayName: "Payroll Secret [2025]", Status: "active", ExpiresAtSource: now.Add(30 * 24 * time.Hour)})
		insertCredentialRiskReadModel(t, ctx, pool, criticalID, "critical")

		lowID := insertCredentialArtifact(t, ctx, pool, runID, credentialArtifactSeed{SourceKind: "entra", SourceName: "tenant-1", AssetRefKind: "application", AssetRefExternalID: "app-1", CredentialKind: "entra_client_secret", ExternalID: "secret-2026", DisplayName: "Payroll Secret [2026]", Status: "active", ExpiresAtSource: now.Add(365 * 24 * time.Hour)})
		insertCredentialRiskReadModel(t, ctx, pool, lowID, "low")
		if _, err := pool.Exec(ctx, "UPDATE credential_artifacts SET status='pending' WHERE id=$1", lowID); err != nil {
			t.Fatal(err)
		}

		if got, err := q.CountCredentialArtifactsBySourceAndQueryAndFilters(ctx, CountCredentialArtifactsBySourceAndQueryAndFiltersParams{
			EvaluatedAt: evaluatedAt, SourceKind: "entra", SourceName: "tenant-1", RiskLevels: []string{"critical"},
		}); err != nil || got != 1 {
			t.Fatalf("single-source critical count = (%d, %v), want (1, nil)", got, err)
		}
		if got, err := q.CountCredentialArtifactsBySourceAndQueryAndFilters(ctx, CountCredentialArtifactsBySourceAndQueryAndFiltersParams{
			EvaluatedAt: evaluatedAt, SourceKind: "entra", SourceName: "tenant-1", RiskLevels: []string{"low"},
		}); err != nil || got != 0 {
			t.Fatalf("single-source low count = (%d, %v), want (0, nil)", got, err)
		}
		if rows, err := q.ListCredentialArtifactsPageBySourceAndQueryAndFilters(ctx, ListCredentialArtifactsPageBySourceAndQueryAndFiltersParams{
			EvaluatedAt: evaluatedAt, SourceKind: "entra", SourceName: "tenant-1", RiskLevels: []string{"critical"}, PageLimit: 10,
		}); err != nil || len(rows) != 1 || rows[0].ID != criticalID {
			t.Fatalf("single-source rows = (%+v, %v), want critical id %d", rows, err, criticalID)
		}

		kinds, names := []string{"entra"}, []string{"tenant-1"}
		// The pending version is not the highest-risk version. Status applies before
		// grouping, while text and risk filters apply to the selected representative.
		for _, query := range []string{"", "2025", "2026"} {
			summary, err := q.SummarizeCredentialsBySourcesAndQuery(ctx, SummarizeCredentialsBySourcesAndQueryParams{
				EvaluatedAt: evaluatedAt, ConfiguredSourceKinds: kinds, ConfiguredSourceNames: names, Query: query,
			})
			if err != nil {
				t.Fatal(err)
			}
			for _, segment := range []struct {
				status, expiry string
				risks          []string
				count          int64
			}{
				{"", "", nil, summary.Total},
				{"", "active", nil, summary.Active},
				{"", "", []string{"critical", "high"}, summary.Critical + summary.High},
				{"pending_approval", "", nil, summary.PendingApproval},
			} {
				rows, err := q.ListCredentialArtifactsPageBySourcesAndQueryAndFilters(ctx, ListCredentialArtifactsPageBySourcesAndQueryAndFiltersParams{
					EvaluatedAt: evaluatedAt, ConfiguredSourceKinds: kinds, ConfiguredSourceNames: names, Query: query,
					Status: segment.status, ExpiryState: segment.expiry, RiskLevels: segment.risks, PageLimit: 10,
				})
				if err != nil || int64(len(rows)) != segment.count {
					t.Fatalf("query %q segment %+v opened %d rows: %v", query, segment, len(rows), err)
				}
			}
			if query == "" && (summary.PendingApproval != 1 || summary.Total != 1 || summary.Critical != 1) {
				t.Fatalf("lineage totals = %+v", summary)
			}
		}
		if got, err := q.CountCredentialArtifactsBySourcesAndQueryAndFilters(ctx, CountCredentialArtifactsBySourcesAndQueryAndFiltersParams{
			EvaluatedAt: evaluatedAt, ConfiguredSourceKinds: kinds, ConfiguredSourceNames: names, RiskLevels: []string{"critical"},
		}); err != nil || got != 1 {
			t.Fatalf("configured-source critical count = (%d, %v), want (1, nil)", got, err)
		}
		if got, err := q.CountCredentialArtifactsBySourcesAndQueryAndFilters(ctx, CountCredentialArtifactsBySourcesAndQueryAndFiltersParams{
			EvaluatedAt: evaluatedAt, ConfiguredSourceKinds: kinds, ConfiguredSourceNames: names, RiskLevels: []string{"low"},
		}); err != nil || got != 0 {
			t.Fatalf("configured-source low count = (%d, %v), want (0, nil)", got, err)
		}
		if rows, err := q.ListCredentialArtifactsPageBySourcesAndQueryAndFilters(ctx, ListCredentialArtifactsPageBySourcesAndQueryAndFiltersParams{
			EvaluatedAt: evaluatedAt, ConfiguredSourceKinds: kinds, ConfiguredSourceNames: names, RiskLevels: []string{"critical"}, PageLimit: 10,
		}); err != nil || len(rows) != 1 || rows[0].ID != criticalID {
			t.Fatalf("configured-source rows = (%+v, %v), want critical id %d", rows, err, criticalID)
		}
	})
}

func TestConnectedAppReadModelDerivesEvidenceBuckets(t *testing.T) {
	t.Parallel()

	withEntityCategoryTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *Queries, migrator *migrate.Migrate) {
		migrateUp(t, migrator)

		evaluatedAtTime := time.Now().UTC().Truncate(time.Second)
		runID := insertSyncRun(t, ctx, pool, "google_workspace", "C0123")
		ownerID := insertIdentity(t, ctx, pool, "human", "owner@example.com", "Owner Example")

		freshLowID := insertAppAsset(t, ctx, pool, runID, appAssetSeed{SourceKind: "google_workspace", SourceName: "C0123", AssetKind: "google_oauth_client", ExternalID: "fresh-low.apps.googleusercontent.com", DisplayName: "Fresh Low"})
		setAppAssetObservedAt(t, ctx, pool, freshLowID, evaluatedAtTime.Add(-24*time.Hour))

		agingMediumID := insertAppAsset(t, ctx, pool, runID, appAssetSeed{SourceKind: "google_workspace", SourceName: "C0123", AssetKind: "google_oauth_client", ExternalID: "aging-medium.apps.googleusercontent.com", DisplayName: "Aging Medium"})
		setAppAssetObservedAt(t, ctx, pool, agingMediumID, evaluatedAtTime.Add(-10*24*time.Hour))
		if _, err := q.UpsertAppAssetGovernance(ctx, UpsertAppAssetGovernanceParams{
			AppAssetID: agingMediumID, GovernanceState: "in_review", OwnerIdentityID: pgtype.Int8{Int64: ownerID, Valid: true},
		}); err != nil {
			t.Fatalf("UpsertAppAssetGovernance(aging medium): %v", err)
		}

		staleHighID := insertAppAsset(t, ctx, pool, runID, appAssetSeed{SourceKind: "google_workspace", SourceName: "C0123", AssetKind: "google_oauth_client", ExternalID: "stale-high.apps.googleusercontent.com", DisplayName: "Stale High"})
		staleObservedAt := evaluatedAtTime.Add(-40 * 24 * time.Hour)
		setAppAssetObservedAt(t, ctx, pool, staleHighID, staleObservedAt)
		if _, err := q.UpsertAppAssetGovernance(ctx, UpsertAppAssetGovernanceParams{
			AppAssetID: staleHighID, GovernanceState: "approved", OwnerIdentityID: pgtype.Int8{Int64: ownerID, Valid: true},
		}); err != nil {
			t.Fatalf("UpsertAppAssetGovernance(stale high): %v", err)
		}
		discoveryAppID := insertSaaSApp(t, ctx, pool, "stale-high", "Stale High", "stale.example.com", "Example", staleObservedAt, staleObservedAt)
		insertSaaSAppSource(t, ctx, pool, discoveryAppID, runID, "google_workspace", "C0123", "stale-high.apps.googleusercontent.com", "Stale High", "stale.example.com", staleObservedAt)

		grantsOnlyID := insertAppAsset(t, ctx, pool, runID, appAssetSeed{SourceKind: "google_workspace", SourceName: "C0123", AssetKind: "google_oauth_client", ExternalID: "grants-only.apps.googleusercontent.com", DisplayName: "Grants Only"})
		setAppAssetObservedAt(t, ctx, pool, grantsOnlyID, evaluatedAtTime.Add(-48*time.Hour))
		insertCredentialArtifact(t, ctx, pool, runID, credentialArtifactSeed{SourceKind: "google_workspace", SourceName: "C0123", AssetRefKind: "google_oauth_client", AssetRefExternalID: "google_oauth_client:grants-only.apps.googleusercontent.com", CredentialKind: "google_oauth_grant", ExternalID: "grant-1", DisplayName: "Grant 1", Status: "active"})

		if _, err := q.RefreshAppAssetReadModelsBySource(ctx, RefreshAppAssetReadModelsBySourceParams{
			SourceKind: "google_workspace", SourceName: "C0123",
		}); err != nil {
			t.Fatalf("RefreshAppAssetReadModelsBySource(): %v", err)
		}

		cases := []struct {
			name                                           string
			id                                             int64
			freshness, confidence, reason, governanceState string
			grantCount, discoveryCount                     int64
		}{
			{"fresh low", freshLowID, "fresh", "low", "This record currently relies on a single evidence path.", "unreviewed", 0, 0},
			{"aging medium", agingMediumID, "aging", "medium", "Multiple evidence paths are available, but attribution is still partial.", "in_review", 0, 0},
			{"stale high", staleHighID, "stale", "high", "Inventory, ownership, and discovery evidence all line up.", "approved", 0, 1},
			{"grants do not increase confidence", grantsOnlyID, "fresh", "low", "This record currently relies on a single evidence path.", "unreviewed", 1, 0},
		}

		for _, tc := range cases {
			row, err := q.GetAppAssetPostureByID(ctx, tc.id)
			if err != nil {
				t.Fatalf("%s: GetAppAssetPostureByID(): %v", tc.name, err)
			}
			if row.EvidenceFreshness != tc.freshness ||
				row.EvidenceConfidence != tc.confidence ||
				row.EvidenceConfidenceReason != tc.reason ||
				row.GovernanceState != tc.governanceState ||
				row.GrantCount != tc.grantCount ||
				row.DiscoverySourceCount != tc.discoveryCount {
				t.Fatalf("%s: got (%q,%q,%q,%q,%d,%d), want (%q,%q,%q,%q,%d,%d)",
					tc.name,
					row.EvidenceFreshness, row.EvidenceConfidence, row.EvidenceConfidenceReason, row.GovernanceState, row.GrantCount, row.DiscoverySourceCount,
					tc.freshness, tc.confidence, tc.reason, tc.governanceState, tc.grantCount, tc.discoveryCount,
				)
			}
		}
	})
}

func TestListSaaSAppHotspotsUsesStoredPolicyRiskLevel(t *testing.T) {
	t.Parallel()

	withEntityCategoryTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *Queries, migrator *migrate.Migrate) {
		migrateUp(t, migrator)

		evaluatedAt := time.Date(2026, 4, 1, 12, 0, 0, 0, time.UTC)
		runID := insertSyncRun(t, ctx, pool, "github", "acme")
		if _, err := pool.Exec(ctx, `
			INSERT INTO connector_source_state (source_kind, source_name, enabled, configured, discovery_enabled, last_success_at, fresh_until_at, updated_at)
			VALUES ($1, $2, true, true, true, $3, $4, now())
		`, "github", "acme", evaluatedAt.Add(-30*time.Minute), evaluatedAt.Add(2*time.Hour)); err != nil {
			t.Fatalf("insert connector_source_state: %v", err)
		}

		criticalID := insertSaaSApp(t, ctx, pool, "critical-policy-hotspot", "Critical Policy Hotspot", "critical.example.com", "Example", evaluatedAt.Add(-72*time.Hour), evaluatedAt.Add(-2*time.Hour))
		highID := insertSaaSApp(t, ctx, pool, "high-policy-hotspot", "High Policy Hotspot", "high.example.com", "Example", evaluatedAt.Add(-48*time.Hour), evaluatedAt.Add(-time.Hour))
		mediumID := insertSaaSApp(t, ctx, pool, "medium-policy-not-hotspot", "Medium Policy Not Hotspot", "medium.example.com", "Example", evaluatedAt.Add(-24*time.Hour), evaluatedAt)

		insertSaaSAppSource(t, ctx, pool, criticalID, runID, "github", "acme", "critical-policy-hotspot", "Critical Policy Hotspot", "critical.example.com", evaluatedAt.Add(-2*time.Hour))
		insertSaaSAppSource(t, ctx, pool, highID, runID, "github", "acme", "high-policy-hotspot", "High Policy Hotspot", "high.example.com", evaluatedAt.Add(-time.Hour))
		insertSaaSAppSource(t, ctx, pool, mediumID, runID, "github", "acme", "medium-policy-not-hotspot", "Medium Policy Not Hotspot", "medium.example.com", evaluatedAt)

		if _, err := q.RefreshAllSaaSAppReadModels(ctx); err != nil {
			t.Fatalf("RefreshAllSaaSAppReadModels(): %v", err)
		}
		upsertSaaSAppRiskReadModel(t, ctx, pool, criticalID, 85, "critical")
		upsertSaaSAppRiskReadModel(t, ctx, pool, highID, 60, "high")
		upsertSaaSAppRiskReadModel(t, ctx, pool, mediumID, 70, "medium")

		rows, err := q.ListSaaSAppHotspots(ctx, ListSaaSAppHotspotsParams{LimitRows: 10})
		if err != nil {
			t.Fatalf("ListSaaSAppHotspots(): %v", err)
		}
		gotByID := map[int64]string{}
		for _, row := range rows {
			gotByID[row.ID] = row.RiskLevel
		}
		if gotByID[criticalID] != "critical" || gotByID[highID] != "high" {
			t.Fatalf("hotspots = %v, want critical=%q high=%q", gotByID, "critical", "high")
		}
		if _, ok := gotByID[mediumID]; ok {
			t.Fatalf("medium policy app was returned as hotspot; rows=%v", gotByID)
		}
	})
}

func TestUpsertSaaSAppReviewGovernanceSyncsGovernanceState(t *testing.T) {
	t.Parallel()

	withEntityCategoryTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *Queries, migrator *migrate.Migrate) {
		migrateUp(t, migrator)

		evaluatedAt := time.Date(2026, 4, 1, 12, 0, 0, 0, time.UTC)
		tests := []struct {
			disposition, wantState string
		}{
			{"unreviewed", "unreviewed"},
			{"under_review", "in_review"},
			{"sanctioned", "approved"},
			{"tolerated", "approved"},
			{"replace", "action_required"},
		}

		for _, tc := range tests {
			t.Run(tc.disposition, func(t *testing.T) {
				saasAppID := insertSaaSApp(t, ctx, pool, "sync-state-"+tc.disposition, "Sync State "+tc.disposition, tc.disposition+".example.com", "Example", evaluatedAt.Add(-48*time.Hour), evaluatedAt.Add(-24*time.Hour))
				if _, err := q.UpsertSaaSAppReviewGovernance(ctx, UpsertSaaSAppReviewGovernanceParams{
					SaasAppID: saasAppID, ReviewDisposition: tc.disposition,
				}); err != nil {
					t.Fatalf("UpsertSaaSAppReviewGovernance(): %v", err)
				}
				var governanceState string
				if err := pool.QueryRow(ctx, `
					SELECT governance_state FROM governance_subject_overrides
					WHERE subject_kind = 'saas_app' AND subject_id = $1
				`, saasAppID).Scan(&governanceState); err != nil {
					t.Fatalf("select governance_state: %v", err)
				}
				if governanceState != tc.wantState {
					t.Fatalf("governance_state = %q, want %q", governanceState, tc.wantState)
				}
			})
		}
	})
}

func insertCredentialRiskReadModel(t *testing.T, ctx context.Context, pool *pgxpool.Pool, credentialID int64, riskLevel string) {
	t.Helper()

	rank := 1
	switch riskLevel {
	case "critical":
		rank = 4
	case "high":
		rank = 3
	case "medium":
		rank = 2
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO credential_artifact_risk_read_models (
			credential_artifact_id, risk_level, risk_rank, risk_signals_json, policy_packs_json, projection_refreshed_at
		)
		VALUES ($1, $2, $3, '[]'::jsonb, '[{"id":"builtin.credential.risk","version":"1.0.0"}]'::jsonb, now())
		ON CONFLICT (credential_artifact_id) DO UPDATE SET
			risk_level = EXCLUDED.risk_level, risk_rank = EXCLUDED.risk_rank,
			risk_signals_json = EXCLUDED.risk_signals_json, policy_packs_json = EXCLUDED.policy_packs_json,
			projection_refreshed_at = now()
	`, credentialID, riskLevel, rank); err != nil {
		t.Fatalf("insert credential risk read model %d: %v", credentialID, err)
	}
}

type appAssetSeed struct {
	SourceKind, SourceName, AssetKind, ExternalID, DisplayName string
}

func insertAppAsset(t *testing.T, ctx context.Context, pool *pgxpool.Pool, runID int64, seed appAssetSeed) int64 {
	t.Helper()

	var id int64
	if err := pool.QueryRow(ctx, `
		INSERT INTO app_assets (
			source_kind, source_name, asset_kind, external_id, display_name, raw_json,
			seen_in_run_id, seen_at, last_observed_run_id, last_observed_at, updated_at
		)
		VALUES ($1, $2, $3, $4, $5, '{}'::jsonb, $6, now(), $6, now(), now())
		RETURNING id
	`, seed.SourceKind, seed.SourceName, seed.AssetKind, seed.ExternalID, seed.DisplayName, runID).Scan(&id); err != nil {
		t.Fatalf("insert app asset %s/%s: %v", seed.SourceKind, seed.ExternalID, err)
	}
	return id
}

func setAppAssetObservedAt(t *testing.T, ctx context.Context, pool *pgxpool.Pool, appAssetID int64, observedAt time.Time) {
	t.Helper()

	if _, err := pool.Exec(ctx, `
		UPDATE app_assets SET seen_at = $2, last_observed_at = $2, updated_at = now() WHERE id = $1
	`, appAssetID, observedAt.UTC()); err != nil {
		t.Fatalf("update app asset observed_at %d: %v", appAssetID, err)
	}
}

func insertSaaSApp(t *testing.T, ctx context.Context, pool *pgxpool.Pool, canonicalKey, displayName, primaryDomain, vendorName string, firstSeenAt, lastSeenAt time.Time) int64 {
	t.Helper()

	var id int64
	if err := pool.QueryRow(ctx, `
		INSERT INTO saas_apps (canonical_key, display_name, primary_domain, vendor_name, first_seen_at, last_seen_at, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, now(), now())
		RETURNING id
	`, canonicalKey, displayName, primaryDomain, vendorName, firstSeenAt.UTC(), lastSeenAt.UTC()).Scan(&id); err != nil {
		t.Fatalf("insert saas app %s: %v", canonicalKey, err)
	}
	return id
}

func insertSaaSAppSource(t *testing.T, ctx context.Context, pool *pgxpool.Pool, saasAppID, runID int64, sourceKind, sourceName, sourceAppID, sourceAppName, sourceAppDomain string, observedAt time.Time) {
	t.Helper()

	if _, err := pool.Exec(ctx, `
		INSERT INTO saas_app_sources (
			saas_app_id, source_kind, source_name, source_app_id, source_app_name, source_app_domain,
			seen_in_run_id, seen_at, last_observed_run_id, last_observed_at, created_at, updated_at
		)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $7, $8, now(), now())
	`, saasAppID, sourceKind, sourceName, sourceAppID, sourceAppName, sourceAppDomain, runID, observedAt.UTC()); err != nil {
		t.Fatalf("insert saas app source %s/%s: %v", sourceKind, sourceAppID, err)
	}
}

func upsertSaaSAppRiskReadModel(t *testing.T, ctx context.Context, pool *pgxpool.Pool, saasAppID int64, riskScore int, riskLevel string) {
	t.Helper()

	if _, err := pool.Exec(ctx, `
		INSERT INTO saas_app_risk_read_models (
			saas_app_id, risk_score, risk_level, risk_rank,
			suggested_business_criticality, suggested_data_classification,
			effective_business_criticality, effective_data_classification,
			policy_packs_json, projection_refreshed_at
		)
		VALUES (
			$1, $2, $3,
			CASE $3 WHEN 'critical' THEN 4 WHEN 'high' THEN 3 WHEN 'medium' THEN 2 ELSE 1 END,
			'low', 'internal', 'low', 'internal', '[]'::jsonb, now()
		)
		ON CONFLICT (saas_app_id) DO UPDATE SET
			risk_score = EXCLUDED.risk_score, risk_level = EXCLUDED.risk_level, risk_rank = EXCLUDED.risk_rank,
			suggested_business_criticality = EXCLUDED.suggested_business_criticality,
			suggested_data_classification = EXCLUDED.suggested_data_classification,
			effective_business_criticality = EXCLUDED.effective_business_criticality,
			effective_data_classification = EXCLUDED.effective_data_classification,
			policy_packs_json = EXCLUDED.policy_packs_json, projection_refreshed_at = now()
	`, saasAppID, riskScore, riskLevel); err != nil {
		t.Fatalf("upsert saas app risk read model %d: %v", saasAppID, err)
	}
}

type credentialArtifactSeed struct {
	SourceKind, SourceName, AssetRefKind, AssetRefExternalID, CredentialKind, ExternalID, DisplayName, Status string
	ExpiresAtSource, LastUsedAtSource                                                                         time.Time
	CreatedByExternalID, ApprovedByExternalID                                                                 string
}

func insertCredentialArtifact(t *testing.T, ctx context.Context, pool *pgxpool.Pool, runID int64, seed credentialArtifactSeed) int64 {
	t.Helper()

	var id int64
	if err := pool.QueryRow(ctx, `
		INSERT INTO credential_artifacts (
			source_kind, source_name, asset_ref_kind, asset_ref_external_id, credential_kind,
			external_id, display_name, scope_json, raw_json, lineage_key, status,
			seen_in_run_id, seen_at, last_observed_run_id, last_observed_at,
			expires_at_source, last_used_at_source, created_by_external_id, approved_by_external_id, updated_at
		)
		VALUES (
			$1, $2, $3, $4, $5, $6, $7, '{}'::jsonb, '{}'::jsonb,
			md5(
				coalesce($1, '') || '|' || coalesce($2, '') || '|' || coalesce($3, '') || '|' ||
				coalesce($4, '') || '|' || coalesce($5, '') || '|' ||
				CASE
					WHEN coalesce($7, '') ~ '\s*\[\d{4}\]\s*$' THEN 'cohort:' || lower(trim(regexp_replace(coalesce($7, ''), '\s*\[\d{4}\]\s*$', '')))
					ELSE 'id:' || coalesce($6, '') || '|' || lower(trim(coalesce($7, '')))
				END
			),
			$8, $9, now(), $9, now(), $10, $11, $12, $13, now()
		)
		RETURNING id
	`, seed.SourceKind, seed.SourceName, seed.AssetRefKind, seed.AssetRefExternalID, seed.CredentialKind, seed.ExternalID, seed.DisplayName, seed.Status, runID, nullableTime(seed.ExpiresAtSource), nullableTime(seed.LastUsedAtSource), seed.CreatedByExternalID, seed.ApprovedByExternalID).Scan(&id); err != nil {
		t.Fatalf("insert credential artifact %s/%s: %v", seed.SourceKind, seed.ExternalID, err)
	}
	return id
}

func nullableTime(value time.Time) any {
	if value.IsZero() {
		return nil
	}
	return value.UTC()
}

func validTimestamptz(value time.Time) pgtype.Timestamptz {
	return pgtype.Timestamptz{Time: value.UTC(), Valid: true}
}
