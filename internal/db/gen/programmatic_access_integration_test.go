package gen

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/golang-migrate/migrate/v4"
	"github.com/jackc/pgx/v5"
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

		insertAppAsset(t, ctx, pool, githubRunID, appAssetSeed{
			SourceKind:  "github",
			SourceName:  "acme",
			AssetKind:   "repository",
			ExternalID:  "repo-alpha",
			DisplayName: "Alpha",
		})
		insertAppAsset(t, ctx, pool, vaultRunID, appAssetSeed{
			SourceKind:  "vault",
			SourceName:  "prod",
			AssetKind:   "secret_engine",
			ExternalID:  "engine-alpha",
			DisplayName: "Alpha",
		})
		insertAppAsset(t, ctx, pool, githubRunID, appAssetSeed{
			SourceKind:  "github",
			SourceName:  "acme",
			AssetKind:   "repository",
			ExternalID:  "repo-beta",
			DisplayName: "Beta",
		})
		insertAppAsset(t, ctx, pool, excludedRunID, appAssetSeed{
			SourceKind:  "entra",
			SourceName:  "tenant-1",
			AssetKind:   "service_principal",
			ExternalID:  "sp-zeta",
			DisplayName: "Aardvark",
		})

		params := CountAppAssetsBySourcesAndQueryAndKindParams{
			ConfiguredSourceKinds: []string{"github", "vault"},
			ConfiguredSourceNames: []string{"acme", "prod"},
		}
		count, err := q.CountAppAssetsBySourcesAndQueryAndKind(ctx, params)
		if err != nil {
			t.Fatalf("CountAppAssetsBySourcesAndQueryAndKind(): %v", err)
		}
		if count != 3 {
			t.Fatalf("CountAppAssetsBySourcesAndQueryAndKind()=%d want 3", count)
		}

		firstPage, err := q.ListAppAssetsPageBySourcesAndQueryAndKind(ctx, ListAppAssetsPageBySourcesAndQueryAndKindParams{
			ConfiguredSourceKinds: params.ConfiguredSourceKinds,
			ConfiguredSourceNames: params.ConfiguredSourceNames,
			PageLimit:             2,
		})
		if err != nil {
			t.Fatalf("ListAppAssetsPageBySourcesAndQueryAndKind(first page): %v", err)
		}
		if len(firstPage) != 2 {
			t.Fatalf("first page len=%d want 2", len(firstPage))
		}
		if firstPage[0].SourceKind != "github" || firstPage[0].ExternalID != "repo-alpha" {
			t.Fatalf("first page[0]=%s/%s want github/repo-alpha", firstPage[0].SourceKind, firstPage[0].ExternalID)
		}
		if firstPage[1].SourceKind != "vault" || firstPage[1].ExternalID != "engine-alpha" {
			t.Fatalf("first page[1]=%s/%s want vault/engine-alpha", firstPage[1].SourceKind, firstPage[1].ExternalID)
		}

		secondPage, err := q.ListAppAssetsPageBySourcesAndQueryAndKind(ctx, ListAppAssetsPageBySourcesAndQueryAndKindParams{
			ConfiguredSourceKinds: params.ConfiguredSourceKinds,
			ConfiguredSourceNames: params.ConfiguredSourceNames,
			PageLimit:             2,
			PageOffset:            2,
		})
		if err != nil {
			t.Fatalf("ListAppAssetsPageBySourcesAndQueryAndKind(second page): %v", err)
		}
		if len(secondPage) != 1 {
			t.Fatalf("second page len=%d want 1", len(secondPage))
		}
		if secondPage[0].SourceKind != "github" || secondPage[0].ExternalID != "repo-beta" {
			t.Fatalf("second page[0]=%s/%s want github/repo-beta", secondPage[0].SourceKind, secondPage[0].ExternalID)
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

		insertCredentialArtifact(t, ctx, pool, githubRunID, credentialArtifactSeed{
			SourceKind:         "github",
			SourceName:         "acme",
			AssetRefKind:       "repository",
			AssetRefExternalID: "repo-1",
			CredentialKind:     "github_pat_fine_grained",
			ExternalID:         "pat-early",
			DisplayName:        "Token Early",
			ExpiresAtSource:    now.Add(24 * time.Hour),
		})
		insertCredentialArtifact(t, ctx, pool, githubRunID, credentialArtifactSeed{
			SourceKind:         "github",
			SourceName:         "acme",
			AssetRefKind:       "repository",
			AssetRefExternalID: "repo-2",
			CredentialKind:     "github_pat_fine_grained",
			ExternalID:         "pat-alpha",
			DisplayName:        "Token Shared",
			ExpiresAtSource:    now.Add(48 * time.Hour),
		})
		insertCredentialArtifact(t, ctx, pool, vaultRunID, credentialArtifactSeed{
			SourceKind:         "vault",
			SourceName:         "prod",
			AssetRefKind:       "secret_engine",
			AssetRefExternalID: "engine-1",
			CredentialKind:     "vault_token",
			ExternalID:         "vault-alpha",
			DisplayName:        "Token Shared",
			ExpiresAtSource:    now.Add(48 * time.Hour),
		})
		insertCredentialArtifact(t, ctx, pool, excludedRunID, credentialArtifactSeed{
			SourceKind:         "entra",
			SourceName:         "tenant-1",
			AssetRefKind:       "application",
			AssetRefExternalID: "app-1",
			CredentialKind:     "entra_client_secret",
			ExternalID:         "secret-excluded",
			DisplayName:        "Token Excluded",
			ExpiresAtSource:    now.Add(12 * time.Hour),
		})

		params := CountCredentialArtifactsBySourcesAndQueryAndFiltersParams{
			EvaluatedAt:           validTimestamptz(now),
			ConfiguredSourceKinds: []string{"github", "vault"},
			ConfiguredSourceNames: []string{"acme", "prod"},
		}
		count, err := q.CountCredentialArtifactsBySourcesAndQueryAndFilters(ctx, params)
		if err != nil {
			t.Fatalf("CountCredentialArtifactsBySourcesAndQueryAndFilters(): %v", err)
		}
		if count != 3 {
			t.Fatalf("CountCredentialArtifactsBySourcesAndQueryAndFilters()=%d want 3", count)
		}

		firstPage, err := q.ListCredentialArtifactsPageBySourcesAndQueryAndFilters(ctx, ListCredentialArtifactsPageBySourcesAndQueryAndFiltersParams{
			EvaluatedAt:           params.EvaluatedAt,
			ConfiguredSourceKinds: params.ConfiguredSourceKinds,
			ConfiguredSourceNames: params.ConfiguredSourceNames,
			PageLimit:             2,
		})
		if err != nil {
			t.Fatalf("ListCredentialArtifactsPageBySourcesAndQueryAndFilters(first page): %v", err)
		}
		if len(firstPage) != 2 {
			t.Fatalf("first page len=%d want 2", len(firstPage))
		}
		if firstPage[0].SourceKind != "github" || firstPage[0].ExternalID != "pat-early" {
			t.Fatalf("first page[0]=%s/%s want github/pat-early", firstPage[0].SourceKind, firstPage[0].ExternalID)
		}
		if firstPage[1].SourceKind != "github" || firstPage[1].ExternalID != "pat-alpha" {
			t.Fatalf("first page[1]=%s/%s want github/pat-alpha", firstPage[1].SourceKind, firstPage[1].ExternalID)
		}

		secondPage, err := q.ListCredentialArtifactsPageBySourcesAndQueryAndFilters(ctx, ListCredentialArtifactsPageBySourcesAndQueryAndFiltersParams{
			EvaluatedAt:           params.EvaluatedAt,
			ConfiguredSourceKinds: params.ConfiguredSourceKinds,
			ConfiguredSourceNames: params.ConfiguredSourceNames,
			PageLimit:             2,
			PageOffset:            2,
		})
		if err != nil {
			t.Fatalf("ListCredentialArtifactsPageBySourcesAndQueryAndFilters(second page): %v", err)
		}
		if len(secondPage) != 1 {
			t.Fatalf("second page len=%d want 1", len(secondPage))
		}
		if secondPage[0].SourceKind != "vault" || secondPage[0].ExternalID != "vault-alpha" {
			t.Fatalf("second page[0]=%s/%s want vault/vault-alpha", secondPage[0].SourceKind, secondPage[0].ExternalID)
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

		criticalID := insertCredentialArtifact(t, ctx, pool, runID, credentialArtifactSeed{
			SourceKind:         "entra",
			SourceName:         "tenant-1",
			AssetRefKind:       "application",
			AssetRefExternalID: "app-1",
			CredentialKind:     "entra_client_secret",
			ExternalID:         "secret-2025",
			DisplayName:        "Payroll Secret [2025]",
			Status:             "active",
			ExpiresAtSource:    now.Add(30 * 24 * time.Hour),
		})
		insertCredentialRiskReadModel(t, ctx, pool, criticalID, "critical", credentialRiskRank("critical"))

		lowID := insertCredentialArtifact(t, ctx, pool, runID, credentialArtifactSeed{
			SourceKind:         "entra",
			SourceName:         "tenant-1",
			AssetRefKind:       "application",
			AssetRefExternalID: "app-1",
			CredentialKind:     "entra_client_secret",
			ExternalID:         "secret-2026",
			DisplayName:        "Payroll Secret [2026]",
			Status:             "active",
			ExpiresAtSource:    now.Add(365 * 24 * time.Hour),
		})
		insertCredentialRiskReadModel(t, ctx, pool, lowID, "low", credentialRiskRank("low"))

		singleSourceCriticalCount, err := q.CountCredentialArtifactsBySourceAndQueryAndFilters(ctx, CountCredentialArtifactsBySourceAndQueryAndFiltersParams{
			EvaluatedAt: evaluatedAt,
			SourceKind:  "entra",
			SourceName:  "tenant-1",
			RiskLevels:  []string{"critical"},
		})
		if err != nil {
			t.Fatalf("CountCredentialArtifactsBySourceAndQueryAndFilters(critical): %v", err)
		}
		if singleSourceCriticalCount != 1 {
			t.Fatalf("single-source critical count = %d want 1", singleSourceCriticalCount)
		}

		singleSourceLowCount, err := q.CountCredentialArtifactsBySourceAndQueryAndFilters(ctx, CountCredentialArtifactsBySourceAndQueryAndFiltersParams{
			EvaluatedAt: evaluatedAt,
			SourceKind:  "entra",
			SourceName:  "tenant-1",
			RiskLevels:  []string{"low"},
		})
		if err != nil {
			t.Fatalf("CountCredentialArtifactsBySourceAndQueryAndFilters(low): %v", err)
		}
		if singleSourceLowCount != 0 {
			t.Fatalf("single-source low count = %d want 0", singleSourceLowCount)
		}

		singleSourceRows, err := q.ListCredentialArtifactsPageBySourceAndQueryAndFilters(ctx, ListCredentialArtifactsPageBySourceAndQueryAndFiltersParams{
			EvaluatedAt: evaluatedAt,
			SourceKind:  "entra",
			SourceName:  "tenant-1",
			RiskLevels:  []string{"critical"},
			PageLimit:   10,
		})
		if err != nil {
			t.Fatalf("ListCredentialArtifactsPageBySourceAndQueryAndFilters(critical): %v", err)
		}
		if len(singleSourceRows) != 1 || singleSourceRows[0].ID != criticalID {
			t.Fatalf("single-source rows = %+v, want critical id %d", singleSourceRows, criticalID)
		}

		configuredCriticalCount, err := q.CountCredentialArtifactsBySourcesAndQueryAndFilters(ctx, CountCredentialArtifactsBySourcesAndQueryAndFiltersParams{
			EvaluatedAt:           evaluatedAt,
			ConfiguredSourceKinds: []string{"entra"},
			ConfiguredSourceNames: []string{"tenant-1"},
			RiskLevels:            []string{"critical"},
		})
		if err != nil {
			t.Fatalf("CountCredentialArtifactsBySourcesAndQueryAndFilters(critical): %v", err)
		}
		if configuredCriticalCount != 1 {
			t.Fatalf("configured-source critical count = %d want 1", configuredCriticalCount)
		}

		configuredLowCount, err := q.CountCredentialArtifactsBySourcesAndQueryAndFilters(ctx, CountCredentialArtifactsBySourcesAndQueryAndFiltersParams{
			EvaluatedAt:           evaluatedAt,
			ConfiguredSourceKinds: []string{"entra"},
			ConfiguredSourceNames: []string{"tenant-1"},
			RiskLevels:            []string{"low"},
		})
		if err != nil {
			t.Fatalf("CountCredentialArtifactsBySourcesAndQueryAndFilters(low): %v", err)
		}
		if configuredLowCount != 0 {
			t.Fatalf("configured-source low count = %d want 0", configuredLowCount)
		}

		configuredRows, err := q.ListCredentialArtifactsPageBySourcesAndQueryAndFilters(ctx, ListCredentialArtifactsPageBySourcesAndQueryAndFiltersParams{
			EvaluatedAt:           evaluatedAt,
			ConfiguredSourceKinds: []string{"entra"},
			ConfiguredSourceNames: []string{"tenant-1"},
			RiskLevels:            []string{"critical"},
			PageLimit:             10,
		})
		if err != nil {
			t.Fatalf("ListCredentialArtifactsPageBySourcesAndQueryAndFilters(critical): %v", err)
		}
		if len(configuredRows) != 1 || configuredRows[0].ID != criticalID {
			t.Fatalf("configured-source rows = %+v, want critical id %d", configuredRows, criticalID)
		}
	})
}

func TestCredentialArtifactStoredRiskLevelConsistentAcrossQueries(t *testing.T) {
	t.Parallel()

	withEntityCategoryTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *Queries, migrator *migrate.Migrate) {
		migrateUp(t, migrator)

		evaluatedAtTime := time.Date(2026, 2, 7, 12, 0, 0, 0, time.UTC)
		evaluatedAt := validTimestamptz(evaluatedAtTime)

		cases := []struct {
			name string
			seed credentialArtifactSeed
			want string
		}{
			{
				name: "critical when expired and active",
				seed: credentialArtifactSeed{
					CredentialKind:      "entra_certificate",
					Status:              "active",
					CreatedByExternalID: "owner@example.com",
					ExpiresAtSource:     evaluatedAtTime.Add(-1 * time.Hour),
				},
				want: "critical",
			},
			{
				name: "critical when expired and status is blank",
				seed: credentialArtifactSeed{
					CredentialKind:      "entra_certificate",
					CreatedByExternalID: "owner@example.com",
					ExpiresAtSource:     evaluatedAtTime.Add(-1 * time.Hour),
				},
				want: "critical",
			},
			{
				name: "high when expired and inactive",
				seed: credentialArtifactSeed{
					CredentialKind:      "entra_certificate",
					Status:              "revoked",
					CreatedByExternalID: "owner@example.com",
					ExpiresAtSource:     evaluatedAtTime.Add(-1 * time.Hour),
				},
				want: "high",
			},
			{
				name: "critical when high privilege has no attribution",
				seed: credentialArtifactSeed{
					CredentialKind: "github_pat_fine_grained",
					Status:         "active",
				},
				want: "critical",
			},
			{
				name: "high when expiring within seven days",
				seed: credentialArtifactSeed{
					CredentialKind:      "entra_certificate",
					Status:              "active",
					CreatedByExternalID: "owner@example.com",
					ExpiresAtSource:     evaluatedAtTime.Add(3 * 24 * time.Hour),
				},
				want: "high",
			},
			{
				name: "high when creator attribution is missing",
				seed: credentialArtifactSeed{
					CredentialKind:       "vault_token",
					Status:               "active",
					ApprovedByExternalID: "approver@example.com",
					ExpiresAtSource:      evaluatedAtTime.Add(45 * 24 * time.Hour),
				},
				want: "high",
			},
			{
				name: "high when last used is stale",
				seed: credentialArtifactSeed{
					CredentialKind:      "vault_token",
					Status:              "active",
					CreatedByExternalID: "owner@example.com",
					ExpiresAtSource:     evaluatedAtTime.Add(45 * 24 * time.Hour),
					LastUsedAtSource:    evaluatedAtTime.Add(-120 * 24 * time.Hour),
				},
				want: "high",
			},
			{
				name: "medium when expiring within thirty days",
				seed: credentialArtifactSeed{
					CredentialKind:      "entra_certificate",
					Status:              "active",
					CreatedByExternalID: "owner@example.com",
					ExpiresAtSource:     evaluatedAtTime.Add(20 * 24 * time.Hour),
				},
				want: "medium",
			},
			{
				name: "low when healthy",
				seed: credentialArtifactSeed{
					CredentialKind:       "entra_certificate",
					Status:               "active",
					CreatedByExternalID:  "owner@example.com",
					ApprovedByExternalID: "approver@example.com",
					ExpiresAtSource:      evaluatedAtTime.Add(60 * 24 * time.Hour),
					LastUsedAtSource:     evaluatedAtTime.Add(-10 * 24 * time.Hour),
				},
				want: "low",
			},
		}

		for i, tc := range cases {
			sourceName := fmt.Sprintf("risk-source-%d", i)
			runID := insertSyncRun(t, ctx, pool, "github", sourceName)
			credentialID := insertCredentialArtifact(t, ctx, pool, runID, credentialArtifactSeed{
				SourceKind:           "github",
				SourceName:           sourceName,
				AssetRefKind:         "repository",
				AssetRefExternalID:   fmt.Sprintf("repo-%d", i),
				ExternalID:           fmt.Sprintf("credential-%d", i),
				DisplayName:          tc.name,
				CredentialKind:       tc.seed.CredentialKind,
				Status:               tc.seed.Status,
				ExpiresAtSource:      tc.seed.ExpiresAtSource,
				LastUsedAtSource:     tc.seed.LastUsedAtSource,
				CreatedByExternalID:  tc.seed.CreatedByExternalID,
				ApprovedByExternalID: tc.seed.ApprovedByExternalID,
			})
			insertCredentialRiskReadModel(t, ctx, pool, credentialID, tc.want, credentialRiskRank(tc.want))

			gotByID, err := q.GetCredentialArtifactByID(ctx, credentialID)
			if err != nil {
				t.Fatalf("%s: GetCredentialArtifactByID(): %v", tc.name, err)
			}
			if gotByID.RiskLevel != tc.want {
				t.Fatalf("%s: GetCredentialArtifactByID() risk=%q want %q", tc.name, gotByID.RiskLevel, tc.want)
			}

			assetRows, err := q.ListCredentialArtifactsForAssetRef(ctx, ListCredentialArtifactsForAssetRefParams{
				SourceKind:         "github",
				SourceName:         sourceName,
				AssetRefKind:       "repository",
				AssetRefExternalID: fmt.Sprintf("repo-%d", i),
			})
			if err != nil {
				t.Fatalf("%s: ListCredentialArtifactsForAssetRef(): %v", tc.name, err)
			}
			if len(assetRows) != 1 {
				t.Fatalf("%s: ListCredentialArtifactsForAssetRef() len=%d want 1", tc.name, len(assetRows))
			}
			if assetRows[0].RiskLevel != tc.want {
				t.Fatalf("%s: ListCredentialArtifactsForAssetRef() risk=%q want %q", tc.name, assetRows[0].RiskLevel, tc.want)
			}

			singleSourceCount, err := q.CountCredentialArtifactsBySourceAndQueryAndFilters(ctx, CountCredentialArtifactsBySourceAndQueryAndFiltersParams{
				EvaluatedAt: evaluatedAt,
				SourceKind:  "github",
				SourceName:  sourceName,
				RiskLevels:  []string{tc.want},
			})
			if err != nil {
				t.Fatalf("%s: CountCredentialArtifactsBySourceAndQueryAndFilters(): %v", tc.name, err)
			}
			if singleSourceCount != 1 {
				t.Fatalf("%s: CountCredentialArtifactsBySourceAndQueryAndFilters()=%d want 1", tc.name, singleSourceCount)
			}

			singleSourcePage, err := q.ListCredentialArtifactsPageBySourceAndQueryAndFilters(ctx, ListCredentialArtifactsPageBySourceAndQueryAndFiltersParams{
				EvaluatedAt: evaluatedAt,
				SourceKind:  "github",
				SourceName:  sourceName,
				RiskLevels:  []string{tc.want},
				PageLimit:   10,
			})
			if err != nil {
				t.Fatalf("%s: ListCredentialArtifactsPageBySourceAndQueryAndFilters(): %v", tc.name, err)
			}
			if len(singleSourcePage) != 1 {
				t.Fatalf("%s: ListCredentialArtifactsPageBySourceAndQueryAndFilters() len=%d want 1", tc.name, len(singleSourcePage))
			}
			if singleSourcePage[0].ID != credentialID || singleSourcePage[0].RiskLevel != tc.want {
				t.Fatalf("%s: single-source page returned id=%d risk=%q want id=%d risk=%q", tc.name, singleSourcePage[0].ID, singleSourcePage[0].RiskLevel, credentialID, tc.want)
			}

			configuredSourceCount, err := q.CountCredentialArtifactsBySourcesAndQueryAndFilters(ctx, CountCredentialArtifactsBySourcesAndQueryAndFiltersParams{
				EvaluatedAt:           evaluatedAt,
				ConfiguredSourceKinds: []string{"github"},
				ConfiguredSourceNames: []string{sourceName},
				RiskLevels:            []string{tc.want},
			})
			if err != nil {
				t.Fatalf("%s: CountCredentialArtifactsBySourcesAndQueryAndFilters(): %v", tc.name, err)
			}
			if configuredSourceCount != 1 {
				t.Fatalf("%s: CountCredentialArtifactsBySourcesAndQueryAndFilters()=%d want 1", tc.name, configuredSourceCount)
			}

			configuredSourcePage, err := q.ListCredentialArtifactsPageBySourcesAndQueryAndFilters(ctx, ListCredentialArtifactsPageBySourcesAndQueryAndFiltersParams{
				EvaluatedAt:           evaluatedAt,
				ConfiguredSourceKinds: []string{"github"},
				ConfiguredSourceNames: []string{sourceName},
				RiskLevels:            []string{tc.want},
				PageLimit:             10,
			})
			if err != nil {
				t.Fatalf("%s: ListCredentialArtifactsPageBySourcesAndQueryAndFilters(): %v", tc.name, err)
			}
			if len(configuredSourcePage) != 1 {
				t.Fatalf("%s: ListCredentialArtifactsPageBySourcesAndQueryAndFilters() len=%d want 1", tc.name, len(configuredSourcePage))
			}
			if configuredSourcePage[0].ID != credentialID || configuredSourcePage[0].RiskLevel != tc.want {
				t.Fatalf("%s: configured-sources page returned id=%d risk=%q want id=%d risk=%q", tc.name, configuredSourcePage[0].ID, configuredSourcePage[0].RiskLevel, credentialID, tc.want)
			}
		}
	})
}

func insertCredentialRiskReadModel(t *testing.T, ctx context.Context, pool *pgxpool.Pool, credentialID int64, riskLevel string, riskRank int) {
	t.Helper()

	if _, err := pool.Exec(ctx, `
		INSERT INTO credential_artifact_risk_read_models (
			credential_artifact_id,
			risk_level,
			risk_rank,
			risk_signals_json,
			policy_packs_json,
			projection_refreshed_at
		)
		VALUES ($1, $2, $3, '[]'::jsonb, '[{"id":"builtin.credential.risk","version":"1.0.0"}]'::jsonb, now())
		ON CONFLICT (credential_artifact_id) DO UPDATE SET
			risk_level = EXCLUDED.risk_level,
			risk_rank = EXCLUDED.risk_rank,
			risk_signals_json = EXCLUDED.risk_signals_json,
			policy_packs_json = EXCLUDED.policy_packs_json,
			projection_refreshed_at = now()
	`, credentialID, riskLevel, riskRank); err != nil {
		t.Fatalf("insert credential risk read model %d: %v", credentialID, err)
	}
}

func TestConnectedAppReadModelDerivesEvidenceBuckets(t *testing.T) {
	t.Parallel()

	withEntityCategoryTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *Queries, migrator *migrate.Migrate) {
		migrateUp(t, migrator)

		evaluatedAtTime := time.Now().UTC().Truncate(time.Second)
		runID := insertSyncRun(t, ctx, pool, "google_workspace", "C0123")
		ownerID := insertIdentity(t, ctx, pool, "human", "owner@example.com", "Owner Example")

		freshLowID := insertAppAsset(t, ctx, pool, runID, appAssetSeed{
			SourceKind:  "google_workspace",
			SourceName:  "C0123",
			AssetKind:   "google_oauth_client",
			ExternalID:  "fresh-low.apps.googleusercontent.com",
			DisplayName: "Fresh Low",
		})
		setAppAssetObservedAt(t, ctx, pool, freshLowID, evaluatedAtTime.Add(-24*time.Hour))

		agingMediumID := insertAppAsset(t, ctx, pool, runID, appAssetSeed{
			SourceKind:  "google_workspace",
			SourceName:  "C0123",
			AssetKind:   "google_oauth_client",
			ExternalID:  "aging-medium.apps.googleusercontent.com",
			DisplayName: "Aging Medium",
		})
		setAppAssetObservedAt(t, ctx, pool, agingMediumID, evaluatedAtTime.Add(-10*24*time.Hour))
		if _, err := q.UpsertAppAssetGovernance(ctx, UpsertAppAssetGovernanceParams{
			AppAssetID:      agingMediumID,
			GovernanceState: "in_review",
			OwnerIdentityID: pgtype.Int8{Int64: ownerID, Valid: true},
		}); err != nil {
			t.Fatalf("UpsertAppAssetGovernance(aging medium): %v", err)
		}

		staleHighID := insertAppAsset(t, ctx, pool, runID, appAssetSeed{
			SourceKind:  "google_workspace",
			SourceName:  "C0123",
			AssetKind:   "google_oauth_client",
			ExternalID:  "stale-high.apps.googleusercontent.com",
			DisplayName: "Stale High",
		})
		staleObservedAt := evaluatedAtTime.Add(-40 * 24 * time.Hour)
		setAppAssetObservedAt(t, ctx, pool, staleHighID, staleObservedAt)
		if _, err := q.UpsertAppAssetGovernance(ctx, UpsertAppAssetGovernanceParams{
			AppAssetID:      staleHighID,
			GovernanceState: "approved",
			OwnerIdentityID: pgtype.Int8{Int64: ownerID, Valid: true},
		}); err != nil {
			t.Fatalf("UpsertAppAssetGovernance(stale high): %v", err)
		}
		discoveryAppID := insertSaaSApp(t, ctx, pool, "stale-high", "Stale High", "stale.example.com", "Example", staleObservedAt, staleObservedAt)
		insertSaaSAppSource(t, ctx, pool, discoveryAppID, runID, "google_workspace", "C0123", "stale-high.apps.googleusercontent.com", "Stale High", "stale.example.com", staleObservedAt)

		grantsOnlyID := insertAppAsset(t, ctx, pool, runID, appAssetSeed{
			SourceKind:  "google_workspace",
			SourceName:  "C0123",
			AssetKind:   "google_oauth_client",
			ExternalID:  "grants-only.apps.googleusercontent.com",
			DisplayName: "Grants Only",
		})
		setAppAssetObservedAt(t, ctx, pool, grantsOnlyID, evaluatedAtTime.Add(-48*time.Hour))
		insertCredentialArtifact(t, ctx, pool, runID, credentialArtifactSeed{
			SourceKind:         "google_workspace",
			SourceName:         "C0123",
			AssetRefKind:       "google_oauth_client",
			AssetRefExternalID: "google_oauth_client:grants-only.apps.googleusercontent.com",
			CredentialKind:     "google_oauth_grant",
			ExternalID:         "grant-1",
			DisplayName:        "Grant 1",
			Status:             "active",
		})

		if _, err := q.RefreshAppAssetReadModelsBySource(ctx, RefreshAppAssetReadModelsBySourceParams{
			SourceKind: "google_workspace",
			SourceName: "C0123",
		}); err != nil {
			t.Fatalf("RefreshAppAssetReadModelsBySource(): %v", err)
		}

		cases := []struct {
			name               string
			id                 int64
			wantFreshness      string
			wantConfidence     string
			wantReason         string
			wantGovernance     string
			wantGrantCount     int64
			wantDiscoveryCount int64
		}{
			{
				name:               "fresh low",
				id:                 freshLowID,
				wantFreshness:      "fresh",
				wantConfidence:     "low",
				wantReason:         "This record currently relies on a single evidence path.",
				wantGovernance:     "unreviewed",
				wantGrantCount:     0,
				wantDiscoveryCount: 0,
			},
			{
				name:               "aging medium",
				id:                 agingMediumID,
				wantFreshness:      "aging",
				wantConfidence:     "medium",
				wantReason:         "Multiple evidence paths are available, but attribution is still partial.",
				wantGovernance:     "in_review",
				wantGrantCount:     0,
				wantDiscoveryCount: 0,
			},
			{
				name:               "stale high",
				id:                 staleHighID,
				wantFreshness:      "stale",
				wantConfidence:     "high",
				wantReason:         "Inventory, ownership, and discovery evidence all line up.",
				wantGovernance:     "approved",
				wantGrantCount:     0,
				wantDiscoveryCount: 1,
			},
			{
				name:               "grants do not increase confidence",
				id:                 grantsOnlyID,
				wantFreshness:      "fresh",
				wantConfidence:     "low",
				wantReason:         "This record currently relies on a single evidence path.",
				wantGovernance:     "unreviewed",
				wantGrantCount:     1,
				wantDiscoveryCount: 0,
			},
		}

		for _, tc := range cases {
			row, err := q.GetAppAssetPostureByID(ctx, tc.id)
			if err != nil {
				t.Fatalf("%s: GetAppAssetPostureByID(): %v", tc.name, err)
			}
			if row.EvidenceFreshness != tc.wantFreshness {
				t.Fatalf("%s: evidence_freshness=%q want %q", tc.name, row.EvidenceFreshness, tc.wantFreshness)
			}
			if row.EvidenceConfidence != tc.wantConfidence {
				t.Fatalf("%s: evidence_confidence=%q want %q", tc.name, row.EvidenceConfidence, tc.wantConfidence)
			}
			if row.EvidenceConfidenceReason != tc.wantReason {
				t.Fatalf("%s: evidence_confidence_reason=%q want %q", tc.name, row.EvidenceConfidenceReason, tc.wantReason)
			}
			if row.GovernanceState != tc.wantGovernance {
				t.Fatalf("%s: governance_state=%q want %q", tc.name, row.GovernanceState, tc.wantGovernance)
			}
			if row.GrantCount != tc.wantGrantCount {
				t.Fatalf("%s: grant_count=%d want %d", tc.name, row.GrantCount, tc.wantGrantCount)
			}
			if row.DiscoverySourceCount != tc.wantDiscoveryCount {
				t.Fatalf("%s: discovery_source_count=%d want %d", tc.name, row.DiscoverySourceCount, tc.wantDiscoveryCount)
			}
		}
	})
}

func TestDiscoveryAppReadModelReadsReviewGovernance(t *testing.T) {
	t.Parallel()

	withEntityCategoryTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *Queries, migrator *migrate.Migrate) {
		migrateUp(t, migrator)

		evaluatedAt := time.Date(2026, 4, 1, 12, 0, 0, 0, time.UTC)
		ownerID := insertIdentity(t, ctx, pool, "human", "owner@example.com", "Owner Example")
		reviewOwnerID := insertIdentity(t, ctx, pool, "human", "reviewer@example.com", "Reviewer Example")
		saasAppID := insertSaaSApp(t, ctx, pool, "replace-shadow-app", "Replace Shadow App", "shadow.example.com", "Example", evaluatedAt.Add(-48*time.Hour), evaluatedAt.Add(-24*time.Hour))
		replacementID := insertSaaSApp(t, ctx, pool, "approved-app", "Approved App", "approved.example.com", "Example", evaluatedAt.Add(-72*time.Hour), evaluatedAt.Add(-2*time.Hour))

		if _, err := q.UpsertSaaSAppReviewGovernance(ctx, UpsertSaaSAppReviewGovernanceParams{
			SaasAppID:             saasAppID,
			OwnerIdentityID:       pgtype.Int8{Int64: ownerID, Valid: true},
			TicketRef:             "SEC-456",
			Notes:                 "Needs follow-up",
			ReviewDisposition:     "replace",
			ReviewOwnerIdentityID: pgtype.Int8{Int64: reviewOwnerID, Valid: true},
			ReplacementSaasAppID:  pgtype.Int8{Int64: replacementID, Valid: true},
		}); err != nil {
			t.Fatalf("UpsertSaaSAppReviewGovernance(): %v", err)
		}

		if _, err := q.RefreshAllSaaSAppReadModels(ctx); err != nil {
			t.Fatalf("RefreshAllSaaSAppReadModels(): %v", err)
		}
		upsertSaaSAppRiskReadModel(t, ctx, pool, saasAppID, 65, "high")

		row, err := q.GetSaaSAppByID(ctx, saasAppID)
		if err != nil {
			t.Fatalf("GetSaaSAppByID(): %v", err)
		}

		if row.ReviewDisposition != "replace" {
			t.Fatalf("review_disposition=%q want replace", row.ReviewDisposition)
		}
		if row.OwnerPrimaryEmail != "owner@example.com" {
			t.Fatalf("owner_primary_email=%q want owner@example.com", row.OwnerPrimaryEmail)
		}
		if row.ReviewOwnerPrimaryEmail != "reviewer@example.com" {
			t.Fatalf("review_owner_primary_email=%q want reviewer@example.com", row.ReviewOwnerPrimaryEmail)
		}
		if row.TicketRef != "SEC-456" || row.Notes != "Needs follow-up" {
			t.Fatalf("ticket_ref/notes=%q/%q want SEC-456/Needs follow-up", row.TicketRef, row.Notes)
		}
		if row.ReplacementSaasAppID != replacementID || row.ReplacementDisplayName != "Approved App" {
			t.Fatalf("replacement=%d/%q want %d/Approved App", row.ReplacementSaasAppID, row.ReplacementDisplayName, replacementID)
		}
		if row.ManagedState != "unmanaged" {
			t.Fatalf("managed_state=%q want unmanaged", row.ManagedState)
		}
		if row.RiskLevel != "high" {
			t.Fatalf("risk_level=%q want high", row.RiskLevel)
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
			INSERT INTO connector_source_state (
				source_kind,
				source_name,
				enabled,
				configured,
				discovery_enabled,
				last_success_at,
				fresh_until_at,
				updated_at
			)
			VALUES ($1, $2, true, true, true, $3, $4, now())
			ON CONFLICT (source_kind, source_name) DO UPDATE SET
				enabled = EXCLUDED.enabled,
				configured = EXCLUDED.configured,
				discovery_enabled = EXCLUDED.discovery_enabled,
				last_success_at = EXCLUDED.last_success_at,
				fresh_until_at = EXCLUDED.fresh_until_at,
				updated_at = now()
		`, "github", "acme", evaluatedAt.Add(-30*time.Minute), evaluatedAt.Add(2*time.Hour)); err != nil {
			t.Fatalf("insert connector_source_state: %v", err)
		}

		criticalID := insertSaaSApp(t, ctx, pool, "critical-policy-hotspot", "Critical Policy Hotspot", "critical.example.com", "Example", evaluatedAt.Add(-72*time.Hour), evaluatedAt.Add(-2*time.Hour))
		highID := insertSaaSApp(t, ctx, pool, "high-policy-hotspot", "High Policy Hotspot", "high.example.com", "Example", evaluatedAt.Add(-48*time.Hour), evaluatedAt.Add(-time.Hour))
		mediumOldThresholdID := insertSaaSApp(t, ctx, pool, "medium-policy-not-hotspot", "Medium Policy Not Hotspot", "medium.example.com", "Example", evaluatedAt.Add(-24*time.Hour), evaluatedAt)

		insertSaaSAppSource(t, ctx, pool, criticalID, runID, "github", "acme", "critical-policy-hotspot", "Critical Policy Hotspot", "critical.example.com", evaluatedAt.Add(-2*time.Hour))
		insertSaaSAppSource(t, ctx, pool, highID, runID, "github", "acme", "high-policy-hotspot", "High Policy Hotspot", "high.example.com", evaluatedAt.Add(-time.Hour))
		insertSaaSAppSource(t, ctx, pool, mediumOldThresholdID, runID, "github", "acme", "medium-policy-not-hotspot", "Medium Policy Not Hotspot", "medium.example.com", evaluatedAt)

		if _, err := q.RefreshAllSaaSAppReadModels(ctx); err != nil {
			t.Fatalf("RefreshAllSaaSAppReadModels(): %v", err)
		}
		upsertSaaSAppRiskReadModel(t, ctx, pool, criticalID, 85, "critical")
		upsertSaaSAppRiskReadModel(t, ctx, pool, highID, 60, "high")
		upsertSaaSAppRiskReadModel(t, ctx, pool, mediumOldThresholdID, 70, "medium")

		rows, err := q.ListSaaSAppHotspots(ctx, ListSaaSAppHotspotsParams{
			LimitRows: 10,
		})
		if err != nil {
			t.Fatalf("ListSaaSAppHotspots(): %v", err)
		}

		gotByID := map[int64]string{}
		for _, row := range rows {
			gotByID[row.ID] = row.RiskLevel
		}
		if gotByID[criticalID] != "critical" {
			t.Fatalf("critical hotspot risk_level=%q want critical; rows=%v", gotByID[criticalID], gotByID)
		}
		if gotByID[highID] != "high" {
			t.Fatalf("high hotspot risk_level=%q want high; rows=%v", gotByID[highID], gotByID)
		}
		if _, ok := gotByID[mediumOldThresholdID]; ok {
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
			name                string
			reviewDisposition   string
			wantGovernanceState string
		}{
			{name: "unreviewed", reviewDisposition: "unreviewed", wantGovernanceState: "unreviewed"},
			{name: "under review", reviewDisposition: "under_review", wantGovernanceState: "in_review"},
			{name: "sanctioned", reviewDisposition: "sanctioned", wantGovernanceState: "approved"},
			{name: "tolerated", reviewDisposition: "tolerated", wantGovernanceState: "approved"},
			{name: "replace", reviewDisposition: "replace", wantGovernanceState: "action_required"},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				saasAppID := insertSaaSApp(t, ctx, pool, "sync-state-"+tc.reviewDisposition, "Sync State "+tc.reviewDisposition, tc.reviewDisposition+".example.com", "Example", evaluatedAt.Add(-48*time.Hour), evaluatedAt.Add(-24*time.Hour))

				if _, err := q.UpsertSaaSAppReviewGovernance(ctx, UpsertSaaSAppReviewGovernanceParams{
					SaasAppID:         saasAppID,
					ReviewDisposition: tc.reviewDisposition,
				}); err != nil {
					t.Fatalf("UpsertSaaSAppReviewGovernance(): %v", err)
				}

				var governanceState string
				if err := pool.QueryRow(ctx, `
					SELECT governance_state
					FROM governance_subject_overrides
					WHERE subject_kind = 'saas_app' AND subject_id = $1
				`, saasAppID).Scan(&governanceState); err != nil {
					t.Fatalf("select governance_state: %v", err)
				}
				if governanceState != tc.wantGovernanceState {
					t.Fatalf("governance_state=%q want %q", governanceState, tc.wantGovernanceState)
				}
			})
		}
	})
}

func TestDiscoveryAppReadModelDefaultsDiscoveryReviewWorkflowFields(t *testing.T) {
	t.Parallel()

	withEntityCategoryTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *Queries, migrator *migrate.Migrate) {
		migrateUp(t, migrator)

		evaluatedAt := time.Date(2026, 4, 1, 12, 0, 0, 0, time.UTC)
		saasAppID := insertSaaSApp(t, ctx, pool, "default-shadow-app", "Default Shadow App", "default.example.com", "Example", evaluatedAt.Add(-48*time.Hour), evaluatedAt.Add(-24*time.Hour))

		if _, err := q.RefreshAllSaaSAppReadModels(ctx); err != nil {
			t.Fatalf("RefreshAllSaaSAppReadModels(): %v", err)
		}

		row, err := q.GetSaaSAppByID(ctx, saasAppID)
		if err != nil {
			t.Fatalf("GetSaaSAppByID(): %v", err)
		}

		if row.ReviewDisposition != "unreviewed" {
			t.Fatalf("review_disposition=%q want unreviewed", row.ReviewDisposition)
		}
		if row.ReviewOwnerPrimaryEmail != "" {
			t.Fatalf("review_owner_primary_email=%q want empty", row.ReviewOwnerPrimaryEmail)
		}
		if row.FollowUpDueDate.Valid {
			t.Fatalf("follow_up_due_date valid=%t want false", row.FollowUpDueDate.Valid)
		}
		if row.IsFollowUpOverdue {
			t.Fatalf("is_follow_up_overdue=true want false")
		}
		if row.ReplacementSaasAppID != 0 {
			t.Fatalf("replacement_saas_app_id=%d want 0", row.ReplacementSaasAppID)
		}
		if row.ReplacementDisplayName != "" {
			t.Fatalf("replacement_display_name=%q want empty", row.ReplacementDisplayName)
		}
	})
}

func TestSearchManagedReplacementSaaSAppsFiltersManagedAlternatives(t *testing.T) {
	t.Parallel()

	withEntityCategoryTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *Queries, migrator *migrate.Migrate) {
		migrateUp(t, migrator)

		evaluatedAt := time.Now().UTC().Truncate(time.Second)
		runID := insertSyncRun(t, ctx, pool, "github", "acme")

		currentID := insertSaaSApp(t, ctx, pool, "current-shadow-app", "Current Shadow App", "current.example.com", "Example", evaluatedAt.Add(-48*time.Hour), evaluatedAt.Add(-24*time.Hour))
		managedID := insertSaaSApp(t, ctx, pool, "approved-app", "Approved App", "approved.example.com", "Example", evaluatedAt.Add(-72*time.Hour), evaluatedAt.Add(-2*time.Hour))
		unmanagedID := insertSaaSApp(t, ctx, pool, "reference-app", "Reference App", "reference.example.com", "Example", evaluatedAt.Add(-96*time.Hour), evaluatedAt.Add(-4*time.Hour))

		insertSaaSAppSource(t, ctx, pool, currentID, runID, "github", "acme", "current-shadow-app", "Current Shadow App", "current.example.com", evaluatedAt.Add(-24*time.Hour))
		insertSaaSAppSource(t, ctx, pool, managedID, runID, "github", "acme", "approved-app", "Approved App", "approved.example.com", evaluatedAt.Add(-2*time.Hour))
		insertSaaSAppSource(t, ctx, pool, unmanagedID, runID, "github", "acme", "reference-app", "Reference App", "reference.example.com", evaluatedAt.Add(-4*time.Hour))

		if err := q.UpsertSaaSAppBinding(ctx, UpsertSaaSAppBindingParams{
			SaasAppID:           currentID,
			ConnectorKind:       "github",
			ConnectorSourceName: "acme",
			BindingSource:       "seed",
			Confidence:          1,
			IsPrimary:           true,
			CreatedByAuthUserID: pgtype.Int8{},
		}); err != nil {
			t.Fatalf("UpsertSaaSAppBinding(current): %v", err)
		}
		if err := q.UpsertSaaSAppBinding(ctx, UpsertSaaSAppBindingParams{
			SaasAppID:           managedID,
			ConnectorKind:       "github",
			ConnectorSourceName: "acme",
			BindingSource:       "seed",
			Confidence:          1,
			IsPrimary:           true,
			CreatedByAuthUserID: pgtype.Int8{},
		}); err != nil {
			t.Fatalf("UpsertSaaSAppBinding(managed): %v", err)
		}

		if _, err := pool.Exec(ctx, `
			INSERT INTO connector_source_state (
				source_kind,
				source_name,
				enabled,
				configured,
				discovery_enabled,
				last_success_at,
				fresh_until_at,
				updated_at
			)
			VALUES ($1, $2, true, true, true, $3, $4, now())
			ON CONFLICT (source_kind, source_name) DO UPDATE SET
				enabled = EXCLUDED.enabled,
				configured = EXCLUDED.configured,
				discovery_enabled = EXCLUDED.discovery_enabled,
				last_success_at = EXCLUDED.last_success_at,
				fresh_until_at = EXCLUDED.fresh_until_at,
				updated_at = now()
		`, "github", "acme", evaluatedAt.Add(-30*time.Minute), evaluatedAt.Add(2*time.Hour)); err != nil {
			t.Fatalf("insert connector_source_state: %v", err)
		}

		if _, err := q.RefreshAllSaaSAppReadModels(ctx); err != nil {
			t.Fatalf("RefreshAllSaaSAppReadModels(): %v", err)
		}

		rows, err := q.SearchManagedReplacementSaaSApps(ctx, SearchManagedReplacementSaaSAppsParams{
			ExcludeID: currentID,
			Query:     "app",
			LimitRows: 10,
		})
		if err != nil {
			t.Fatalf("SearchManagedReplacementSaaSApps(): %v", err)
		}
		if len(rows) != 1 {
			t.Fatalf("rows len=%d want 1", len(rows))
		}
		if rows[0].ID != managedID {
			t.Fatalf("replacement id=%d want %d", rows[0].ID, managedID)
		}
		if rows[0].DisplayName != "Approved App" {
			t.Fatalf("replacement display_name=%q want Approved App", rows[0].DisplayName)
		}
	})
}

func TestGetSaaSAppReplacementCandidateByIDFiltersManagedDiscoveryScopedAlternatives(t *testing.T) {
	t.Parallel()

	withEntityCategoryTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *Queries, migrator *migrate.Migrate) {
		migrateUp(t, migrator)

		evaluatedAt := time.Now().UTC().Truncate(time.Second)
		runID := insertSyncRun(t, ctx, pool, "github", "acme")
		hiddenRunID := insertSyncRun(t, ctx, pool, "datadog", "datadoghq.com")

		managedID := insertSaaSApp(t, ctx, pool, "approved-app", "Approved App", "approved.example.com", "Example", evaluatedAt.Add(-72*time.Hour), evaluatedAt.Add(-2*time.Hour))
		unmanagedID := insertSaaSApp(t, ctx, pool, "reference-app", "Reference App", "reference.example.com", "Example", evaluatedAt.Add(-96*time.Hour), evaluatedAt.Add(-4*time.Hour))
		hiddenManagedID := insertSaaSApp(t, ctx, pool, "hidden-app", "Hidden App", "hidden.example.com", "Example", evaluatedAt.Add(-48*time.Hour), evaluatedAt.Add(-90*time.Minute))

		insertSaaSAppSource(t, ctx, pool, managedID, runID, "github", "acme", "approved-app", "Approved App", "approved.example.com", evaluatedAt.Add(-2*time.Hour))
		insertSaaSAppSource(t, ctx, pool, unmanagedID, runID, "github", "acme", "reference-app", "Reference App", "reference.example.com", evaluatedAt.Add(-4*time.Hour))
		insertSaaSAppSource(t, ctx, pool, hiddenManagedID, hiddenRunID, "datadog", "datadoghq.com", "hidden-app", "Hidden App", "hidden.example.com", evaluatedAt.Add(-90*time.Minute))

		if err := q.UpsertSaaSAppBinding(ctx, UpsertSaaSAppBindingParams{
			SaasAppID:           managedID,
			ConnectorKind:       "github",
			ConnectorSourceName: "acme",
			BindingSource:       "seed",
			Confidence:          1,
			IsPrimary:           true,
			CreatedByAuthUserID: pgtype.Int8{},
		}); err != nil {
			t.Fatalf("UpsertSaaSAppBinding(managed): %v", err)
		}
		if err := q.UpsertSaaSAppBinding(ctx, UpsertSaaSAppBindingParams{
			SaasAppID:           hiddenManagedID,
			ConnectorKind:       "datadog",
			ConnectorSourceName: "datadoghq.com",
			BindingSource:       "seed",
			Confidence:          1,
			IsPrimary:           true,
			CreatedByAuthUserID: pgtype.Int8{},
		}); err != nil {
			t.Fatalf("UpsertSaaSAppBinding(hidden managed): %v", err)
		}

		if _, err := pool.Exec(ctx, `
			INSERT INTO connector_source_state (
				source_kind,
				source_name,
				enabled,
				configured,
				discovery_enabled,
				last_success_at,
				fresh_until_at,
				updated_at
			)
			VALUES ($1, $2, true, true, true, $3, $4, now())
			ON CONFLICT (source_kind, source_name) DO UPDATE SET
				enabled = EXCLUDED.enabled,
				configured = EXCLUDED.configured,
				discovery_enabled = EXCLUDED.discovery_enabled,
				last_success_at = EXCLUDED.last_success_at,
				fresh_until_at = EXCLUDED.fresh_until_at,
				updated_at = now()
		`, "github", "acme", evaluatedAt.Add(-30*time.Minute), evaluatedAt.Add(2*time.Hour)); err != nil {
			t.Fatalf("insert connector_source_state: %v", err)
		}
		if _, err := pool.Exec(ctx, `
			INSERT INTO connector_source_state (
				source_kind,
				source_name,
				enabled,
				configured,
				discovery_enabled,
				last_success_at,
				fresh_until_at,
				updated_at
			)
			VALUES ($1, $2, true, true, false, $3, $4, now())
			ON CONFLICT (source_kind, source_name) DO UPDATE SET
				enabled = EXCLUDED.enabled,
				configured = EXCLUDED.configured,
				discovery_enabled = EXCLUDED.discovery_enabled,
				last_success_at = EXCLUDED.last_success_at,
				fresh_until_at = EXCLUDED.fresh_until_at,
				updated_at = now()
		`, "datadog", "datadoghq.com", evaluatedAt.Add(-30*time.Minute), evaluatedAt.Add(2*time.Hour)); err != nil {
			t.Fatalf("insert hidden connector_source_state: %v", err)
		}

		if _, err := q.RefreshAllSaaSAppReadModels(ctx); err != nil {
			t.Fatalf("RefreshAllSaaSAppReadModels(): %v", err)
		}

		row, err := q.GetSaaSAppReplacementCandidateByID(ctx, managedID)
		if err != nil {
			t.Fatalf("GetSaaSAppReplacementCandidateByID(managed): %v", err)
		}
		if row.ID != managedID {
			t.Fatalf("replacement id=%d want %d", row.ID, managedID)
		}

		_, err = q.GetSaaSAppReplacementCandidateByID(ctx, unmanagedID)
		if !errors.Is(err, pgx.ErrNoRows) {
			t.Fatalf("GetSaaSAppReplacementCandidateByID(unmanaged) err=%v want %v", err, pgx.ErrNoRows)
		}

		_, err = q.GetSaaSAppReplacementCandidateByID(ctx, hiddenManagedID)
		if !errors.Is(err, pgx.ErrNoRows) {
			t.Fatalf("GetSaaSAppReplacementCandidateByID(hidden managed) err=%v want %v", err, pgx.ErrNoRows)
		}
	})
}

type appAssetSeed struct {
	SourceKind  string
	SourceName  string
	AssetKind   string
	ExternalID  string
	DisplayName string
}

func insertAppAsset(t *testing.T, ctx context.Context, pool *pgxpool.Pool, runID int64, seed appAssetSeed) int64 {
	t.Helper()

	var id int64
	err := pool.QueryRow(ctx, `
		INSERT INTO app_assets (
			source_kind,
			source_name,
			asset_kind,
			external_id,
			display_name,
			raw_json,
			seen_in_run_id,
			seen_at,
			last_observed_run_id,
			last_observed_at,
			updated_at
		)
		VALUES ($1, $2, $3, $4, $5, '{}'::jsonb, $6, now(), $6, now(), now())
		RETURNING id
	`, seed.SourceKind, seed.SourceName, seed.AssetKind, seed.ExternalID, seed.DisplayName, runID).Scan(&id)
	if err != nil {
		t.Fatalf("insert app asset %s/%s: %v", seed.SourceKind, seed.ExternalID, err)
	}
	return id
}

func setAppAssetObservedAt(t *testing.T, ctx context.Context, pool *pgxpool.Pool, appAssetID int64, observedAt time.Time) {
	t.Helper()

	if _, err := pool.Exec(ctx, `
		UPDATE app_assets
		SET seen_at = $2,
		    last_observed_at = $2,
		    updated_at = now()
		WHERE id = $1
	`, appAssetID, observedAt.UTC()); err != nil {
		t.Fatalf("update app asset observed_at %d: %v", appAssetID, err)
	}
}

func insertSaaSApp(t *testing.T, ctx context.Context, pool *pgxpool.Pool, canonicalKey, displayName, primaryDomain, vendorName string, firstSeenAt, lastSeenAt time.Time) int64 {
	t.Helper()

	var id int64
	err := pool.QueryRow(ctx, `
		INSERT INTO saas_apps (
			canonical_key,
			display_name,
			primary_domain,
			vendor_name,
			first_seen_at,
			last_seen_at,
			created_at,
			updated_at
		)
		VALUES ($1, $2, $3, $4, $5, $6, now(), now())
		RETURNING id
	`, canonicalKey, displayName, primaryDomain, vendorName, firstSeenAt.UTC(), lastSeenAt.UTC()).Scan(&id)
	if err != nil {
		t.Fatalf("insert saas app %s: %v", canonicalKey, err)
	}
	return id
}

func insertSaaSAppSource(t *testing.T, ctx context.Context, pool *pgxpool.Pool, saasAppID, runID int64, sourceKind, sourceName, sourceAppID, sourceAppName, sourceAppDomain string, observedAt time.Time) {
	t.Helper()

	if _, err := pool.Exec(ctx, `
		INSERT INTO saas_app_sources (
			saas_app_id,
			source_kind,
			source_name,
			source_app_id,
			source_app_name,
			source_app_domain,
			seen_in_run_id,
			seen_at,
			last_observed_run_id,
			last_observed_at,
			created_at,
			updated_at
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
			saas_app_id,
			risk_score,
			risk_level,
			risk_rank,
			suggested_business_criticality,
			suggested_data_classification,
			effective_business_criticality,
			effective_data_classification,
			policy_packs_json,
			projection_refreshed_at
		)
		VALUES (
			$1,
			$2,
			$3,
			CASE $3
				WHEN 'critical' THEN 4
				WHEN 'high' THEN 3
				WHEN 'medium' THEN 2
				ELSE 1
			END,
			'low',
			'internal',
			'low',
			'internal',
			'[]'::jsonb,
			now()
		)
		ON CONFLICT (saas_app_id) DO UPDATE SET
			risk_score = EXCLUDED.risk_score,
			risk_level = EXCLUDED.risk_level,
			risk_rank = EXCLUDED.risk_rank,
			suggested_business_criticality = EXCLUDED.suggested_business_criticality,
			suggested_data_classification = EXCLUDED.suggested_data_classification,
			effective_business_criticality = EXCLUDED.effective_business_criticality,
			effective_data_classification = EXCLUDED.effective_data_classification,
			policy_packs_json = EXCLUDED.policy_packs_json,
			projection_refreshed_at = now()
	`, saasAppID, riskScore, riskLevel); err != nil {
		t.Fatalf("upsert saas app risk read model %d: %v", saasAppID, err)
	}
}

type credentialArtifactSeed struct {
	SourceKind           string
	SourceName           string
	AssetRefKind         string
	AssetRefExternalID   string
	CredentialKind       string
	ExternalID           string
	DisplayName          string
	Status               string
	ExpiresAtSource      time.Time
	LastUsedAtSource     time.Time
	CreatedByExternalID  string
	ApprovedByExternalID string
}

func insertCredentialArtifact(t *testing.T, ctx context.Context, pool *pgxpool.Pool, runID int64, seed credentialArtifactSeed) int64 {
	t.Helper()

	var id int64
	err := pool.QueryRow(ctx, `
		INSERT INTO credential_artifacts (
			source_kind,
			source_name,
			asset_ref_kind,
			asset_ref_external_id,
			credential_kind,
			external_id,
			display_name,
			scope_json,
			raw_json,
			lineage_key,
			status,
			seen_in_run_id,
			seen_at,
			last_observed_run_id,
			last_observed_at,
			expires_at_source,
			last_used_at_source,
			created_by_external_id,
			approved_by_external_id,
			updated_at
		)
		VALUES (
			$1, $2, $3, $4, $5, $6, $7, '{}'::jsonb, '{}'::jsonb,
			md5(
				coalesce($1, '') || '|' ||
				coalesce($2, '') || '|' ||
				coalesce($3, '') || '|' ||
				coalesce($4, '') || '|' ||
				coalesce($5, '') || '|' ||
				CASE
					WHEN coalesce($7, '') ~ '\s*\[\d{4}\]\s*$' THEN
						'cohort:' || lower(trim(regexp_replace(coalesce($7, ''), '\s*\[\d{4}\]\s*$', '')))
					ELSE
						'id:' || coalesce($6, '') || '|' || lower(trim(coalesce($7, '')))
				END
			),
			$8, $9, now(), $9, now(), $10, $11, $12, $13, now()
		)
			RETURNING id
		`, seed.SourceKind, seed.SourceName, seed.AssetRefKind, seed.AssetRefExternalID, seed.CredentialKind, seed.ExternalID, seed.DisplayName, seed.Status, runID, nullableTime(seed.ExpiresAtSource), nullableTime(seed.LastUsedAtSource), seed.CreatedByExternalID, seed.ApprovedByExternalID).Scan(&id)
	if err != nil {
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

func credentialRiskRank(value string) int {
	switch value {
	case "critical":
		return 4
	case "high":
		return 3
	case "medium":
		return 2
	default:
		return 1
	}
}

func validTimestamptz(value time.Time) pgtype.Timestamptz {
	return pgtype.Timestamptz{Time: value.UTC(), Valid: true}
}
