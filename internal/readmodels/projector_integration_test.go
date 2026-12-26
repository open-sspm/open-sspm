package readmodels

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/golang-migrate/migrate/v4"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-sspm/open-sspm/internal/connectors/configstore"
	"github.com/open-sspm/open-sspm/internal/db/gen"
	"github.com/open-sspm/open-sspm/internal/evaluator"
	"github.com/open-sspm/open-sspm/internal/testdb"
)

const readModelsTestConnectorSecretKey = "0123456789abcdef0123456789abcdef"

func TestProjectorRefreshConnectorSourceStateDoesNotLetDiscoveryFreshnessKeepNonHumanCurrent(t *testing.T) {
	t.Parallel()

	withReadModelsTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries) {
		sourceName := "11111111-1111-1111-1111-111111111111"
		insertReadModelsConnectorConfig(t, ctx, pool, configstore.KindEntra, true, configstore.EntraConfig{
			TenantID: sourceName, ClientID: "22222222-2222-2222-2222-222222222222", ClientSecret: "secret", DiscoveryEnabled: true,
		})
		oktaDomain := "acme.okta.com"
		insertReadModelsConnectorConfig(t, ctx, pool, configstore.KindOkta, true, configstore.OktaConfig{
			Domain: oktaDomain, Token: "okta-token", DiscoveryEnabled: true,
		})

		now := time.Now().UTC().Truncate(time.Second)
		fullFinishedAt := now.Add(-4 * time.Hour)
		fullRunID := insertReadModelsSyncRun(t, ctx, pool, "entra", sourceName, fullFinishedAt)
		insertReadModelsSyncRunWithMode(t, ctx, pool, "entra", sourceName, "discovery", now.Add(-5*time.Minute))
		insertReadModelsSyncRun(t, ctx, pool, "okta", oktaDomain, fullFinishedAt)
		insertReadModelsSyncRunWithMode(t, ctx, pool, "okta", oktaDomain, "event_inbox", now.Add(-2*time.Minute))

		appAssetID := upsertReadModelsAppAsset(t, ctx, q, fullRunID, "entra", sourceName, "entra_service_principal", "svc-123", "Azure Service Principal")
		if _, err := q.RefreshAllAppAssetReadModels(ctx); err != nil {
			t.Fatalf("RefreshAllAppAssetReadModels(): %v", err)
		}

		projector := NewProjector(pool, nil, RefreshConfig{SyncEntraInterval: time.Hour, SyncOktaInterval: time.Hour})
		if err := projector.RefreshConnectorSourceState(ctx); err != nil {
			t.Fatalf("RefreshConnectorSourceState(): %v", err)
		}
		for _, src := range []struct{ kind, name string }{{"entra", sourceName}, {"okta", oktaDomain}} {
			lastSuccessAt, freshUntilAt := fetchConnectorSourceStateTimes(t, ctx, pool, src.kind, src.name)
			if !lastSuccessAt.Equal(fullFinishedAt) || !freshUntilAt.Equal(fullFinishedAt.Add(2*time.Hour)) {
				t.Fatalf("%s source state times = (%s, %s), want (%s, %s)", src.kind, lastSuccessAt, freshUntilAt, fullFinishedAt, fullFinishedAt.Add(2*time.Hour))
			}
		}

		if err := projector.RefreshAllNonHumanPrincipalReadModels(ctx); err != nil {
			t.Fatalf("RefreshAllNonHumanPrincipalReadModels(): %v", err)
		}

		principal, err := q.GetNonHumanPrincipalByRef(ctx, fmt.Sprintf("app-asset-%d", appAssetID))
		if err != nil {
			t.Fatalf("GetNonHumanPrincipalByRef(): %v", err)
		}
		if principal.FreshnessState != "stale" || !principal.HasStaleEvidence {
			t.Fatalf("freshness = %q stale=%v, want stale/true", principal.FreshnessState, principal.HasStaleEvidence)
		}
	})
}

func TestProjectorRefreshAllNonHumanPrincipalReadModelsCoalescesServiceIdentityAndFiltersStale(t *testing.T) {
	t.Parallel()

	withReadModelsTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries) {
		now := time.Now().UTC().Truncate(time.Second)
		ownerID := insertReadModelsIdentity(t, ctx, pool, "human", "owner@example.com", "Owner Example")

		entraRunID := insertReadModelsSyncRun(t, ctx, pool, "entra", "tenant-1", now.Add(-4*time.Hour))
		githubRunID := insertReadModelsSyncRun(t, ctx, pool, "github", "acme", now.Add(-30*time.Minute))

		if _, err := pool.Exec(ctx, `
			INSERT INTO identity_source_settings (source_kind, source_name, is_authoritative, updated_at)
			VALUES ('entra', 'tenant-1', true, now())
			ON CONFLICT (source_kind, source_name) DO UPDATE SET is_authoritative = EXCLUDED.is_authoritative, updated_at = now()
		`); err != nil {
			t.Fatalf("insert identity_source_settings: %v", err)
		}
		upsertConfiguredSourceState(t, ctx, pool, "entra", "tenant-1", now.Add(-4*time.Hour), now.Add(-90*time.Minute))
		upsertConfiguredSourceState(t, ctx, pool, "github", "acme", now.Add(-30*time.Minute), now.Add(2*time.Hour))

		var serviceAccountID int64
		if err := pool.QueryRow(ctx, `
			INSERT INTO accounts (
				source_kind, source_name, external_id, email, display_name, status,
				account_kind, entity_category, raw_json, seen_in_run_id, seen_at,
				last_observed_run_id, last_observed_at, created_at, updated_at
			)
			VALUES ('entra', 'tenant-1', 'sp:svc-123', 'service.principal@example.com', 'Azure Service Principal', 'active',
				'service', 'service_principal', '{"status":"active"}'::jsonb, $1, now(), $1, now(), now(), now())
			RETURNING id
		`, entraRunID).Scan(&serviceAccountID); err != nil {
			t.Fatalf("insert service account: %v", err)
		}
		serviceIdentityID := insertReadModelsIdentity(t, ctx, pool, "service", "service.principal@example.com", "Azure Service Principal")
		if _, err := pool.Exec(ctx, `
			INSERT INTO identity_accounts (identity_id, account_id, link_reason, confidence) VALUES ($1, $2, 'seed', 1.0)
		`, serviceIdentityID, serviceAccountID); err != nil {
			t.Fatalf("insert identity_accounts: %v", err)
		}

		serviceAssetID := upsertReadModelsAppAsset(t, ctx, q, entraRunID, "entra", "tenant-1", "entra_service_principal", "svc-123", "Azure Service Principal")
		if _, err := q.UpsertAppAssetGovernance(ctx, gen.UpsertAppAssetGovernanceParams{
			AppAssetID: serviceAssetID, GovernanceState: "approved", OwnerIdentityID: pgtype.Int8{Int64: ownerID, Valid: true},
		}); err != nil {
			t.Fatalf("UpsertAppAssetGovernance(service): %v", err)
		}
		insertReadModelsCredentialArtifact(t, ctx, pool, entraRunID, readModelsCredentialArtifactSeed{
			SourceKind: "entra", SourceName: "tenant-1", AssetRefKind: "app_asset", AssetRefExternalID: "entra_service_principal:svc-123",
			CredentialKind: "entra_client_secret", ExternalID: "secret-owned", DisplayName: "Owned Secret", Status: "active",
			ExpiresAtSource: now.Add(-24 * time.Hour), LastUsedAtSource: now.Add(-120 * 24 * time.Hour), CreatedByExternalID: "owner@example.com",
		})

		githubAssetID := upsertReadModelsAppAsset(t, ctx, q, githubRunID, "github", "acme", "github_app", "github-actions", "GitHub Actions")
		insertReadModelsCredentialArtifact(t, ctx, pool, githubRunID, readModelsCredentialArtifactSeed{
			SourceKind: "github", SourceName: "acme", AssetRefKind: "app_asset", AssetRefExternalID: "github_app:github-actions",
			CredentialKind: "github_pat_fine_grained", ExternalID: "pat-unowned", DisplayName: "Unowned PAT", Status: "active",
			LastUsedAtSource: now.Add(-120 * 24 * time.Hour),
		})

		if _, err := q.RefreshAllAppAssetReadModels(ctx); err != nil {
			t.Fatalf("RefreshAllAppAssetReadModels(): %v", err)
		}

		projector := NewProjector(pool, nil, RefreshConfig{})
		if err := projector.RefreshAllCredentialArtifactRiskReadModels(ctx); err != nil {
			t.Fatalf("RefreshAllCredentialArtifactRiskReadModels(): %v", err)
		}
		if err := projector.RefreshAllNonHumanPrincipalReadModels(ctx); err != nil {
			t.Fatalf("RefreshAllNonHumanPrincipalReadModels(): %v", err)
		}
		if err := projector.RefreshAllNonHumanPrincipalReadModels(ctx); err != nil {
			t.Fatalf("second RefreshAllNonHumanPrincipalReadModels(): %v", err)
		}

		serviceRef := fmt.Sprintf("identity-%d", serviceIdentityID)
		servicePrincipal, err := q.GetNonHumanPrincipalByRef(ctx, serviceRef)
		if err != nil {
			t.Fatalf("GetNonHumanPrincipalByRef(service): %v", err)
		}
		if servicePrincipal.FreshnessState != "stale" || !servicePrincipal.HasStaleEvidence ||
			servicePrincipal.OwnerPresence != "owned" || servicePrincipal.GovernanceState != "approved" {
			t.Fatalf("service principal = %+v", servicePrincipal)
		}

		var signals []evaluator.RiskSignal
		if err := json.Unmarshal(servicePrincipal.RiskSignalsJson, &signals); err != nil || len(signals) == 0 || len(signals) != int(servicePrincipal.RiskReasonCount) {
			t.Fatalf("risk_signals_json = %s (err=%v), want %d non-empty signals", servicePrincipal.RiskSignalsJson, err, servicePrincipal.RiskReasonCount)
		}
		var packs []evaluator.PolicyPackRef
		if err := json.Unmarshal(servicePrincipal.PolicyPacksJson, &packs); err != nil || len(packs) == 0 || packs[0].ID == "" {
			t.Fatalf("policy_packs_json = %s (err=%v), want non-empty policy packs", servicePrincipal.PolicyPacksJson, err)
		}

		githubPrincipal, err := q.GetNonHumanPrincipalByRef(ctx, fmt.Sprintf("app-asset-%d", githubAssetID))
		if err != nil {
			t.Fatalf("GetNonHumanPrincipalByRef(github): %v", err)
		}
		if githubPrincipal.OwnerPresence != "unknown" || githubPrincipal.FreshnessState != "current" {
			t.Fatalf("github principal owner/freshness = %q/%q, want unknown/current", githubPrincipal.OwnerPresence, githubPrincipal.FreshnessState)
		}

		staleRows, err := q.ListNonHumanPrincipalsPageByFilters(ctx, gen.ListNonHumanPrincipalsPageByFiltersParams{
			FreshnessState: "stale", ConfiguredSourceKinds: []string{"entra", "github"}, ConfiguredSourceNames: []string{"tenant-1", "acme"}, PageLimit: 10,
		})
		if err != nil || len(staleRows) != 1 || staleRows[0].PrincipalRef != serviceRef {
			t.Fatalf("stale rows = (%#v, %v), want [%s]", staleRows, err, serviceRef)
		}

		cov, err := q.GetNonHumanAccessMetrics(ctx, pgtype.Timestamptz{Time: now.Add(-7 * 24 * time.Hour), Valid: true})
		if err != nil || cov.PrincipalCount != 2 || cov.WithOwnerCount != 1 {
			t.Fatalf("owner coverage = (%+v, %v), want 2/1", cov, err)
		}
	})
}

func TestProjectorRefreshNonHumanPrincipalSourceReadModelsKeepsUnrelatedRowsUntouched(t *testing.T) {
	t.Parallel()

	withReadModelsTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries) {
		now := time.Now().UTC().Truncate(time.Second)
		githubRunID := insertReadModelsSyncRun(t, ctx, pool, "github", "acme", now)
		datadogRunID := insertReadModelsSyncRun(t, ctx, pool, "datadog", "us5.datadoghq.com", now)

		upsertConfiguredSourceState(t, ctx, pool, "github", "acme", now.Add(-10*time.Minute), now.Add(time.Hour))
		upsertConfiguredSourceState(t, ctx, pool, "datadog", "us5.datadoghq.com", now.Add(-10*time.Minute), now.Add(time.Hour))

		githubAssetID := upsertReadModelsAppAsset(t, ctx, q, githubRunID, "github", "acme", "github_app", "github-actions", "GitHub Actions")
		datadogAssetID := upsertReadModelsAppAsset(t, ctx, q, datadogRunID, "datadog", "us5.datadoghq.com", "datadog_app_key", "datadog-app-key", "Datadog App Key")

		if _, err := q.RefreshAllAppAssetReadModels(ctx); err != nil {
			t.Fatalf("RefreshAllAppAssetReadModels(): %v", err)
		}

		projector := NewProjector(pool, nil, RefreshConfig{})
		if err := projector.RefreshAllNonHumanPrincipalReadModels(ctx); err != nil {
			t.Fatalf("RefreshAllNonHumanPrincipalReadModels(): %v", err)
		}

		affectedRef := fmt.Sprintf("app-asset-%d", githubAssetID)
		unaffectedRef := fmt.Sprintf("app-asset-%d", datadogAssetID)
		affectedSentinel := now.Add(-48 * time.Hour)
		unaffectedSentinel := now.Add(-24 * time.Hour)

		if _, err := pool.Exec(ctx, `
			UPDATE non_human_principals
			SET projection_refreshed_at = CASE principal_ref WHEN $1 THEN $2 WHEN $3 THEN $4 ELSE projection_refreshed_at END
			WHERE principal_ref IN ($1, $3)
		`, affectedRef, affectedSentinel, unaffectedRef, unaffectedSentinel); err != nil {
			t.Fatalf("seed non_human_principals projection_refreshed_at: %v", err)
		}

		if err := projector.RefreshNonHumanPrincipalSourceReadModels(ctx, "github", "acme"); err != nil {
			t.Fatalf("RefreshNonHumanPrincipalSourceReadModels(): %v", err)
		}

		affectedRefreshedAt := fetchNonHumanProjectionRefreshedAt(t, ctx, pool, affectedRef)
		unaffectedRefreshedAt := fetchNonHumanProjectionRefreshedAt(t, ctx, pool, unaffectedRef)
		if !affectedRefreshedAt.Valid || affectedRefreshedAt.Time.Equal(affectedSentinel) {
			t.Fatalf("affected projection_refreshed_at = %+v, want refreshed timestamp", affectedRefreshedAt)
		}
		if !unaffectedRefreshedAt.Valid || !unaffectedRefreshedAt.Time.Equal(unaffectedSentinel) {
			t.Fatalf("unaffected projection_refreshed_at = %+v, want %v", unaffectedRefreshedAt, unaffectedSentinel)
		}

		affected, err := q.GetNonHumanPrincipalByRef(ctx, affectedRef)
		if err != nil || affected.RiskLevel != "high" || affected.RiskReasonCount != 1 {
			t.Fatalf("affected policy risk = (%q/%d, %v), want (high/1, nil)", affected.RiskLevel, affected.RiskReasonCount, err)
		}
	})
}

func TestProjectorNonHumanPolicyRiskFeedsFiltersSortAndMetrics(t *testing.T) {
	t.Parallel()

	withReadModelsTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries) {
		now := time.Now().UTC().Truncate(time.Second)
		ownerID := insertReadModelsIdentity(t, ctx, pool, "human", "owner@example.com", "Owner Example")
		githubRunID := insertReadModelsSyncRun(t, ctx, pool, "github", "acme", now)
		entraRunID := insertReadModelsSyncRun(t, ctx, pool, "entra", "tenant-1", now)
		datadogRunID := insertReadModelsSyncRun(t, ctx, pool, "datadog", "rogue", now)

		upsertConfiguredSourceState(t, ctx, pool, "github", "acme", now.Add(-15*time.Minute), now.Add(time.Hour))
		upsertConfiguredSourceState(t, ctx, pool, "entra", "tenant-1", now.Add(-15*time.Minute), now.Add(time.Hour))

		criticalAssetID := upsertReadModelsAppAsset(t, ctx, q, githubRunID, "github", "acme", "github_app", "critical-app", "Critical GitHub App")
		highAssetID := upsertReadModelsAppAsset(t, ctx, q, githubRunID, "github", "acme", "github_app", "high-app", "High GitHub App")
		mediumAssetID := upsertReadModelsAppAsset(t, ctx, q, entraRunID, "entra", "tenant-1", "entra_service_principal", "medium-sp", "Medium Service Principal")
		lowAssetID := upsertReadModelsAppAsset(t, ctx, q, entraRunID, "entra", "tenant-1", "entra_service_principal", "low-sp", "Low Service Principal")
		rogueAssetID := upsertReadModelsAppAsset(t, ctx, q, datadogRunID, "datadog", "rogue", "datadog_app_key", "rogue-key", "Rogue Datadog Key")

		for _, appAssetID := range []int64{mediumAssetID, lowAssetID} {
			if _, err := q.UpsertAppAssetGovernance(ctx, gen.UpsertAppAssetGovernanceParams{
				AppAssetID: appAssetID, GovernanceState: "approved", OwnerIdentityID: pgtype.Int8{Int64: ownerID, Valid: true},
			}); err != nil {
				t.Fatalf("UpsertAppAssetGovernance(%d): %v", appAssetID, err)
			}
		}

		insertReadModelsCredentialArtifact(t, ctx, pool, githubRunID, readModelsCredentialArtifactSeed{
			SourceKind: "github", SourceName: "acme", AssetRefKind: "app_asset", AssetRefExternalID: "github_app:critical-app",
			CredentialKind: "generic_api_key", ExternalID: "critical-expired", DisplayName: "Critical Expired Credential", Status: "active",
			ExpiresAtSource: now.Add(-24 * time.Hour), CreatedByExternalID: "owner@example.com", CreatedByDisplayName: "Owner Example",
		})
		insertReadModelsCredentialArtifact(t, ctx, pool, githubRunID, readModelsCredentialArtifactSeed{
			SourceKind: "github", SourceName: "acme", AssetRefKind: "app_asset", AssetRefExternalID: "github_app:high-app",
			CredentialKind: "generic_api_key", ExternalID: "high-unattributed", DisplayName: "High Unattributed Credential", Status: "active",
			LastUsedAtSource: now.Add(-120 * 24 * time.Hour),
		})
		insertReadModelsCredentialArtifact(t, ctx, pool, entraRunID, readModelsCredentialArtifactSeed{
			SourceKind: "entra", SourceName: "tenant-1", AssetRefKind: "app_asset", AssetRefExternalID: "entra_service_principal:medium-sp",
			CredentialKind: "generic_api_key", ExternalID: "medium-expiring", DisplayName: "Medium Expiring Credential", Status: "active",
			ExpiresAtSource: now.Add(20 * 24 * time.Hour), CreatedByExternalID: "owner@example.com", CreatedByDisplayName: "Owner Example",
		})
		insertReadModelsCredentialArtifact(t, ctx, pool, datadogRunID, readModelsCredentialArtifactSeed{
			SourceKind: "datadog", SourceName: "rogue", AssetRefKind: "app_asset", AssetRefExternalID: "datadog_app_key:rogue-key",
			CredentialKind: "generic_api_key", ExternalID: "rogue-expired", DisplayName: "Rogue Expired Credential", Status: "active",
			ExpiresAtSource: now.Add(-24 * time.Hour),
		})

		if _, err := q.RefreshAllAppAssetReadModels(ctx); err != nil {
			t.Fatalf("RefreshAllAppAssetReadModels(): %v", err)
		}
		for _, id := range []int64{criticalAssetID, mediumAssetID} {
			var grantCount, actorCount int64
			if err := pool.QueryRow(ctx, `SELECT grant_count, actor_count FROM app_assets WHERE id = $1`, id).Scan(&grantCount, &actorCount); err != nil {
				t.Fatalf("select app asset counts %d: %v", id, err)
			}
			if grantCount != 1 || actorCount != 1 {
				t.Fatalf("app asset %d counts = %d/%d, want 1/1", id, grantCount, actorCount)
			}
		}

		projector := NewProjector(pool, nil, RefreshConfig{})
		if err := projector.RefreshAllCredentialArtifactRiskReadModels(ctx); err != nil {
			t.Fatalf("RefreshAllCredentialArtifactRiskReadModels(): %v", err)
		}
		if err := projector.RefreshAllNonHumanPrincipalReadModels(ctx); err != nil {
			t.Fatalf("RefreshAllNonHumanPrincipalReadModels(): %v", err)
		}

		kinds, names := []string{"github", "entra"}, []string{"acme", "tenant-1"}
		criticalRef := fmt.Sprintf("app-asset-%d", criticalAssetID)
		highRef := fmt.Sprintf("app-asset-%d", highAssetID)
		mediumRef := fmt.Sprintf("app-asset-%d", mediumAssetID)
		lowRef := fmt.Sprintf("app-asset-%d", lowAssetID)
		rogueRef := fmt.Sprintf("app-asset-%d", rogueAssetID)

		rows, err := q.ListNonHumanPrincipalsPageByFilters(ctx, gen.ListNonHumanPrincipalsPageByFiltersParams{
			ConfiguredSourceKinds: kinds, ConfiguredSourceNames: names, PageLimit: 10,
		})
		if err != nil {
			t.Fatalf("ListNonHumanPrincipalsPageByFilters(all configured): %v", err)
		}
		rowRefs := principalRefsFromRows(rows)
		if !slices.Equal(rowRefs, []string{criticalRef, highRef, mediumRef, lowRef}) || slices.Contains(rowRefs, rogueRef) {
			t.Fatalf("all configured refs = %#v, want [%s %s %s %s] without %s", rowRefs, criticalRef, highRef, mediumRef, lowRef, rogueRef)
		}

		highRows, err := q.ListNonHumanPrincipalsPageByFilters(ctx, gen.ListNonHumanPrincipalsPageByFiltersParams{
			ConfiguredSourceKinds: kinds, ConfiguredSourceNames: names, RiskLevel: "high", PageLimit: 10,
		})
		if err != nil || !slices.Equal(principalRefsFromRows(highRows), []string{highRef}) {
			t.Fatalf("high refs = (%#v, %v), want [%s]", principalRefsFromRows(highRows), err, highRef)
		}

		githubRows, err := q.ListNonHumanPrincipalsPageByFilters(ctx, gen.ListNonHumanPrincipalsPageByFiltersParams{
			ConfiguredSourceKinds: kinds, ConfiguredSourceNames: names, SourceKind: "github", PageLimit: 10,
		})
		if err != nil || !slices.Equal(principalRefsFromRows(githubRows), []string{criticalRef, highRef}) {
			t.Fatalf("github refs = (%#v, %v), want [%s %s]", principalRefsFromRows(githubRows), err, criticalRef, highRef)
		}

		if critRows, err := q.ListNonHumanPrincipalsPageByFilters(ctx, gen.ListNonHumanPrincipalsPageByFiltersParams{
			ConfiguredSourceKinds: kinds, ConfiguredSourceNames: names, RiskLevel: "critical", PageLimit: 1,
		}); err != nil || len(critRows) != 1 || critRows[0].TotalCount != 1 {
			t.Fatalf("critical rows = (%#v, %v), want 1 row with TotalCount=1", critRows, err)
		}
		cov, err := q.GetNonHumanAccessMetrics(ctx, pgtype.Timestamptz{Time: now.Add(-7 * 24 * time.Hour), Valid: true})
		if err != nil || cov.PrincipalCount != 4 || cov.WithOwnerCount != 2 {
			t.Fatalf("owner coverage = (%+v, %v), want 4/2", cov, err)
		}
		if cov.HighRiskCredentialCount != 2 || cov.HighRiskWithAttributionCount != 1 {
			t.Fatalf("credential coverage = %+v, want 2/1", cov)
		}
	})
}

func TestProjectorRefreshCredentialArtifactRiskReadModelsBySourceEvaluatesAndStoresPolicy(t *testing.T) {
	t.Parallel()

	withReadModelsTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries) {
		now := time.Now().UTC().Truncate(time.Second)
		runID := insertReadModelsSyncRun(t, ctx, pool, "github", "acme", now)
		otherRunID := insertReadModelsSyncRun(t, ctx, pool, "entra", "tenant-1", now)

		credentialID := insertReadModelsCredentialArtifact(t, ctx, pool, runID, readModelsCredentialArtifactSeed{
			SourceKind: "github", SourceName: "acme", AssetRefKind: "app_asset", AssetRefExternalID: "github_app:automation",
			CredentialKind: "generic_api_key", ExternalID: "stale-key", DisplayName: "Stale Key", Status: "active",
			LastUsedAtSource: now.Add(-120 * 24 * time.Hour),
		})
		otherCredentialID := insertReadModelsCredentialArtifact(t, ctx, pool, otherRunID, readModelsCredentialArtifactSeed{
			SourceKind: "entra", SourceName: "tenant-1", AssetRefKind: "app_asset", AssetRefExternalID: "entra_service_principal:automation",
			CredentialKind: "entra_client_secret", ExternalID: "other-secret", DisplayName: "Other Secret", Status: "active",
			ExpiresAtSource: now.Add(-24 * time.Hour),
		})

		if err := NewProjector(pool, nil, RefreshConfig{}).RefreshCredentialArtifactRiskReadModelsBySource(ctx, "github", "acme"); err != nil {
			t.Fatalf("RefreshCredentialArtifactRiskReadModelsBySource(): %v", err)
		}

		var riskLevel string
		var riskRank, signalCount, policyPackCount int
		if err := pool.QueryRow(ctx, `
			SELECT risk_level, risk_rank, jsonb_array_length(risk_signals_json), jsonb_array_length(policy_packs_json)
			FROM credential_artifact_risk_read_models WHERE credential_artifact_id = $1
		`, credentialID).Scan(&riskLevel, &riskRank, &signalCount, &policyPackCount); err != nil {
			t.Fatalf("select credential_artifact_risk_read_models: %v", err)
		}
		if riskLevel != "high" || riskRank != evaluator.SeverityRank(evaluator.SeverityHigh) || signalCount == 0 || policyPackCount == 0 {
			t.Fatalf("stored credential risk = (%q/%d signals=%d packs=%d), want high/%d with signals & packs", riskLevel, riskRank, signalCount, policyPackCount, evaluator.SeverityRank(evaluator.SeverityHigh))
		}

		var otherRiskRows int
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM credential_artifact_risk_read_models WHERE credential_artifact_id = $1`, otherCredentialID).Scan(&otherRiskRows); err != nil || otherRiskRows != 0 {
			t.Fatalf("other source credential risk rows = (%d, %v), want (0, nil)", otherRiskRows, err)
		}
	})
}

func TestProjectorRefreshSaaSAppRiskReadModelsBySourceEvaluatesAndStoresPolicy(t *testing.T) {
	t.Parallel()

	withReadModelsTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries) {
		sourceKind, sourceName := "google_workspace", "C0123"
		now := time.Now().UTC().Truncate(time.Second)
		runID := insertReadModelsSyncRun(t, ctx, pool, sourceKind, sourceName, now)
		otherRunID := insertReadModelsSyncRun(t, ctx, pool, "okta", "acme.okta.com", now)

		appID := upsertReadModelsSaaSApp(t, ctx, pool, q, "projector-risk-app", "Projector Risk App", "projector.example.com", "Example", now)
		otherAppID := upsertReadModelsSaaSApp(t, ctx, pool, q, "other-risk-app", "Other Risk App", "other.example.com", "Example", now)
		upsertReadModelsSaaSAppSource(t, ctx, q, runID, sourceKind, sourceName, "projector-risk-app", "projector-risk-app", "Projector Risk App", "projector.example.com", now)
		upsertReadModelsSaaSAppSource(t, ctx, q, otherRunID, "okta", "acme.okta.com", "other-risk-app", "other-risk-app", "Other Risk App", "other.example.com", now)
		upsertReadModelsSaaSAppEvent(t, ctx, q, runID, sourceKind, sourceName, "projector-risk-app", "projector-risk-app", "Projector Risk App", "projector.example.com", "oauth_grant", "projector-risk-app:grant", "actor-1", "actor@example.com", now)

		projector := NewProjector(pool, nil, RefreshConfig{})
		if err := projector.RefreshDiscoverySource(ctx, sourceKind, sourceName); err != nil {
			t.Fatalf("RefreshDiscoverySource(): %v", err)
		}
		if err := projector.RefreshSaaSAppRiskReadModelsBySource(ctx, sourceKind, sourceName); err != nil {
			t.Fatalf("RefreshSaaSAppRiskReadModelsBySource(): %v", err)
		}

		row, err := q.GetSaaSAppByID(ctx, appID)
		if err != nil {
			t.Fatalf("GetSaaSAppByID(): %v", err)
		}
		if row.RiskScore != 95 || row.RiskLevel != "critical" || row.SuggestedBusinessCriticality != "high" || row.SuggestedDataClassification != "restricted" {
			t.Fatalf("saas app risk = (%d %q %q %q), want (95 critical high restricted)", row.RiskScore, row.RiskLevel, row.SuggestedBusinessCriticality, row.SuggestedDataClassification)
		}

		var effectiveCrit, effectiveClass string
		var signalCount, packCount int
		if err := pool.QueryRow(ctx, `
			SELECT effective_business_criticality, effective_data_classification,
				jsonb_array_length(risk_signals_json), jsonb_array_length(policy_packs_json)
			FROM saas_app_risk_read_models WHERE saas_app_id = $1
		`, appID).Scan(&effectiveCrit, &effectiveClass, &signalCount, &packCount); err != nil {
			t.Fatalf("select saas_app_risk_read_models: %v", err)
		}
		if effectiveCrit != "high" || effectiveClass != "restricted" || signalCount == 0 || packCount == 0 {
			t.Fatalf("stored SaaS policy = (%q/%q signals=%d packs=%d), want high/restricted with signals & packs", effectiveCrit, effectiveClass, signalCount, packCount)
		}

		var otherRiskRows int
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM saas_app_risk_read_models WHERE saas_app_id = $1`, otherAppID).Scan(&otherRiskRows); err != nil || otherRiskRows != 0 {
			t.Fatalf("other source risk rows = (%d, %v), want (0, nil)", otherRiskRows, err)
		}
	})
}

func TestProjectorRefreshSaaSAppReadModelsDoesNotCountAssignmentsAsActors(t *testing.T) {
	t.Parallel()

	withReadModelsTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries) {
		sourceKind, sourceName := "okta", "acme.okta.com"
		now := time.Now().UTC().Truncate(time.Second)
		runID := insertReadModelsSyncRun(t, ctx, pool, sourceKind, sourceName, now)
		upsertReadModelsSaaSApp(t, ctx, pool, q, "assignment-app", "Assignment App", "assignment.example.com", "Example", now)
		upsertReadModelsSaaSAppSource(t, ctx, q, runID, sourceKind, sourceName, "assignment-app", "0oa-assignment", "Assignment App", "assignment.example.com", now)
		upsertReadModelsSaaSAppEvent(t, ctx, q, runID, sourceKind, sourceName, "assignment-app", "0oa-assignment", "Assignment App", "assignment.example.com", "app_assignment", "assign-1", "actor-1", "actor@example.com", now)

		if _, err := q.RefreshSaaSAppReadModelsBySource(ctx, gen.RefreshSaaSAppReadModelsBySourceParams{
			SourceKind: sourceKind, SourceName: sourceName,
		}); err != nil {
			t.Fatalf("RefreshSaaSAppReadModelsBySource(): %v", err)
		}

		var actors30d int64
		if err := pool.QueryRow(ctx, `SELECT actors_30d FROM saas_apps WHERE canonical_key = 'assignment-app'`).Scan(&actors30d); err != nil || actors30d != 0 {
			t.Fatalf("actors_30d = (%d, %v), want (0, nil) for assignment-only evidence", actors30d, err)
		}
	})
}

func withReadModelsTestDatabase(t *testing.T, fn func(context.Context, *pgxpool.Pool, *gen.Queries)) {
	t.Helper()

	testdb.WithDatabase(t, testdb.Options{NamePrefix: "opensspm_readmodels"}, func(ctx context.Context, pool *pgxpool.Pool, migrator *migrate.Migrate) {
		testdb.MigrateUp(t, migrator)
		fn(ctx, pool, gen.New(pool))
	})
}

func insertReadModelsConnectorConfig(t *testing.T, ctx context.Context, pool *pgxpool.Pool, kind string, enabled bool, cfg any) {
	t.Helper()

	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin connector config tx %s: %v", kind, err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	qtx := gen.New(pool).WithTx(tx)
	if _, err := qtx.UpdateConnectorConfigEnabled(ctx, gen.UpdateConnectorConfigEnabledParams{Kind: kind, Enabled: enabled}); err != nil {
		t.Fatalf("UpdateConnectorConfigEnabled(%s): %v", kind, err)
	}
	store := configstore.NewStore(nil, qtx, []byte(readModelsTestConnectorSecretKey))
	if err := store.SaveConnectorConfigTx(ctx, qtx, kind, cfg); err != nil {
		t.Fatalf("SaveConnectorConfigTx(%s): %v", kind, err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit connector config %s: %v", kind, err)
	}
}

func insertReadModelsSyncRun(t *testing.T, ctx context.Context, pool *pgxpool.Pool, sourceKind, sourceName string, finishedAt time.Time) int64 {
	t.Helper()
	return insertReadModelsSyncRunWithMode(t, ctx, pool, sourceKind, sourceName, "full", finishedAt)
}

func insertReadModelsSyncRunWithMode(t *testing.T, ctx context.Context, pool *pgxpool.Pool, sourceKind, sourceName, runMode string, finishedAt time.Time) int64 {
	t.Helper()

	var id int64
	if err := pool.QueryRow(ctx, `
		INSERT INTO sync_runs (source_kind, source_name, run_mode, status, started_at, finished_at, message)
		VALUES ($1, $2, $3, 'success', $4, $5, '') RETURNING id
	`, sourceKind, sourceName, runMode, finishedAt.Add(-time.Minute), finishedAt).Scan(&id); err != nil {
		t.Fatalf("insert sync run %s/%s: %v", sourceKind, sourceName, err)
	}
	return id
}

func upsertReadModelsAppAsset(t *testing.T, ctx context.Context, q *gen.Queries, runID int64, sourceKind, sourceName, assetKind, externalID, displayName string) int64 {
	t.Helper()

	now := pgtype.Timestamptz{Time: time.Now().UTC(), Valid: true}
	if _, err := q.UpsertAppAssetsBulkBySource(ctx, gen.UpsertAppAssetsBulkBySourceParams{
		SourceKind: sourceKind, SourceName: sourceName, SeenInRunID: runID,
		AssetKinds: []string{assetKind}, ExternalIds: []string{externalID}, ParentExternalIds: []string{""},
		DisplayNames: []string{displayName}, Statuses: []string{"active"},
		CreatedAtSources: []pgtype.Timestamptz{now}, UpdatedAtSources: []pgtype.Timestamptz{now}, RawJsons: [][]byte{[]byte(`{}`)},
	}); err != nil {
		t.Fatalf("UpsertAppAssetsBulkBySource(): %v", err)
	}
	if _, err := q.PromoteAppAssetsSeenInRunBySource(ctx, gen.PromoteAppAssetsSeenInRunBySourceParams{
		LastObservedRunID: runID, SourceKind: sourceKind, SourceName: sourceName,
	}); err != nil {
		t.Fatalf("PromoteAppAssetsSeenInRunBySource(): %v", err)
	}
	appAsset, err := q.GetAppAssetBySourceAndKindAndExternalID(ctx, gen.GetAppAssetBySourceAndKindAndExternalIDParams{
		SourceKind: sourceKind, SourceName: sourceName, AssetKind: assetKind, ExternalID: externalID,
	})
	if err != nil {
		t.Fatalf("GetAppAssetBySourceAndKindAndExternalID(): %v", err)
	}
	return appAsset.ID
}

func insertReadModelsIdentity(t *testing.T, ctx context.Context, pool *pgxpool.Pool, kind, email, displayName string) int64 {
	t.Helper()

	var id int64
	if err := pool.QueryRow(ctx, `
		INSERT INTO identities (kind, display_name, primary_email, created_at, updated_at)
		VALUES ($1, $2, $3, now(), now()) RETURNING id
	`, kind, displayName, email).Scan(&id); err != nil {
		t.Fatalf("insert identity %s: %v", email, err)
	}
	return id
}

type readModelsCredentialArtifactSeed struct {
	SourceKind, SourceName, AssetRefKind, AssetRefExternalID, CredentialKind, ExternalID, DisplayName, Status string
	ExpiresAtSource, LastUsedAtSource                                                                         time.Time
	CreatedByExternalID, CreatedByDisplayName, ApprovedByExternalID, ApprovedByDisplayName                    string
}

func insertReadModelsCredentialArtifact(t *testing.T, ctx context.Context, pool *pgxpool.Pool, runID int64, seed readModelsCredentialArtifactSeed) int64 {
	t.Helper()

	var id int64
	if err := pool.QueryRow(ctx, `
		INSERT INTO credential_artifacts (
			source_kind, source_name, asset_ref_kind, asset_ref_external_id, credential_kind,
			external_id, display_name, scope_json, raw_json, lineage_key, status,
			seen_in_run_id, seen_at, last_observed_run_id, last_observed_at,
			expires_at_source, last_used_at_source,
			created_by_kind, created_by_external_id, created_by_display_name,
			approved_by_kind, approved_by_external_id, approved_by_display_name, updated_at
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
			$8, $9, now(), $9, now(), $10, $11, 'user', $12, $13, 'user', $14, $15, now()
		)
		RETURNING id
	`, seed.SourceKind, seed.SourceName, seed.AssetRefKind, seed.AssetRefExternalID, seed.CredentialKind, seed.ExternalID, seed.DisplayName, seed.Status, runID, readModelsNullableTime(seed.ExpiresAtSource), readModelsNullableTime(seed.LastUsedAtSource), seed.CreatedByExternalID, seed.CreatedByDisplayName, seed.ApprovedByExternalID, seed.ApprovedByDisplayName).Scan(&id); err != nil {
		t.Fatalf("insert credential artifact %s/%s: %v", seed.SourceKind, seed.ExternalID, err)
	}
	return id
}

func readModelsNullableTime(value time.Time) any {
	if value.IsZero() {
		return nil
	}
	return value.UTC()
}

func principalRefsFromRows(rows []gen.ListNonHumanPrincipalsPageByFiltersRow) []string {
	refs := make([]string, len(rows))
	for i, row := range rows {
		refs[i] = row.PrincipalRef
	}
	return refs
}

func upsertReadModelsSaaSApp(t *testing.T, ctx context.Context, pool *pgxpool.Pool, q *gen.Queries, canonicalKey, displayName, primaryDomain, vendorName string, observedAt time.Time) int64 {
	t.Helper()

	observed := pgtype.Timestamptz{Time: observedAt.UTC(), Valid: true}
	if _, err := q.UpsertSaaSAppsBulk(ctx, gen.UpsertSaaSAppsBulkParams{
		CanonicalKeys: []string{canonicalKey}, DisplayNames: []string{displayName}, PrimaryDomains: []string{primaryDomain},
		VendorNames: []string{vendorName}, Categories: []string{""}, FirstSeenAts: []pgtype.Timestamptz{observed}, LastSeenAts: []pgtype.Timestamptz{observed},
	}); err != nil {
		t.Fatalf("UpsertSaaSAppsBulk(%s): %v", canonicalKey, err)
	}
	var id int64
	if err := pool.QueryRow(ctx, `SELECT id FROM saas_apps WHERE canonical_key = $1`, canonicalKey).Scan(&id); err != nil {
		t.Fatalf("select saas app %s: %v", canonicalKey, err)
	}
	return id
}

func upsertReadModelsSaaSAppSource(t *testing.T, ctx context.Context, q *gen.Queries, runID int64, sourceKind, sourceName, canonicalKey, sourceAppID, sourceAppName, sourceAppDomain string, observedAt time.Time) {
	t.Helper()

	observed := pgtype.Timestamptz{Time: observedAt.UTC(), Valid: true}
	if _, err := q.UpsertSaaSAppSourcesBulkBySource(ctx, gen.UpsertSaaSAppSourcesBulkBySourceParams{
		SeenInRunID: runID, SourceKind: sourceKind, SourceName: sourceName,
		CanonicalKeys: []string{canonicalKey}, SourceAppIds: []string{sourceAppID},
		SourceAppNames: []string{sourceAppName}, SourceAppDomains: []string{sourceAppDomain}, SeenAts: []pgtype.Timestamptz{observed},
	}); err != nil {
		t.Fatalf("UpsertSaaSAppSourcesBulkBySource(%s): %v", canonicalKey, err)
	}
	if _, err := q.PromoteSaaSAppSourcesSeenInRunBySource(ctx, gen.PromoteSaaSAppSourcesSeenInRunBySourceParams{
		LastObservedRunID: runID, SourceKind: sourceKind, SourceName: sourceName,
	}); err != nil {
		t.Fatalf("PromoteSaaSAppSourcesSeenInRunBySource(%s): %v", canonicalKey, err)
	}
}

func upsertReadModelsSaaSAppEvent(t *testing.T, ctx context.Context, q *gen.Queries, runID int64, sourceKind, sourceName, canonicalKey, sourceAppID, sourceAppName, sourceAppDomain, signalKind, eventExternalID, actorExternalID, actorEmail string, observedAt time.Time) {
	t.Helper()

	observed := pgtype.Timestamptz{Time: observedAt.UTC(), Valid: true}
	if _, err := q.UpsertSaaSAppEventsBulkBySource(ctx, gen.UpsertSaaSAppEventsBulkBySourceParams{
		SeenInRunID: runID, SourceKind: sourceKind, SourceName: sourceName,
		CanonicalKeys: []string{canonicalKey}, SignalKinds: []string{signalKind}, EventExternalIds: []string{eventExternalID},
		SourceAppIds: []string{sourceAppID}, SourceAppNames: []string{sourceAppName}, SourceAppDomains: []string{sourceAppDomain},
		ActorExternalIds: []string{actorExternalID}, ActorEmails: []string{actorEmail}, ActorDisplayNames: []string{"Actor Example"},
		ObservedAts: []pgtype.Timestamptz{observed}, ScopesJsons: [][]byte{[]byte(`["files.readwrite.all"]`)}, RawJsons: [][]byte{[]byte(`{}`)},
	}); err != nil {
		t.Fatalf("UpsertSaaSAppEventsBulkBySource(%s): %v", canonicalKey, err)
	}
	if _, err := q.PromoteSaaSAppEventsSeenInRunBySource(ctx, gen.PromoteSaaSAppEventsSeenInRunBySourceParams{
		LastObservedRunID: runID, SourceKind: sourceKind, SourceName: sourceName,
	}); err != nil {
		t.Fatalf("PromoteSaaSAppEventsSeenInRunBySource(%s): %v", canonicalKey, err)
	}
}

func upsertConfiguredSourceState(t *testing.T, ctx context.Context, pool *pgxpool.Pool, sourceKind, sourceName string, lastSuccessAt, freshUntilAt time.Time) {
	t.Helper()

	if _, err := pool.Exec(ctx, `
		INSERT INTO connector_source_state (source_kind, source_name, enabled, configured, discovery_enabled, last_success_at, fresh_until_at, updated_at)
		VALUES ($1, $2, true, true, true, $3, $4, now())
		ON CONFLICT (source_kind, source_name) DO UPDATE SET
			enabled = EXCLUDED.enabled, configured = EXCLUDED.configured, discovery_enabled = EXCLUDED.discovery_enabled,
			last_success_at = EXCLUDED.last_success_at, fresh_until_at = EXCLUDED.fresh_until_at, updated_at = now()
	`, sourceKind, sourceName, lastSuccessAt.UTC(), freshUntilAt.UTC()); err != nil {
		t.Fatalf("upsert connector_source_state %s/%s: %v", sourceKind, sourceName, err)
	}
}

func fetchNonHumanProjectionRefreshedAt(t *testing.T, ctx context.Context, pool *pgxpool.Pool, principalRef string) pgtype.Timestamptz {
	t.Helper()

	var refreshedAt pgtype.Timestamptz
	if err := pool.QueryRow(ctx, `SELECT projection_refreshed_at FROM non_human_principals WHERE principal_ref = $1`, principalRef).Scan(&refreshedAt); err != nil {
		t.Fatalf("select non_human_principals projection_refreshed_at: %v", err)
	}
	return refreshedAt
}

func fetchConnectorSourceStateTimes(t *testing.T, ctx context.Context, pool *pgxpool.Pool, sourceKind, sourceName string) (time.Time, time.Time) {
	t.Helper()

	var lastSuccessAt, freshUntilAt time.Time
	if err := pool.QueryRow(ctx, `
		SELECT last_success_at, fresh_until_at FROM connector_source_state WHERE source_kind = $1 AND source_name = $2
	`, sourceKind, sourceName).Scan(&lastSuccessAt, &freshUntilAt); err != nil {
		t.Fatalf("select connector_source_state: %v", err)
	}
	return lastSuccessAt.UTC(), freshUntilAt.UTC()
}
