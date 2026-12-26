package handlers

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-sspm/open-sspm/internal/db/gen"
)

func TestDemoSeedContractsHandleDuplicateOwnerIdentityEmails(t *testing.T) {
	withCommandSearchTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, _ *gen.Queries, _ *Handlers) {
		insertCommandSearchIdentity(t, ctx, pool, "human", "demo.user009@example.com", "Preexisting Demo User 009 A")
		insertCommandSearchIdentity(t, ctx, pool, "human", "demo.user009@example.com", "Preexisting Demo User 009 B")

		applyDemoSeedFiles(t, ctx, pool)

		appID := lookupSaaSAppIDByCanonicalKey(t, ctx, pool, "azure-reference-ops-portal")
		ownerIdentityID := lookupGovernanceOwnerIdentityID(t, ctx, pool, "saas_app", appID)
		if ownerIdentityID == 0 {
			t.Fatalf("owner_identity_id for azure-reference-ops-portal = 0, want non-zero")
		}

		// Ensure migration 000086 active_credential_artifacts_v resolves all seeded GitHub asset names
		// and seeded GitHub audit events resolve target_display_name without keeping the kind prefix.
		assertDemoGitHubCredentialsAndAuditTargets := func(label string) {
			t.Helper()
			var totalGitHubCreds, blankGitHubAssetNames int64
			if err := pool.QueryRow(ctx, `
				SELECT count(*), count(*) FILTER (WHERE asset_name = '')
				FROM active_credential_artifacts_v
				WHERE source_kind = 'github'
			`).Scan(&totalGitHubCreds, &blankGitHubAssetNames); err != nil {
				t.Fatalf("%s: query demo github credentials asset names: %v", label, err)
			}
			if totalGitHubCreds == 0 || blankGitHubAssetNames != 0 {
				t.Fatalf("%s: demo github active_credential_artifacts_v = (total=%d blank_asset_name=%d), want >0 total and 0 blank", label, totalGitHubCreds, blankGitHubAssetNames)
			}
			var prefixedAuditTargets int64
			if err := pool.QueryRow(ctx, `
				SELECT count(*)
				FROM credential_audit_events
				WHERE source_kind = 'github'
				  AND (target_external_id LIKE 'github_app_installation:%' OR target_display_name LIKE 'github_app_installation:%')
			`).Scan(&prefixedAuditTargets); err != nil {
				t.Fatalf("%s: query demo github audit targets: %v", label, err)
			}
			if prefixedAuditTargets != 0 {
				t.Fatalf("%s: demo github audit events with unstripped prefix = %d, want 0", label, prefixedAuditTargets)
			}
		}
		assertDemoGitHubCredentialsAndAuditTargets("initial seed")

		// Simulate a preexisting demo database seeded with legacy unprefixed GitHub asset_ref_external_id
		// values and verify re-running all demo seed files upgrades them in place without failing.
		if _, err := pool.Exec(ctx, `
			UPDATE credential_artifacts
			SET asset_ref_external_id = substr(asset_ref_external_id, strpos(asset_ref_external_id, ':') + 1)
			WHERE source_kind = 'github'
			  AND asset_ref_kind = 'app_asset'
			  AND strpos(asset_ref_external_id, ':') > 0
		`); err != nil {
			t.Fatalf("simulate legacy unprefixed github credentials: %v", err)
		}
		applyDemoSeedFiles(t, ctx, pool)
		assertDemoGitHubCredentialsAndAuditTargets("re-seed from legacy unprefixed")
	})
}

func applyDemoSeedFiles(t *testing.T, ctx context.Context, pool *pgxpool.Pool) {
	t.Helper()

	dir := filepath.Join(repoRootFromDemoSeedContractTest(t), "demo", "data")
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("ReadDir(%s): %v", dir, err)
	}

	seedFiles := make([]string, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		if !strings.HasSuffix(entry.Name(), ".sql") {
			continue
		}
		seedFiles = append(seedFiles, filepath.Join(dir, entry.Name()))
	}
	sort.Strings(seedFiles)

	for _, path := range seedFiles {
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("ReadFile(%s): %v", path, err)
		}
		if _, err := pool.Exec(ctx, string(raw)); err != nil {
			t.Fatalf("Exec(%s): %v", path, err)
		}
	}
}

func repoRootFromDemoSeedContractTest(t *testing.T) string {
	t.Helper()

	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("runtime.Caller failed")
	}
	return filepath.Clean(filepath.Join(filepath.Dir(file), "..", "..", ".."))
}

func lookupSaaSAppIDByCanonicalKey(t *testing.T, ctx context.Context, pool *pgxpool.Pool, canonicalKey string) int64 {
	t.Helper()

	var appID int64
	if err := pool.QueryRow(ctx, `
		SELECT id
		FROM saas_apps
		WHERE canonical_key = $1
	`, canonicalKey).Scan(&appID); err != nil {
		t.Fatalf("lookup saas app %s: %v", canonicalKey, err)
	}
	return appID
}

func lookupGovernanceOwnerIdentityID(t *testing.T, ctx context.Context, pool *pgxpool.Pool, subjectKind string, subjectID int64) int64 {
	t.Helper()

	var ownerIdentityID int64
	if err := pool.QueryRow(ctx, `
		SELECT owner_identity_id
		FROM governance_subject_overrides
		WHERE subject_kind = $1
		  AND subject_id = $2
	`, subjectKind, subjectID).Scan(&ownerIdentityID); err != nil {
		t.Fatalf("lookup governance owner %s/%d: %v", subjectKind, subjectID, err)
	}
	return ownerIdentityID
}
