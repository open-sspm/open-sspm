package registry

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/golang-migrate/migrate/v4"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-sspm/open-sspm/internal/db/gen"
	"github.com/open-sspm/open-sspm/internal/testdb"
)

func TestBatchProgressCallback(t *testing.T) {
	t.Parallel()

	if cb := BatchProgressCallback(nil, "entra", "write-users", "users"); cb != nil {
		t.Fatalf("BatchProgressCallback(nil) != nil")
	}

	var got []Event
	cb := BatchProgressCallback(func(ev Event) { got = append(got, ev) }, "entra", "write-users", "users")
	cb(1000, 2500)
	cb(2500, 2500)

	if len(got) != 2 {
		t.Fatalf("len(got) = %d, want 2", len(got))
	}
	if got[0] != (Event{Source: "entra", Stage: "write-users", Current: 1000, Total: 2500, Message: "users 1000/2500"}) {
		t.Fatalf("event[0] = %+v", got[0])
	}
	if got[1] != (Event{Source: "entra", Stage: "write-users", Current: 2500, Total: 2500, Message: "users 2500/2500"}) {
		t.Fatalf("event[1] = %+v", got[1])
	}
}

func TestBulkWritersEmptyAndNilQueries(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	called := false
	onBatch := func(int, int) { called = true }

	if n, err := WriteSourceAccountRows(ctx, nil, WriteSourceAccountRowsParams{SourceKind: "entra", SourceName: "t1", OnBatch: onBatch}); n != 0 || err != nil {
		t.Fatalf("empty WriteSourceAccountRows = (%d, %v)", n, err)
	}
	if n, err := WriteEntitlementRows(ctx, nil, WriteEntitlementRowsParams{SourceKind: "entra", SourceName: "t1", OnBatch: onBatch}); n != 0 || err != nil {
		t.Fatalf("empty WriteEntitlementRows = (%d, %v)", n, err)
	}
	if n, err := WriteAppAssetRows(ctx, nil, WriteAppAssetRowsParams{SourceKind: "entra", SourceName: "t1", OnBatch: onBatch}); n != 0 || err != nil {
		t.Fatalf("empty WriteAppAssetRows = (%d, %v)", n, err)
	}
	if n, err := WriteAppAssetOwnerRows(ctx, nil, WriteAppAssetOwnerRowsParams{SourceKind: "entra", SourceName: "t1", OnBatch: onBatch}); n != 0 || err != nil {
		t.Fatalf("empty WriteAppAssetOwnerRows = (%d, %v)", n, err)
	}
	if n, err := WriteCredentialArtifactRows(ctx, nil, WriteCredentialArtifactRowsParams{SourceKind: "entra", SourceName: "t1", OnBatch: onBatch}); n != 0 || err != nil {
		t.Fatalf("empty WriteCredentialArtifactRows = (%d, %v)", n, err)
	}
	if n, err := WriteCredentialAuditEventRows(ctx, nil, WriteCredentialAuditEventRowsParams{SourceKind: "entra", SourceName: "t1", OnBatch: onBatch}); n != 0 || err != nil {
		t.Fatalf("empty WriteCredentialAuditEventRows = (%d, %v)", n, err)
	}
	if called {
		t.Fatal("OnBatch must not be called for empty row slices")
	}

	checks := []struct {
		name string
		err  error
	}{
		{"accounts", func() error {
			_, err := WriteSourceAccountRows(ctx, nil, WriteSourceAccountRowsParams{SourceKind: "entra", SourceName: "t1", Rows: []SourceAccountRow{{ExternalID: "u1"}}})
			return err
		}()},
		{"entitlements", func() error {
			_, err := WriteEntitlementRows(ctx, nil, WriteEntitlementRowsParams{SourceKind: "entra", SourceName: "t1", Rows: []EntitlementRow{{AccountExternalID: "u1"}}})
			return err
		}()},
		{"app_assets", func() error {
			_, err := WriteAppAssetRows(ctx, nil, WriteAppAssetRowsParams{SourceKind: "entra", SourceName: "t1", Rows: []AppAssetRow{{AssetKind: "app", ExternalID: "a1"}}})
			return err
		}()},
		{"app_asset_owners", func() error {
			_, err := WriteAppAssetOwnerRows(ctx, nil, WriteAppAssetOwnerRowsParams{SourceKind: "entra", SourceName: "t1", Rows: []AppAssetOwnerRow{{AssetKind: "app", AssetExternalID: "a1", OwnerKind: "user", OwnerExternalID: "u1"}}})
			return err
		}()},
		{"credentials", func() error {
			_, err := WriteCredentialArtifactRows(ctx, nil, WriteCredentialArtifactRowsParams{SourceKind: "entra", SourceName: "t1", Rows: []CredentialArtifactRow{{AssetRefKind: "app_asset", AssetRefExternalID: "app:a1", CredentialKind: "secret", ExternalID: "c1"}}})
			return err
		}()},
		{"audit_events", func() error {
			_, err := WriteCredentialAuditEventRows(ctx, nil, WriteCredentialAuditEventRowsParams{SourceKind: "entra", SourceName: "t1", Rows: []CredentialAuditEventRow{{EventExternalID: "e1"}}})
			return err
		}()},
	}
	for _, tc := range checks {
		if tc.err == nil || !strings.Contains(tc.err.Error(), "queries is nil") {
			t.Fatalf("%s nil queries err = %v, want queries is nil", tc.name, tc.err)
		}
	}
}

func TestBulkWritersMultiBatchAndProgress(t *testing.T) {
	testdb.WithDatabase(t, testdb.Options{NamePrefix: "registry_bulk_rows"}, func(ctx context.Context, pool *pgxpool.Pool, migrator *migrate.Migrate) {
		testdb.MigrateUp(t, migrator)
		q := gen.New(pool)

		sourceKind := "github"
		sourceName := "acme-org"
		runID, err := StartSyncRun(ctx, q, sourceKind, sourceName)
		if err != nil {
			t.Fatalf("StartSyncRun: %v", err)
		}

		assertBatches := func(t *testing.T, name string, got [][2]int) {
			t.Helper()
			want := [][2]int{{2, 5}, {4, 5}, {5, 5}}
			if len(got) != len(want) {
				t.Fatalf("%s batches = %v, want %v", name, got, want)
			}
			for i := range want {
				if got[i] != want[i] {
					t.Fatalf("%s batch[%d] = %v, want %v", name, i, got[i], want[i])
				}
			}
		}

		// 1. Source accounts
		accountRows := make([]SourceAccountRow, 5)
		for i := range accountRows {
			accountRows[i] = SourceAccountRow{
				ExternalID:     fmt.Sprintf("user-%d", i+1),
				Email:          fmt.Sprintf("user%d@example.com", i+1),
				DisplayName:    fmt.Sprintf("User %d", i+1),
				AccountKind:    AccountKindHuman,
				EntityCategory: EntityCategoryUser,
			}
		}
		var accountBatches [][2]int
		n, err := WriteSourceAccountRows(ctx, q, WriteSourceAccountRowsParams{
			SourceKind: sourceKind,
			SourceName: sourceName,
			RunID:      runID,
			BatchSize:  2,
			Rows:       accountRows,
			OnBatch:    func(written, total int) { accountBatches = append(accountBatches, [2]int{written, total}) },
		})
		if err != nil || n != 5 {
			t.Fatalf("WriteSourceAccountRows = (%d, %v), want (5, nil)", n, err)
		}
		assertBatches(t, "accounts", accountBatches)

		// 2. Entitlements
		entitlementRows := make([]EntitlementRow, 5)
		for i := range entitlementRows {
			entitlementRows[i] = EntitlementRow{
				AccountExternalID: fmt.Sprintf("user-%d", i+1),
				Kind:              "github_org_role",
				Resource:          "github_org:acme-org",
				Permission:        "member",
			}
		}
		var entBatches [][2]int
		n, err = WriteEntitlementRows(ctx, q, WriteEntitlementRowsParams{
			SourceKind: sourceKind,
			SourceName: sourceName,
			RunID:      runID,
			BatchSize:  2,
			Rows:       entitlementRows,
			OnBatch:    func(written, total int) { entBatches = append(entBatches, [2]int{written, total}) },
		})
		if err != nil || n != 5 {
			t.Fatalf("WriteEntitlementRows = (%d, %v), want (5, nil)", n, err)
		}
		assertBatches(t, "entitlements", entBatches)

		// 3. App assets
		assetRows := make([]AppAssetRow, 5)
		for i := range assetRows {
			assetRows[i] = AppAssetRow{
				AssetKind:   "github_app_installation",
				ExternalID:  fmt.Sprintf("inst-%d", i+1),
				DisplayName: fmt.Sprintf("App %d", i+1),
				Status:      "active",
			}
		}
		var assetBatches [][2]int
		n, err = WriteAppAssetRows(ctx, q, WriteAppAssetRowsParams{
			SourceKind: sourceKind,
			SourceName: sourceName,
			RunID:      runID,
			BatchSize:  2,
			Rows:       assetRows,
			OnBatch:    func(written, total int) { assetBatches = append(assetBatches, [2]int{written, total}) },
		})
		if err != nil || n != 5 {
			t.Fatalf("WriteAppAssetRows = (%d, %v), want (5, nil)", n, err)
		}
		assertBatches(t, "app_assets", assetBatches)

		// 4. App asset owners
		ownerRows := make([]AppAssetOwnerRow, 5)
		for i := range ownerRows {
			ownerRows[i] = AppAssetOwnerRow{
				AssetKind:        "github_app_installation",
				AssetExternalID:  fmt.Sprintf("inst-%d", i+1),
				OwnerKind:        "github_user",
				OwnerExternalID:  fmt.Sprintf("user-%d", i+1),
				OwnerDisplayName: fmt.Sprintf("User %d", i+1),
			}
		}
		var ownerBatches [][2]int
		n, err = WriteAppAssetOwnerRows(ctx, q, WriteAppAssetOwnerRowsParams{
			SourceKind: sourceKind,
			SourceName: sourceName,
			RunID:      runID,
			BatchSize:  2,
			Rows:       ownerRows,
			OnBatch:    func(written, total int) { ownerBatches = append(ownerBatches, [2]int{written, total}) },
		})
		if err != nil || n != 5 {
			t.Fatalf("WriteAppAssetOwnerRows = (%d, %v), want (5, nil)", n, err)
		}
		assertBatches(t, "app_asset_owners", ownerBatches)

		// 5. Credential artifacts (distinct timestamps/actors/metadata on rows 0..3,
		// plus nil ScopeJSON/RawJSON on row 4 to verify NormalizeJSON).
		baseTime := time.Date(2026, time.May, 16, 12, 0, 0, 0, time.UTC)
		credRows := make([]CredentialArtifactRow, 5)
		for i := range credRows {
			row := CredentialArtifactRow{
				AssetRefKind:          "organization",
				AssetRefExternalID:    sourceName,
				CredentialKind:        "github_pat_fine_grained",
				ExternalID:            fmt.Sprintf("pat-%d", i+1),
				DisplayName:           fmt.Sprintf("PAT %d", i+1),
				Fingerprint:           fmt.Sprintf("fp-%d", i+1),
				Status:                "active",
				CreatedAtSource:       pgtype.Timestamptz{Time: baseTime.Add(time.Duration(i) * time.Hour), Valid: true},
				ExpiresAtSource:       pgtype.Timestamptz{Time: baseTime.Add(time.Duration(24+i) * time.Hour), Valid: true},
				LastUsedAtSource:      pgtype.Timestamptz{Time: baseTime.Add(time.Duration(2+i) * time.Hour), Valid: true},
				CreatedByKind:         "github_user",
				CreatedByExternalID:   fmt.Sprintf("creator-%d", i+1),
				CreatedByDisplayName:  fmt.Sprintf("Creator %d", i+1),
				ApprovedByKind:        "github_admin",
				ApprovedByExternalID:  fmt.Sprintf("approver-%d", i+1),
				ApprovedByDisplayName: fmt.Sprintf("Approver %d", i+1),
			}
			if i < 4 {
				row.ScopeJSON = []byte(fmt.Sprintf(`{"repo":"repo-%d"}`, i+1))
				row.RawJSON = []byte(fmt.Sprintf(`{"id":"pat-%d"}`, i+1))
			}
			credRows[i] = row
		}
		var credBatches [][2]int
		n, err = WriteCredentialArtifactRows(ctx, q, WriteCredentialArtifactRowsParams{
			SourceKind: sourceKind,
			SourceName: sourceName,
			RunID:      runID,
			BatchSize:  2,
			Rows:       credRows,
			OnBatch:    func(written, total int) { credBatches = append(credBatches, [2]int{written, total}) },
		})
		if err != nil || n != 5 {
			t.Fatalf("WriteCredentialArtifactRows = (%d, %v), want (5, nil)", n, err)
		}
		assertBatches(t, "credentials", credBatches)

		// Read back every credential column to protect against field-mapping swaps/drops.
		for i, want := range credRows {
			var (
				assetRefKind, assetRefExternalID, credentialKind string
				displayName, fingerprint, status                 string
				scopeJSON, rawJSON                               string
				createdAt, expiresAt, lastUsedAt                 pgtype.Timestamptz
				createdByKind, createdByExtID, createdByName     string
				approvedByKind, approvedByExtID, approvedByName  string
			)
			if err := pool.QueryRow(ctx, `
				SELECT
					asset_ref_kind, asset_ref_external_id, credential_kind,
					display_name, fingerprint, status,
					scope_json::text, raw_json::text,
					created_at_source, expires_at_source, last_used_at_source,
					created_by_kind, created_by_external_id, created_by_display_name,
					approved_by_kind, approved_by_external_id, approved_by_display_name
				FROM credential_artifacts
				WHERE source_kind = $1 AND source_name = $2 AND external_id = $3
			`, sourceKind, sourceName, want.ExternalID).Scan(
				&assetRefKind, &assetRefExternalID, &credentialKind,
				&displayName, &fingerprint, &status,
				&scopeJSON, &rawJSON,
				&createdAt, &expiresAt, &lastUsedAt,
				&createdByKind, &createdByExtID, &createdByName,
				&approvedByKind, &approvedByExtID, &approvedByName,
			); err != nil {
				t.Fatalf("query credential_artifacts[%d] (%s): %v", i, want.ExternalID, err)
			}
			if assetRefKind != want.AssetRefKind || assetRefExternalID != want.AssetRefExternalID || credentialKind != want.CredentialKind ||
				displayName != want.DisplayName || fingerprint != want.Fingerprint || status != want.Status {
				t.Fatalf("credential[%d] identity fields mismatch: got (%q,%q,%q,%q,%q,%q)", i, assetRefKind, assetRefExternalID, credentialKind, displayName, fingerprint, status)
			}
			if !createdAt.Valid || !createdAt.Time.Equal(want.CreatedAtSource.Time) ||
				!expiresAt.Valid || !expiresAt.Time.Equal(want.ExpiresAtSource.Time) ||
				!lastUsedAt.Valid || !lastUsedAt.Time.Equal(want.LastUsedAtSource.Time) {
				t.Fatalf("credential[%d] timestamps = (%v, %v, %v), want (%v, %v, %v)", i, createdAt, expiresAt, lastUsedAt, want.CreatedAtSource, want.ExpiresAtSource, want.LastUsedAtSource)
			}
			if createdByKind != want.CreatedByKind || createdByExtID != want.CreatedByExternalID || createdByName != want.CreatedByDisplayName ||
				approvedByKind != want.ApprovedByKind || approvedByExtID != want.ApprovedByExternalID || approvedByName != want.ApprovedByDisplayName {
				t.Fatalf("credential[%d] actors = (%q,%q,%q / %q,%q,%q), want (%q,%q,%q / %q,%q,%q)",
					i, createdByKind, createdByExtID, createdByName, approvedByKind, approvedByExtID, approvedByName,
					want.CreatedByKind, want.CreatedByExternalID, want.CreatedByDisplayName, want.ApprovedByKind, want.ApprovedByExternalID, want.ApprovedByDisplayName)
			}
			if i == 4 {
				if scopeJSON != "{}" || rawJSON != "{}" {
					t.Fatalf("credential[4] nil JSON normalization = (%s, %s), want ({}, {})", scopeJSON, rawJSON)
				}
			} else {
				if !strings.Contains(scopeJSON, fmt.Sprintf("repo-%d", i+1)) || !strings.Contains(rawJSON, want.ExternalID) {
					t.Fatalf("credential[%d] JSON = (%s, %s), want repo-%d / %s", i, scopeJSON, rawJSON, i+1, want.ExternalID)
				}
			}
		}

		// 6. Credential audit events
		now := pgtype.Timestamptz{Time: time.Date(2026, time.May, 16, 12, 0, 0, 0, time.UTC), Valid: true}
		auditRows := make([]CredentialAuditEventRow, 5)
		for i := range auditRows {
			auditRows[i] = CredentialAuditEventRow{
				EventExternalID:      fmt.Sprintf("evt-%d", i+1),
				EventType:            "personal_access_token.created",
				EventTime:            now,
				ActorKind:            "github_user",
				ActorExternalID:      fmt.Sprintf("user-%d", i+1),
				ActorDisplayName:     fmt.Sprintf("User %d", i+1),
				TargetKind:           "organization",
				TargetExternalID:     sourceName,
				TargetDisplayName:    sourceName,
				CredentialKind:       "github_pat_fine_grained",
				CredentialExternalID: fmt.Sprintf("pat-%d", i+1),
			}
		}
		var auditBatches [][2]int
		n, err = WriteCredentialAuditEventRows(ctx, q, WriteCredentialAuditEventRowsParams{
			SourceKind: sourceKind,
			SourceName: sourceName,
			BatchSize:  2,
			Rows:       auditRows,
			OnBatch:    func(written, total int) { auditBatches = append(auditBatches, [2]int{written, total}) },
		})
		if err != nil || n != 5 {
			t.Fatalf("WriteCredentialAuditEventRows = (%d, %v), want (5, nil)", n, err)
		}
		assertBatches(t, "audit_events", auditBatches)

		// Verify counts in Postgres for every table.
		for _, table := range []string{
			"accounts",
			"entitlements",
			"app_assets",
			"app_asset_owners",
			"credential_artifacts",
			"credential_audit_events",
		} {
			var count int
			if err := pool.QueryRow(ctx, "SELECT count(*) FROM "+table).Scan(&count); err != nil {
				t.Fatalf("count %s: %v", table, err)
			}
			if count != 5 {
				t.Fatalf("table %s count = %d, want 5", table, count)
			}
		}
	})
}
