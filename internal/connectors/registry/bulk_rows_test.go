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

		// 5. Credential artifacts (including nil ScopeJSON and RawJSON to verify NormalizeJSON)
		credRows := make([]CredentialArtifactRow, 5)
		for i := range credRows {
			credRows[i] = CredentialArtifactRow{
				AssetRefKind:       "organization",
				AssetRefExternalID: sourceName,
				CredentialKind:     "github_pat_fine_grained",
				ExternalID:         fmt.Sprintf("pat-%d", i+1),
				DisplayName:        fmt.Sprintf("PAT %d", i+1),
				Status:             "active",
			}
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
