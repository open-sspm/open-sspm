package gen

import (
	"context"
	"testing"

	"github.com/golang-migrate/migrate/v4"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestUpsertSourceAccountsBulkBySourceCoalescesEmail(t *testing.T) {
	t.Parallel()

	withEntityCategoryTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *Queries, migrator *migrate.Migrate) {
		migrateUp(t, migrator)

		const (
			sourceKind = "github"
			sourceName = "acme"
		)
		t.Run("inserts missing email as blank", func(t *testing.T) {
			runID := insertSyncRun(t, ctx, pool, sourceKind, sourceName)
			upsertSourceAccountForTest(t, ctx, pool, q, runID, sourceKind, sourceName, "no-email", nil)
			if got := fetchSourceAccountEmail(t, ctx, pool, sourceKind, sourceName, "no-email"); got != "" {
				t.Fatalf("first email = %q, want blank", got)
			}
		})

		cases := []struct {
			name         string
			externalID   string
			initialEmail string
			incoming     *string
			wantEmail    string
		}{
			{name: "preserves existing when incoming blank", externalID: "user-1", initialEmail: "known@example.com", incoming: new("   "), wantEmail: "known@example.com"},
			{name: "preserves existing when incoming null", externalID: "user-2", initialEmail: "known@example.com", incoming: nil, wantEmail: "known@example.com"},
			{name: "populates blank when incoming present", externalID: "user-3", initialEmail: "", incoming: new("filled@example.com"), wantEmail: "filled@example.com"},
			{name: "overwrites existing when incoming present", externalID: "user-4", initialEmail: "old@example.com", incoming: new("new@example.com"), wantEmail: "new@example.com"},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				initialRunID := insertSyncRun(t, ctx, pool, sourceKind, sourceName)
				upsertSourceAccountForTest(t, ctx, pool, q, initialRunID, sourceKind, sourceName, tc.externalID, new(tc.initialEmail))

				updateRunID := insertSyncRun(t, ctx, pool, sourceKind, sourceName)
				upsertSourceAccountForTest(t, ctx, pool, q, updateRunID, sourceKind, sourceName, tc.externalID, tc.incoming)

				if got := fetchSourceAccountEmail(t, ctx, pool, sourceKind, sourceName, tc.externalID); got != tc.wantEmail {
					t.Fatalf("email = %q, want %q", got, tc.wantEmail)
				}
			})
		}
	})
}

func upsertSourceAccountForTest(t *testing.T, ctx context.Context, pool *pgxpool.Pool, q *Queries, runID int64, sourceKind, sourceName, externalID string, email *string) {
	t.Helper()

	rawJSON := [][]byte{[]byte(`{"status":"active"}`)}
	lastLoginAts := []pgtype.Timestamptz{{}}
	lastLoginIps := []string{""}
	lastLoginRegions := []string{""}

	if email == nil {
		// The generated []string cannot represent a NULL element. Keep these
		// arguments in the order used by Queries.UpsertSourceAccountsBulkBySource.
		if _, err := pool.Exec(ctx, upsertSourceAccountsBulkBySource,
			[]string{externalID},
			[]*string{nil},
			[]string{"Example User"},
			[]string{"human"},
			[]string{"user"},
			rawJSON,
			lastLoginAts,
			lastLoginIps,
			lastLoginRegions,
			sourceKind,
			sourceName,
			runID,
		); err != nil {
			t.Fatalf("pool.Exec(upsertSourceAccountsBulkBySource): %v", err)
		}
		return
	}

	if _, err := q.UpsertSourceAccountsBulkBySource(ctx, UpsertSourceAccountsBulkBySourceParams{
		SourceKind:       sourceKind,
		SourceName:       sourceName,
		SeenInRunID:      runID,
		ExternalIds:      []string{externalID},
		Emails:           []string{*email},
		DisplayNames:     []string{"Example User"},
		AccountKinds:     []string{"human"},
		EntityCategories: []string{"user"},
		RawJsons:         rawJSON,
		LastLoginAts:     lastLoginAts,
		LastLoginIps:     lastLoginIps,
		LastLoginRegions: lastLoginRegions,
	}); err != nil {
		t.Fatalf("UpsertSourceAccountsBulkBySource(): %v", err)
	}
}

func fetchSourceAccountEmail(t *testing.T, ctx context.Context, pool *pgxpool.Pool, sourceKind, sourceName, externalID string) string {
	t.Helper()

	var email string
	if err := pool.QueryRow(ctx, `
		SELECT email
		FROM accounts
		WHERE source_kind = $1
		  AND source_name = $2
		  AND external_id = $3
	`, sourceKind, sourceName, externalID).Scan(&email); err != nil {
		t.Fatalf("select account email: %v", err)
	}
	return email
}
