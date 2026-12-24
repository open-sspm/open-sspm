package gen

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/golang-migrate/migrate/v4"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestSummarizeIdentitiesInventoryByFiltersCountsOnlyStaleInStaleChip(t *testing.T) {
	t.Parallel()

	withEntityCategoryTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *Queries, migrator *migrate.Migrate) {
		migrateUp(t, migrator)

		runID := insertSyncRun(t, ctx, pool, "entra", "tenant-1")

		staleAccountID := insertAccount(t, ctx, pool, runID, accountSeed{SourceKind: "entra", SourceName: "tenant-1", ExternalID: "user-stale", Email: "stale@example.com", DisplayName: "Stale User", Status: "active", AccountKind: "human", EntityCategory: "user", RawJSON: `{"status":"active"}`})
		insertIdentityAccountLink(t, ctx, pool, insertIdentity(t, ctx, pool, "human", "stale@example.com", "Stale User"), staleAccountID)
		if _, err := pool.Exec(ctx, `UPDATE accounts SET last_observed_at = $1 WHERE id = $2`, time.Now().UTC().Add(-120*24*time.Hour), staleAccountID); err != nil {
			t.Fatalf("update stale account last_observed_at: %v", err)
		}

		neverSeenAccountID := insertAccount(t, ctx, pool, runID, accountSeed{SourceKind: "entra", SourceName: "tenant-1", ExternalID: "user-never", Email: "never@example.com", DisplayName: "Never Seen User", Status: "active", AccountKind: "human", EntityCategory: "user", RawJSON: `{"status":"active"}`})
		insertIdentityAccountLink(t, ctx, pool, insertIdentity(t, ctx, pool, "human", "never@example.com", "Never Seen User"), neverSeenAccountID)
		if _, err := pool.Exec(ctx, `UPDATE accounts SET last_observed_at = NULL WHERE id = $1`, neverSeenAccountID); err != nil {
			t.Fatalf("update never-seen account last_observed_at: %v", err)
		}

		summary, err := q.SummarizeIdentitiesInventoryByFilters(ctx, SummarizeIdentitiesInventoryByFiltersParams{
			ConfiguredSourceKinds: []string{"entra"},
			ConfiguredSourceNames: []string{"tenant-1"},
		})
		if err != nil {
			t.Fatalf("SummarizeIdentitiesInventoryByFilters(): %v", err)
		}
		if summary.TotalCount != 2 || summary.StaleCount != 1 {
			t.Fatalf("summary total/stale = %d/%d, want 2/1", summary.TotalCount, summary.StaleCount)
		}
	})
}

func TestIdentityAuthoritativePostureUsesConfiguredSourceScope(t *testing.T) {
	t.Parallel()

	withEntityCategoryTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *Queries, migrator *migrate.Migrate) {
		migrateUp(t, migrator)

		runID := insertSyncRun(t, ctx, pool, "seed", "identity-scope")
		identityID := insertIdentity(t, ctx, pool, "human", "owner@example.com", "Owner")
		oktaAccountID := insertAccount(t, ctx, pool, runID, accountSeed{SourceKind: "okta", SourceName: "retired.okta.com", ExternalID: "owner-okta", Email: "owner@example.com", DisplayName: "Owner Okta", Status: "active", AccountKind: "human", EntityCategory: "user", RawJSON: `{"status":"active"}`})
		githubAccountID := insertAccount(t, ctx, pool, runID, accountSeed{SourceKind: "github", SourceName: "acme", ExternalID: "owner-gh", Email: "owner@example.com", DisplayName: "Owner GitHub", Status: "active", AccountKind: "human", EntityCategory: "user", RawJSON: `{"status":"active"}`})
		insertIdentityAccountLink(t, ctx, pool, identityID, oktaAccountID)
		insertIdentityAccountLink(t, ctx, pool, identityID, githubAccountID)
		insertIdentitySourceSetting(t, ctx, pool, "okta", "retired.okta.com", true)

		summary, err := q.GetIdentitySummaryByID(ctx, GetIdentitySummaryByIDParams{
			ID:                    identityID,
			ConfiguredSourceKinds: []string{"github"},
			ConfiguredSourceNames: []string{"acme"},
		})
		if err != nil || summary.AnchorState != "missing_anchor" {
			t.Fatalf("GetIdentitySummaryByID(github scope) = (%q, %v), want (missing_anchor, nil)", summary.AnchorState, err)
		}

		summary, err = q.GetIdentitySummaryByID(ctx, GetIdentitySummaryByIDParams{
			ID:                    identityID,
			ConfiguredSourceKinds: []string{"github", "okta"},
			ConfiguredSourceNames: []string{"acme", "retired.okta.com"},
		})
		if err != nil || summary.AnchorState != "anchored" {
			t.Fatalf("GetIdentitySummaryByID(github+okta scope) = (%q, %v), want (anchored, nil)", summary.AnchorState, err)
		}
	})
}

func TestPrimaryEmailIdentityLookupHandlesDuplicateClaimsAndAliases(t *testing.T) {
	t.Parallel()

	withEntityCategoryTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *Queries, migrator *migrate.Migrate) {
		migrateUp(t, migrator)

		// The resolver reads active claims from identity_emails.
		claimPrimary := func(t *testing.T, identityID int64, email string) {
			t.Helper()
			if _, err := q.UpsertIdentityEmail(ctx, UpsertIdentityEmailParams{
				IdentityID: identityID, Email: email, NormalizedEmail: email,
				EmailKind: "primary", VerificationState: "observed", LifecycleState: "active", IsPrimary: true,
			}); err != nil {
				t.Fatalf("claim primary email for identity %d: %v", identityID, err)
			}
		}

		t.Run("duplicate claims", func(t *testing.T) {
			runID := insertSyncRun(t, ctx, pool, "seed", "identity-scope")
			retiredIdentityID := insertIdentity(t, ctx, pool, "human", "team@example.com", "Retired Anchor")
			currentIdentityID := insertIdentity(t, ctx, pool, "human", "team@example.com", "Current Identity")
			claimPrimary(t, retiredIdentityID, "team@example.com")
			claimPrimary(t, currentIdentityID, "team@example.com")
			oktaAccountID := insertAccount(t, ctx, pool, runID, accountSeed{SourceKind: "okta", SourceName: "retired.okta.com", ExternalID: "team-okta", Email: "team@example.com", DisplayName: "Team Okta", Status: "active", AccountKind: "human", EntityCategory: "user", RawJSON: `{"status":"active"}`})
			githubAccountID := insertAccount(t, ctx, pool, runID, accountSeed{SourceKind: "github", SourceName: "acme", ExternalID: "team-gh", Email: "team@example.com", DisplayName: "Team GitHub", Status: "active", AccountKind: "human", EntityCategory: "user", RawJSON: `{"status":"active"}`})
			insertIdentityAccountLink(t, ctx, pool, retiredIdentityID, oktaAccountID)
			insertIdentityAccountLink(t, ctx, pool, currentIdentityID, githubAccountID)
			insertIdentitySourceSetting(t, ctx, pool, "okta", "retired.okta.com", true)

			if _, err := q.FindUnambiguousIdentityByPrimaryEmail(ctx, FindUnambiguousIdentityByPrimaryEmailParams{
				ConfiguredSourceKinds: []string{"github"}, ConfiguredSourceNames: []string{"acme"}, PrimaryEmail: "team@example.com",
			}); !errors.Is(err, pgx.ErrNoRows) {
				t.Fatalf("FindUnambiguousIdentityByPrimaryEmail(github scope) err = %v, want ErrNoRows", err)
			}
			if _, err := q.FindUnambiguousIdentityByPrimaryEmail(ctx, FindUnambiguousIdentityByPrimaryEmailParams{
				ConfiguredSourceKinds: []string{"github", "okta"}, ConfiguredSourceNames: []string{"acme", "retired.okta.com"}, PrimaryEmail: "team@example.com",
			}); !errors.Is(err, pgx.ErrNoRows) {
				t.Fatalf("FindUnambiguousIdentityByPrimaryEmail(github+okta scope) err = %v, want ErrNoRows", err)
			}

			if _, err := q.ResolveIdentityByPrimaryEmail(ctx, ResolveIdentityByPrimaryEmailParams{
				ConfiguredSourceKinds: []string{"github"}, ConfiguredSourceNames: []string{"acme"}, PrimaryEmail: "team@example.com",
			}); !errors.Is(err, pgx.ErrNoRows) {
				t.Fatalf("ResolveIdentityByPrimaryEmail(github scope) err = %v, want ErrNoRows", err)
			}
			resolved, err := q.ResolveIdentityByPrimaryEmail(ctx, ResolveIdentityByPrimaryEmailParams{
				ConfiguredSourceKinds: []string{"github", "okta"}, ConfiguredSourceNames: []string{"acme", "retired.okta.com"}, PrimaryEmail: "team@example.com",
			})
			if err != nil || resolved.IdentityID != retiredIdentityID {
				t.Fatalf("ResolveIdentityByPrimaryEmail(github+okta scope) = (%d, %v), want (%d, nil)", resolved.IdentityID, err, retiredIdentityID)
			}
		})

		t.Run("identity email aliases", func(t *testing.T) {
			identityID := insertIdentity(t, ctx, pool, "human", "primary@example.com", "Alias Owner")
			claimPrimary(t, identityID, "primary@example.com")
			if _, err := pool.Exec(ctx, `
				INSERT INTO identity_emails (identity_id, email, normalized_email, email_kind, verification_state, lifecycle_state, is_primary)
				VALUES ($1, 'alias@example.com', 'alias@example.com', 'alias', 'manual', 'active', false)
			`, identityID); err != nil {
				t.Fatalf("insert identity alias: %v", err)
			}

			resolved, err := q.FindUnambiguousIdentityByPrimaryEmail(ctx, FindUnambiguousIdentityByPrimaryEmailParams{
				ConfiguredSourceKinds: []string{}, ConfiguredSourceNames: []string{}, PrimaryEmail: "ALIAS@example.com",
			})
			if err != nil || resolved.ID != identityID {
				t.Fatalf("FindUnambiguousIdentityByPrimaryEmail(alias) = (%d, %v), want (%d, nil)", resolved.ID, err, identityID)
			}

			match, err := q.ResolveIdentityByPrimaryEmail(ctx, ResolveIdentityByPrimaryEmailParams{
				ConfiguredSourceKinds: []string{}, ConfiguredSourceNames: []string{}, PrimaryEmail: "alias@example.com",
			})
			if err != nil || match.IdentityID != identityID {
				t.Fatalf("ResolveIdentityByPrimaryEmail(alias) = (%d, %v), want (%d, nil)", match.IdentityID, err, identityID)
			}
		})

		t.Run("rejects unconfirmed provisional identity", func(t *testing.T) {
			provisional, err := q.CreateIdentity(ctx, CreateIdentityParams{
				Kind: "human", DisplayName: "Provisional Owner", PrimaryEmail: "provisional@example.com", ResolutionState: "provisional",
			})
			if err != nil {
				t.Fatalf("insert provisional identity: %v", err)
			}
			claimPrimary(t, provisional.ID, provisional.PrimaryEmail)

			if _, err := q.FindUnambiguousIdentityByPrimaryEmail(ctx, FindUnambiguousIdentityByPrimaryEmailParams{
				ConfiguredSourceKinds: []string{}, ConfiguredSourceNames: []string{}, PrimaryEmail: "provisional@example.com",
			}); !errors.Is(err, pgx.ErrNoRows) {
				t.Fatalf("FindUnambiguousIdentityByPrimaryEmail(provisional) err = %v, want ErrNoRows", err)
			}
		})
	})
}
