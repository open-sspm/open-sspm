package gen

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestSummarizeIdentitiesInventoryByFiltersCountsOnlyStaleInStaleChip(t *testing.T) {
	t.Parallel()

	withEntityCategoryTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *Queries) {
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

	withEntityCategoryTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *Queries) {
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

	withEntityCategoryTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *Queries) {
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

		checkResolution := func(t *testing.T, params ResolveIdentityByPrimaryEmailParams, want ...ResolveIdentityByPrimaryEmailRow) {
			t.Helper()
			got, err := q.ResolveIdentityByPrimaryEmail(ctx, params)
			if err != nil || !slices.Equal(got, want) {
				t.Fatalf("ResolveIdentityByPrimaryEmail(%+v) = (%+v, %v), want %+v", params, got, err, want)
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

			if _, err := q.FindUnambiguousIdentityByPrimaryEmail(ctx, "team@example.com"); !errors.Is(err, pgx.ErrNoRows) {
				t.Fatalf("FindUnambiguousIdentityByPrimaryEmail(duplicate claim) err = %v, want ErrNoRows", err)
			}

			checkResolution(t, ResolveIdentityByPrimaryEmailParams{
				ConfiguredSourceKinds: []string{"github"}, ConfiguredSourceNames: []string{"acme"}, PrimaryEmail: "team@example.com",
			}, ResolveIdentityByPrimaryEmailRow{IdentityID: retiredIdentityID, PrimaryEmail: "team@example.com"},
				ResolveIdentityByPrimaryEmailRow{IdentityID: currentIdentityID, PrimaryEmail: "team@example.com"})
			checkResolution(t, ResolveIdentityByPrimaryEmailParams{
				ConfiguredSourceKinds: []string{"github", "okta"}, ConfiguredSourceNames: []string{"acme", "retired.okta.com"}, PrimaryEmail: "team@example.com",
			}, ResolveIdentityByPrimaryEmailRow{IdentityID: retiredIdentityID, PrimaryEmail: "team@example.com", IsAuthoritative: true, AutoEmail: true})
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

			resolved, err := q.FindUnambiguousIdentityByPrimaryEmail(ctx, "ALIAS@example.com")
			if err != nil || resolved.ID != identityID {
				t.Fatalf("FindUnambiguousIdentityByPrimaryEmail(alias) = (%d, %v), want (%d, nil)", resolved.ID, err, identityID)
			}

			checkResolution(t, ResolveIdentityByPrimaryEmailParams{PrimaryEmail: " ALIAS@example.com "},
				ResolveIdentityByPrimaryEmailRow{IdentityID: identityID, PrimaryEmail: "primary@example.com", AutoEmail: true})
		})

		t.Run("rank confirmed claims only and return all claims on a tie", func(t *testing.T) {
			const email = "mixed@example.com"
			params := ResolveIdentityByPrimaryEmailParams{
				ConfiguredSourceKinds: []string{"okta"}, ConfiguredSourceNames: []string{"org"}, PrimaryEmail: email,
			}
			runID := insertSyncRun(t, ctx, pool, "okta", "org")
			insertIdentitySourceSetting(t, ctx, pool, "okta", "org", true)
			claim := func(state, name string, authoritative bool) ResolveIdentityByPrimaryEmailRow {
				t.Helper()
				identity, err := q.CreateIdentity(ctx, CreateIdentityParams{Kind: "human", PrimaryEmail: email, ResolutionState: state})
				if err != nil {
					t.Fatal(err)
				}
				claimPrimary(t, identity.ID, email)
				if authoritative {
					accountID := insertAccount(t, ctx, pool, runID, accountSeed{
						SourceKind: "okta", SourceName: "org", ExternalID: name, Email: email,
						Status: "active", AccountKind: "human", EntityCategory: "user", RawJSON: "{}",
					})
					insertIdentityAccountLink(t, ctx, pool, identity.ID, accountID)
				}
				return ResolveIdentityByPrimaryEmailRow{IdentityID: identity.ID, PrimaryEmail: email, IsAuthoritative: authoritative}
			}

			checkResolution(t, params)
			provisional := claim("provisional", "provisional", true)
			checkResolution(t, params, provisional)
			review := claim("needs_review", "review", false)
			confirmed := claim("confirmed", "confirmed", false)
			checkResolution(t, params, ResolveIdentityByPrimaryEmailRow{IdentityID: confirmed.IdentityID, PrimaryEmail: email, AutoEmail: true})
			first := claim("confirmed", "first", true)
			second := claim("confirmed", "second", true)
			checkResolution(t, params, provisional, first, second, review, confirmed)
		})

		t.Run("rejects unconfirmed provisional identity", func(t *testing.T) {
			provisional, err := q.CreateIdentity(ctx, CreateIdentityParams{
				Kind: "human", DisplayName: "Provisional Owner", PrimaryEmail: "provisional@example.com", ResolutionState: "provisional",
			})
			if err != nil {
				t.Fatalf("insert provisional identity: %v", err)
			}
			claimPrimary(t, provisional.ID, provisional.PrimaryEmail)

			if _, err := q.FindUnambiguousIdentityByPrimaryEmail(ctx, "provisional@example.com"); !errors.Is(err, pgx.ErrNoRows) {
				t.Fatalf("FindUnambiguousIdentityByPrimaryEmail(provisional) err = %v, want ErrNoRows", err)
			}
		})
	})
}
