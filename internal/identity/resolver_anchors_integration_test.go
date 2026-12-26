package identity

import (
	"context"
	"errors"
	"testing"

	"github.com/golang-migrate/migrate/v4"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-sspm/open-sspm/internal/db/gen"
	"github.com/open-sspm/open-sspm/internal/testdb"
)

func TestMissingLinksRecheckOverridesAndIgnoreStaleAnchors(t *testing.T) {
	t.Parallel()
	testdb.WithDatabase(t, testdb.Options{}, func(ctx context.Context, pool *pgxpool.Pool, m *migrate.Migrate) {
		testdb.MigrateUp(t, m)
		if _, err := pool.Exec(ctx, `
			WITH run AS (
				INSERT INTO sync_runs (source_kind, source_name, status, finished_at)
				VALUES ('github', 'acme', 'success', now()) RETURNING id
			)
			INSERT INTO accounts (source_kind, source_name, external_id, account_kind, raw_json, last_observed_run_id)
			SELECT 'github', 'acme', n::text, 'human', CASE WHEN n = 3 THEN '{}' ELSE '{"id":"shared"}' END::jsonb, run.id
			FROM run CROSS JOIN generate_series(1, 3) n;
			INSERT INTO identities (id) VALUES (101), (102);
			INSERT INTO identity_anchors (identity_id, anchor_kind, issuer, anchor_value, normalized_anchor_value)
			VALUES (101, 'github_user_id', 'github:org:acme', 'shared', 'shared');
			INSERT INTO account_anchors (account_id, source_kind, source_name, anchor_kind, issuer, anchor_value, normalized_anchor_value)
			SELECT id, source_kind, source_name, 'github_user_id', 'github:org:acme', 'shared', 'shared' FROM accounts;
		`); err != nil {
			t.Fatal(err)
		}
		q := gen.New(pool)
		page, err := q.ListAccountsMissingIdentityLinkPageByConfiguredSources(ctx, gen.ListAccountsMissingIdentityLinkPageByConfiguredSourcesParams{
			ConfiguredSourceKinds: []string{"github"}, ConfiguredSourceNames: []string{"acme"}, PageLimit: 10,
		})
		if err != nil || len(page) != 3 {
			t.Fatalf("selected %d missing accounts, want 3: %v", len(page), err)
		}
		if _, err := pool.Exec(ctx, `
			INSERT INTO identity_accounts (account_id, identity_id, link_reason)
			SELECT id, 102, CASE external_id WHEN '1' THEN ' MaNuAl ' ELSE '' END
			FROM accounts WHERE external_id IN ('1', '2')
		`); err != nil {
			t.Fatal(err)
		}
		r := Resolver{Pool: pool, Q: q}
		err = r.withShortTransaction(ctx, func(tx Resolver) error {
			for _, a := range page {
				anchors := extractAccountAnchors(a.SourceKind, a.SourceName, a.ExternalID, a.AccountKind, a.EntityCategory, a.RawJson)
				if _, err := tx.resolveMissingIdentityLinkForAccount(ctx, a, nil, anchors); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		wantReasons := map[string]string{"1": "manual", "2": "", "3": linkReasonAutoProvisionalIdentity}
		for _, a := range page {
			link, err := q.GetIdentityAccountLinkByAccountID(ctx, a.ID)
			if err != nil || link.LinkReason != wantReasons[a.ExternalID] {
				t.Fatalf("account %s link = %+v, want reason %q: %v", a.ExternalID, link, wantReasons[a.ExternalID], err)
			}
			if a.ExternalID == "3" {
				if link.IdentityID == 101 || link.IdentityID == 102 {
					t.Fatalf("stale anchor reused identity %d, want a new identity", link.IdentityID)
				}
			} else if link.IdentityID != 102 {
				t.Fatalf("account %s linked to %d, want existing identity 102", a.ExternalID, link.IdentityID)
			}
		}
	})
}

func TestMissingLinksSeeEarlierAnchorAndRollBackConflictFailure(t *testing.T) {
	t.Parallel()
	testdb.WithDatabase(t, testdb.Options{}, func(ctx context.Context, pool *pgxpool.Pool, m *migrate.Migrate) {
		testdb.MigrateUp(t, m)
		if _, err := pool.Exec(ctx, `
			INSERT INTO identity_source_settings (source_kind, source_name, is_authoritative) VALUES ('okta', 'acme', true);
			INSERT INTO sync_runs (source_kind, source_name, status, finished_at)
			VALUES ('okta', 'acme', 'success', now()), ('github', 'acme', 'success', now());
			INSERT INTO accounts (id, source_kind, source_name, external_id, account_kind, raw_json, last_observed_run_id)
			SELECT a.id, a.kind, 'acme', a.external_id, 'human', a.raw::jsonb, r.id
			FROM (VALUES
				(1, 'okta', 'shared', '{"scim_external_id":"also","scim_source":"acme"}'),
				(2, 'github', 'exact', '{"okta_user_id":"shared","okta_source_name":"acme","scim_external_id":"also","scim_source":"acme"}'),
				(3, 'github', 'conflict', '{"okta_user_id":"shared","okta_source_name":"acme","id":"other"}')
			) a(id, kind, external_id, raw) JOIN sync_runs r ON r.source_kind = a.kind;
			INSERT INTO identities (id) VALUES (101);
			INSERT INTO identity_anchors (identity_id, anchor_kind, issuer, anchor_value, normalized_anchor_value, trust_level, lifecycle_state)
			VALUES (101, 'github_user_id', 'github:org:acme', 'other', 'other', 'manual', 'active'),
			       (101, 'okta_user_id', 'okta:acme', 'shared', 'shared', 'manual', 'historical'),
			       (101, 'okta_user_id', 'okta:elsewhere', 'shared', 'shared', 'manual', 'active');
			ALTER TABLE identity_link_evidence ADD CONSTRAINT fail_conflict CHECK (account_id <> 3);
		`); err != nil {
			t.Fatal(err)
		}
		resolve := func() (Stats, error) {
			return ResolveWithConfiguredSourcesTx(ctx, pool, []string{"okta", "github"}, []string{"acme", "acme"})
		}
		var pgErr *pgconn.PgError
		if stats, err := resolve(); !errors.As(err, &pgErr) || pgErr.ConstraintName != "fail_conflict" || stats.AnchorMatchedLinks != 0 {
			t.Fatalf("expected conflict evidence failure and no committed matches, got %+v, %v", stats, err)
		}
		var count int
		if err := pool.QueryRow(ctx, `
			SELECT (SELECT count(*) FROM identity_accounts) + (SELECT count(*) FROM identity_link_evidence)
			     + (SELECT count(*) FROM identity_match_candidates) + (SELECT count(*) FROM identities WHERE id <> 101)
			     + (SELECT count(*) FROM identity_anchors WHERE identity_id <> 101)
		`).Scan(&count); err != nil || count != 0 {
			t.Fatalf("rows surviving failed batch = %d, want 0: %v", count, err)
		}
		if _, err := pool.Exec(ctx, "ALTER TABLE identity_link_evidence DROP CONSTRAINT fail_conflict"); err != nil {
			t.Fatal(err)
		}
		if _, err := resolve(); err != nil {
			t.Fatal(err)
		}
		if err := pool.QueryRow(ctx, `
			SELECT count(*) FROM identity_link_evidence e
			JOIN identity_accounts l ON l.account_id = e.account_id
			JOIN identity_accounts first_link ON first_link.account_id = 1
			LEFT JOIN identity_match_candidates c ON c.id = e.candidate_id AND c.provisional_identity_id = l.identity_id
			WHERE (l.account_id = 2 AND l.identity_id = first_link.identity_id AND l.link_reason = 'auto_anchor'
			       AND e.identity_id = l.identity_id AND e.evidence_type = 'anchor_exact'
			       AND e.account_value IN ('shared', 'also') AND e.metadata->>'trust_level' = 'authoritative')
			   OR (l.account_id = 3 AND l.link_state = 'needs_review' AND e.evidence_type = 'negative_conflicting_anchor'
			       AND ((c.candidate_identity_id = first_link.identity_id AND c.score = 100 AND e.account_value = 'shared')
			         OR (c.candidate_identity_id = 101 AND c.score = 90 AND e.account_value = 'other')))
		`).Scan(&count); err != nil || count != 4 {
			t.Fatalf("exact and conflicting evidence rows = %d, want 2 + 2: %v", count, err)
		}
	})
}
