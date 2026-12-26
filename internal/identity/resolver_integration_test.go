package identity

import (
	"context"
	"testing"

	"github.com/golang-migrate/migrate/v4"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-sspm/open-sspm/internal/testdb"
)

func TestResolverReviewsProvisionalEmailClaimCreatedEarlierInBatch(t *testing.T) {
	t.Parallel()

	testdb.WithDatabase(t, testdb.Options{}, func(ctx context.Context, pool *pgxpool.Pool, m *migrate.Migrate) {
		testdb.MigrateUp(t, m)
		if _, err := pool.Exec(ctx, `
			WITH run AS (
				INSERT INTO sync_runs (source_kind, source_name, status, finished_at)
				VALUES ('github', 'acme', 'success', now()) RETURNING id
			)
			INSERT INTO accounts (source_kind, source_name, external_id, email, account_kind, raw_json, last_observed_run_id)
			SELECT 'github', 'acme', n::text, 'shared@example.com', 'human', '{}', run.id
			FROM run CROSS JOIN generate_series(1, 2) n
		`); err != nil {
			t.Fatal(err)
		}

		stats, err := ResolveWithConfiguredSourcesTx(ctx, pool, []string{"github"}, []string{"acme"})
		if err != nil || stats.ProvisionalIdentities != 2 || stats.EmailMatchedLinks != 0 {
			t.Fatalf("resolve shared email = (%+v, %v), want two provisional identities", stats, err)
		}

		var count int
		err = pool.QueryRow(ctx, `
			SELECT count(*)
			FROM identity_match_candidates c
			JOIN identity_accounts first_link ON first_link.identity_id = c.candidate_identity_id
			JOIN identity_accounts second_link ON second_link.account_id = c.account_id
			  AND second_link.identity_id = c.provisional_identity_id
			JOIN identity_link_evidence e ON e.candidate_id = c.id AND e.account_id = c.account_id
			WHERE first_link.link_reason = 'auto_provisional_identity'
			  AND second_link.link_reason = 'auto_provisional_ambiguous_email'
			  AND second_link.link_state = 'needs_review'
			  AND c.status = 'pending' AND c.score = 40
			  AND e.evidence_type = 'negative_ambiguous_email'
			  AND e.account_value = 'shared@example.com' AND e.identity_value = 'shared@example.com'
		`).Scan(&count)
		if err != nil || count != 1 {
			t.Fatalf("persisted ambiguous email evidence = (%d, %v), want one row", count, err)
		}
	})
}
