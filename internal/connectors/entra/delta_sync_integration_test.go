package entra

import (
	"context"
	"maps"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-sspm/open-sspm/internal/connectors/registry"
	"github.com/open-sspm/open-sspm/internal/db/gen"
)

func TestEntraDeltaReconcileAppAssets(t *testing.T) {
	t.Parallel()

	withEntraTestDB(t, func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries) {
		_, err := pool.Exec(ctx, `
			INSERT INTO sync_runs (id, source_kind, source_name, status, finished_at)
			VALUES (1, 'entra', 'tenant', 'success', now()), (2, 'entra', 'tenant', 'running', NULL);

			INSERT INTO app_assets (source_kind, source_name, asset_kind, external_id, raw_json,
			                        seen_in_run_id, last_observed_run_id, expired_at)
			SELECT source, tenant, kind, id, jsonb_build_object('id', id), seen, observed, expired
			FROM (VALUES
				('entra', 'tenant', 'entra_service_principal', 'shared',     1, 1,    NULL),
				('entra', 'tenant', 'entra_application',       'shared',     1, 1,    NULL),
				('entra', 'tenant', 'entra_application',       'restored',   2, 1,    now()),
				('entra', 'tenant', 'entra_service_principal', 'new',        2, NULL, NULL),
				('entra', 'tenant', 'entra_application',       'old',        1, 1,    NULL),
				('entra', 'tenant', 'entra_application',       'expired',    1, 1,    now()),
				('entra', 'tenant', 'entra_service_principal', 'unobserved', 1, NULL, NULL),
				('entra', 'other',  'entra_application',       'foreign',    2, 1,    NULL),
				('other', 'tenant', 'entra_application',       'wrong',      1, 1,    NULL),
				('entra', 'tenant', 'other',                   'unrelated',  2, 1,    NULL)
			) AS assets(source, tenant, kind, id, seen, observed, expired)
		`)
		if err != nil {
			t.Fatal(err)
		}

		i := EntraIntegration{tenantID: "tenant"}
		apps, principals, err := i.loadCurrentAppAssetsForReconcile(ctx, q, 2, []string{"shared"}, nil)
		if err != nil {
			t.Fatal(err)
		}
		if len(apps) != 2 || entityID(apps[0]) != "old" || entityID(apps[1]) != "restored" {
			t.Fatal("expected only the old and restored applications, in order")
		}
		if len(principals) != 2 || entityID(principals[0]) != "new" || entityID(principals[1]) != "shared" {
			t.Fatal("expected the new and shared service principals, in order")
		}
	})
}

func TestEntraDeltaReconcileDecodeFailureKeepsCursors(t *testing.T) {
	t.Parallel()

	withEntraTestDB(t, func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries) {
		runBootstrapFullSync(t, ctx, pool, q)
		before := entraDeltaCursorLinks(t, ctx, q)
		if _, err := pool.Exec(ctx, `
			UPDATE app_assets SET raw_json = '{"appRoles":{}}'
			WHERE asset_kind = 'entra_service_principal'
		`); err != nil {
			t.Fatal(err)
		}

		client := fullSyncFixtureClient(t)
		setNoopDeltas(&client, "bad-payload")
		i := EntraIntegration{tenantID: fullSyncTenantID, client: client}
		err := i.runFull(ctx, q, pool, func(registry.Event) {})
		if err == nil || !strings.Contains(err.Error(), "decode entra service principal "+fullSyncServicePrincipalID) {
			t.Fatalf("runFull() error = %v, want service principal decode failure", err)
		}
		links := entraDeltaCursorLinks(t, ctx, q)
		if !maps.Equal(links, before) {
			t.Fatal("delta cursors changed after decode failure")
		}
	})
}
