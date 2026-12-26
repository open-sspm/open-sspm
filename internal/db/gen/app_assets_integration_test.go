package gen

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestGetAppAssetByID(t *testing.T) {
	t.Parallel()

	withEntityCategoryTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *Queries) {
		runID := insertSyncRun(t, ctx, pool, "entra", "tenant")
		created := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
		updated := created.Add(time.Hour)
		observed := updated.Add(time.Hour)
		var id int64
		if err := pool.QueryRow(ctx, `
			INSERT INTO app_assets (
				source_kind, source_name, asset_kind, external_id, parent_external_id, display_name, status,
				created_at_source, updated_at_source, last_observed_at, last_observed_run_id, seen_in_run_id
			) VALUES (
				'entra', 'tenant', 'entra_application', 'client', 'parent', 'Client App', 'active',
				$1, $2, $3, $4, $4
			) RETURNING id
		`, created, updated, observed, runID).Scan(&id); err != nil {
			t.Fatal(err)
		}

		got, err := q.GetAppAssetByID(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		if got.ID != id || got.SourceKind != "entra" || got.SourceName != "tenant" ||
			got.AssetKind != "entra_application" || got.ExternalID != "client" || got.ParentExternalID != "parent" ||
			got.DisplayName != "Client App" || got.Status != "active" ||
			!got.CreatedAtSource.Valid || !got.CreatedAtSource.Time.Equal(created) ||
			!got.UpdatedAtSource.Valid || !got.UpdatedAtSource.Time.Equal(updated) ||
			!got.LastObservedAt.Valid || !got.LastObservedAt.Time.Equal(observed) {
			t.Fatalf("unexpected app asset details: %+v", got)
		}

		if _, err := pool.Exec(ctx, "UPDATE app_assets SET expired_at = now() WHERE id = $1", id); err != nil {
			t.Fatal(err)
		}
		if _, err := q.GetAppAssetByID(ctx, id); !errors.Is(err, pgx.ErrNoRows) {
			t.Fatalf("expired asset: got %v, want pgx.ErrNoRows", err)
		}
		if _, err := pool.Exec(ctx, "UPDATE app_assets SET expired_at = NULL, last_observed_run_id = NULL WHERE id = $1", id); err != nil {
			t.Fatal(err)
		}
		if _, err := q.GetAppAssetByID(ctx, id); !errors.Is(err, pgx.ErrNoRows) {
			t.Fatalf("unobserved asset: got %v, want pgx.ErrNoRows", err)
		}
	})
}
