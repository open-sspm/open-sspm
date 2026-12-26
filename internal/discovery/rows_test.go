package discovery

import (
	"context"
	"testing"
	"time"

	"github.com/golang-migrate/migrate/v4"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-sspm/open-sspm/internal/db/gen"
	"github.com/open-sspm/open-sspm/internal/metrics"
	"github.com/open-sspm/open-sspm/internal/testdb"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func TestWriteRowsZeroTimeDoesNotClobberFirstSeenAt(t *testing.T) {
	t.Parallel()

	testdb.WithDatabase(t, testdb.Options{NamePrefix: "discovery_zero_seen"}, func(ctx context.Context, pool *pgxpool.Pool, migrator *migrate.Migrate) {
		testdb.MigrateUp(t, migrator)
		q := gen.New(pool)

		var runID int64
		if err := pool.QueryRow(ctx, `
			INSERT INTO sync_runs (source_kind, source_name, status, started_at, finished_at, message)
			VALUES ('entra', 'tenant-1', 'success', now(), now(), '')
			RETURNING id
		`).Scan(&runID); err != nil {
			t.Fatalf("insert sync run: %v", err)
		}

		t1 := time.Date(2026, time.May, 10, 8, 0, 0, 0, time.UTC)
		t2 := time.Date(2026, time.May, 12, 9, 0, 0, 0, time.UTC)

		err := WriteRows(ctx, q, WriteRowsParams{
			SourceKind: "entra",
			SourceName: "tenant-1",
			RunID:      runID,
			Sources: []SourceRow{
				{CanonicalKey: "app-valid-then-zero", SourceAppID: "a1-valid", SourceAppName: "App One", SeenAt: t1},
				{CanonicalKey: "app-valid-then-zero", SourceAppID: "a1-zero", SourceAppName: "App One", SeenAt: time.Time{}},
				{CanonicalKey: "app-zero-then-valid", SourceAppID: "a2-zero", SourceAppName: "App Two", SeenAt: time.Time{}},
			},
			Events: []EventRow{
				{CanonicalKey: "app-zero-then-valid", SignalKind: SignalKindOAuth, EventExternalID: "e2", SourceAppID: "a2-zero", SourceAppName: "App Two", ObservedAt: t2},
			},
		})
		if err != nil {
			t.Fatalf("WriteRows() err = %v", err)
		}

		for key, wantFirst := range map[string]time.Time{
			"app-valid-then-zero": t1,
			"app-zero-then-valid": t2,
		} {
			var firstSeen pgtype.Timestamptz
			if err := pool.QueryRow(ctx, `SELECT first_seen_at FROM saas_apps WHERE canonical_key = $1`, key).Scan(&firstSeen); err != nil {
				t.Fatalf("query first_seen_at(%s): %v", key, err)
			}
			if !firstSeen.Valid || !firstSeen.Time.UTC().Equal(wantFirst) {
				t.Fatalf("saas_apps[%s].first_seen_at = %+v, want %v", key, firstSeen, wantFirst)
			}
		}
	})
}

func TestDiscoveryRefreshMetricsPreservesGaugesOnQueryError(t *testing.T) {
	testdb.WithDatabase(t, testdb.Options{NamePrefix: "discovery_metrics_err"}, func(ctx context.Context, pool *pgxpool.Pool, migrator *migrate.Migrate) {
		testdb.MigrateUp(t, migrator)

		metrics.DiscoveryAppsTotal.WithLabelValues("managed").Set(7)
		metrics.DiscoveryHotspotsTotal.WithLabelValues("high").Set(3)

		// Break the second query (CountSaaSAppsGroupedByRiskLevel) while allowing the first
		// query (CountSaaSAppsGroupedByManagedState) to succeed so partial gauge updates fail the test.
		if _, err := pool.Exec(ctx, `DROP TABLE saas_app_risk_read_models CASCADE`); err != nil {
			t.Fatalf("drop saas_app_risk_read_models: %v", err)
		}

		if err := RefreshMetrics(ctx, gen.New(pool), time.Now()); err == nil {
			t.Fatal("RefreshMetrics(second query failed) err = nil, want error")
		}
		if got := testutil.ToFloat64(metrics.DiscoveryAppsTotal.WithLabelValues("managed")); got != 7 {
			t.Fatalf("DiscoveryAppsTotal[managed] = %v, want preserved 7", got)
		}
		if got := testutil.ToFloat64(metrics.DiscoveryHotspotsTotal.WithLabelValues("high")); got != 3 {
			t.Fatalf("DiscoveryHotspotsTotal[high] = %v, want preserved 3", got)
		}
	})
}
