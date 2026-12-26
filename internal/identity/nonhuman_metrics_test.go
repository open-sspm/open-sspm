package identity

import (
	"context"
	"testing"
	"time"

	"github.com/golang-migrate/migrate/v4"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-sspm/open-sspm/internal/db/gen"
	"github.com/open-sspm/open-sspm/internal/metrics"
	"github.com/open-sspm/open-sspm/internal/testdb"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func TestIdentityRefreshMetricsPreservesGaugesOnQueryError(t *testing.T) {
	testdb.WithDatabase(t, testdb.Options{NamePrefix: "identity_metrics_err"}, func(ctx context.Context, pool *pgxpool.Pool, migrator *migrate.Migrate) {
		testdb.MigrateUp(t, migrator)

		metrics.NonHumanPrincipalsTotal.Set(11)
		metrics.NonHumanHighRiskCredentialsTotal.Set(4)

		canceledCtx, cancel := context.WithCancel(ctx)
		cancel()

		if err := RefreshMetrics(canceledCtx, gen.New(pool), time.Now()); err == nil {
			t.Fatal("RefreshMetrics(canceled) err = nil, want error")
		}
		if got := testutil.ToFloat64(metrics.NonHumanPrincipalsTotal); got != 11 {
			t.Fatalf("NonHumanPrincipalsTotal = %v, want preserved 11", got)
		}
		if got := testutil.ToFloat64(metrics.NonHumanHighRiskCredentialsTotal); got != 4 {
			t.Fatalf("NonHumanHighRiskCredentialsTotal = %v, want preserved 4", got)
		}
	})
}
