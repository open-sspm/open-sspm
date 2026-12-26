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
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func TestIdentityRefreshMetricsPreservesGaugesOnQueryError(t *testing.T) {
	testdb.WithDatabase(t, testdb.Options{NamePrefix: "identity_metrics_err"}, func(ctx context.Context, pool *pgxpool.Pool, migrator *migrate.Migrate) {
		gauges := []struct {
			name    string
			gauge   prometheus.Gauge
			initial float64
		}{
			{"principals", metrics.NonHumanPrincipalsTotal, 11},
			{"owned principals", metrics.NonHumanPrincipalsWithAccountableOwnerTotal, 7},
			{"high-risk credentials", metrics.NonHumanHighRiskCredentialsTotal, 4},
			{"attributed credentials", metrics.NonHumanHighRiskCredentialsWithAttributionTotal, 3},
			{"weekly sessions", metrics.NonHumanIdentitiesWeeklyAdminReviewSessions, 2},
		}
		for _, g := range gauges {
			g.gauge.Set(g.initial)
		}

		// Query before the schema exists, then retry against an empty inventory.
		q := gen.New(pool)
		now := time.Now()
		if err := RefreshMetrics(ctx, q, now); err == nil {
			t.Fatal("RefreshMetrics() err = nil, want query error")
		}
		for _, g := range gauges {
			if got := testutil.ToFloat64(g.gauge); got != g.initial {
				t.Errorf("%s after failure = %v, want %v", g.name, got, g.initial)
			}
		}

		testdb.MigrateUp(t, migrator)
		if err := RefreshMetrics(ctx, q, now); err != nil {
			t.Fatal(err)
		}
		for _, g := range gauges {
			if got := testutil.ToFloat64(g.gauge); got != 0 {
				t.Errorf("%s after successful empty refresh = %v, want 0", g.name, got)
			}
		}
	})
}

func TestSetNonHumanAccessMetrics(t *testing.T) {
	setNonHumanAccessMetrics(gen.GetNonHumanAccessMetricsRow{
		PrincipalCount:               11,
		WithOwnerCount:               7,
		HighRiskCredentialCount:      4,
		HighRiskWithAttributionCount: 3,
		WeeklyAdminReviewSessions:    2,
	})
	defer setNonHumanAccessMetrics(gen.GetNonHumanAccessMetricsRow{})
	for _, tc := range []struct {
		name  string
		gauge prometheus.Gauge
		want  float64
	}{
		{"principals", metrics.NonHumanPrincipalsTotal, 11},
		{"owned principals", metrics.NonHumanPrincipalsWithAccountableOwnerTotal, 7},
		{"high-risk credentials", metrics.NonHumanHighRiskCredentialsTotal, 4},
		{"attributed credentials", metrics.NonHumanHighRiskCredentialsWithAttributionTotal, 3},
		{"weekly sessions", metrics.NonHumanIdentitiesWeeklyAdminReviewSessions, 2},
	} {
		if got := testutil.ToFloat64(tc.gauge); got != tc.want {
			t.Errorf("%s = %v, want %v", tc.name, got, tc.want)
		}
	}
}
