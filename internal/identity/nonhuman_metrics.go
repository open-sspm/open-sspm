package identity

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/open-sspm/open-sspm/internal/db/gen"
	"github.com/open-sspm/open-sspm/internal/metrics"
)

func RefreshMetrics(ctx context.Context, q *gen.Queries, now time.Time) error {
	if q == nil {
		return nil
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}

	counts, err := q.GetNonHumanAccessMetrics(ctx, pgtype.Timestamptz{
		Time:  now.Add(-7 * 24 * time.Hour),
		Valid: true,
	})
	if err != nil {
		return err
	}

	setNonHumanAccessMetrics(counts)
	return nil
}

func setNonHumanAccessMetrics(counts gen.GetNonHumanAccessMetricsRow) {
	metrics.NonHumanPrincipalsTotal.Set(float64(counts.PrincipalCount))
	metrics.NonHumanPrincipalsWithAccountableOwnerTotal.Set(float64(counts.WithOwnerCount))
	metrics.NonHumanHighRiskCredentialsTotal.Set(float64(counts.HighRiskCredentialCount))
	metrics.NonHumanHighRiskCredentialsWithAttributionTotal.Set(float64(counts.HighRiskWithAttributionCount))
	metrics.NonHumanIdentitiesWeeklyAdminReviewSessions.Set(float64(counts.WeeklyAdminReviewSessions))
}
