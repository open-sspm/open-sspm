package discovery

import (
	"context"
	"strings"
	"time"

	"github.com/open-sspm/open-sspm/internal/db/gen"
	"github.com/open-sspm/open-sspm/internal/metrics"
)

func RefreshMetrics(ctx context.Context, q *gen.Queries, _ time.Time) error {
	if q == nil {
		return nil
	}

	counts, err := q.CountSaaSAppsGroupedByManagedStateAndRiskLevel(ctx)
	if err != nil {
		return err
	}

	managedTotals := map[string]float64{
		"managed":   0,
		"unmanaged": 0,
	}
	hotspotTotals := map[string]float64{
		"low":      0,
		"medium":   0,
		"high":     0,
		"critical": 0,
	}
	for _, row := range counts {
		state := strings.ToLower(strings.TrimSpace(row.ManagedState))
		if _, ok := managedTotals[state]; ok {
			managedTotals[state] += float64(row.AppCount)
		}

		level := strings.ToLower(strings.TrimSpace(row.RiskLevel))
		switch level {
		case "high", "critical":
			hotspotTotals[level] += float64(row.AppCount)
		}
	}
	for state, total := range managedTotals {
		metrics.DiscoveryAppsTotal.WithLabelValues(state).Set(total)
	}
	for level, total := range hotspotTotals {
		metrics.DiscoveryHotspotsTotal.WithLabelValues(level).Set(total)
	}

	return nil
}
