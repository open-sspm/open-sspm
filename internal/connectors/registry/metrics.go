package registry

import (
	"context"
	"strings"

	"github.com/open-sspm/open-sspm/internal/db/gen"
)

// MetricsProvider defines how to fetch metrics for a connector.
type MetricsProvider interface {
	// FetchMetrics returns counts for this connector scoped to currently configured sources.
	FetchMetrics(ctx context.Context, q *gen.Queries, sourceName string, configuredSourceKinds, configuredSourceNames []string) (ConnectorMetrics, error)
}

// ConnectorMetrics holds the counts for a connector.
type ConnectorMetrics struct {
	Total       int64
	Anchored    int64
	NeedsAnchor int64

	// Connector-specific extras (e.g., Okta apps count)
	Extras map[string]int64
}

func NewSourceMetricsProvider(sourceKind string) MetricsProvider {
	return sourceMetricsProvider{sourceKind: strings.TrimSpace(sourceKind)}
}

func NewUserSourceMetricsProvider(sourceKind string) MetricsProvider {
	return sourceMetricsProvider{
		sourceKind:     strings.TrimSpace(sourceKind),
		entityCategory: EntityCategoryUser,
	}
}

type sourceMetricsProvider struct {
	sourceKind     string
	entityCategory string
}

func (m sourceMetricsProvider) FetchMetrics(ctx context.Context, q *gen.Queries, sourceName string, configuredSourceKinds, configuredSourceNames []string) (ConnectorMetrics, error) {
	row, err := q.GetSourceAccountMetricsBySource(ctx, gen.GetSourceAccountMetricsBySourceParams{
		ConfiguredSourceKinds: configuredSourceKinds,
		ConfiguredSourceNames: configuredSourceNames,
		SourceKind:            m.sourceKind,
		SourceName:            sourceName,
		EntityCategory:        m.entityCategory,
	})
	if err != nil {
		return ConnectorMetrics{}, err
	}
	return ConnectorMetrics{
		Total:       row.Total,
		Anchored:    row.Anchored,
		NeedsAnchor: row.NeedsAnchor,
	}, nil
}
