package okta

import (
	"context"

	"github.com/open-sspm/open-sspm/internal/connectors/configstore"
	"github.com/open-sspm/open-sspm/internal/connectors/registry"
	"github.com/open-sspm/open-sspm/internal/db/gen"
)

type Definition struct {
	workers int
}

func NewDefinition(workers int) *Definition {
	return &Definition{workers: workers}
}

func (d *Definition) Kind() string {
	return configstore.KindOkta
}

func (d *Definition) DisplayName() string {
	return "Okta"
}

func (d *Definition) Role() registry.IntegrationRole {
	return registry.RoleIdP
}

func (d *Definition) DecodeConfig(raw []byte) (any, error) {
	return registry.DecodeNormalizedConfig(raw, configstore.DecodeOktaConfig, configstore.OktaConfig.Normalized)
}

func (d *Definition) ValidateConfig(cfg any) error {
	return cfg.(configstore.OktaConfig).Validate()
}

func (d *Definition) IsConfigured(cfg any) bool {
	c := cfg.(configstore.OktaConfig)
	return c.Normalized().Validate() == nil
}

func (d *Definition) SourceName(cfg any) string {
	return cfg.(configstore.OktaConfig).Domain
}

func (d *Definition) MetricsProvider() registry.MetricsProvider {
	return &oktaMetrics{}
}

func (d *Definition) NewIntegration(cfg any) (registry.Integration, error) {
	c := cfg.(configstore.OktaConfig).Normalized()
	var client *Client
	if c.Token != "" {
		var err error
		client, err = New(c.BaseURL(), c.Token)
		if err != nil {
			return nil, err
		}
	}
	return NewOktaIntegrationWithDiscoveryPolling(client, c.Domain, d.workers, c.DiscoveryEnabled, oktaDiscoveryPollingEnabled(c)), nil
}

func oktaDiscoveryPollingEnabled(c configstore.OktaConfig) bool {
	switch c.Normalized().EventInboxMode {
	case configstore.OktaEventInboxModePolling, configstore.OktaEventInboxModeHybrid:
		return true
	default:
		return false
	}
}

type oktaMetrics struct{}

func (*oktaMetrics) NeedsConfiguredSources() bool { return false }

func (m *oktaMetrics) FetchMetrics(ctx context.Context, q *gen.Queries, sourceName string, _, _ []string) (registry.ConnectorMetrics, error) {
	summary, err := q.GetOktaMetricsSummary(ctx, sourceName)
	if err != nil {
		return registry.ConnectorMetrics{}, err
	}
	return registry.ConnectorMetrics{
		Total: summary.AccountCount,
		Extras: map[string]int64{
			"apps": summary.AppCount,
		},
	}, nil
}
