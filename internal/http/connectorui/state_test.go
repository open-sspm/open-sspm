package connectorui

import (
	"testing"

	"github.com/open-sspm/open-sspm/internal/connectors/configstore"
	"github.com/open-sspm/open-sspm/internal/connectors/registry"
)

type testDefinition struct {
	kind string
	role registry.IntegrationRole
}

func (d testDefinition) Kind() string                                     { return d.kind }
func (d testDefinition) DisplayName() string                              { return d.kind }
func (d testDefinition) Role() registry.IntegrationRole                   { return d.role }
func (d testDefinition) DecodeConfig([]byte) (any, error)                 { return nil, nil }
func (d testDefinition) ValidateConfig(any) error                         { return nil }
func (d testDefinition) IsConfigured(any) bool                            { return false }
func (d testDefinition) SourceName(any) string                            { return "" }
func (d testDefinition) MetricsProvider() registry.MetricsProvider        { return nil }
func (d testDefinition) NewIntegration(any) (registry.Integration, error) { return nil, nil }

func TestStatePresenterActionsForConfiguredOkta(t *testing.T) {
	p := NewStatePresenter(registry.ConnectorState{
		Definition: testDefinition{kind: "okta", role: registry.RoleIdP},
		Configured: true,
		Enabled:    true,
		Config:     configstore.OktaConfig{Domain: "example.okta.com"},
		SourceName: "example.okta.com",
		Metrics: &registry.ConnectorMetrics{
			Total: 42,
			Extras: map[string]int64{
				"apps": 7,
			},
		},
	})

	if got := p.PrimaryHref(); got != "/accounts/okta" {
		t.Fatalf("PrimaryHref() = %q, want /accounts/okta", got)
	}
	if got := p.SecondaryHref(); got != "/assigned-apps" {
		t.Fatalf("SecondaryHref() = %q, want /assigned-apps", got)
	}
	if got := p.SecondaryLabel(); got != "Browse apps" {
		t.Fatalf("SecondaryLabel() = %q, want Browse apps", got)
	}
	if got := p.Subtitle(); got != "Domain example.okta.com" {
		t.Fatalf("Subtitle() = %q, want Domain example.okta.com", got)
	}

	metrics := p.MetricsKV()
	if len(metrics) != 3 || metrics[0].Label != "Users" || metrics[0].Value != "42" || metrics[1].Label != "Apps" || metrics[1].Value != "7" {
		t.Fatalf("MetricsKV() = %+v", metrics)
	}

	unconfigured := NewStatePresenter(registry.ConnectorState{
		Definition: testDefinition{kind: "google_workspace", role: registry.RoleApp},
	})
	if got := unconfigured.PrimaryHref(); got != "/settings/connectors?open=google_workspace" {
		t.Fatalf("unconfigured PrimaryHref() = %q, want settings connector href", got)
	}
}
