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

	if got := p.Coverage(); got != "42 users · 7 apps" {
		t.Fatalf("Coverage() = %q", got)
	}
	github := NewStatePresenter(registry.ConnectorState{
		Definition: testDefinition{kind: "github", role: registry.RoleApp},
		Configured: true, Enabled: true, SourceName: "org",
		Metrics: &registry.ConnectorMetrics{Total: 220, Anchored: 20, NeedsAnchor: 200},
	})
	if github.Coverage() != "20 of 220 linked" || github.SecondaryLabel() != "200 unlinked" {
		t.Fatalf("got %q and %q", github.Coverage(), github.SecondaryLabel())
	}

	unconfigured := NewStatePresenter(registry.ConnectorState{
		Definition: testDefinition{kind: "google_workspace", role: registry.RoleApp},
	})
	if got := unconfigured.PrimaryHref(); got != "/settings/connectors?open=google_workspace" {
		t.Fatalf("unconfigured PrimaryHref() = %q, want settings connector href", got)
	}
}
