package sync

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-sspm/open-sspm/internal/connectors/capabilities"
	"github.com/open-sspm/open-sspm/internal/connectors/entra"
	"github.com/open-sspm/open-sspm/internal/connectors/googleworkspace"
	"github.com/open-sspm/open-sspm/internal/connectors/okta"
	"github.com/open-sspm/open-sspm/internal/connectors/registry"
	"github.com/open-sspm/open-sspm/internal/db/gen"
)

type stubIntegration struct {
	kind string
	name string
	role registry.IntegrationRole
}

func (i stubIntegration) Kind() string                   { return i.kind }
func (i stubIntegration) Name() string                   { return i.name }
func (i stubIntegration) Role() registry.IntegrationRole { return i.role }
func (i stubIntegration) InitEvents() []registry.Event   { return nil }
func (i stubIntegration) Run(context.Context, *gen.Queries, *pgxpool.Pool, func(registry.Event), registry.RunMode) error {
	return nil
}

type stubModeAwareIntegration struct {
	stubIntegration
	supported map[registry.RunMode]bool
}

func (i stubModeAwareIntegration) SupportsRunMode(mode registry.RunMode) bool {
	return i.supported[mode.Normalize()]
}

type stubCapabilityIntegration struct {
	stubIntegration
	caps capabilities.Capabilities
}

func (i stubCapabilityIntegration) Capabilities() capabilities.Capabilities {
	return i.caps
}

func TestDBRunner_IntegrationSupportsRunMode(t *testing.T) {
	t.Parallel()

	oktaBase := stubIntegration{kind: "okta", name: "example.okta.com", role: registry.RoleIdP}
	fullOnly := stubCapabilityIntegration{
		stubIntegration: oktaBase,
		caps:            capabilities.Capabilities{Full: &capabilities.FullCapability{}},
	}

	cases := []struct {
		name        string
		mode        registry.RunMode
		integration registry.Integration
		want        bool
	}{
		{
			name:        "tail capability runs in tail mode",
			mode:        registry.RunModeTail,
			integration: stubCapabilityIntegration{stubIntegration: oktaBase, caps: capabilities.Capabilities{Tail: &capabilities.TailCapability{}}},
			want:        true,
		},
		{
			name:        "full-only capability skipped in tail mode",
			mode:        registry.RunModeTail,
			integration: fullOnly,
			want:        false,
		},
		{
			name:        "discovery capability runs in discovery mode",
			mode:        registry.RunModeDiscovery,
			integration: stubCapabilityIntegration{stubIntegration: oktaBase, caps: capabilities.Capabilities{Discovery: &capabilities.DiscoveryCapability{}}},
			want:        true,
		},
		{
			name:        "full-only capability skipped in discovery mode",
			mode:        registry.RunModeDiscovery,
			integration: fullOnly,
			want:        false,
		},
		{
			name:        "plain integration skipped in discovery mode",
			mode:        registry.RunModeDiscovery,
			integration: stubIntegration{kind: "github", name: "acme", role: registry.RoleApp},
			want:        false,
		},
		{
			name:        "mode-aware enabled runs in discovery mode",
			mode:        registry.RunModeDiscovery,
			integration: stubModeAwareIntegration{stubIntegration: oktaBase, supported: map[registry.RunMode]bool{registry.RunModeDiscovery: true}},
			want:        true,
		},
		{
			name:        "mode-aware disabled skipped in discovery mode",
			mode:        registry.RunModeDiscovery,
			integration: stubModeAwareIntegration{stubIntegration: oktaBase, supported: map[registry.RunMode]bool{registry.RunModeDiscovery: false}},
			want:        false,
		},
		{
			name:        "okta with discovery disabled skipped",
			mode:        registry.RunModeDiscovery,
			integration: okta.NewOktaIntegrationWithDiscoveryPolling(&okta.Client{}, "example.okta.com", 1, false, true),
			want:        false,
		},
		{
			name:        "okta with discovery enabled runs",
			mode:        registry.RunModeDiscovery,
			integration: okta.NewOktaIntegrationWithDiscoveryPolling(&okta.Client{}, "example.okta.com", 1, true, true),
			want:        true,
		},
		{
			name:        "entra with discovery disabled skipped",
			mode:        registry.RunModeDiscovery,
			integration: entra.NewEntraIntegration(&entra.Client{}, "tenant", false),
			want:        false,
		},
		{
			name:        "entra with discovery enabled runs",
			mode:        registry.RunModeDiscovery,
			integration: entra.NewEntraIntegration(&entra.Client{}, "tenant", true),
			want:        true,
		},
		{
			name:        "google workspace with discovery disabled skipped",
			mode:        registry.RunModeDiscovery,
			integration: googleworkspace.NewGoogleWorkspaceIntegration(&googleworkspace.Client{}, "C0123", "example.com", false),
			want:        false,
		},
		{
			name:        "google workspace with discovery enabled runs",
			mode:        registry.RunModeDiscovery,
			integration: googleworkspace.NewGoogleWorkspaceIntegration(&googleworkspace.Client{}, "C0123", "example.com", true),
			want:        true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			runner := &DBRunner{mode: tc.mode}
			if got := runner.integrationSupportsRunMode(tc.integration); got != tc.want {
				t.Fatalf("integrationSupportsRunMode() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestConnectorScopeMatching(t *testing.T) {
	t.Parallel()

	if !connectorKindMatchesRequestedScope("github", "", false) || !connectorKindMatchesRequestedScope("okta", "github", false) {
		t.Fatal("unscoped run must match every connector kind")
	}
	if !connectorKindMatchesRequestedScope(" GitHub ", "github", true) || connectorKindMatchesRequestedScope("okta", "github", true) {
		t.Fatal("scoped connectorKindMatchesRequestedScope mismatch")
	}
	if !matchesRequestedConnectorScope("GitHub", "Acme", "github", "acme") || matchesRequestedConnectorScope("github", "acme", "github", "other") {
		t.Fatal("matchesRequestedConnectorScope mismatch")
	}
}
