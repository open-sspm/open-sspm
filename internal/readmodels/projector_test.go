package readmodels

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/open-sspm/open-sspm/internal/connectors/configstore"
	"github.com/open-sspm/open-sspm/internal/db/gen"
)

func TestBuildSourceState(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name           string
		kind           string
		enabled        bool
		cfg            any
		secretPresence map[string]bool
		want           sourceState
	}{
		{
			name:           "uses secret presence for configured connectors",
			kind:           configstore.KindOkta,
			enabled:        true,
			cfg:            configstore.OktaConfig{Domain: "acme.okta.com", DiscoveryEnabled: true},
			secretPresence: map[string]bool{"token": true},
			want: sourceState{
				sourceKind:       configstore.KindOkta,
				sourceName:       "acme.okta.com",
				enabled:          true,
				configured:       true,
				discoveryEnabled: true,
			},
		},
		{
			name:    "returns unconfigured state for invalid config",
			kind:    configstore.KindGitHub,
			enabled: false,
			cfg:     configstore.GitHubConfig{Org: "acme"},
			want: sourceState{
				sourceKind: configstore.KindGitHub,
				sourceName: "acme",
			},
		},
		{
			name:    "normalizes aws source kind",
			kind:    "aws",
			enabled: true,
			cfg:     configstore.AWSIdentityCenterConfig{Region: "eu-west-1"},
			want: sourceState{
				sourceKind: "aws",
				sourceName: "eu-west-1",
				enabled:    true,
				configured: true,
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			raw, err := json.Marshal(tc.cfg)
			if err != nil {
				t.Fatalf("json.Marshal(): %v", err)
			}
			got, ok, err := buildSourceState(gen.ConnectorConfig{
				Kind:    tc.kind,
				Enabled: tc.enabled,
				Config:  raw,
			}, tc.secretPresence)
			if err != nil {
				t.Fatalf("buildSourceState(): %v", err)
			}
			if !ok {
				t.Fatalf("buildSourceState() ok = false, want true")
			}
			if got != tc.want {
				t.Fatalf("buildSourceState() = %+v, want %+v", got, tc.want)
			}
		})
	}
}

func TestFreshnessWindowUsesConnectorSpecificOverrides(t *testing.T) {
	t.Parallel()

	cfg := RefreshConfig{
		SyncInterval:      10 * time.Minute,
		SyncEntraInterval: 20 * time.Minute,
		SyncAWSInterval:   45 * time.Minute,
	}

	if got := FreshnessWindow(cfg, configstore.KindGitHub); got != 30*time.Minute {
		t.Fatalf("FreshnessWindow(github) = %s, want %s", got, 30*time.Minute)
	}
	if got := FreshnessWindow(cfg, configstore.KindEntra); got != 40*time.Minute {
		t.Fatalf("FreshnessWindow(entra) = %s, want %s", got, 40*time.Minute)
	}
	if got := FreshnessWindow(cfg, "aws"); got != 90*time.Minute {
		t.Fatalf("FreshnessWindow(aws) = %s, want %s", got, 90*time.Minute)
	}
}
