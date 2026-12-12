package main

import (
	"slices"
	"testing"

	"github.com/open-sspm/open-sspm/internal/config"
	"github.com/open-sspm/open-sspm/internal/connectors/registry"
)

func TestAPIResyncModesHonorLaneFlags(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		cfg  config.Config
		want []registry.RunMode
	}{
		{"full and discovery", config.Config{ResyncEnabled: true, SyncFullEnabled: true, SyncDiscoveryEnabled: true}, []registry.RunMode{registry.RunModeFull, registry.RunModeDiscovery}},
		{"full disabled", config.Config{ResyncEnabled: true, SyncDiscoveryEnabled: true}, []registry.RunMode{registry.RunModeDiscovery}},
		{"all lanes disabled", config.Config{ResyncEnabled: true}, nil},
		{"resync disabled", config.Config{SyncFullEnabled: true, SyncDiscoveryEnabled: true}, nil},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if got := apiResyncModes(tt.cfg); !slices.Equal(got, tt.want) {
				t.Fatalf("apiResyncModes() = %#v, want %#v", got, tt.want)
			}
		})
	}
}

func TestSyncRunModesForLane(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		lane    string
		cfg     config.Config
		want    []registry.RunMode
		wantErr bool
	}{
		{"default all with discovery", "", config.Config{SyncDiscoveryEnabled: true}, []registry.RunMode{registry.RunModeFull, registry.RunModeDiscovery}, false},
		{"all without discovery", "all", config.Config{}, []registry.RunMode{registry.RunModeFull}, false},
		{"full", " FULL ", config.Config{SyncDiscoveryEnabled: true}, []registry.RunMode{registry.RunModeFull}, false},
		{"discovery enabled", "discovery", config.Config{SyncDiscoveryEnabled: true}, []registry.RunMode{registry.RunModeDiscovery}, false},
		{"discovery disabled rejected", "discovery", config.Config{}, nil, true},
		{"unknown lane rejected", "unknown", config.Config{}, nil, true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := syncRunModesForLane(tt.lane, tt.cfg)
			if (err != nil) != tt.wantErr {
				t.Fatalf("syncRunModesForLane(%q) err = %v, wantErr=%v", tt.lane, err, tt.wantErr)
			}
			if !slices.Equal(got, tt.want) {
				t.Fatalf("syncRunModesForLane(%q) = %#v, want %#v", tt.lane, got, tt.want)
			}
		})
	}
}
