package config

import (
	"encoding/base64"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestLoadWithOptions_RejectsInvalidConfig(t *testing.T) {
	validKey := base64.StdEncoding.EncodeToString([]byte("0123456789abcdef0123456789abcdef"))

	cases := []struct {
		name    string
		env     map[string]string
		wantErr string
	}{
		{
			name: "invalid sync interval",
			env:  map[string]string{"SYNC_INTERVAL": "not-a-duration"},
		},
		{
			name: "non-positive connector interval",
			env:  map[string]string{"SYNC_OKTA_INTERVAL": "0s"},
		},
		{
			name: "invalid trusted proxy CIDRs",
			env:  map[string]string{"TRUSTED_PROXY_CIDRS": "not-a-cidr"},
		},
		{
			name: "conflicting connector secret key sources",
			env: map[string]string{
				"CONNECTOR_SECRET_KEY":      validKey,
				"CONNECTOR_SECRET_KEY_FILE": filepath.Join(t.TempDir(), "connector-key"),
			},
		},
		{
			name: "invalid connector secret key",
			env: map[string]string{
				"CONNECTOR_SECRET_KEY_FILE": "",
				"CONNECTOR_SECRET_KEY":      "not-base64",
			},
		},
		{
			name: "invalid startup read model rebuild mode",
			env:  map[string]string{"STARTUP_READ_MODEL_REBUILD_MODE": "sometimes"},
		},
		{
			name:    "invalid event inbox enabled flag",
			env:     map[string]string{"EVENT_INBOX_ENABLED": "true"},
			wantErr: "EVENT_INBOX_ENABLED must be 0 or 1",
		},
		{
			name:    "invalid evaluator worker batch size",
			env:     map[string]string{"EVENT_EVALUATOR_WORKER_BATCH_SIZE": "0"},
			wantErr: "EVENT_EVALUATOR_WORKER_BATCH_SIZE",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("DATABASE_URL", "")
			for k, v := range tc.env {
				t.Setenv(k, v)
			}

			_, err := LoadWithOptions(LoadOptions{RequireDatabaseURL: false})
			if err == nil {
				t.Fatalf("LoadWithOptions() error = nil, want error")
			}
			if tc.wantErr != "" && !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("LoadWithOptions() error = %v, want substring %q", err, tc.wantErr)
			}
		})
	}
}

func TestLoadWithOptions_ParsesTrustedProxyCIDRs(t *testing.T) {
	t.Setenv("DATABASE_URL", "")
	t.Setenv("TRUSTED_PROXY_CIDRS", "35.191.0.0/16, 130.211.0.0/22")

	cfg, err := LoadWithOptions(LoadOptions{RequireDatabaseURL: false})
	if err != nil {
		t.Fatalf("LoadWithOptions() error = %v", err)
	}
	if got, want := len(cfg.TrustedProxyCIDRs), 2; got != want {
		t.Fatalf("len(TrustedProxyCIDRs) = %d, want %d", got, want)
	}
}

func TestLoadWithOptions_LoadsConnectorSecretKey(t *testing.T) {
	const rawKey = "0123456789abcdef0123456789abcdef"
	encoded := base64.StdEncoding.EncodeToString([]byte(rawKey))

	t.Run("from env", func(t *testing.T) {
		t.Setenv("DATABASE_URL", "")
		t.Setenv("CONNECTOR_SECRET_KEY_FILE", "")
		t.Setenv("CONNECTOR_SECRET_KEY", encoded)

		cfg, err := LoadWithOptions(LoadOptions{RequireDatabaseURL: false})
		if err != nil {
			t.Fatalf("LoadWithOptions() error = %v", err)
		}
		if got := string(cfg.ConnectorSecretKey); got != rawKey {
			t.Fatalf("ConnectorSecretKey = %q, want %q", got, rawKey)
		}
	})

	t.Run("from file", func(t *testing.T) {
		t.Setenv("DATABASE_URL", "")
		t.Setenv("CONNECTOR_SECRET_KEY", "")
		path := filepath.Join(t.TempDir(), "connector-key")
		if err := os.WriteFile(path, []byte(encoded), 0o600); err != nil {
			t.Fatalf("WriteFile() error = %v", err)
		}
		t.Setenv("CONNECTOR_SECRET_KEY_FILE", path)

		cfg, err := LoadWithOptions(LoadOptions{RequireDatabaseURL: false})
		if err != nil {
			t.Fatalf("LoadWithOptions() error = %v", err)
		}
		if got := string(cfg.ConnectorSecretKey); got != rawKey {
			t.Fatalf("ConnectorSecretKey = %q, want %q", got, rawKey)
		}
	})
}
