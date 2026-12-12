package configstore

import "testing"

func TestOktaConfigValidate(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		config  OktaConfig
		wantErr bool
	}{
		{name: "polling valid", config: OktaConfig{Domain: "acme.okta.com", Token: "token"}},
		{name: "event hook push only valid", config: OktaConfig{Domain: "acme.okta.com", EventInboxMode: OktaEventInboxModeEventHook, EventHookEnabled: true, EventHookSecret: "hook-secret"}},
		{name: "eventbridge push only valid", config: OktaConfig{Domain: "acme.okta.com", EventInboxMode: OktaEventInboxModeEventBridge, EventBridgeEnabled: true, EventBridgeSecret: "eventbridge-secret"}},
		{name: "hybrid valid", config: OktaConfig{Domain: "acme.okta.com", Token: "token", EventInboxMode: OktaEventInboxModeHybrid, EventHookEnabled: true, EventHookSecret: "hook-secret"}},
		{name: "missing domain", config: OktaConfig{Token: "token"}, wantErr: true},
		{name: "polling missing token", config: OktaConfig{Domain: "acme.okta.com"}, wantErr: true},
		{name: "enabled event hook missing secret", config: OktaConfig{Domain: "acme.okta.com", Token: "token", EventHookEnabled: true}, wantErr: true},
		{name: "event hook missing secret", config: OktaConfig{Domain: "acme.okta.com", EventInboxMode: OktaEventInboxModeEventHook, EventHookEnabled: true}, wantErr: true},
		{name: "event hook receiver disabled", config: OktaConfig{Domain: "acme.okta.com", EventInboxMode: OktaEventInboxModeEventHook, EventHookSecret: "hook-secret"}, wantErr: true},
		{name: "hybrid missing push channel", config: OktaConfig{Domain: "acme.okta.com", Token: "token", EventInboxMode: OktaEventInboxModeHybrid}, wantErr: true},
		{name: "invalid mode", config: OktaConfig{Domain: "acme.okta.com", Token: "token", EventInboxMode: "fast"}, wantErr: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if err := tc.config.Validate(); (err != nil) != tc.wantErr {
				t.Fatalf("Validate() error = %v, wantErr %v", err, tc.wantErr)
			}
		})
	}
}

func TestNormalizeOktaDomain(t *testing.T) {
	t.Parallel()

	tests := []struct{ in, want string }{
		{"Acme.Okta.Com", "acme.okta.com"},
		{"https://Acme.Okta.Com/", "acme.okta.com"},
		{"https://acme.okta.com/oauth2/default", "acme.okta.com"},
		{"acme.oktapreview.com/", "acme.oktapreview.com"},
	}
	for _, tc := range tests {
		if got := NormalizeOktaDomain(tc.in); got != tc.want {
			t.Fatalf("NormalizeOktaDomain(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestMergeOktaConfig(t *testing.T) {
	t.Parallel()

	existing := OktaConfig{
		Domain:             "old.okta.com",
		Token:              "old-token",
		DiscoveryEnabled:   true,
		EventInboxMode:     OktaEventInboxModeHybrid,
		EventHookEnabled:   true,
		EventHookSecret:    "old-hook",
		EventBridgeEnabled: true,
		EventBridgeSecret:  "old-eventbridge",
	}

	merged := MergeOktaConfig(existing, OktaConfig{
		Domain:             "new.okta.com",
		DiscoveryEnabled:   false,
		EventInboxMode:     OktaEventInboxModeEventHook,
		EventHookEnabled:   true,
		EventBridgeEnabled: false,
	})
	if merged.Domain != "new.okta.com" || merged.Token != "old-token" || merged.EventHookSecret != "old-hook" || merged.EventBridgeSecret != "old-eventbridge" {
		t.Fatalf("merged okta credentials/domain mismatch: domain=%q tokenPreserved=%v hookPreserved=%v ebPreserved=%v",
			merged.Domain, merged.Token == "old-token", merged.EventHookSecret == "old-hook", merged.EventBridgeSecret == "old-eventbridge")
	}
	if merged.DiscoveryEnabled || merged.EventInboxMode != OktaEventInboxModeEventHook || !merged.EventHookEnabled || merged.EventBridgeEnabled {
		t.Fatalf("merged okta flags/mode mismatch: discovery=%v mode=%q hook=%v eb=%v",
			merged.DiscoveryEnabled, merged.EventInboxMode, merged.EventHookEnabled, merged.EventBridgeEnabled)
	}

	preservedMode := MergeOktaConfig(existing, OktaConfig{
		Domain:           "new.okta.com",
		DiscoveryEnabled: true,
		EventHookEnabled: true,
	})
	if preservedMode.EventInboxMode != OktaEventInboxModeHybrid {
		t.Fatalf("EventInboxMode = %q, want preserved hybrid", preservedMode.EventInboxMode)
	}
}

func TestVaultConfigValidate(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		config  VaultConfig
		wantErr bool
	}{
		{name: "token auth valid", config: VaultConfig{Address: "https://vault.example.com", Token: "s.test"}},
		{name: "token auth missing token", config: VaultConfig{Address: "https://vault.example.com", AuthType: VaultAuthTypeToken}, wantErr: true},
		{name: "approle auth valid", config: VaultConfig{Address: "https://vault.example.com", AuthType: VaultAuthTypeAppRole, AppRoleRoleID: "role-id", AppRoleSecretID: "secret-id"}},
		{name: "approle auth missing secret id", config: VaultConfig{Address: "https://vault.example.com", AuthType: VaultAuthTypeAppRole, AppRoleRoleID: "role-id"}, wantErr: true},
		{name: "invalid CA cert", config: VaultConfig{Address: "https://vault.example.com", Token: "s.test", TLSCACertPEM: "not-pem"}, wantErr: true},
		{name: "missing address", config: VaultConfig{Token: "s.test"}, wantErr: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if err := tc.config.Validate(); (err != nil) != tc.wantErr {
				t.Fatalf("Validate() error = %v, wantErr %v", err, tc.wantErr)
			}
		})
	}
}

func TestMergeVaultConfig(t *testing.T) {
	t.Parallel()

	existing := VaultConfig{
		Address:          "https://vault.example.com",
		AuthType:         VaultAuthTypeToken,
		Token:            "s.old",
		ScanAuthRoles:    true,
		TLSCACertPEM:     "-----BEGIN CERTIFICATE-----\nabc\n-----END CERTIFICATE-----",
		TLSSkipVerify:    false,
		AppRoleMountPath: "custom-approle",
		AppRoleRoleID:    "old-role",
		AppRoleSecretID:  "old-secret",
	}

	mergedToken := MergeVaultConfig(existing, VaultConfig{
		Address:       "vault.internal",
		AuthType:      VaultAuthTypeToken,
		ScanAuthRoles: false,
		TLSSkipVerify: true,
	})
	if mergedToken.Token != "s.old" || mergedToken.Address != "vault.internal" || mergedToken.TLSCACertPEM == "" || mergedToken.ScanAuthRoles || !mergedToken.TLSSkipVerify {
		t.Fatalf("merged vault token config mismatch: address=%q tokenPreserved=%v caPreserved=%v scanRoles=%v skipVerify=%v",
			mergedToken.Address, mergedToken.Token == "s.old", mergedToken.TLSCACertPEM != "", mergedToken.ScanAuthRoles, mergedToken.TLSSkipVerify)
	}

	mergedAppRole := MergeVaultConfig(existing, VaultConfig{
		AuthType:      VaultAuthTypeAppRole,
		AppRoleRoleID: "new-role",
	})
	if mergedAppRole.Token != "" || mergedAppRole.AppRoleRoleID != "new-role" || mergedAppRole.AppRoleSecretID != "old-secret" || mergedAppRole.AppRoleMountPath != "custom-approle" {
		t.Fatalf("merged vault approle config mismatch: tokenCleared=%v roleID=%q secretPreserved=%v mount=%q",
			mergedAppRole.Token == "", mergedAppRole.AppRoleRoleID, mergedAppRole.AppRoleSecretID == "old-secret", mergedAppRole.AppRoleMountPath)
	}

	mergedAppRoleCustomMount := MergeVaultConfig(existing, VaultConfig{
		AuthType:         VaultAuthTypeAppRole,
		AppRoleMountPath: "/platform/approle/",
		AppRoleRoleID:    "new-role",
		AppRoleSecretID:  "new-secret",
	})
	if mergedAppRoleCustomMount.AppRoleMountPath != "platform/approle" {
		t.Fatalf("expected normalized custom approle mount path, got %q", mergedAppRoleCustomMount.AppRoleMountPath)
	}
}

func TestDecodeVaultConfigDefaultsScanAuthRoles(t *testing.T) {
	t.Parallel()

	cfg, err := DecodeVaultConfig(nil)
	if err != nil {
		t.Fatalf("DecodeVaultConfig(nil) error = %v", err)
	}
	if !cfg.ScanAuthRoles {
		t.Fatalf("scan_auth_roles default should be true")
	}

	cfg, err = DecodeVaultConfig([]byte(`{"scan_auth_roles":false}`))
	if err != nil {
		t.Fatalf("DecodeVaultConfig(explicit false) error = %v", err)
	}
	if cfg.ScanAuthRoles {
		t.Fatalf("scan_auth_roles should respect explicit false")
	}
}

func TestGoogleWorkspaceConfigValidate(t *testing.T) {
	t.Parallel()

	validJSON := `{"client_email":"svc@example.iam.gserviceaccount.com","private_key":"-----BEGIN PRIVATE KEY-----\nabc\n-----END PRIVATE KEY-----","token_uri":"https://oauth2.googleapis.com/token"}`

	tests := []struct {
		name    string
		cfg     GoogleWorkspaceConfig
		wantErr bool
	}{
		{name: "service account json auth valid", cfg: GoogleWorkspaceConfig{CustomerID: "C012345", DelegatedAdminEmail: "admin@example.com", AuthType: GoogleWorkspaceAuthTypeServiceAccountJSON, ServiceAccountJSON: validJSON}},
		{name: "adc auth valid", cfg: GoogleWorkspaceConfig{CustomerID: "C012345", DelegatedAdminEmail: "admin@example.com", AuthType: GoogleWorkspaceAuthTypeADC, ServiceAccountEmail: "svc@example.iam.gserviceaccount.com"}},
		{name: "missing customer id", cfg: GoogleWorkspaceConfig{DelegatedAdminEmail: "admin@example.com", AuthType: GoogleWorkspaceAuthTypeADC, ServiceAccountEmail: "svc@example.iam.gserviceaccount.com"}, wantErr: true},
		{name: "missing delegated admin", cfg: GoogleWorkspaceConfig{CustomerID: "C012345", AuthType: GoogleWorkspaceAuthTypeServiceAccountJSON, ServiceAccountJSON: validJSON}, wantErr: true},
		{name: "invalid json auth payload", cfg: GoogleWorkspaceConfig{CustomerID: "C012345", DelegatedAdminEmail: "admin@example.com", AuthType: GoogleWorkspaceAuthTypeServiceAccountJSON, ServiceAccountJSON: `{"client_email":"missing-private-key"}`}, wantErr: true},
		{name: "adc missing service account email", cfg: GoogleWorkspaceConfig{CustomerID: "C012345", DelegatedAdminEmail: "admin@example.com", AuthType: GoogleWorkspaceAuthTypeADC}, wantErr: true},
		{name: "invalid auth type", cfg: GoogleWorkspaceConfig{CustomerID: "C012345", DelegatedAdminEmail: "admin@example.com", AuthType: "invalid"}, wantErr: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if err := tc.cfg.Validate(); (err != nil) != tc.wantErr {
				t.Fatalf("Validate() error = %v, wantErr %v", err, tc.wantErr)
			}
		})
	}
}

func TestMergeGoogleWorkspaceConfig(t *testing.T) {
	t.Parallel()

	existing := GoogleWorkspaceConfig{
		CustomerID:          "C012345",
		PrimaryDomain:       "example.com",
		DelegatedAdminEmail: "admin@example.com",
		AuthType:            GoogleWorkspaceAuthTypeServiceAccountJSON,
		ServiceAccountJSON:  `{"client_email":"svc@example.iam.gserviceaccount.com","private_key":"key"}`,
		DiscoveryEnabled:    true,
	}

	t.Run("service account auth preserves secret on blank update", func(t *testing.T) {
		t.Parallel()
		merged := MergeGoogleWorkspaceConfig(existing, GoogleWorkspaceConfig{
			CustomerID:          "C999999",
			DelegatedAdminEmail: "admin2@example.com",
			AuthType:            GoogleWorkspaceAuthTypeServiceAccountJSON,
			DiscoveryEnabled:    false,
		})
		if merged.CustomerID != "C999999" || merged.ServiceAccountJSON == "" || merged.ServiceAccountEmail != "" || merged.DiscoveryEnabled {
			t.Fatalf("merged google service account config mismatch: customerID=%q jsonPreserved=%v email=%q discovery=%v",
				merged.CustomerID, merged.ServiceAccountJSON != "", merged.ServiceAccountEmail, merged.DiscoveryEnabled)
		}
	})

	t.Run("switching to adc clears json secret", func(t *testing.T) {
		t.Parallel()
		merged := MergeGoogleWorkspaceConfig(existing, GoogleWorkspaceConfig{
			AuthType:            GoogleWorkspaceAuthTypeADC,
			ServiceAccountEmail: "adc-svc@example.iam.gserviceaccount.com",
		})
		if merged.AuthType != GoogleWorkspaceAuthTypeADC || merged.ServiceAccountJSON != "" || merged.ServiceAccountEmail != "adc-svc@example.iam.gserviceaccount.com" {
			t.Fatalf("merged google adc config mismatch: authType=%q jsonCleared=%v email=%q",
				merged.AuthType, merged.ServiceAccountJSON == "", merged.ServiceAccountEmail)
		}
	})
}
