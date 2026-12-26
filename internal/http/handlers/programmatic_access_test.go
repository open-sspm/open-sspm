package handlers

import (
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/open-sspm/open-sspm/internal/connectors/configstore"
	"github.com/open-sspm/open-sspm/internal/db/gen"
	"github.com/open-sspm/open-sspm/internal/http/viewmodels"
)

func TestCredentialRiskReasonsUseFutureAwareExpiryLabel(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 2, 7, 12, 0, 0, 0, time.UTC)
	expiresAt := pgtype.Timestamptz{Time: now.Add(4 * 24 * time.Hour).UTC(), Valid: true}
	signals := riskSignalsFromStoredJSON([]byte(`[
		{"id":"expiring_within_7_days","severity":"high","title":"Credential expires within 7 days"}
	]`))
	findings := credentialRiskFindingsFromSignals(signals, expiresAt, pgtype.Timestamptz{}, now)

	for _, finding := range findings {
		if finding.Title == "Credential expires within 7 days" {
			if finding.Evidence != "Expires in 4d" {
				t.Fatalf("evidence = %q, want %q", finding.Evidence, "Expires in 4d")
			}
			return
		}
	}

	t.Fatalf("missing expiry finding: %+v", findings)
}

func TestEmailCandidate(t *testing.T) {
	t.Parallel()

	cases := []struct {
		raw  string
		want string
	}{
		{raw: "alice@example.com", want: "alice@example.com"},
		{raw: "Alice <alice@example.com>", want: "alice@example.com"},
		{raw: "not-an-email", want: ""},
	}
	for _, tc := range cases {
		if got := emailCandidate(tc.raw); got != tc.want {
			t.Fatalf("emailCandidate(%q) = %q, want %q", tc.raw, got, tc.want)
		}
	}
}

func TestProgrammaticAndIdentitySourceSelection(t *testing.T) {
	t.Parallel()

	type wantPair struct {
		kind string
		name string
	}

	cases := []struct {
		name    string
		specs   []testConnectorSpec
		resolve func(connectorStateView) []viewmodels.ProgrammaticSourceOption
		want    []wantPair
	}{
		{
			name: "available programmatic sources sorted across configured enabled connectors",
			specs: []testConnectorSpec{
				{kind: configstore.KindEntra, config: configstore.EntraConfig{TenantID: "tenant-a"}, enabled: true, configured: true, sourceName: "tenant-a"},
				{kind: configstore.KindGitHub, config: configstore.GitHubConfig{Org: "acme-org"}, enabled: true, configured: true, sourceName: "acme-org"},
			},
			resolve: availableProgrammaticSources,
			want:    []wantPair{{configstore.KindGitHub, "acme-org"}, {configstore.KindEntra, "tenant-a"}},
		},
		{
			name: "available programmatic sources includes vault",
			specs: []testConnectorSpec{
				{kind: configstore.KindVault, config: configstore.VaultConfig{Address: "https://vault.example.com", Name: "prod-vault"}, enabled: true, configured: true, sourceName: "prod-vault"},
			},
			resolve: availableProgrammaticSources,
			want:    []wantPair{{configstore.KindVault, "prod-vault"}},
		},
		{
			name: "available programmatic sources includes google workspace",
			specs: []testConnectorSpec{
				{kind: configstore.KindGoogleWorkspace, config: configstore.GoogleWorkspaceConfig{CustomerID: "C0123"}, enabled: true, configured: true, sourceName: "C0123"},
			},
			resolve: availableProgrammaticSources,
			want:    []wantPair{{configstore.KindGoogleWorkspace, "C0123"}},
		},
		{
			name: "available identity source pairs excludes disabled connectors",
			specs: []testConnectorSpec{
				{kind: configstore.KindOkta, config: configstore.OktaConfig{Domain: "acme.okta.com"}, configured: true, enabled: true, sourceName: "acme.okta.com"},
				{kind: configstore.KindGitHub, config: configstore.GitHubConfig{Org: "disabled-org"}, configured: true, enabled: false, sourceName: "disabled-org"},
			},
			resolve: availableIdentitySourcePairs,
			want:    []wantPair{{configstore.KindOkta, "acme.okta.com"}},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := tc.resolve(newTestConnectorStateView(t, tc.specs...))
			if len(got) != len(tc.want) {
				t.Fatalf("len(sources) = %d, want %d (%+v)", len(got), len(tc.want), got)
			}
			for i, want := range tc.want {
				if got[i].SourceKind != want.kind || got[i].SourceName != want.name {
					t.Fatalf("sources[%d] = (%q, %q), want (%q, %q)", i, got[i].SourceKind, got[i].SourceName, want.kind, want.name)
				}
			}
		})
	}
}

func TestAppAssetCredentialRefsGoogleWorkspaceIncludesGoogleRef(t *testing.T) {
	t.Parallel()

	refs := appAssetCredentialRefs(gen.GetAppAssetByIDRow{
		SourceKind: configstore.KindGoogleWorkspace,
		SourceName: "C0123",
		AssetKind:  "google_oauth_client",
		ExternalID: "client-123",
	})
	if len(refs) == 0 {
		t.Fatalf("expected refs for google workspace asset")
	}

	seen := map[string]struct{}{}
	for _, ref := range refs {
		seen[ref.AssetRefKind+"|"+ref.AssetRefExternalID] = struct{}{}
	}
	if _, ok := seen["google_oauth_client|google_oauth_client:client-123"]; !ok {
		t.Fatalf("missing google workspace-specific credential ref")
	}
}

func TestCredentialAssetLookupKey(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name       string
		credential gen.CredentialArtifact
		wantKind   string
		wantID     string
		wantOK     bool
	}{
		{
			name: "app asset ref with embedded asset kind",
			credential: gen.CredentialArtifact{
				AssetRefKind:       "app_asset",
				AssetRefExternalID: "google_oauth_client:client-123",
			},
			wantKind: "google_oauth_client",
			wantID:   "client-123",
			wantOK:   true,
		},
		{
			name: "google workspace specific asset ref kind",
			credential: gen.CredentialArtifact{
				AssetRefKind:       "google_oauth_client",
				AssetRefExternalID: "google_oauth_client:client-123",
			},
			wantKind: "google_oauth_client",
			wantID:   "client-123",
			wantOK:   true,
		},
		{
			name: "concrete asset ref kind without embedded prefix",
			credential: gen.CredentialArtifact{
				AssetRefKind:       "google_oauth_client",
				AssetRefExternalID: "client-123",
			},
			wantKind: "google_oauth_client",
			wantID:   "client-123",
			wantOK:   true,
		},
		{
			name: "app asset ref without asset kind stays unresolved",
			credential: gen.CredentialArtifact{
				AssetRefKind:       "app_asset",
				AssetRefExternalID: "client-123",
			},
			wantOK: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			gotKind, gotID, gotOK := credentialAssetLookupKeyValues(tc.credential.AssetRefKind, tc.credential.AssetRefExternalID)
			if gotOK != tc.wantOK {
				t.Fatalf("credentialAssetLookupKeyValues() ok = %v, want %v", gotOK, tc.wantOK)
			}
			if gotKind != tc.wantKind {
				t.Fatalf("credentialAssetLookupKeyValues() kind = %q, want %q", gotKind, tc.wantKind)
			}
			if gotID != tc.wantID {
				t.Fatalf("credentialAssetLookupKeyValues() external id = %q, want %q", gotID, tc.wantID)
			}
		})
	}
}

func TestSortAssetCredentialsBreaksNormalizedNameTiesByID(t *testing.T) {
	rows := []gen.ListCredentialArtifactsForAssetRefRow{
		{ID: 1, DisplayName: "Zebra"},
		{ID: 3, DisplayName: " ALPHA "},
		{ID: 2, DisplayName: "alpha"},
	}
	sortAssetCredentials(rows)
	for i, id := range []int64{2, 3, 1} {
		if rows[i].ID != id {
			t.Errorf("credential %d has ID %d, want %d", i, rows[i].ID, id)
		}
	}
}
