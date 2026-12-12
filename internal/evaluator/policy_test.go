package evaluator

import (
	"strings"
	"testing"

	osspecv2 "github.com/open-sspm/open-sspm-spec/gen/go/opensspm/spec/v2"
)

const testEntityPolicyRego = `package opensspm.entity.test

result := {"risk_level": "low", "signals": []}`

func TestLoadBuiltinPolicies(t *testing.T) {
	t.Parallel()

	registry, err := LoadBuiltin()
	if err != nil {
		t.Fatalf("LoadBuiltin() error = %v", err)
	}
	if got, want := registry.PackCount(), 4; got != want {
		t.Fatalf("PackCount() = %d, want %d", got, want)
	}

	byID := make(map[string]PolicyPack)
	for _, pack := range registry.packs {
		byID[pack.Policy.Metadata.ID] = pack.Policy
	}
	metadataByID := make(map[string]PolicyMetadata)
	for _, metadata := range registry.PackMetadatas() {
		metadataByID[metadata.ID] = metadata
	}
	for _, id := range []string{
		"builtin.credential.risk",
		"builtin.saas.risk",
		"builtin.identity.risk",
		"builtin.saas.app_overrides",
	} {
		pack, ok := byID[id]
		if !ok {
			t.Fatalf("missing built-in policy pack %q", id)
		}
		if metadata := metadataByID[id]; metadata.ID == "" || metadata.Version == "" || metadata.Domain == "" {
			t.Fatalf("missing built-in policy metadata %q: %+v", id, metadata)
		}
		if pack.Policy.Engine != osspecv2.CheckEngine_REGO || pack.Policy.Query == "" || pack.Policy.Rego == "" {
			t.Fatalf("built-in policy %q is not a compiled Rego policy: %+v", id, pack.Policy)
		}
	}
}

func TestLoadPolicyPacksRejectsInvalidPacks(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name    string
		packs   func() []PolicyPack
		wantErr string
	}{
		{
			name: "duplicate normalized IDs",
			packs: func() []PolicyPack {
				pack := testPolicyPack("duplicate", DomainCredential, "credential_risk_input.v1")
				dup := pack
				dup.Metadata.ID = " duplicate "
				return []PolicyPack{pack, dup}
			},
			wantErr: `duplicate policy pack id "duplicate"`,
		},
		{
			name: "missing rego",
			packs: func() []PolicyPack {
				pack := testPolicyPack("bad", DomainCredential, "credential_risk_input.v1")
				pack.Policy.Rego = ""
				return []PolicyPack{pack}
			},
			wantErr: "policy.rego is required",
		},
		{
			name: "invalid rego",
			packs: func() []PolicyPack {
				pack := testPolicyPack("bad", DomainCredential, "credential_risk_input.v1")
				pack.Policy.Package = "opensspm.entity.bad"
				pack.Policy.Query = "data.opensspm.entity.bad.result"
				pack.Policy.Rego = "package opensspm.entity.bad\n\nresult := {\"risk_level\": \"low\", \"signals\": ["
				return []PolicyPack{pack}
			},
			wantErr: "prepare Rego policy",
		},
		{
			name: "non-rego engine",
			packs: func() []PolicyPack {
				pack := testPolicyPack("bad", DomainCredential, "credential_risk_input.v1")
				pack.Policy.Engine = osspecv2.CheckEngine("unsupported")
				return []PolicyPack{pack}
			},
			wantErr: "policy.engine",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, err := LoadPolicyPacks(tc.packs())
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("LoadPolicyPacks() error = %v, want substring %q", err, tc.wantErr)
			}
		})
	}
}

func TestEntityPolicyEvaluateResultFromMapHandlesMissingKeys(t *testing.T) {
	t.Parallel()

	got, err := entityPolicyEvaluateResultFromMap(map[string]any{
		"signals": []any{
			map[string]any{"id": "sig-1"},
		},
	})
	if err != nil {
		t.Fatalf("entityPolicyEvaluateResultFromMap() error = %v", err)
	}
	if got.RiskLevel != "" {
		t.Fatalf("RiskLevel = %q, want empty", got.RiskLevel)
	}
	if len(got.Signals) != 1 || got.Signals[0].ID != "sig-1" || got.Signals[0].Severity != "" || got.Signals[0].Title != "" {
		t.Fatalf("Signals = %+v, want empty severity/title without <nil>", got.Signals)
	}
}

func testPolicyPack(id string, domain Domain, schema string) PolicyPack {
	return PolicyPack{
		Metadata: PolicyMetadata{
			ID:      id,
			Version: "1.0.0",
			Domain:  domain,
		},
		Inputs: osspecv2.EntityPolicyInputs{Schema: schema},
		Policy: osspecv2.RegoPolicy{
			Engine:  osspecv2.CheckEngine_REGO,
			Package: "opensspm.entity.test",
			Query:   "data.opensspm.entity.test.result",
			Rego:    testEntityPolicyRego,
		},
	}
}
