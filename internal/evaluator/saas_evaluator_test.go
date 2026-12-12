package evaluator

import "testing"

func TestEvaluateSaaSGoldenCases(t *testing.T) {
	t.Parallel()

	registry, err := LoadBuiltin()
	if err != nil {
		t.Fatalf("LoadBuiltin() error = %v", err)
	}

	for _, tc := range saasGoldenCases() {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			result, err := registry.EvaluateSaaS(tc.input)
			if err != nil {
				t.Fatalf("EvaluateSaaS() error = %v", err)
			}
			if result.RiskScore != tc.wantScore {
				t.Fatalf("RiskScore = %d, want %d; result=%+v", result.RiskScore, tc.wantScore, result)
			}
			if result.RiskLevel != tc.wantLevel {
				t.Fatalf("RiskLevel = %q, want %q; result=%+v", result.RiskLevel, tc.wantLevel, result)
			}
			if result.RiskRank != SeverityRank(tc.wantLevel) {
				t.Fatalf("RiskRank = %d, want %d", result.RiskRank, SeverityRank(tc.wantLevel))
			}
			if result.SuggestedBusinessCriticality != tc.wantBusinessCriticality {
				t.Fatalf("SuggestedBusinessCriticality = %q, want %q", result.SuggestedBusinessCriticality, tc.wantBusinessCriticality)
			}
			if result.SuggestedDataClassification != tc.wantDataClassification {
				t.Fatalf("SuggestedDataClassification = %q, want %q", result.SuggestedDataClassification, tc.wantDataClassification)
			}
			if result.EffectiveBusinessCriticality != tc.wantEffectiveBusinessCriticality {
				t.Fatalf("EffectiveBusinessCriticality = %q, want %q", result.EffectiveBusinessCriticality, tc.wantEffectiveBusinessCriticality)
			}
			if result.EffectiveDataClassification != tc.wantEffectiveDataClassification {
				t.Fatalf("EffectiveDataClassification = %q, want %q", result.EffectiveDataClassification, tc.wantEffectiveDataClassification)
			}

			gotSignalIDs := make([]string, 0, len(result.Signals))
			for _, signal := range result.Signals {
				gotSignalIDs = append(gotSignalIDs, signal.ID)
				if signal.Domain != DomainSaaS {
					t.Fatalf("signal domain = %q, want saas", signal.Domain)
				}
				if signal.PolicyPackID == "" || signal.PolicyPackVersion == "" {
					t.Fatalf("signal missing source policy metadata: %+v", signal)
				}
			}
			if !sameStringSet(gotSignalIDs, tc.wantSignalIDs) {
				t.Fatalf("signal IDs = %v, want %v", gotSignalIDs, tc.wantSignalIDs)
			}
		})
	}
}

func TestEvaluateSaaSAggregatesMultipleRegoPacks(t *testing.T) {
	t.Parallel()

	packA := testPolicyPack("a", DomainSaaS, "saas_app_risk_input.v1")
	packA.Policy.Package = "opensspm.entity.test_a"
	packA.Policy.Query = "data.opensspm.entity.test_a.result"
	packA.Policy.Rego = `package opensspm.entity.test_a

result := {
  "risk_level": "low",
  "risk_score": 5,
  "signals": [{"id": "owner_a", "severity": "medium", "title": "Owner signal A"}],
} if { input.entity.owner_identity_id == 0 }

result := {"risk_level": "low", "risk_score": 0, "signals": []} if {
  input.entity.owner_identity_id != 0
}`

	packB := testPolicyPack("b", DomainSaaS, "saas_app_risk_input.v1")
	packB.Policy.Package = "opensspm.entity.test_b"
	packB.Policy.Query = "data.opensspm.entity.test_b.result"
	packB.Policy.Rego = `package opensspm.entity.test_b

result := {
  "risk_level": "low",
  "risk_score": 7,
  "signals": [{"id": "owner_b", "severity": "medium", "title": "Owner signal B"}],
} if { input.entity.owner_identity_id == 0 }

result := {"risk_level": "low", "risk_score": 0, "signals": []} if {
  input.entity.owner_identity_id != 0
}`

	registry, err := LoadPolicyPacks([]PolicyPack{packA, packB})
	if err != nil {
		t.Fatalf("LoadPolicyPacks() error = %v", err)
	}

	result, err := registry.EvaluateSaaS(SaaSInput{OwnerIdentityID: 0})
	if err != nil {
		t.Fatalf("EvaluateSaaS() error = %v", err)
	}
	if result.RiskScore != 12 {
		t.Fatalf("RiskScore = %d, want 12; result=%+v", result.RiskScore, result)
	}
	if len(result.Signals) != 2 {
		t.Fatalf("len(Signals) = %d, want 2; signals=%+v", len(result.Signals), result.Signals)
	}
	if !sameStringSet(signalIDs(result.Signals), []string{"owner_a", "owner_b"}) {
		t.Fatalf("signal IDs = %v, want owner_a and owner_b", signalIDs(result.Signals))
	}
}

func TestEvaluateSaaSUsesCatalogAndConfiguredFields(t *testing.T) {
	t.Parallel()

	pack := testPolicyPack("global", DomainSaaS, "saas_app_risk_input.v1")
	pack.Policy.Package = "opensspm.entity.configured_fields"
	pack.Policy.Query = "data.opensspm.entity.configured_fields.result"
	pack.Policy.Rego = `package opensspm.entity.configured_fields

configured_high_finance if {
  input.entity.source_kind == "aws"
  input.entity.category == "finance"
  input.entity.configured_business_criticality == "high"
  input.entity.configured_data_classification == "restricted"
}

result := {
  "risk_level": "medium",
  "risk_score": 35,
  "signals": [{"id": "configured_high_finance", "severity": "high", "title": "Finance app has configured high criticality and restricted data"}],
} if { configured_high_finance }

result := {"risk_level": "low", "risk_score": 0, "signals": []} if {
  not configured_high_finance
}`

	registry, err := LoadPolicyPacks([]PolicyPack{pack})
	if err != nil {
		t.Fatalf("LoadPolicyPacks() error = %v", err)
	}

	result, err := registry.EvaluateSaaS(SaaSInput{
		SourceKind:                    "aws_identity_center",
		Category:                      " FINANCE ",
		ConfiguredBusinessCriticality: " HIGH ",
		ConfiguredDataClassification:  " RESTRICTED ",
	})
	if err != nil {
		t.Fatalf("EvaluateSaaS() error = %v", err)
	}
	if result.RiskScore != 35 || result.RiskLevel != SeverityMedium {
		t.Fatalf("result = %+v, want score 35 and medium risk", result)
	}
	if !sameStringSet(signalIDs(result.Signals), []string{"configured_high_finance"}) {
		t.Fatalf("signal IDs = %v, want configured_high_finance", signalIDs(result.Signals))
	}
}

type saasGoldenCase struct {
	name                             string
	input                            SaaSInput
	wantScore                        int
	wantLevel                        string
	wantBusinessCriticality          string
	wantDataClassification           string
	wantEffectiveBusinessCriticality string
	wantEffectiveDataClassification  string
	wantSignalIDs                    []string
}

func saasGoldenCases() []saasGoldenCase {
	return []saasGoldenCase{
		{
			name: "unmanaged critical high usage privileged app",
			input: SaaSInput{
				Actors30d:          250,
				HasPrivilegedScope: true,
				ManagedState:       "unmanaged",
			},
			wantScore:                        100,
			wantLevel:                        SeverityCritical,
			wantBusinessCriticality:          "critical",
			wantDataClassification:           "restricted",
			wantEffectiveBusinessCriticality: "critical",
			wantEffectiveDataClassification:  "restricted",
			wantSignalIDs: []string{
				"unmanaged_app",
				"privileged_scopes",
				"missing_owner",
				"high_actor_count",
				"unmanaged_high_business_app",
				"unmanaged_sensitive_data_app",
			},
		},
		{
			name: "unmanaged github app without owner",
			input: SaaSInput{
				VendorName:   "GitHub",
				ManagedState: "unmanaged",
			},
			wantScore:                        80,
			wantLevel:                        SeverityCritical,
			wantBusinessCriticality:          "low",
			wantDataClassification:           "internal",
			wantEffectiveBusinessCriticality: "low",
			wantEffectiveDataClassification:  "internal",
			wantSignalIDs: []string{
				"unmanaged_app",
				"missing_owner",
				"github_missing_owner",
			},
		},
		{
			name: "stale connector binding",
			input: SaaSInput{
				Actors30d:       3,
				ManagedState:    "unmanaged",
				ManagedReason:   "stale_sync",
				OwnerIdentityID: 42,
			},
			wantScore:                        45,
			wantLevel:                        SeverityMedium,
			wantBusinessCriticality:          "low",
			wantDataClassification:           "internal",
			wantEffectiveBusinessCriticality: "low",
			wantEffectiveDataClassification:  "internal",
			wantSignalIDs:                    []string{"unmanaged_app"},
		},
		{
			name: "unmanaged high usage app",
			input: SaaSInput{
				Actors30d:       60,
				ManagedState:    "unmanaged",
				OwnerIdentityID: 42,
			},
			wantScore:                        65,
			wantLevel:                        SeverityHigh,
			wantBusinessCriticality:          "high",
			wantDataClassification:           "internal",
			wantEffectiveBusinessCriticality: "high",
			wantEffectiveDataClassification:  "internal",
			wantSignalIDs: []string{
				"unmanaged_app",
				"high_actor_count",
				"unmanaged_high_business_app",
			},
		},
		{
			name: "unmanaged confidential app",
			input: SaaSInput{
				HasConfidentialScope: true,
				ManagedState:         "unmanaged",
				OwnerIdentityID:      42,
			},
			wantScore:                        50,
			wantLevel:                        SeverityMedium,
			wantBusinessCriticality:          "low",
			wantDataClassification:           "confidential",
			wantEffectiveBusinessCriticality: "low",
			wantEffectiveDataClassification:  "confidential",
			wantSignalIDs: []string{
				"unmanaged_app",
				"unmanaged_sensitive_data_app",
			},
		},
		{
			name: "managed app with privileged scope",
			input: SaaSInput{
				HasPrivilegedScope: true,
				ManagedState:       "managed",
				OwnerIdentityID:    42,
			},
			wantScore:                        20,
			wantLevel:                        SeverityLow,
			wantBusinessCriticality:          "high",
			wantDataClassification:           "restricted",
			wantEffectiveBusinessCriticality: "high",
			wantEffectiveDataClassification:  "restricted",
			wantSignalIDs:                    []string{"privileged_scopes"},
		},
		{
			name: "github missing owner matches app override by domain",
			input: SaaSInput{
				CanonicalKey:    "domain:github.com",
				PrimaryDomain:   "github.com",
				ManagedState:    "managed",
				OwnerIdentityID: 0,
			},
			wantScore:                        35,
			wantLevel:                        SeverityMedium,
			wantBusinessCriticality:          "low",
			wantDataClassification:           "internal",
			wantEffectiveBusinessCriticality: "low",
			wantEffectiveDataClassification:  "internal",
			wantSignalIDs: []string{
				"missing_owner",
				"github_missing_owner",
			},
		},
		{
			name: "github missing owner matches app override by vendor",
			input: SaaSInput{
				CanonicalKey:    "okta_app:acme.okta.com:00ogithub",
				VendorName:      "GitHub",
				ManagedState:    "managed",
				OwnerIdentityID: 0,
			},
			wantScore:                        35,
			wantLevel:                        SeverityMedium,
			wantBusinessCriticality:          "low",
			wantDataClassification:           "internal",
			wantEffectiveBusinessCriticality: "low",
			wantEffectiveDataClassification:  "internal",
			wantSignalIDs: []string{
				"missing_owner",
				"github_missing_owner",
			},
		},
		{
			name: "github domain and vendor do not double score app override",
			input: SaaSInput{
				CanonicalKey:    "domain:github.com",
				PrimaryDomain:   "github.com",
				VendorName:      "GitHub",
				ManagedState:    "managed",
				OwnerIdentityID: 0,
			},
			wantScore:                        35,
			wantLevel:                        SeverityMedium,
			wantBusinessCriticality:          "low",
			wantDataClassification:           "internal",
			wantEffectiveBusinessCriticality: "low",
			wantEffectiveDataClassification:  "internal",
			wantSignalIDs: []string{
				"missing_owner",
				"github_missing_owner",
			},
		},
		{
			name: "category selectors are dormant until app catalog exists",
			input: SaaSInput{
				Category:        "finance",
				ManagedState:    "unmanaged",
				OwnerIdentityID: 42,
			},
			wantScore:                        45,
			wantLevel:                        SeverityMedium,
			wantBusinessCriticality:          "low",
			wantDataClassification:           "internal",
			wantEffectiveBusinessCriticality: "low",
			wantEffectiveDataClassification:  "internal",
			wantSignalIDs: []string{
				"unmanaged_app",
			},
		},
		{
			name: "github policy does not lower critical usage suggestion",
			input: SaaSInput{
				CanonicalKey:    "domain:github.com",
				PrimaryDomain:   "github.com",
				Actors30d:       250,
				ManagedState:    "managed",
				OwnerIdentityID: 42,
			},
			wantScore:                        10,
			wantLevel:                        SeverityLow,
			wantBusinessCriticality:          "critical",
			wantDataClassification:           "internal",
			wantEffectiveBusinessCriticality: "critical",
			wantEffectiveDataClassification:  "internal",
			wantSignalIDs:                    []string{"high_actor_count"},
		},
		{
			name: "governance override lowers effective criticality",
			input: SaaSInput{
				Actors30d:                     250,
				ManagedState:                  "unmanaged",
				OwnerIdentityID:               42,
				ConfiguredBusinessCriticality: "low",
			},
			wantScore:                        55,
			wantLevel:                        SeverityMedium,
			wantBusinessCriticality:          "critical",
			wantDataClassification:           "internal",
			wantEffectiveBusinessCriticality: "low",
			wantEffectiveDataClassification:  "internal",
			wantSignalIDs: []string{
				"unmanaged_app",
				"high_actor_count",
			},
		},
		{
			name: "managed app with owner",
			input: SaaSInput{
				Actors30d:       5,
				ManagedState:    "managed",
				OwnerIdentityID: 42,
			},
			wantScore:                        0,
			wantLevel:                        SeverityLow,
			wantBusinessCriticality:          "low",
			wantDataClassification:           "internal",
			wantEffectiveBusinessCriticality: "low",
			wantEffectiveDataClassification:  "internal",
		},
	}
}
