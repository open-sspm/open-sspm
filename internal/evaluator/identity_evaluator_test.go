package evaluator

import (
	"testing"
	"time"
)

func TestEvaluateIdentityGoldenCases(t *testing.T) {
	t.Parallel()

	registry, err := LoadBuiltin()
	if err != nil {
		t.Fatalf("LoadBuiltin() error = %v", err)
	}

	for _, tc := range identityGoldenCases() {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			result, err := registry.EvaluateIdentity(tc.input)
			if err != nil {
				t.Fatalf("EvaluateIdentity() error = %v", err)
			}
			if result.RiskLevel != tc.wantLevel {
				t.Fatalf("RiskLevel = %q, want %q; signals=%+v", result.RiskLevel, tc.wantLevel, result.Signals)
			}
			if result.RiskRank != SeverityRank(tc.wantLevel) {
				t.Fatalf("RiskRank = %d, want %d", result.RiskRank, SeverityRank(tc.wantLevel))
			}
			if result.RiskReasonCount != tc.wantReasonCount {
				t.Fatalf("RiskReasonCount = %d, want %d; signals=%+v", result.RiskReasonCount, tc.wantReasonCount, result.Signals)
			}
			if len(result.PolicyPacks) != 1 || result.PolicyPacks[0].ID != "builtin.identity.risk" || result.PolicyPacks[0].Version == "" {
				t.Fatalf("PolicyPacks = %+v, want builtin identity pack metadata", result.PolicyPacks)
			}

			gotSignalIDs := make([]string, 0, len(result.Signals))
			for _, signal := range result.Signals {
				gotSignalIDs = append(gotSignalIDs, signal.ID)
				if signal.Domain != DomainIdentity {
					t.Fatalf("signal domain = %q, want identity", signal.Domain)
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

func TestEvaluateIdentityAggregatesMultipleRegoPacks(t *testing.T) {
	t.Parallel()

	packA := testPolicyPack("a", DomainIdentity, "identity_risk_input.v1")
	packA.Policy.Package = "opensspm.entity.identity_a"
	packA.Policy.Query = "data.opensspm.entity.identity_a.result"
	packA.Policy.Rego = `package opensspm.entity.identity_a

result := {
  "risk_level": "high",
  "signals": [{"id": "owner_a", "severity": "high", "title": "Owner signal A"}],
}`

	packB := testPolicyPack("b", DomainIdentity, "identity_risk_input.v1")
	packB.Policy.Package = "opensspm.entity.identity_b"
	packB.Policy.Query = "data.opensspm.entity.identity_b.result"
	packB.Policy.Rego = `package opensspm.entity.identity_b

result := {
  "risk_level": "medium",
  "signals": [{"id": "owner_b", "severity": "medium", "title": "Owner signal B"}],
}`

	registry, err := LoadPolicyPacks([]PolicyPack{packA, packB})
	if err != nil {
		t.Fatalf("LoadPolicyPacks() error = %v", err)
	}

	result, err := registry.EvaluateIdentity(IdentityInput{})
	if err != nil {
		t.Fatalf("EvaluateIdentity() error = %v", err)
	}
	if result.RiskLevel != SeverityHigh || result.RiskReasonCount != 2 {
		t.Fatalf("result = %+v, want high with two reasons", result)
	}
	if !sameStringSet(signalIDs(result.Signals), []string{"owner_a", "owner_b"}) {
		t.Fatalf("signal IDs = %v, want owner_a and owner_b", signalIDs(result.Signals))
	}
}

type identityGoldenCase struct {
	name            string
	input           IdentityInput
	wantLevel       string
	wantReasonCount int
	wantSignalIDs   []string
}

func identityGoldenCases() []identityGoldenCase {
	base := IdentityInput{
		IdentityID:        42,
		PrincipalRef:      "identity-42",
		PrincipalType:     "service",
		SourceKind:        "entra",
		SourceName:        "tenant-1",
		DisplayName:       "svc-deploy",
		PrimaryEmail:      "svc-deploy@example.com",
		OwnerPresence:     "owned",
		GovernanceState:   "reviewed",
		LinkedAssetsCount: 1,
	}
	with := func(mutator func(*IdentityInput)) IdentityInput {
		input := base
		mutator(&input)
		return input
	}

	return []identityGoldenCase{
		{
			name: "critical linked credential",
			input: with(func(input *IdentityInput) {
				input.LinkedCredentialsCount = 1
				input.HasCriticalCredential = true
			}),
			wantLevel:       SeverityCritical,
			wantReasonCount: 1,
			wantSignalIDs:   []string{"linked_critical_credential"},
		},
		{
			name: "critical linked credential with aggregate high flag",
			input: with(func(input *IdentityInput) {
				input.LinkedCredentialsCount = 1
				input.HasCriticalCredential = true
				input.HasHighRiskCredential = true
			}),
			wantLevel:       SeverityCritical,
			wantReasonCount: 1,
			wantSignalIDs:   []string{"linked_critical_credential"},
		},
		{
			name: "unknown owner",
			input: with(func(input *IdentityInput) {
				input.OwnerPresence = "unknown"
			}),
			wantLevel:       SeverityHigh,
			wantReasonCount: 1,
			wantSignalIDs:   []string{"missing_accountable_owner"},
		},
		{
			name: "high risk linked credential",
			input: with(func(input *IdentityInput) {
				input.LinkedCredentialsCount = 1
				input.HasHighRiskCredential = true
			}),
			wantLevel:       SeverityHigh,
			wantReasonCount: 1,
			wantSignalIDs:   []string{"linked_high_risk_credential"},
		},
		{
			name: "expired linked credential",
			input: with(func(input *IdentityInput) {
				input.LinkedCredentialsCount = 1
				input.HasExpiredCredential = true
			}),
			wantLevel:       SeverityHigh,
			wantReasonCount: 1,
			wantSignalIDs:   []string{"linked_expired_credential"},
		},
		{
			name: "unreviewed high risk credential",
			input: with(func(input *IdentityInput) {
				input.GovernanceState = "unreviewed"
				input.LinkedCredentialsCount = 1
				input.HasHighRiskCredential = true
			}),
			wantLevel:       SeverityHigh,
			wantReasonCount: 2,
			wantSignalIDs:   []string{"linked_high_risk_credential", "unreviewed_risky_principal"},
		},
		{
			name: "unreviewed expiring evidence is high",
			input: with(func(input *IdentityInput) {
				input.GovernanceState = "unreviewed"
				input.LinkedCredentialsCount = 1
				input.HasExpiringCredential = true
			}),
			wantLevel:       SeverityHigh,
			wantReasonCount: 2,
			wantSignalIDs:   []string{"unreviewed_risky_principal", "stale_or_unused_evidence"},
		},
		{
			name: "unreviewed unused evidence is high",
			input: with(func(input *IdentityInput) {
				input.GovernanceState = "unreviewed"
				input.LinkedCredentialsCount = 1
				input.HasUnusedCredential = true
			}),
			wantLevel:       SeverityHigh,
			wantReasonCount: 2,
			wantSignalIDs:   []string{"unreviewed_risky_principal", "stale_or_unused_evidence"},
		},
		{
			name: "reviewed expiring evidence is medium",
			input: with(func(input *IdentityInput) {
				input.LinkedCredentialsCount = 1
				input.HasExpiringCredential = true
			}),
			wantLevel:       SeverityMedium,
			wantReasonCount: 1,
			wantSignalIDs:   []string{"stale_or_unused_evidence"},
		},
		{
			name: "reviewed unused evidence is medium",
			input: with(func(input *IdentityInput) {
				input.LinkedCredentialsCount = 1
				input.HasUnusedCredential = true
			}),
			wantLevel:       SeverityMedium,
			wantReasonCount: 1,
			wantSignalIDs:   []string{"stale_or_unused_evidence"},
		},
		{
			name: "reviewed stale evidence is medium",
			input: with(func(input *IdentityInput) {
				input.HasStaleEvidence = true
			}),
			wantLevel:       SeverityMedium,
			wantReasonCount: 1,
			wantSignalIDs:   []string{"stale_or_unused_evidence"},
		},
		{
			name: "in review expiring evidence remains medium",
			input: with(func(input *IdentityInput) {
				input.GovernanceState = "in_review"
				input.LinkedCredentialsCount = 1
				input.HasExpiringCredential = true
			}),
			wantLevel:       SeverityMedium,
			wantReasonCount: 1,
			wantSignalIDs:   []string{"stale_or_unused_evidence"},
		},
		{
			name:            "low risk owned principal",
			input:           base,
			wantLevel:       SeverityLow,
			wantReasonCount: 0,
			wantSignalIDs:   nil,
		},
		{
			name: "normalizes whitespace and case in input",
			input: IdentityInput{
				PrincipalType:        " SERVICE ",
				SourceKind:           " ENTRA ",
				SourceName:           " Tenant ",
				PrimaryEmail:         " SVC@example.COM ",
				LastSeenAt:           timePtr(time.Date(2026, 4, 25, 12, 0, 0, 0, time.UTC)),
				OwnerPresence:        " UNKNOWN ",
				GovernanceState:      " REVIEWED ",
				CredentialSignals:    []string{" Linked_Expired_Credential "},
				HasExpiredCredential: true,
			},
			wantLevel:       SeverityHigh,
			wantReasonCount: 2,
			wantSignalIDs:   []string{"missing_accountable_owner", "linked_expired_credential"},
		},
	}
}

func signalIDs(signals []RiskSignal) []string {
	ids := make([]string, 0, len(signals))
	for _, signal := range signals {
		ids = append(ids, signal.ID)
	}
	return ids
}

func TestNormalizeIdentityInputDoesNotMutateCallerCredentialSignals(t *testing.T) {
	t.Parallel()

	orig := []string{" Linked_Expired_Credential ", " HIGH_RISK "}
	got := normalizeIdentityInput(IdentityInput{CredentialSignals: orig})
	if got.CredentialSignals[0] != "linked_expired_credential" || got.CredentialSignals[1] != "high_risk" {
		t.Fatalf("normalized signals = %#v", got.CredentialSignals)
	}
	if orig[0] != " Linked_Expired_Credential " || orig[1] != " HIGH_RISK " {
		t.Fatalf("caller slice mutated in place: %#v", orig)
	}
}
