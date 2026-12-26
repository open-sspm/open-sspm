package datasets

import (
	"context"
	"errors"
	"testing"

	runtimev2 "github.com/open-sspm/open-sspm-spec/gen/go/opensspm/runtime/v2"
	"github.com/open-sspm/open-sspm/internal/connectors/oktaapi"
)

type stubOktaClient struct {
	listPoliciesErr error
	policies        []oktaapi.Policy
}

func (s stubOktaClient) ListPolicies(ctx context.Context, policyType string) ([]oktaapi.Policy, error) {
	if s.listPoliciesErr != nil {
		return nil, s.listPoliciesErr
	}
	return s.policies, nil
}
func (s stubOktaClient) ListOktaSignOnPolicyRules(ctx context.Context, policyID string) ([]oktaapi.SignOnPolicyRule, error) {
	return nil, errors.New("unexpected call")
}
func (s stubOktaClient) ListAccessPolicyRules(ctx context.Context, policyID string) ([]oktaapi.AccessPolicyRule, error) {
	return nil, errors.New("unexpected call")
}
func (s stubOktaClient) ListPasswordPolicies(ctx context.Context) ([]oktaapi.PasswordPolicy, error) {
	return nil, errors.New("unexpected call")
}
func (s stubOktaClient) ListAuthenticators(ctx context.Context) ([]oktaapi.Authenticator, error) {
	return nil, errors.New("unexpected call")
}
func (s stubOktaClient) GetAdminConsoleSettings(ctx context.Context) (oktaapi.AdminConsoleSettings, error) {
	return oktaapi.AdminConsoleSettings{}, errors.New("unexpected call")
}

func TestRouterProviderMissingProvider(t *testing.T) {
	p := RouterProvider{}
	res := p.GetDataset(context.Background(), runtimev2.DatasetRef{Dataset: "okta:apps", Version: 1})
	if res.Error == nil {
		t.Fatalf("expected error, got nil")
	}
	if res.Error.Kind != runtimev2.DatasetErrorKind_MISSING_DATASET {
		t.Fatalf("expected missing_dataset, got %q", res.Error.Kind)
	}
}

func TestOktaProviderPermissionDeniedIsCategorized(t *testing.T) {
	p := &OktaProvider{
		Client: stubOktaClient{listPoliciesErr: &oktaapi.APIError{StatusCode: 403, Status: "403 Forbidden", Summary: "nope"}},
	}
	res := p.GetDataset(context.Background(), runtimev2.DatasetRef{Dataset: "okta:policies/sign-on", Version: 1})
	if res.Error == nil {
		t.Fatalf("expected error, got nil")
	}
	if res.Error.Kind != runtimev2.DatasetErrorKind_PERMISSION_DENIED {
		t.Fatalf("expected permission_denied, got %q", res.Error.Kind)
	}
}

func TestNormalizedProviderRejectsUnsupportedVersion(t *testing.T) {
	p := &NormalizedProvider{}
	res := p.GetDataset(context.Background(), runtimev2.DatasetRef{Dataset: "normalized:identities", Version: 9999})
	if res.Error == nil {
		t.Fatalf("expected error, got nil")
	}
	if res.Error.Kind != runtimev2.DatasetErrorKind_MISSING_DATASET {
		t.Fatalf("expected missing_dataset, got %q", res.Error.Kind)
	}
}

func TestAccessPolicyRequiresMFA(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		method    oktaapi.AccessPolicyRuleVerificationMethod
		wantMFA   bool
		wantKnown bool
	}{
		{
			name:      "assurance 2FA requires MFA",
			method:    oktaapi.AccessPolicyRuleVerificationMethod{Type: "ASSURANCE", FactorMode: "2FA"},
			wantMFA:   true,
			wantKnown: true,
		},
		{
			name:      "assurance 1FA does not require MFA",
			method:    oktaapi.AccessPolicyRuleVerificationMethod{Type: "ASSURANCE", FactorMode: "1FA"},
			wantMFA:   false,
			wantKnown: true,
		},
		{
			name:      "assurance ANY does not require MFA",
			method:    oktaapi.AccessPolicyRuleVerificationMethod{Type: "ASSURANCE", FactorMode: "ANY"},
			wantMFA:   false,
			wantKnown: true,
		},
		{
			name: "auth method chain single step does not require MFA",
			method: oktaapi.AccessPolicyRuleVerificationMethod{
				Type: "AUTH_METHOD_CHAIN",
				Chains: []oktaapi.AuthenticationMethodChain{
					{AuthenticationMethods: []oktaapi.AuthenticationMethod{{Key: "okta_password", Method: "password"}}},
				},
			},
			wantMFA:   false,
			wantKnown: true,
		},
		{
			name: "auth method chain two steps requires MFA",
			method: oktaapi.AccessPolicyRuleVerificationMethod{
				Type: "AUTH_METHOD_CHAIN",
				Chains: []oktaapi.AuthenticationMethodChain{
					{
						AuthenticationMethods: []oktaapi.AuthenticationMethod{{Key: "okta_password", Method: "password"}},
						Next: []oktaapi.AuthenticationMethodChain{
							{AuthenticationMethods: []oktaapi.AuthenticationMethod{{Key: "webauthn", Method: "webauthn"}}},
						},
					},
				},
			},
			wantMFA:   true,
			wantKnown: true,
		},
		{
			name: "auth method chain with one 1-step fallback chain does not require MFA",
			method: oktaapi.AccessPolicyRuleVerificationMethod{
				Type: "AUTH_METHOD_CHAIN",
				Chains: []oktaapi.AuthenticationMethodChain{
					{
						AuthenticationMethods: []oktaapi.AuthenticationMethod{{Key: "okta_password", Method: "password"}},
						Next: []oktaapi.AuthenticationMethodChain{
							{AuthenticationMethods: []oktaapi.AuthenticationMethod{{Key: "webauthn", Method: "webauthn"}}},
						},
					},
					{
						AuthenticationMethods: []oktaapi.AuthenticationMethod{{Key: "okta_password", Method: "password"}},
					},
				},
			},
			wantMFA:   false,
			wantKnown: true,
		},
		{
			name: "auth method chain with empty next methods does not require MFA",
			method: oktaapi.AccessPolicyRuleVerificationMethod{
				Type: "AUTH_METHOD_CHAIN",
				Chains: []oktaapi.AuthenticationMethodChain{
					{
						AuthenticationMethods: []oktaapi.AuthenticationMethod{{Key: "okta_password", Method: "password"}},
						Next:                  []oktaapi.AuthenticationMethodChain{{}},
					},
				},
			},
			wantMFA:   false,
			wantKnown: true,
		},
		{
			name: "auth method chain single-step passwordless passkey with userVerification REQUIRED requires MFA",
			method: oktaapi.AccessPolicyRuleVerificationMethod{
				Type: "AUTH_METHOD_CHAIN",
				Chains: []oktaapi.AuthenticationMethodChain{
					{
						AuthenticationMethods: []oktaapi.AuthenticationMethod{
							{Key: "webauthn", Method: "webauthn", UserVerification: "REQUIRED"},
							{Key: "okta_verify_fastpass", Method: "signed_nonce", UserVerification: "REQUIRED"},
						},
					},
				},
			},
			wantMFA:   true,
			wantKnown: true,
		},
		{
			name: "auth method chain single-step possession without userVerification REQUIRED does not require MFA",
			method: oktaapi.AccessPolicyRuleVerificationMethod{
				Type: "AUTH_METHOD_CHAIN",
				Chains: []oktaapi.AuthenticationMethodChain{
					{
						AuthenticationMethods: []oktaapi.AuthenticationMethod{
							{Key: "webauthn", Method: "webauthn", UserVerification: "OPTIONAL"},
						},
					},
				},
			},
			wantMFA:   false,
			wantKnown: true,
		},
		{
			name: "auth method chain two knowledge steps does not require MFA",
			method: oktaapi.AccessPolicyRuleVerificationMethod{
				Type: "AUTH_METHOD_CHAIN",
				Chains: []oktaapi.AuthenticationMethodChain{
					{
						AuthenticationMethods: []oktaapi.AuthenticationMethod{{Key: "okta_password", Method: "password"}},
						Next: []oktaapi.AuthenticationMethodChain{
							{AuthenticationMethods: []oktaapi.AuthenticationMethod{{Key: "security_question", Method: "security_question"}}},
						},
					},
				},
			},
			wantMFA:   false,
			wantKnown: true,
		},
		{
			name: "auth method chain tac then webauthn requires MFA",
			method: oktaapi.AccessPolicyRuleVerificationMethod{
				Type: "AUTH_METHOD_CHAIN",
				Chains: []oktaapi.AuthenticationMethodChain{
					{
						AuthenticationMethods: []oktaapi.AuthenticationMethod{{Key: "tac", Method: "tac"}},
						Next: []oktaapi.AuthenticationMethodChain{
							{AuthenticationMethods: []oktaapi.AuthenticationMethod{{Key: "webauthn", Method: "webauthn"}}},
						},
					},
				},
			},
			wantMFA:   true,
			wantKnown: true,
		},
		{
			name: "auth method chain password then tac does not require MFA",
			method: oktaapi.AccessPolicyRuleVerificationMethod{
				Type: "AUTH_METHOD_CHAIN",
				Chains: []oktaapi.AuthenticationMethodChain{
					{
						AuthenticationMethods: []oktaapi.AuthenticationMethod{{Key: "okta_password", Method: "password"}},
						Next: []oktaapi.AuthenticationMethodChain{
							{AuthenticationMethods: []oktaapi.AuthenticationMethod{{Key: "tac", Method: "tac"}}},
						},
					},
				},
			},
			wantMFA:   false,
			wantKnown: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			gotMFA, gotKnown := accessPolicyRequiresMFA(tt.method)
			if gotMFA != tt.wantMFA || gotKnown != tt.wantKnown {
				t.Fatalf("accessPolicyRequiresMFA() = (%v, %v), want (%v, %v)", gotMFA, gotKnown, tt.wantMFA, tt.wantKnown)
			}
		})
	}
}

func TestAccessPolicyRequiresPhishingResistant(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		method    oktaapi.AccessPolicyRuleVerificationMethod
		wantPR    bool
		wantKnown bool
	}{
		{
			name: "assurance single REQUIRED constraint satisfies",
			method: oktaapi.AccessPolicyRuleVerificationMethod{
				Type: "ASSURANCE",
				Constraints: []oktaapi.AccessPolicyConstraint{
					{Possession: &oktaapi.AccessPolicyConstraintPossession{PhishingResistant: "REQUIRED"}},
				},
			},
			wantPR:    true,
			wantKnown: true,
		},
		{
			name: "assurance REQUIRED OR OPTIONAL constraint fails",
			method: oktaapi.AccessPolicyRuleVerificationMethod{
				Type: "ASSURANCE",
				Constraints: []oktaapi.AccessPolicyConstraint{
					{Possession: &oktaapi.AccessPolicyConstraintPossession{PhishingResistant: "REQUIRED"}},
					{Possession: &oktaapi.AccessPolicyConstraintPossession{PhishingResistant: "OPTIONAL"}},
				},
			},
			wantPR:    false,
			wantKnown: true,
		},
		{
			name: "assurance knowledge-only OR REQUIRED constraint fails",
			method: oktaapi.AccessPolicyRuleVerificationMethod{
				Type: "ASSURANCE",
				Constraints: []oktaapi.AccessPolicyConstraint{
					{Possession: nil},
					{Possession: &oktaapi.AccessPolicyConstraintPossession{PhishingResistant: "REQUIRED"}},
				},
			},
			wantPR:    false,
			wantKnown: true,
		},
		{
			name: "password then webauthn phishing-resistant REQUIRED satisfies",
			method: oktaapi.AccessPolicyRuleVerificationMethod{
				Type: "AUTH_METHOD_CHAIN",
				Chains: []oktaapi.AuthenticationMethodChain{
					{
						AuthenticationMethods: []oktaapi.AuthenticationMethod{{Key: "okta_password", Method: "password"}},
						Next: []oktaapi.AuthenticationMethodChain{
							{AuthenticationMethods: []oktaapi.AuthenticationMethod{{Key: "webauthn", Method: "webauthn", PhishingResistant: "REQUIRED"}}},
						},
					},
				},
			},
			wantPR:    true,
			wantKnown: true,
		},
		{
			name: "webauthn REQUIRED chain OR password-only chain fails",
			method: oktaapi.AccessPolicyRuleVerificationMethod{
				Type: "AUTH_METHOD_CHAIN",
				Chains: []oktaapi.AuthenticationMethodChain{
					{AuthenticationMethods: []oktaapi.AuthenticationMethod{{Key: "webauthn", Method: "webauthn", PhishingResistant: "REQUIRED"}}},
					{AuthenticationMethods: []oktaapi.AuthenticationMethod{{Key: "okta_password", Method: "password"}}},
				},
			},
			wantPR:    false,
			wantKnown: true,
		},
		{
			name: "step with mixed phishing-resistant and non-phishing-resistant methods without next fails",
			method: oktaapi.AccessPolicyRuleVerificationMethod{
				Type: "AUTH_METHOD_CHAIN",
				Chains: []oktaapi.AuthenticationMethodChain{
					{
						AuthenticationMethods: []oktaapi.AuthenticationMethod{
							{Key: "webauthn", Method: "webauthn", PhishingResistant: "REQUIRED"},
							{Key: "okta_verify_totp", Method: "otp", PhishingResistant: "OPTIONAL"},
						},
					},
				},
			},
			wantPR:    false,
			wantKnown: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			gotPR, gotKnown := accessPolicyRequiresPhishingResistant(tt.method)
			if gotPR != tt.wantPR || gotKnown != tt.wantKnown {
				t.Fatalf("accessPolicyRequiresPhishingResistant() = (%v, %v), want (%v, %v)", gotPR, gotKnown, tt.wantPR, tt.wantKnown)
			}
		})
	}
}

func TestLoadSignOnPoliciesSurfacesAmbiguityError(t *testing.T) {
	t.Parallel()

	pEmpty := &OktaProvider{Client: stubOktaClient{policies: nil}}
	rows, err := pEmpty.loadSignOnPolicies(context.Background())
	if err != nil {
		t.Fatalf("loadSignOnPolicies(empty) err = %v, want nil", err)
	}
	if len(rows) != 0 {
		t.Fatalf("loadSignOnPolicies(empty) rows = %d, want 0", len(rows))
	}

	pAmbiguous := &OktaProvider{Client: stubOktaClient{policies: []oktaapi.Policy{
		{ID: "p1", Name: "Policy A"},
		{ID: "p2", Name: "Policy B"},
	}}}
	if _, err := pAmbiguous.loadSignOnPolicies(context.Background()); err == nil {
		t.Fatalf("loadSignOnPolicies(ambiguous) err = nil, want ambiguity error")
	}
}
