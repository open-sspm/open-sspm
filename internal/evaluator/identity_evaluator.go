package evaluator

import (
	"errors"
	"strings"
	"time"

	"github.com/open-policy-agent/opa/v1/ast"
)

var (
	astKeyIdentityID             = ast.StringTerm("identity_id")
	astKeyPrincipalRef           = ast.StringTerm("principal_ref")
	astKeyPrincipalType          = ast.StringTerm("principal_type")
	astKeyPrimaryEmail           = ast.StringTerm("primary_email")
	astKeyLastSeenAt             = ast.StringTerm("last_seen_at")
	astKeyOwnerPresence          = ast.StringTerm("owner_presence")
	astKeyLinkedAssetsCount      = ast.StringTerm("linked_assets_count")
	astKeyLinkedCredentialsCount = ast.StringTerm("linked_credentials_count")
	astKeyCredentialSignals      = ast.StringTerm("credential_signals")
	astKeyHasCriticalCredential  = ast.StringTerm("has_critical_credential")
	astKeyHasHighRiskCredential  = ast.StringTerm("has_high_risk_credential")
	astKeyHasExpiredCredential   = ast.StringTerm("has_expired_credential")
	astKeyHasExpiringCredential  = ast.StringTerm("has_expiring_credential")
	astKeyHasUnusedCredential    = ast.StringTerm("has_unused_credential")
	astKeyHasStaleEvidence       = ast.StringTerm("has_stale_evidence")
	astTermEmptyArray            = ast.ArrayTerm()
)

type IdentityInput struct {
	IdentityID             int64
	PrincipalRef           string
	PrincipalType          string
	SourceKind             string
	SourceName             string
	DisplayName            string
	PrimaryEmail           string
	LastSeenAt             *time.Time
	OwnerPresence          string
	GovernanceState        string
	LinkedAssetsCount      int64
	LinkedCredentialsCount int64
	CredentialSignals      []string
	HasCriticalCredential  bool
	HasHighRiskCredential  bool
	HasExpiredCredential   bool
	HasExpiringCredential  bool
	HasUnusedCredential    bool
	HasStaleEvidence       bool
}

type IdentityResult struct {
	RiskLevel       string
	RiskRank        int
	RiskReasonCount int
	PolicyPacks     []PolicyPackRef
	Signals         []RiskSignal
}

func (r *Registry) EvaluateIdentity(input IdentityInput) (IdentityResult, error) {
	if r == nil {
		return IdentityResult{}, errors.New("policy registry is nil")
	}

	input = normalizeIdentityInput(input)
	packs := r.packsFor(DomainIdentity, "identity_risk_input.v1")
	if len(packs) == 0 {
		return IdentityResult{}, errors.New("identity policy pack not found")
	}

	entityTerm := identityEntityAST(input)
	result := IdentityResult{
		RiskLevel: SeverityLow,
		Signals:   make([]RiskSignal, 0, 6),
	}
	for _, pack := range packs {
		evaluated, err := evaluateEntityPolicyPackAST(pack, entityTerm)
		if err != nil {
			return IdentityResult{}, err
		}
		result.PolicyPacks = appendPolicyPackRef(result.PolicyPacks, pack.Policy.Metadata)
		result.Signals = appendEntitySignals(result.Signals, DomainIdentity, pack.Policy.Metadata, evaluated.Signals)
		if level := NormalizeSeverity(evaluated.RiskLevel); level != "" {
			result.RiskLevel = MaxSeverity(result.RiskLevel, level)
		}
	}
	if fromSignals := maxSignalSeverity(result.Signals); fromSignals != "" {
		result.RiskLevel = MaxSeverity(result.RiskLevel, fromSignals)
	}
	result.RiskReasonCount = len(result.Signals)
	result.RiskRank = SeverityRank(result.RiskLevel)
	return result, nil
}

func normalizeIdentityInput(input IdentityInput) IdentityInput {
	input.PrincipalRef = strings.TrimSpace(input.PrincipalRef)
	input.PrincipalType = strings.ToLower(strings.TrimSpace(input.PrincipalType))
	input.SourceKind = strings.ToLower(strings.TrimSpace(input.SourceKind))
	input.SourceName = strings.TrimSpace(input.SourceName)
	input.DisplayName = strings.TrimSpace(input.DisplayName)
	input.PrimaryEmail = strings.ToLower(strings.TrimSpace(input.PrimaryEmail))
	input.LastSeenAt = normalizeTimePtr(input.LastSeenAt)
	input.OwnerPresence = strings.ToLower(strings.TrimSpace(input.OwnerPresence))
	if input.OwnerPresence == "" {
		input.OwnerPresence = "unknown"
	}
	input.GovernanceState = strings.ToLower(strings.TrimSpace(input.GovernanceState))
	if input.GovernanceState == "" {
		input.GovernanceState = "unreviewed"
	}
	if len(input.CredentialSignals) > 0 {
		signals := make([]string, len(input.CredentialSignals))
		for i, sig := range input.CredentialSignals {
			signals[i] = strings.ToLower(strings.TrimSpace(sig))
		}
		input.CredentialSignals = signals
	}
	return input
}

func identityEntityAST(input IdentityInput) *ast.Term {
	signalsTerm := astTermEmptyArray
	if len(input.CredentialSignals) > 0 {
		elems := make([]*ast.Term, len(input.CredentialSignals))
		for i, sig := range input.CredentialSignals {
			elems[i] = ast.StringTerm(sig)
		}
		signalsTerm = ast.ArrayTerm(elems...)
	}
	return ast.NewTerm(ast.NewObject(
		[2]*ast.Term{astKeyIdentityID, astInt64Term(input.IdentityID)},
		[2]*ast.Term{astKeyPrincipalRef, ast.StringTerm(input.PrincipalRef)},
		[2]*ast.Term{astKeyPrincipalType, ast.StringTerm(input.PrincipalType)},
		[2]*ast.Term{astKeySourceKind, ast.StringTerm(input.SourceKind)},
		[2]*ast.Term{astKeySourceName, ast.StringTerm(input.SourceName)},
		[2]*ast.Term{astKeyDisplayName, ast.StringTerm(input.DisplayName)},
		[2]*ast.Term{astKeyPrimaryEmail, ast.StringTerm(input.PrimaryEmail)},
		[2]*ast.Term{astKeyLastSeenAt, nullableTimeTerm(input.LastSeenAt)},
		[2]*ast.Term{astKeyOwnerPresence, ast.StringTerm(input.OwnerPresence)},
		[2]*ast.Term{astKeyGovernanceState, ast.StringTerm(input.GovernanceState)},
		[2]*ast.Term{astKeyLinkedAssetsCount, astInt64Term(input.LinkedAssetsCount)},
		[2]*ast.Term{astKeyLinkedCredentialsCount, astInt64Term(input.LinkedCredentialsCount)},
		[2]*ast.Term{astKeyCredentialSignals, signalsTerm},
		[2]*ast.Term{astKeyHasCriticalCredential, astBoolTerm(input.HasCriticalCredential)},
		[2]*ast.Term{astKeyHasHighRiskCredential, astBoolTerm(input.HasHighRiskCredential)},
		[2]*ast.Term{astKeyHasExpiredCredential, astBoolTerm(input.HasExpiredCredential)},
		[2]*ast.Term{astKeyHasExpiringCredential, astBoolTerm(input.HasExpiringCredential)},
		[2]*ast.Term{astKeyHasUnusedCredential, astBoolTerm(input.HasUnusedCredential)},
		[2]*ast.Term{astKeyHasStaleEvidence, astBoolTerm(input.HasStaleEvidence)},
	))
}
