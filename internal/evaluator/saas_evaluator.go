package evaluator

import (
	"errors"
	"strings"
	"time"

	"github.com/open-policy-agent/opa/v1/ast"
)

var (
	astKeyCanonicalKey                  = ast.StringTerm("canonical_key")
	astKeyDisplayName                   = ast.StringTerm("display_name")
	astKeyPrimaryDomain                 = ast.StringTerm("primary_domain")
	astKeyVendorName                    = ast.StringTerm("vendor_name")
	astKeyCategory                      = ast.StringTerm("category")
	astKeyActors30d                     = ast.StringTerm("actors_30d")
	astKeyHasPrivilegedScope            = ast.StringTerm("has_privileged_scope")
	astKeyHasConfidentialScope          = ast.StringTerm("has_confidential_scope")
	astKeyManagedState                  = ast.StringTerm("managed_state")
	astKeyManagedReason                 = ast.StringTerm("managed_reason")
	astKeyOwnerIdentityID               = ast.StringTerm("owner_identity_id")
	astKeyGovernanceState               = ast.StringTerm("governance_state")
	astKeyReviewDisposition             = ast.StringTerm("review_disposition")
	astKeyFollowUpDueDate               = ast.StringTerm("follow_up_due_date")
	astKeyConfiguredBusinessCriticality = ast.StringTerm("configured_business_criticality")
	astKeyConfiguredDataClassification  = ast.StringTerm("configured_data_classification")
	astKeyConnectorBindingConfigured    = ast.StringTerm("connector_binding_configured")
	astKeyConnectorBindingEnabled       = ast.StringTerm("connector_binding_enabled")
	astKeyConnectorBindingStale         = ast.StringTerm("connector_binding_stale")
	astKeyConnectorBindingHealthy       = ast.StringTerm("connector_binding_healthy")
)

type SaaSInput struct {
	CanonicalKey                  string
	DisplayName                   string
	PrimaryDomain                 string
	VendorName                    string
	SourceKind                    string
	SourceName                    string
	Category                      string
	Actors30d                     int64
	HasPrivilegedScope            bool
	HasConfidentialScope          bool
	ManagedState                  string
	ManagedReason                 string
	OwnerIdentityID               int64
	GovernanceState               string
	ReviewDisposition             string
	FollowUpDueDate               *time.Time
	ConfiguredBusinessCriticality string
	ConfiguredDataClassification  string
	ConnectorBindingConfigured    bool
	ConnectorBindingEnabled       bool
	ConnectorBindingStale         bool
	ConnectorBindingHealthy       bool
}

type SaaSResult struct {
	RiskScore                    int
	RiskLevel                    string
	RiskRank                     int
	SuggestedBusinessCriticality string
	SuggestedDataClassification  string
	EffectiveBusinessCriticality string
	EffectiveDataClassification  string
	PolicyPacks                  []PolicyPackRef
	Signals                      []RiskSignal
}

func (r *Registry) EvaluateSaaS(input SaaSInput) (SaaSResult, error) {
	if r == nil {
		return SaaSResult{}, errors.New("policy registry is nil")
	}

	input = normalizeSaaSInput(input)
	packs := r.packsFor(DomainSaaS, "saas_app_risk_input.v1")
	if len(packs) == 0 {
		return SaaSResult{}, errors.New("saas policy pack not found")
	}

	result := SaaSResult{
		Signals: make([]RiskSignal, 0, 6),
	}
	result.SuggestedBusinessCriticality = suggestedBusinessCriticality(input)
	result.SuggestedDataClassification = suggestedDataClassification(input)
	result.EffectiveBusinessCriticality = effectiveBusinessCriticality(input.ConfiguredBusinessCriticality, result.SuggestedBusinessCriticality)
	result.EffectiveDataClassification = effectiveDataClassification(input.ConfiguredDataClassification, result.SuggestedDataClassification)

	entityTerm := saasEntityAST(input)
	for _, pack := range packs {
		evaluated, err := evaluateEntityPolicyPackAST(pack, entityTerm)
		if err != nil {
			return SaaSResult{}, err
		}
		result.PolicyPacks = appendPolicyPackRef(result.PolicyPacks, pack.Policy.Metadata)
		result.Signals = appendEntitySignals(result.Signals, DomainSaaS, pack.Policy.Metadata, evaluated.Signals)
		result.RiskScore += evaluated.RiskScore
	}

	result.RiskScore = clampScore(result.RiskScore, 100)
	result.RiskLevel = saasRiskLevelFromScore(result.RiskScore)
	result.RiskRank = SeverityRank(result.RiskLevel)
	return result, nil
}

func normalizeSaaSInput(input SaaSInput) SaaSInput {
	input.CanonicalKey = strings.ToLower(strings.TrimSpace(input.CanonicalKey))
	input.DisplayName = strings.TrimSpace(input.DisplayName)
	input.PrimaryDomain = strings.ToLower(strings.TrimSpace(input.PrimaryDomain))
	input.VendorName = strings.ToLower(strings.TrimSpace(input.VendorName))
	input.SourceKind = normalizeSaaSSourceKind(input.SourceKind)
	input.SourceName = strings.TrimSpace(input.SourceName)
	input.Category = strings.ToLower(strings.TrimSpace(input.Category))
	input.ManagedState = strings.ToLower(strings.TrimSpace(input.ManagedState))
	input.ManagedReason = strings.ToLower(strings.TrimSpace(input.ManagedReason))
	input.GovernanceState = strings.ToLower(strings.TrimSpace(input.GovernanceState))
	input.ReviewDisposition = strings.ToLower(strings.TrimSpace(input.ReviewDisposition))
	input.ConfiguredBusinessCriticality = strings.ToLower(strings.TrimSpace(input.ConfiguredBusinessCriticality))
	input.ConfiguredDataClassification = strings.ToLower(strings.TrimSpace(input.ConfiguredDataClassification))
	input.FollowUpDueDate = normalizeTimePtr(input.FollowUpDueDate)
	return input
}

func normalizeSaaSSourceKind(kind string) string {
	switch normalized := strings.ToLower(strings.TrimSpace(kind)); normalized {
	case "aws_identity_center":
		return "aws"
	default:
		return normalized
	}
}

func saasEntityAST(input SaaSInput) *ast.Term {
	return ast.NewTerm(ast.NewObject(
		[2]*ast.Term{astKeyCanonicalKey, ast.StringTerm(input.CanonicalKey)},
		[2]*ast.Term{astKeyDisplayName, ast.StringTerm(input.DisplayName)},
		[2]*ast.Term{astKeyPrimaryDomain, ast.StringTerm(input.PrimaryDomain)},
		[2]*ast.Term{astKeyVendorName, ast.StringTerm(input.VendorName)},
		[2]*ast.Term{astKeySourceKind, ast.StringTerm(input.SourceKind)},
		[2]*ast.Term{astKeySourceName, ast.StringTerm(input.SourceName)},
		[2]*ast.Term{astKeyCategory, ast.StringTerm(input.Category)},
		[2]*ast.Term{astKeyActors30d, astInt64Term(input.Actors30d)},
		[2]*ast.Term{astKeyHasPrivilegedScope, astBoolTerm(input.HasPrivilegedScope)},
		[2]*ast.Term{astKeyHasConfidentialScope, astBoolTerm(input.HasConfidentialScope)},
		[2]*ast.Term{astKeyManagedState, ast.StringTerm(input.ManagedState)},
		[2]*ast.Term{astKeyManagedReason, ast.StringTerm(input.ManagedReason)},
		[2]*ast.Term{astKeyOwnerIdentityID, astInt64Term(input.OwnerIdentityID)},
		[2]*ast.Term{astKeyGovernanceState, ast.StringTerm(input.GovernanceState)},
		[2]*ast.Term{astKeyReviewDisposition, ast.StringTerm(input.ReviewDisposition)},
		[2]*ast.Term{astKeyFollowUpDueDate, nullableTimeTerm(input.FollowUpDueDate)},
		[2]*ast.Term{astKeyConfiguredBusinessCriticality, ast.StringTerm(input.ConfiguredBusinessCriticality)},
		[2]*ast.Term{astKeyConfiguredDataClassification, ast.StringTerm(input.ConfiguredDataClassification)},
		[2]*ast.Term{astKeyConnectorBindingConfigured, astBoolTerm(input.ConnectorBindingConfigured)},
		[2]*ast.Term{astKeyConnectorBindingEnabled, astBoolTerm(input.ConnectorBindingEnabled)},
		[2]*ast.Term{astKeyConnectorBindingStale, astBoolTerm(input.ConnectorBindingStale)},
		[2]*ast.Term{astKeyConnectorBindingHealthy, astBoolTerm(input.ConnectorBindingHealthy)},
	))
}

func suggestedBusinessCriticality(input SaaSInput) string {
	switch {
	case input.Actors30d >= 200:
		return "critical"
	case input.Actors30d >= 50 || input.HasPrivilegedScope:
		return "high"
	case input.Actors30d >= 10:
		return "medium"
	default:
		return "low"
	}
}

func suggestedDataClassification(input SaaSInput) string {
	switch {
	case input.HasPrivilegedScope:
		return "restricted"
	case input.HasConfidentialScope:
		return "confidential"
	default:
		return "internal"
	}
}

func effectiveBusinessCriticality(value, suggested string) string {
	if validBusinessCriticality(value) {
		return strings.ToLower(strings.TrimSpace(value))
	}
	return suggested
}

func effectiveDataClassification(value, suggested string) string {
	if validDataClassification(value) {
		return strings.ToLower(strings.TrimSpace(value))
	}
	return suggested
}

func saasRiskLevelFromScore(score int) string {
	switch {
	case score >= 80:
		return SeverityCritical
	case score >= 60:
		return SeverityHigh
	case score >= 30:
		return SeverityMedium
	default:
		return SeverityLow
	}
}

func clampScore(score, maxScore int) int {
	if score < 0 {
		return 0
	}
	if maxScore > 0 && score > maxScore {
		return maxScore
	}
	return score
}
