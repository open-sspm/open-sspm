package evaluator

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/open-policy-agent/opa/v1/ast"
	osspecv2 "github.com/open-sspm/open-sspm-spec/gen/go/opensspm/spec/v2"
)

var (
	astKeySourceKind            = ast.StringTerm("source_kind")
	astKeySourceName            = ast.StringTerm("source_name")
	astKeyCredentialKind        = ast.StringTerm("credential_kind")
	astKeyStatus                = ast.StringTerm("status")
	astKeyExpiresAt             = ast.StringTerm("expires_at")
	astKeyLastUsedAt            = ast.StringTerm("last_used_at")
	astKeyCreatedAt             = ast.StringTerm("created_at")
	astKeyCreatedByExternalID   = ast.StringTerm("created_by_external_id")
	astKeyCreatedByDisplayName  = ast.StringTerm("created_by_display_name")
	astKeyApprovedByExternalID  = ast.StringTerm("approved_by_external_id")
	astKeyApprovedByDisplayName = ast.StringTerm("approved_by_display_name")
	astKeyAssetRefKind          = ast.StringTerm("asset_ref_kind")
	astKeyAssetRefExternalID    = ast.StringTerm("asset_ref_external_id")
	astKeyScopeJSON             = ast.StringTerm("scope_json")
	astKeyEvaluatedAt           = ast.StringTerm("evaluated_at")
)

type RiskSignal struct {
	ID                string `json:"id"`
	Domain            Domain `json:"domain"`
	Severity          string `json:"severity"`
	Title             string `json:"title"`
	Evidence          string `json:"evidence,omitempty"`
	PolicyPackID      string `json:"policy_pack_id"`
	PolicyPackVersion string `json:"policy_pack_version"`
}

type PolicyPackRef struct {
	ID      string `json:"id"`
	Version string `json:"version"`
}

type CredentialInput struct {
	SourceKind            string
	SourceName            string
	CredentialKind        string
	Status                string
	ExpiresAt             *time.Time
	LastUsedAt            *time.Time
	CreatedAt             *time.Time
	CreatedByExternalID   string
	CreatedByDisplayName  string
	ApprovedByExternalID  string
	ApprovedByDisplayName string
	AssetRefKind          string
	AssetRefExternalID    string
	ScopeJSON             any
	EvaluatedAt           time.Time
}

type CredentialResult struct {
	RiskLevel   string
	RiskRank    int
	PolicyPacks []PolicyPackRef
	Signals     []RiskSignal
}

var (
	minRegoRFC3339NanoTime = time.Unix(0, math.MinInt64).UTC()
	maxRegoRFC3339NanoTime = time.Unix(0, math.MaxInt64).UTC()
)

func (r *Registry) EvaluateCredential(input CredentialInput) (CredentialResult, error) {
	if r == nil {
		return CredentialResult{}, errors.New("policy registry is nil")
	}

	packs := r.packsFor(DomainCredential, "credential_risk_input.v1")
	if len(packs) == 0 {
		return CredentialResult{}, errors.New("credential policy pack not found")
	}

	input, scopeTerm, err := normalizeCredentialInputAST(input)
	if err != nil {
		return CredentialResult{}, err
	}

	entityTerm := credentialEntityAST(input, scopeTerm)
	result := CredentialResult{
		RiskLevel: SeverityLow,
		Signals:   make([]RiskSignal, 0, 4),
	}
	for _, pack := range packs {
		evaluated, err := evaluateEntityPolicyPackAST(pack, entityTerm)
		if err != nil {
			return CredentialResult{}, err
		}
		result.PolicyPacks = appendPolicyPackRef(result.PolicyPacks, pack.Policy.Metadata)
		result.Signals = appendEntitySignals(result.Signals, DomainCredential, pack.Policy.Metadata, evaluated.Signals)
		if level := NormalizeSeverity(evaluated.RiskLevel); level != "" {
			result.RiskLevel = MaxSeverity(result.RiskLevel, level)
		}
	}
	if fromSignals := maxSignalSeverity(result.Signals); fromSignals != "" {
		result.RiskLevel = MaxSeverity(result.RiskLevel, fromSignals)
	}
	result.RiskRank = SeverityRank(result.RiskLevel)
	return result, nil
}

func normalizeCredentialInputAST(input CredentialInput) (CredentialInput, *ast.Term, error) {
	input.SourceKind = strings.ToLower(strings.TrimSpace(input.SourceKind))
	input.SourceName = strings.TrimSpace(input.SourceName)
	input.CredentialKind = strings.ToLower(strings.TrimSpace(input.CredentialKind))
	input.Status = strings.ToLower(strings.TrimSpace(input.Status))
	input.CreatedByExternalID = strings.TrimSpace(input.CreatedByExternalID)
	input.CreatedByDisplayName = strings.TrimSpace(input.CreatedByDisplayName)
	input.ApprovedByExternalID = strings.TrimSpace(input.ApprovedByExternalID)
	input.ApprovedByDisplayName = strings.TrimSpace(input.ApprovedByDisplayName)
	input.AssetRefKind = strings.ToLower(strings.TrimSpace(input.AssetRefKind))
	input.AssetRefExternalID = strings.TrimSpace(input.AssetRefExternalID)
	input.ExpiresAt = normalizeTimePtr(input.ExpiresAt)
	input.LastUsedAt = normalizeTimePtr(input.LastUsedAt)
	input.CreatedAt = normalizeTimePtr(input.CreatedAt)
	if input.EvaluatedAt.IsZero() || !validRegoRFC3339NanoTime(input.EvaluatedAt.UTC()) {
		input.EvaluatedAt = time.Now()
	}
	input.EvaluatedAt = input.EvaluatedAt.UTC()
	scopeTerm, err := normalizeScopeJSONToAST(input.ScopeJSON)
	if err != nil {
		return CredentialInput{}, nil, err
	}
	return input, scopeTerm, nil
}

func credentialEntityAST(input CredentialInput, scopeTerm *ast.Term) *ast.Term {
	if scopeTerm == nil {
		scopeTerm = astTermEmptyOb
	}
	return ast.NewTerm(ast.NewObject(
		[2]*ast.Term{astKeySourceKind, ast.StringTerm(input.SourceKind)},
		[2]*ast.Term{astKeySourceName, ast.StringTerm(input.SourceName)},
		[2]*ast.Term{astKeyCredentialKind, ast.StringTerm(input.CredentialKind)},
		[2]*ast.Term{astKeyStatus, ast.StringTerm(input.Status)},
		[2]*ast.Term{astKeyExpiresAt, nullableTimeTerm(input.ExpiresAt)},
		[2]*ast.Term{astKeyLastUsedAt, nullableTimeTerm(input.LastUsedAt)},
		[2]*ast.Term{astKeyCreatedAt, nullableTimeTerm(input.CreatedAt)},
		[2]*ast.Term{astKeyCreatedByExternalID, ast.StringTerm(input.CreatedByExternalID)},
		[2]*ast.Term{astKeyCreatedByDisplayName, ast.StringTerm(input.CreatedByDisplayName)},
		[2]*ast.Term{astKeyApprovedByExternalID, ast.StringTerm(input.ApprovedByExternalID)},
		[2]*ast.Term{astKeyApprovedByDisplayName, ast.StringTerm(input.ApprovedByDisplayName)},
		[2]*ast.Term{astKeyAssetRefKind, ast.StringTerm(input.AssetRefKind)},
		[2]*ast.Term{astKeyAssetRefExternalID, ast.StringTerm(input.AssetRefExternalID)},
		[2]*ast.Term{astKeyScopeJSON, scopeTerm},
		[2]*ast.Term{astKeyEvaluatedAt, ast.StringTerm(input.EvaluatedAt.Format(time.RFC3339Nano))},
	))
}

func (r *Registry) packsFor(domain Domain, schema string) []CompiledPack {
	if r == nil {
		return nil
	}
	return r.packsByTarget[domainSchemaKey{domain: domain, schema: strings.TrimSpace(schema)}]
}

func evaluateEntityPolicyPackAST(pack CompiledPack, entityTerm *ast.Term) (osspecv2.EntityPolicyEvaluateResult, error) {
	result, err := pack.evaluator.EvaluateAST(entityTerm)
	if err != nil {
		return osspecv2.EntityPolicyEvaluateResult{}, fmt.Errorf("%s: evaluate Rego policy: %w", pack.Policy.Metadata.ID, err)
	}
	return result, nil
}

func appendEntitySignals(out []RiskSignal, domain Domain, metadata PolicyMetadata, signals []osspecv2.EntityPolicyTestSignal) []RiskSignal {
	// Entity policy signals mirror the Open SSPM spec shape; event signals may add evidence.
	for _, signal := range signals {
		out = append(out, RiskSignal{
			ID:                strings.TrimSpace(signal.ID),
			Domain:            domain,
			Severity:          NormalizeSeverity(signal.Severity),
			Title:             strings.TrimSpace(signal.Title),
			PolicyPackID:      metadata.ID,
			PolicyPackVersion: metadata.Version,
		})
	}
	return out
}

func appendPolicyPackRef(refs []PolicyPackRef, metadata PolicyMetadata) []PolicyPackRef {
	for _, ref := range refs {
		if ref.ID == metadata.ID && ref.Version == metadata.Version {
			return refs
		}
	}
	return append(refs, PolicyPackRef{
		ID:      metadata.ID,
		Version: metadata.Version,
	})
}

func maxSignalSeverity(signals []RiskSignal) string {
	maxSeverity := ""
	for _, signal := range signals {
		maxSeverity = MaxSeverity(maxSeverity, signal.Severity)
	}
	return maxSeverity
}

func normalizeTimePtr(value *time.Time) *time.Time {
	if value == nil {
		return nil
	}
	normalized := value.UTC()
	if !validRegoRFC3339NanoTime(normalized) {
		return nil
	}
	return &normalized
}

func nullableTimeTerm(value *time.Time) *ast.Term {
	if value == nil {
		return astTermNull
	}
	normalized := value.UTC()
	if !validRegoRFC3339NanoTime(normalized) {
		return astTermNull
	}
	return ast.StringTerm(normalized.Format(time.RFC3339Nano))
}

func validRegoRFC3339NanoTime(value time.Time) bool {
	return !value.IsZero() && !value.Before(minRegoRFC3339NanoTime) && !value.After(maxRegoRFC3339NanoTime)
}

func normalizeScopeJSONToAST(value any) (*ast.Term, error) {
	switch v := value.(type) {
	case nil:
		return astTermEmptyOb, nil
	case []byte:
		return decodeScopeJSONToAST(v)
	case json.RawMessage:
		return decodeScopeJSONToAST(v)
	default:
		raw, err := json.Marshal(v)
		if err != nil {
			return nil, fmt.Errorf("encode credential scope_json: %w", err)
		}
		return decodeScopeJSONToAST(raw)
	}
}

func decodeScopeJSONToAST(data []byte) (*ast.Term, error) {
	if len(data) == 0 {
		return astTermEmptyOb, nil
	}
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || (len(trimmed) == 2 && trimmed[0] == '{' && trimmed[1] == '}') {
		return astTermEmptyOb, nil
	}
	if !json.Valid(trimmed) {
		return nil, fmt.Errorf("decode credential scope_json: invalid JSON")
	}
	val, err := ast.ValueFromReader(bytes.NewReader(trimmed))
	if err != nil {
		return nil, fmt.Errorf("decode credential scope_json: %w", err)
	}
	return ast.NewTerm(val), nil
}
