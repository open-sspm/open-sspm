package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/open-policy-agent/opa/v1/ast"
	runtimev2 "github.com/open-sspm/open-sspm-spec/gen/go/opensspm/runtime/v2"
	osspecv2 "github.com/open-sspm/open-sspm-spec/gen/go/opensspm/spec/v2"
	"github.com/open-sspm/open-sspm/internal/db/gen"
	"github.com/open-sspm/open-sspm/internal/findings"
	"github.com/open-sspm/open-sspm/internal/metrics"
)

type Evaluation struct {
	Status              string
	ErrorKind           string
	EvidenceSummary     string
	EvidenceJSON        []byte
	evidenceMap         map[string]any
	AffectedResourceIDs []string
}

type runCache struct {
	datasets     map[string]*ast.Term
	overrides    map[int64]*gen.RuleOverride
	attestations map[int64]*gen.RuleAttestation
	hasBulkMeta  bool
	specRuleset  *osspecv2.Ruleset
}

func (e *Engine) Run(ctx context.Context, evalCtx Context) error {
	if e == nil || e.Q == nil {
		return errors.New("engine: missing db queries")
	}

	scopeKind := strings.TrimSpace(evalCtx.ScopeKind)
	if scopeKind == "" {
		return errors.New("engine: scope kind is required")
	}

	sourceKind := strings.TrimSpace(evalCtx.SourceKind)
	sourceName := strings.TrimSpace(evalCtx.SourceName)

	rulesets, err := e.Q.ListRulesets(ctx)
	if err != nil {
		return err
	}

	datasetCache := make(map[string]*ast.Term)
	var errs []error
	for _, rs := range rulesets {
		if strings.TrimSpace(rs.Status) != "active" {
			continue
		}

		if strings.TrimSpace(rs.ScopeKind) != scopeKind {
			continue
		}

		if scopeKind == "connector_instance" {
			if !rs.ConnectorKind.Valid || strings.TrimSpace(rs.ConnectorKind.String) == "" {
				continue
			}
			if strings.TrimSpace(rs.ConnectorKind.String) != sourceKind {
				continue
			}
		}

		disabled, err := e.isRulesetDisabled(ctx, rs.ID, scopeKind, sourceKind, sourceName)
		if err != nil {
			errs = append(errs, fmt.Errorf("%s: ruleset override: %w", strings.TrimSpace(rs.Key), err))
			continue
		}
		if disabled {
			continue
		}

		rules, err := e.Q.ListActiveRulesByRulesetID(ctx, rs.ID)
		if err != nil {
			errs = append(errs, fmt.Errorf("%s: list rules: %w", strings.TrimSpace(rs.Key), err))
			continue
		}
		if len(rules) == 0 {
			continue
		}

		// Bulk-load rule overrides and attestations for this ruleset in 2 queries instead of 2*N.
		rc := &runCache{
			datasets:     datasetCache,
			overrides:    make(map[int64]*gen.RuleOverride),
			attestations: make(map[int64]*gen.RuleAttestation),
			hasBulkMeta:  true,
		}
		if overrides, err := e.Q.ListRuleOverridesByRulesetAndScope(ctx, gen.ListRuleOverridesByRulesetAndScopeParams{
			RulesetID:  rs.ID,
			ScopeKind:  scopeKind,
			SourceKind: sourceKind,
			SourceName: sourceName,
		}); err != nil {
			errs = append(errs, fmt.Errorf("%s: list rule overrides: %w", strings.TrimSpace(rs.Key), err))
			continue
		} else {
			for i := range overrides {
				row := overrides[i]
				rc.overrides[row.RuleID] = &row
			}
		}
		if attestations, err := e.Q.ListRuleAttestationsByRulesetAndScope(ctx, gen.ListRuleAttestationsByRulesetAndScopeParams{
			RulesetID:  rs.ID,
			ScopeKind:  scopeKind,
			SourceKind: sourceKind,
			SourceName: sourceName,
		}); err != nil {
			errs = append(errs, fmt.Errorf("%s: list rule attestations: %w", strings.TrimSpace(rs.Key), err))
			continue
		} else {
			for i := range attestations {
				row := attestations[i]
				rc.attestations[row.RuleID] = &row
			}
		}
		specRS, err := globalRuleEvalCache.getRuleset(rs.DefinitionJson)
		if err == nil {
			rc.specRuleset = specRS
		}

		type pendingWrite struct {
			rule gen.Rule
			ev   Evaluation
		}
		pending := make([]pendingWrite, 0, len(rules))
		for _, rule := range rules {
			ev, err := e.evaluateRuleWithCache(ctx, rs, rule, evalCtx, rc)
			if err != nil {
				errs = append(errs, fmt.Errorf("%s/%s: %w", strings.TrimSpace(rs.Key), strings.TrimSpace(rule.Key), err))
				continue
			}
			if ev == nil {
				continue
			}
			pending = append(pending, pendingWrite{rule: rule, ev: *ev})
		}

		if len(pending) == 0 {
			continue
		}

		// Persist all rule evaluations for this ruleset in a single transaction.
		writeCtx := evalCtx
		if writeCtx.EvaluatedAt.IsZero() && e.Now != nil {
			writeCtx.EvaluatedAt = e.Now()
		}
		if e.DB != nil {
			if txErr := func() error {
				tx, err := e.DB.Begin(ctx)
				if err != nil {
					return fmt.Errorf("%s: begin write tx: %w", strings.TrimSpace(rs.Key), err)
				}
				defer func() {
					_ = tx.Rollback(ctx)
				}()
				qtx := e.Q.WithTx(tx)
				writer := findings.NewWriter(qtx)
				for _, pw := range pending {
					if err := writeEvaluationWithWriter(ctx, writer, rs, pw.rule, writeCtx, pw.ev); err != nil {
						return fmt.Errorf("%s/%s: write evaluation: %w", strings.TrimSpace(rs.Key), strings.TrimSpace(pw.rule.Key), err)
					}
				}
				if err := tx.Commit(ctx); err != nil {
					return fmt.Errorf("%s: commit write tx: %w", strings.TrimSpace(rs.Key), err)
				}
				return nil
			}(); txErr != nil {
				// Fall back to per-rule writes so a single failing rule does not discard valid findings.
				writer := findings.NewWriter(e.Q)
				var fallbackErrs []error
				for _, pw := range pending {
					if err := writeEvaluationWithWriter(ctx, writer, rs, pw.rule, writeCtx, pw.ev); err != nil {
						fallbackErrs = append(fallbackErrs, fmt.Errorf("%s/%s: write evaluation: %w", strings.TrimSpace(rs.Key), strings.TrimSpace(pw.rule.Key), err))
					}
				}
				if len(fallbackErrs) > 0 {
					errs = append(errs, fallbackErrs...)
				} else {
					errs = append(errs, txErr)
				}
			}
		} else {
			writer := findings.NewWriter(e.Q)
			for _, pw := range pending {
				if err := writeEvaluationWithWriter(ctx, writer, rs, pw.rule, writeCtx, pw.ev); err != nil {
					errs = append(errs, fmt.Errorf("%s/%s: write evaluation: %w", strings.TrimSpace(rs.Key), strings.TrimSpace(pw.rule.Key), err))
				}
			}
		}
	}

	return errors.Join(errs...)
}

func (e *Engine) EvaluateRule(ctx context.Context, ruleset gen.Ruleset, rule gen.Rule, evalCtx Context) (*Evaluation, error) {
	return e.evaluateRuleWithCache(ctx, ruleset, rule, evalCtx, nil)
}

func (e *Engine) evaluateRuleWithCache(ctx context.Context, ruleset gen.Ruleset, rule gen.Rule, evalCtx Context, rc *runCache) (*Evaluation, error) {
	start := time.Now()
	ev, err := e.evaluateRuleInternal(ctx, ruleset, rule, evalCtx, rc)
	metrics.PolicyCheckDuration.WithLabelValues(ruleset.Key).Observe(time.Since(start).Seconds())

	status := "error"
	if err == nil && ev != nil {
		status = ev.Status
	} else if err == nil && ev == nil {
		status = "skipped"
	}
	metrics.PolicyChecksTotal.WithLabelValues(ruleset.Key, status).Inc()

	return ev, err
}

func (e *Engine) evaluateRuleInternal(ctx context.Context, ruleset gen.Ruleset, rule gen.Rule, evalCtx Context, rc *runCache) (*Evaluation, error) {
	def, err := globalRuleEvalCache.getRule(rule.DefinitionJson)
	if err != nil {
		evMap := map[string]any{
			"schema_version": 1,
			"rule": map[string]any{
				"ruleset_key": strings.TrimSpace(ruleset.Key),
				"rule_key":    strings.TrimSpace(rule.Key),
			},
			"result": map[string]any{
				"status":     "error",
				"error_kind": "engine_error",
			},
			"error": "invalid definition_json",
		}
		return &Evaluation{
			Status:              "error",
			ErrorKind:           "engine_error",
			EvidenceSummary:     "Invalid rule definition_json",
			EvidenceJSON:        mustJSON(evMap),
			evidenceMap:         evMap,
			AffectedResourceIDs: []string{},
		}, nil
	}

	now := evalCtx.EvaluatedAt
	if now.IsZero() {
		if e.Now != nil {
			now = e.Now()
		} else {
			now = time.Now()
		}
	}

	scopeKind := strings.TrimSpace(evalCtx.ScopeKind)
	sourceKind := strings.TrimSpace(evalCtx.SourceKind)
	sourceName := strings.TrimSpace(evalCtx.SourceName)

	var override *gen.RuleOverride
	if rc != nil && rc.hasBulkMeta {
		override = rc.overrides[rule.ID]
	} else {
		override, err = e.getRuleOverride(ctx, rule.ID, scopeKind, sourceKind, sourceName)
		if err != nil {
			return nil, err
		}
	}

	if override != nil && !override.Enabled {
		evMap := map[string]any{
			"schema_version": 1,
			"rule": map[string]any{
				"ruleset_key": strings.TrimSpace(ruleset.Key),
				"rule_key":    strings.TrimSpace(rule.Key),
			},
			"check": checkSummary(def.Check),
			"result": map[string]any{
				"status": "not_applicable",
			},
			"override": map[string]any{
				"enabled": false,
			},
		}
		return &Evaluation{
			Status:              "not_applicable",
			ErrorKind:           "",
			EvidenceSummary:     "Not applicable (disabled by override)",
			EvidenceJSON:        mustJSON(evMap),
			evidenceMap:         evMap,
			AffectedResourceIDs: []string{},
		}, nil
	}

	var att *gen.RuleAttestation
	if rc != nil && rc.hasBulkMeta {
		if candidate := rc.attestations[rule.ID]; candidate != nil {
			if !candidate.ExpiresAt.Valid || !now.After(candidate.ExpiresAt.Time) {
				att = candidate
			}
		}
	} else {
		att, err = e.getActiveAttestation(ctx, rule.ID, scopeKind, sourceKind, sourceName, now)
		if err != nil {
			return nil, err
		}
	}
	if att != nil {
		status := strings.TrimSpace(att.Status)
		if status == "" {
			status = "unknown"
		}
		ev := map[string]any{
			"schema_version": 1,
			"rule": map[string]any{
				"ruleset_key": strings.TrimSpace(ruleset.Key),
				"rule_key":    strings.TrimSpace(rule.Key),
			},
			"check": checkSummary(def.Check),
			"result": map[string]any{
				"status": status,
			},
			"attestation": map[string]any{
				"status":     strings.TrimSpace(att.Status),
				"notes":      strings.TrimSpace(att.Notes),
				"expires_at": pgTimeString(att.ExpiresAt),
			},
		}
		return &Evaluation{
			Status:              status,
			ErrorKind:           "",
			EvidenceSummary:     fmt.Sprintf("Attested: %s", status),
			EvidenceJSON:        mustJSON(ev),
			evidenceMap:         ev,
			AffectedResourceIDs: []string{},
		}, nil
	}

	defaultParams := def.Parameters

	overrideParams := map[string]any{}
	if override != nil && len(override.Params) > 0 {
		overrideParams, err = parseJSONObject(override.Params)
		if err != nil {
			evMap := map[string]any{
				"schema_version": 1,
				"rule": map[string]any{
					"ruleset_key": strings.TrimSpace(ruleset.Key),
					"rule_key":    strings.TrimSpace(rule.Key),
				},
				"check": checkSummary(def.Check),
				"result": map[string]any{
					"status":     "error",
					"error_kind": "invalid_params",
				},
			}
			return &Evaluation{
				Status:              "error",
				ErrorKind:           "invalid_params",
				EvidenceSummary:     "Invalid override params",
				EvidenceJSON:        mustJSON(evMap),
				evidenceMap:         evMap,
				AffectedResourceIDs: []string{},
			}, nil
		}
	}

	effectiveParams := deepMerge(defaultParams, overrideParams)
	if err := ValidateParamOverrides(defaultParams, overrideParams); err != nil {
		evMap := map[string]any{
			"schema_version": 1,
			"rule": map[string]any{
				"ruleset_key": strings.TrimSpace(ruleset.Key),
				"rule_key":    strings.TrimSpace(rule.Key),
			},
			"check":  checkSummary(def.Check),
			"params": effectiveParams,
			"result": map[string]any{
				"status":     "error",
				"error_kind": "invalid_params",
			},
			"error": err.Error(),
		}
		return &Evaluation{
			Status:              "error",
			ErrorKind:           "invalid_params",
			EvidenceSummary:     "Invalid parameters",
			EvidenceJSON:        mustJSON(evMap),
			evidenceMap:         evMap,
			AffectedResourceIDs: []string{},
		}, nil
	}

	out, err := e.evalCheckWithCache(ctx, ruleset.DefinitionJson, strings.TrimSpace(ruleset.Key), strings.TrimSpace(rule.Key), def, effectiveParams, rc)
	if err != nil {
		evMap := map[string]any{
			"schema_version": 1,
			"rule": map[string]any{
				"ruleset_key": strings.TrimSpace(ruleset.Key),
				"rule_key":    strings.TrimSpace(rule.Key),
			},
			"check":  checkSummary(def.Check),
			"params": effectiveParams,
			"result": map[string]any{
				"status":     "error",
				"error_kind": "engine_error",
			},
			"error": err.Error(),
		}
		return &Evaluation{
			Status:              "error",
			ErrorKind:           "engine_error",
			EvidenceSummary:     "Engine error",
			EvidenceJSON:        mustJSON(evMap),
			evidenceMap:         evMap,
			AffectedResourceIDs: []string{},
		}, nil
	}

	return out, nil
}

func (e *Engine) writeEvaluation(ctx context.Context, ruleset gen.Ruleset, rule gen.Rule, evalCtx Context, ev Evaluation) error {
	if evalCtx.EvaluatedAt.IsZero() && e.Now != nil {
		evalCtx.EvaluatedAt = e.Now()
	}
	if e.DB != nil {
		tx, err := e.DB.Begin(ctx)
		if err != nil {
			return err
		}
		defer tx.Rollback(ctx)

		if err := writeEvaluation(ctx, e.Q.WithTx(tx), ruleset, rule, evalCtx, ev); err != nil {
			return err
		}
		return tx.Commit(ctx)
	}
	return writeEvaluation(ctx, e.Q, ruleset, rule, evalCtx, ev)
}

func writeEvaluation(ctx context.Context, q *gen.Queries, ruleset gen.Ruleset, rule gen.Rule, evalCtx Context, ev Evaluation) error {
	return writeEvaluationWithWriter(ctx, findings.NewWriter(q), ruleset, rule, evalCtx, ev)
}

func writeEvaluationWithWriter(ctx context.Context, writer *findings.Writer, ruleset gen.Ruleset, rule gen.Rule, evalCtx Context, ev Evaluation) error {
	now := evalCtx.EvaluatedAt
	if now.IsZero() {
		now = time.Now()
	}

	affected := ev.AffectedResourceIDs
	if affected == nil {
		affected = []string{}
	}

	return writer.Write(ctx, ruleFindingResult(ruleset, rule, evalCtx, ev, affected, now))
}

func (e *Engine) isRulesetDisabled(ctx context.Context, rulesetID int64, scopeKind, sourceKind, sourceName string) (bool, error) {
	row, err := e.Q.GetRulesetOverride(ctx, gen.GetRulesetOverrideParams{
		RulesetID:  rulesetID,
		ScopeKind:  scopeKind,
		SourceKind: sourceKind,
		SourceName: sourceName,
	})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return false, nil
		}
		return false, err
	}
	return !row.Enabled, nil
}

func (e *Engine) getRuleOverride(ctx context.Context, ruleID int64, scopeKind, sourceKind, sourceName string) (*gen.RuleOverride, error) {
	row, err := e.Q.GetRuleOverride(ctx, gen.GetRuleOverrideParams{
		RuleID:     ruleID,
		ScopeKind:  scopeKind,
		SourceKind: sourceKind,
		SourceName: sourceName,
	})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil
		}
		return nil, err
	}
	return &row, nil
}

func ruleFindingResult(ruleset gen.Ruleset, rule gen.Rule, evalCtx Context, ev Evaluation, affected []string, evaluatedAt time.Time) findings.FindingResult {
	status := findings.StatusResolved
	switch strings.TrimSpace(ev.Status) {
	case "fail", "error", "unknown":
		status = findings.StatusOpen
	}
	sourceKind := strings.TrimSpace(evalCtx.SourceKind)
	sourceName := strings.TrimSpace(evalCtx.SourceName)
	if sourceKind == "" {
		sourceKind = "global"
	}
	if sourceName == "" {
		sourceName = "default"
	}
	syncRunValue := ""
	if evalCtx.SyncRunID != nil && *evalCtx.SyncRunID > 0 {
		syncRunValue = fmt.Sprintf("%d", *evalCtx.SyncRunID)
	}

	output := map[string]any{
		"rule_result": map[string]any{
			"status":                strings.TrimSpace(ev.Status),
			"error_kind":            strings.TrimSpace(ev.ErrorKind),
			"affected_resource_ids": affected,
			"sync_run_id":           syncRunValue,
		},
	}
	if len(ev.evidenceMap) > 0 {
		output["evidence"] = ev.evidenceMap
	} else if evidence := findings.JSONObject(ev.EvidenceJSON); len(evidence) > 0 {
		output["evidence"] = evidence
	}

	result := findings.FindingResult{
		Status:            status,
		BaseSeverity:      strings.TrimSpace(rule.Severity),
		EffectiveSeverity: strings.TrimSpace(rule.Severity),
		SeveritySource:    findings.SeveritySourcePolicy,
		Title:             strings.TrimSpace(rule.Title),
		Summary:           strings.TrimSpace(ev.EvidenceSummary),
		Evidence:          strings.TrimSpace(ev.EvidenceSummary),
		Source:            findings.SourceRef{Kind: sourceKind, Name: sourceName},
		Scope: findings.ScopeRef{
			Kind:       strings.TrimSpace(evalCtx.ScopeKind),
			SourceKind: strings.TrimSpace(evalCtx.SourceKind),
			SourceName: strings.TrimSpace(evalCtx.SourceName),
		},
		Entity: findings.EntityRef{
			Kind: "ruleset_scope",
			ID:   strings.Join([]string{strings.TrimSpace(evalCtx.ScopeKind), strings.TrimSpace(evalCtx.SourceKind), strings.TrimSpace(evalCtx.SourceName)}, ":"),
			Name: strings.TrimSpace(evalCtx.SourceName),
		},
		Resource: findings.ResourceRef{
			Kind: "rule",
			ID:   strings.TrimSpace(rule.Key),
			Name: strings.TrimSpace(rule.Title),
		},
		Policy: findings.PolicyRef{
			BundleID:      strings.TrimSpace(ruleset.Key),
			BundleVersion: strings.TrimSpace(ruleset.SourceVersion),
			ID:            strings.TrimSpace(rule.Key),
			Title:         strings.TrimSpace(rule.Title),
			RuleID:        strings.TrimSpace(rule.Key),
			RulesetID:     strings.TrimSpace(ruleset.Key),
		},
		Output:      output,
		EvaluatedAt: evaluatedAt,
		SyncRunID:   evalCtx.SyncRunID,
	}
	result.Key = findings.BuildKey(result)
	return result
}

func (e *Engine) getActiveAttestation(ctx context.Context, ruleID int64, scopeKind, sourceKind, sourceName string, now time.Time) (*gen.RuleAttestation, error) {
	row, err := e.Q.GetRuleAttestation(ctx, gen.GetRuleAttestationParams{
		RuleID:     ruleID,
		ScopeKind:  scopeKind,
		SourceKind: sourceKind,
		SourceName: sourceName,
	})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil
		}
		return nil, err
	}

	if row.ExpiresAt.Valid && now.After(row.ExpiresAt.Time) {
		return nil, nil
	}
	return &row, nil
}

type selectionCounts struct {
	Selected int `json:"selected"`
	Passed   int `json:"passed"`
}

func (e *Engine) evalCheck(ctx context.Context, rulesetDefinition []byte, rulesetKey, ruleKey string, rule osspecv2.Rule, params map[string]any) (*Evaluation, error) {
	return e.evalCheckWithCache(ctx, rulesetDefinition, rulesetKey, ruleKey, rule, params, nil)
}

func (e *Engine) evalCheckWithCache(ctx context.Context, rulesetDefinition []byte, rulesetKey, ruleKey string, rule osspecv2.Rule, params map[string]any, rc *runCache) (*Evaluation, error) {
	datasetTerms, err := e.buildEvaluateDatasetTerms(ctx, rule, rc)
	if err != nil {
		return nil, err
	}

	var specRuleset *osspecv2.Ruleset
	if rc != nil && rc.specRuleset != nil {
		specRuleset = rc.specRuleset
	} else if len(rulesetDefinition) > 0 {
		specRuleset, err = globalRuleEvalCache.getRuleset(rulesetDefinition)
		if err != nil {
			return nil, err
		}
	}

	result, evalErr := evaluateRuleCached(ctx, specRuleset, &rule, datasetTerms, params)

	status, errorKind := normalizeEvaluateOutcome(result, evalErr)
	summary := buildEvaluationSummary(strings.TrimSpace(rule.Title), status, result)

	resultPayload := map[string]any{
		"status": status,
	}
	if reason := strings.TrimSpace(result.ReasonCode); reason != "" {
		resultPayload["reason_code"] = reason
	}
	if errorKind != "" {
		resultPayload["error_kind"] = errorKind
	}
	resultPayload["selected_count"] = result.SelectedCount
	resultPayload["passed_count"] = result.PassedCount
	resultPayload["count_value"] = result.CountValue
	if result.TargetValue != nil {
		resultPayload["target_value"] = *result.TargetValue
	}

	envelope := map[string]any{
		"schema_version": 1,
		"rule": map[string]any{
			"ruleset_key": rulesetKey,
			"rule_key":    ruleKey,
		},
		"check":     checkSummary(rule.Check),
		"params":    params,
		"result":    resultPayload,
		"selection": selectionCounts{Selected: result.SelectedCount, Passed: result.PassedCount},
	}
	if evalErr != nil {
		envelope["error"] = evalErr.Error()
	}

	var evidenceJSON []byte
	if rc == nil {
		evidenceJSON = mustJSON(envelope)
	}

	return &Evaluation{
		Status:              status,
		ErrorKind:           errorKind,
		EvidenceSummary:     summary,
		EvidenceJSON:        evidenceJSON,
		evidenceMap:         envelope,
		AffectedResourceIDs: []string{},
	}, nil
}

func (e *Engine) buildEvaluateDatasetTerms(ctx context.Context, rule osspecv2.Rule, rc *runCache) (map[string]*ast.Term, error) {
	keys := requiredDatasetsForRule(rule)
	if len(keys) == 0 {
		return nil, nil
	}
	if e.Datasets == nil {
		return nil, errors.New("engine: missing dataset provider")
	}

	out := make(map[string]*ast.Term, len(keys))
	for _, key := range keys {
		if rc != nil && rc.datasets != nil {
			if cached, ok := rc.datasets[key]; ok {
				out[key] = cached
				continue
			}
		}
		res := e.Datasets.GetDataset(ctx, runtimev2.DatasetRef{Dataset: key, Version: 1})
		var term *ast.Term
		if res.Error != nil {
			term = datasetErrorToASTTerm(string(res.Error.Kind), strings.TrimSpace(res.Error.Message))
		} else {
			var err error
			term, err = datasetRowsToASTTerm(res.Rows)
			if err != nil {
				return nil, fmt.Errorf("decode dataset %s %w", key, err)
			}
		}
		if rc != nil && rc.datasets != nil {
			rc.datasets[key] = term
		}
		out[key] = term
	}

	return out, nil
}

func requiredDatasetsForRule(rule osspecv2.Rule) []string {
	seen := map[string]struct{}{}
	add := func(v string) {
		v = strings.TrimSpace(v)
		if v == "" {
			return
		}
		seen[v] = struct{}{}
	}

	for _, dataset := range rule.RequiredData {
		add(dataset)
	}

	out := make([]string, 0, len(seen))
	for key := range seen {
		out = append(out, key)
	}
	sort.Strings(out)
	return out
}

func normalizeEvaluateOutcome(result osspecv2.EvaluateResult, evalErr error) (string, string) {
	status := strings.TrimSpace(strings.ToLower(string(result.Status)))
	switch status {
	case "pass", "fail", "unknown":
	default:
		status = "unknown"
	}

	if evalErr == nil {
		return status, ""
	}

	reason := strings.TrimSpace(result.ReasonCode)
	if reason == "missing_param" {
		return "error", "invalid_params"
	}
	if after, ok := strings.CutPrefix(reason, "dataset_"); ok {
		kind := after
		if kind == "" {
			kind = "engine_error"
		}
		return "error", kind
	}

	return "error", "engine_error"
}

func buildEvaluationSummary(ruleTitle, status string, result osspecv2.EvaluateResult) string {
	title := strings.TrimSpace(ruleTitle)
	if title == "" {
		title = "Rule"
	}

	switch status {
	case "pass":
		if result.SelectedCount > 0 {
			return fmt.Sprintf("%s (%d/%d selected passed)", title, result.PassedCount, result.SelectedCount)
		}
		if result.TargetValue != nil {
			return fmt.Sprintf("%s (count=%d target=%d)", title, result.CountValue, *result.TargetValue)
		}
	case "fail":
		if result.SelectedCount > 0 {
			failed := max(result.SelectedCount-result.PassedCount, 0)
			return fmt.Sprintf("%s (%d/%d selected failed)", title, failed, result.SelectedCount)
		}
		if result.TargetValue != nil {
			return fmt.Sprintf("%s (count=%d target=%d)", title, result.CountValue, *result.TargetValue)
		}
	case "unknown":
		if strings.TrimSpace(result.ReasonCode) == "manual_rule" {
			return "Manual check requires attestation"
		}
	case "error":
		return "Engine error"
	}

	return title
}

func checkSummary(check *osspecv2.Check) map[string]any {
	if check == nil {
		return map[string]any{}
	}

	out := map[string]any{}
	engine := strings.TrimSpace(string(check.Engine))
	if engine != "" {
		out["engine"] = engine
	}
	if pkg := strings.TrimSpace(check.Package); pkg != "" {
		out["package"] = pkg
	}
	if query := strings.TrimSpace(check.Query); query != "" {
		out["query"] = query
	}
	if path := strings.TrimSpace(check.RegoPath); path != "" {
		out["rego_path"] = path
	}
	if engine == string(osspecv2.CheckEngine_REGO) {
		out["type"] = "rego"
	}

	return out
}

func pgTimeString(ts pgtype.Timestamptz) string {
	if !ts.Valid {
		return ""
	}
	return ts.Time.UTC().Format(time.RFC3339)
}

func mustJSON(v any) []byte {
	b, err := json.Marshal(v)
	if err != nil {
		return []byte(`{"schema_version":1,"result":{"status":"error","error_kind":"engine_error"}}`)
	}
	return b
}
