package engine

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"math"
	"math/big"
	"strconv"
	"strings"
	"sync"

	"github.com/open-policy-agent/opa/v1/ast"
	"github.com/open-policy-agent/opa/v1/rego"
	osspecv2 "github.com/open-sspm/open-sspm-spec/gen/go/opensspm/spec/v2"
)

type regoQueryKey struct {
	moduleHash [32]byte
	query      string
}

type ruleEvalCache struct {
	mu          sync.RWMutex
	compilers   map[[32]byte]*ast.Compiler
	queries     map[regoQueryKey]rego.PreparedEvalQuery
	rulesetDocs map[[32]byte]*osspecv2.Ruleset
	ruleDefs    map[[32]byte]osspecv2.Rule
}

const (
	ruleEvalCacheMaxCompilers = 256
	ruleEvalCacheMaxEntries   = 2048
)

var globalRuleEvalCache = &ruleEvalCache{
	compilers:   make(map[[32]byte]*ast.Compiler),
	queries:     make(map[regoQueryKey]rego.PreparedEvalQuery),
	rulesetDocs: make(map[[32]byte]*osspecv2.Ruleset),
	ruleDefs:    make(map[[32]byte]osspecv2.Rule),
}

var (
	ruleASTKeyDatasets     = ast.StringTerm("datasets")
	ruleASTKeyParams       = ast.StringTerm("params")
	ruleASTKeyRule         = ast.StringTerm("rule")
	ruleASTKeyKey          = ast.StringTerm("key")
	ruleASTKeyRequiredData = ast.StringTerm("required_data")
	ruleASTKeyRows         = ast.StringTerm("rows")
	ruleASTKeyError        = ast.StringTerm("error")
	ruleASTKeyKind         = ast.StringTerm("kind")
	ruleASTKeyMessage      = ast.StringTerm("message")
	ruleASTEmptyObject     = ast.NewTerm(ast.NewObject())
	ruleASTEmptyArray      = ast.ArrayTerm()
)

func (c *ruleEvalCache) getRuleset(raw []byte) (*osspecv2.Ruleset, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	sum := sha256.Sum256(raw)
	c.mu.RLock()
	if rs, ok := c.rulesetDocs[sum]; ok {
		c.mu.RUnlock()
		return rs, nil
	}
	c.mu.RUnlock()

	var doc osspecv2.RulesetDoc
	if err := json.Unmarshal(raw, &doc); err != nil {
		return nil, fmt.Errorf("decode ruleset definition_json: %w", err)
	}
	rs := &doc.Ruleset

	c.mu.Lock()
	if len(c.rulesetDocs) >= ruleEvalCacheMaxCompilers {
		clear(c.rulesetDocs)
	}
	c.rulesetDocs[sum] = rs
	c.mu.Unlock()
	return rs, nil
}

func (c *ruleEvalCache) getRule(raw []byte) (osspecv2.Rule, error) {
	sum := sha256.Sum256(raw)
	c.mu.RLock()
	if def, ok := c.ruleDefs[sum]; ok {
		c.mu.RUnlock()
		return def, nil
	}
	c.mu.RUnlock()

	var def osspecv2.Rule
	if err := json.Unmarshal(raw, &def); err != nil {
		return osspecv2.Rule{}, err
	}

	c.mu.Lock()
	if len(c.ruleDefs) >= ruleEvalCacheMaxEntries {
		clear(c.ruleDefs)
	}
	c.ruleDefs[sum] = def
	c.mu.Unlock()
	return def, nil
}

func (c *ruleEvalCache) getPreparedQuery(ctx context.Context, moduleName, module, query string) (rego.PreparedEvalQuery, error) {
	modHash := sha256.Sum256([]byte(module))
	qKey := regoQueryKey{moduleHash: modHash, query: query}

	c.mu.RLock()
	if pq, ok := c.queries[qKey]; ok {
		c.mu.RUnlock()
		return pq, nil
	}
	compiler := c.compilers[modHash]
	c.mu.RUnlock()

	if compiler == nil {
		parsedMod, err := ast.ParseModuleWithOpts(moduleName, module, ast.ParserOptions{
			RegoVersion: ast.RegoV1,
		})
		if err != nil {
			// Fall back to default rego.New error path so behavior matches osspecv2 exactly.
			return rego.New(
				rego.Query(query),
				rego.Module(moduleName, module),
				rego.Strict(true),
				rego.StrictBuiltinErrors(true),
			).PrepareForEval(ctx)
		}
		comp := ast.NewCompiler().WithStrict(true).WithUseTypeCheckAnnotations(true)
		comp.Compile(map[string]*ast.Module{moduleName: parsedMod})
		if comp.Failed() {
			return rego.PreparedEvalQuery{}, comp.Errors
		}
		c.mu.Lock()
		if existing, ok := c.compilers[modHash]; ok {
			compiler = existing
		} else {
			if len(c.compilers) >= ruleEvalCacheMaxCompilers {
				clear(c.compilers)
			}
			c.compilers[modHash] = comp
			compiler = comp
		}
		c.mu.Unlock()
	}

	pq, err := rego.New(
		rego.Query(query),
		rego.Compiler(compiler),
		rego.Strict(true),
		rego.StrictBuiltinErrors(true),
	).PrepareForEval(ctx)
	if err != nil {
		return rego.PreparedEvalQuery{}, err
	}

	c.mu.Lock()
	if len(c.queries) >= ruleEvalCacheMaxEntries {
		clear(c.queries)
	}
	c.queries[qKey] = pq
	c.mu.Unlock()
	return pq, nil
}

func evaluateRuleCached(
	ctx context.Context,
	ruleset *osspecv2.Ruleset,
	rule *osspecv2.Rule,
	datasetTerms map[string]*ast.Term,
	inputParams map[string]any,
) (osspecv2.EvaluateResult, error) {
	if rule == nil {
		return osspecv2.EvaluateResult{Status: osspecv2.EvaluateStatus_UNKNOWN, ReasonCode: "nil_rule"}, fmt.Errorf("rule is nil")
	}
	if rule.Monitoring.Status == osspecv2.MonitoringStatus_MANUAL || rule.Monitoring.Status == osspecv2.MonitoringStatus_UNSUPPORTED {
		return osspecv2.EvaluateResult{Status: osspecv2.EvaluateStatus_UNKNOWN, ReasonCode: "manual_rule"}, nil
	}
	if rule.Check == nil {
		return osspecv2.EvaluateResult{Status: osspecv2.EvaluateStatus_UNKNOWN, ReasonCode: "missing_check"}, fmt.Errorf("rule.check is required")
	}
	if rule.Check.Engine != osspecv2.CheckEngine_REGO {
		return osspecv2.EvaluateResult{Status: osspecv2.EvaluateStatus_UNKNOWN, ReasonCode: "unsupported_engine"}, fmt.Errorf("unsupported check.engine %q", rule.Check.Engine)
	}

	module := rule.Check.Rego
	modulePath := rule.Check.RegoPath
	if strings.TrimSpace(module) == "" && strings.TrimSpace(modulePath) == "" && ruleset != nil && ruleset.Policy != nil {
		module = ruleset.Policy.Rego
		modulePath = ruleset.Policy.RegoPath
	}
	if strings.TrimSpace(module) == "" && strings.TrimSpace(modulePath) != "" {
		return osspecv2.EvaluateResult{Status: osspecv2.EvaluateStatus_UNKNOWN, ReasonCode: "rego_error"}, fmt.Errorf("rego_path %q must be resolved before evaluation", modulePath)
	}

	pq, err := globalRuleEvalCache.getPreparedQuery(ctx, rule.Key+".rego", module, rule.Check.Query)
	if err != nil {
		return osspecv2.EvaluateResult{Status: osspecv2.EvaluateStatus_UNKNOWN, ReasonCode: "rego_error"}, err
	}

	// Build parsed AST input directly to avoid OPA RoundTripFast & map cloning.
	dsObj := ast.NewObject()
	for k, v := range datasetTerms {
		dsObj.Insert(ast.StringTerm(k), v)
	}

	paramsTerm, err := paramsToASTTerm(rule.Parameters, inputParams)
	if err != nil {
		return osspecv2.EvaluateResult{Status: osspecv2.EvaluateStatus_UNKNOWN, ReasonCode: "rego_error"}, err
	}

	var reqDataTerm *ast.Term
	if rule.RequiredData == nil {
		reqDataTerm = ast.NullTerm()
	} else if len(rule.RequiredData) == 0 {
		reqDataTerm = ruleASTEmptyArray
	} else {
		elems := make([]*ast.Term, len(rule.RequiredData))
		for i, rd := range rule.RequiredData {
			elems[i] = ast.StringTerm(rd)
		}
		reqDataTerm = ast.ArrayTerm(elems...)
	}

	ruleTerm := ast.NewTerm(ast.NewObject(
		[2]*ast.Term{ruleASTKeyKey, ast.StringTerm(rule.Key)},
		[2]*ast.Term{ruleASTKeyRequiredData, reqDataTerm},
	))

	astInput := ast.NewObject(
		[2]*ast.Term{ruleASTKeyDatasets, ast.NewTerm(dsObj)},
		[2]*ast.Term{ruleASTKeyParams, paramsTerm},
		[2]*ast.Term{ruleASTKeyRule, ruleTerm},
	)

	rs, err := pq.Eval(ctx, rego.EvalParsedInput(astInput))
	if err != nil {
		return osspecv2.EvaluateResult{Status: osspecv2.EvaluateStatus_UNKNOWN, ReasonCode: "rego_error"}, err
	}
	if len(rs) == 0 || len(rs[0].Expressions) == 0 {
		return osspecv2.EvaluateResult{Status: osspecv2.EvaluateStatus_UNKNOWN, ReasonCode: "rego_error"}, fmt.Errorf("rego query %q is undefined", rule.Check.Query)
	}
	if len(rs) != 1 || len(rs[0].Expressions) != 1 {
		return osspecv2.EvaluateResult{Status: osspecv2.EvaluateStatus_UNKNOWN, ReasonCode: "rego_error"}, fmt.Errorf("rego query %q must return exactly one object result, got %d results", rule.Check.Query, len(rs))
	}
	resultMap, ok := rs[0].Expressions[0].Value.(map[string]any)
	if !ok {
		return osspecv2.EvaluateResult{Status: osspecv2.EvaluateStatus_UNKNOWN, ReasonCode: "rego_error"}, fmt.Errorf("rego query %q must return object, got %T", rule.Check.Query, rs[0].Expressions[0].Value)
	}

	out, err := evaluateResultFromMap(resultMap)
	if err != nil {
		return osspecv2.EvaluateResult{Status: osspecv2.EvaluateStatus_UNKNOWN, ReasonCode: "invalid_status"}, err
	}
	return out, nil
}

func paramsToASTTerm(defaults, overrides map[string]any) (*ast.Term, error) {
	if len(defaults) == 0 && len(overrides) == 0 {
		return ruleASTEmptyObject, nil
	}
	merged := make(map[string]any, len(defaults)+len(overrides))
	for k, v := range defaults {
		merged[k] = v
	}
	for k, v := range overrides {
		merged[k] = v
	}
	val, err := ast.InterfaceToValue(merged)
	if err != nil {
		return nil, err
	}
	return ast.NewTerm(val), nil
}

func datasetRowsToASTTerm(rows []json.RawMessage) (*ast.Term, error) {
	if len(rows) == 0 {
		return ast.NewTerm(ast.NewObject([2]*ast.Term{ruleASTKeyRows, ruleASTEmptyArray})), nil
	}
	elems := make([]*ast.Term, 0, len(rows))
	for i, raw := range rows {
		if len(raw) == 0 {
			continue
		}
		val, err := ast.ValueFromReader(bytes.NewReader(raw))
		if err != nil {
			return nil, fmt.Errorf("row %d: %w", i, err)
		}
		elems = append(elems, ast.NewTerm(val))
	}
	return ast.NewTerm(ast.NewObject([2]*ast.Term{ruleASTKeyRows, ast.ArrayTerm(elems...)})), nil
}

func datasetErrorToASTTerm(kind, msg string) *ast.Term {
	errObj := ast.NewObject(
		[2]*ast.Term{ruleASTKeyKind, ast.StringTerm(kind)},
		[2]*ast.Term{ruleASTKeyMessage, ast.StringTerm(msg)},
	)
	return ast.NewTerm(ast.NewObject(
		[2]*ast.Term{ruleASTKeyRows, ast.NullTerm()},
		[2]*ast.Term{ruleASTKeyError, ast.NewTerm(errObj)},
	))
}

func evaluateResultFromMap(result map[string]any) (osspecv2.EvaluateResult, error) {
	statusValue, ok := result["status"]
	status, err := evaluateStatusFromAny(statusValue, ok)
	if err != nil {
		return osspecv2.EvaluateResult{Status: osspecv2.EvaluateStatus_UNKNOWN, ReasonCode: "invalid_status"}, err
	}
	var reasonCode string
	if s, ok := result["reason_code"].(string); ok {
		reasonCode = strings.TrimSpace(s)
	} else {
		reasonCode = strings.TrimSpace(fmt.Sprint(result["reason_code"]))
	}
	out := osspecv2.EvaluateResult{
		Status:     status,
		ReasonCode: reasonCode,
	}
	out.SelectedCount, _ = evalIntFromAny(result["selected_count"])
	out.PassedCount, _ = evalIntFromAny(result["passed_count"])
	out.CountValue, _ = evalIntFromAny(result["count_value"])
	if target, ok := evalIntFromAny(result["target_value"]); ok {
		out.TargetValue = &target
	}
	return out, nil
}

func evaluateStatusFromAny(value any, ok bool) (osspecv2.EvaluateStatus, error) {
	if !ok || value == nil {
		return osspecv2.EvaluateStatus_UNKNOWN, fmt.Errorf("rego result.status is required")
	}
	var s string
	if sv, ok := value.(string); ok {
		s = strings.TrimSpace(sv)
	} else {
		s = strings.TrimSpace(fmt.Sprint(value))
	}
	status := osspecv2.EvaluateStatus(s)
	switch status {
	case osspecv2.EvaluateStatus_PASS, osspecv2.EvaluateStatus_FAIL, osspecv2.EvaluateStatus_UNKNOWN:
		return status, nil
	case "":
		return osspecv2.EvaluateStatus_UNKNOWN, fmt.Errorf("rego result.status is required")
	default:
		return osspecv2.EvaluateStatus_UNKNOWN, fmt.Errorf("rego result.status %q is invalid", status)
	}
}

func evalIntFromAny(value any) (int, bool) {
	switch v := value.(type) {
	case int:
		return v, true
	case int64:
		return evalIntFromInt64(v)
	case float64:
		if math.IsNaN(v) || math.IsInf(v, 0) || math.Trunc(v) != v {
			return 0, false
		}
		return evalIntFromInt64(int64(v))
	case json.Number:
		return evalIntFromString(v.String())
	case string:
		return evalIntFromString(v)
	default:
		return 0, false
	}
}

func evalIntFromString(value string) (int, bool) {
	value = strings.TrimSpace(value)
	if value == "" {
		return 0, false
	}
	if i, err := strconv.ParseInt(value, 10, strconv.IntSize); err == nil {
		return evalIntFromInt64(i)
	}
	if strings.Contains(value, "/") {
		return 0, false
	}
	rat, ok := new(big.Rat).SetString(value)
	if !ok || !rat.IsInt() {
		return 0, false
	}
	if rat.Cmp(big.NewRat(int64(math.MinInt), 1)) < 0 || rat.Cmp(big.NewRat(int64(math.MaxInt), 1)) > 0 {
		return 0, false
	}
	return evalIntFromInt64(rat.Num().Int64())
}

func evalIntFromInt64(value int64) (int, bool) {
	if value < int64(math.MinInt) || value > int64(math.MaxInt) {
		return 0, false
	}
	return int(value), true
}
