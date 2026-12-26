package engine

import (
	"context"
	"encoding/json"
	"reflect"
	"testing"

	"github.com/open-policy-agent/opa/v1/ast"
	osspecv2 "github.com/open-sspm/open-sspm-spec/gen/go/opensspm/spec/v2"
)

func TestEvaluateRuleCachedMatchesSpecEvaluator(t *testing.T) {
	ctx := context.Background()

	// 1. Verify synthetic edge cases (nil RequiredData, dataset errors, params, pass/fail/unknown).
	edgeModule := `package test.parity

result := {"status": "pass", "reason_code": "all_good", "selected_count": 2, "passed_count": 2, "count_value": 2, "target_value": 1} if {
	input.rule.required_data == null
	count(input.datasets["ds:a"].rows) == 2
	input.params.min_count == 1
} else := {"status": "fail", "reason_code": "threshold_missed", "selected_count": 1, "passed_count": 0} if {
	input.datasets["ds:a"].error == null
} else := {"status": "unknown", "reason_code": input.datasets["ds:a"].error.kind}
`
	edgeCases := []struct {
		name         string
		requiredData []string
		datasets     map[string]osspecv2.DatasetInput
		params       map[string]any
	}{
		{
			name:         "nil required_data pass",
			requiredData: nil,
			datasets:     map[string]osspecv2.DatasetInput{"ds:a": {Rows: []any{map[string]any{"id": 1}, map[string]any{"id": 2}}}},
			params:       map[string]any{"min_count": 1},
		},
		{
			name:         "empty required_data fail",
			requiredData: []string{},
			datasets:     map[string]osspecv2.DatasetInput{"ds:a": {Rows: []any{map[string]any{"id": 1}}}},
			params:       map[string]any{"min_count": 1},
		},
		{
			name:         "dataset error unknown",
			requiredData: []string{"ds:a"},
			datasets: map[string]osspecv2.DatasetInput{
				"ds:a": {Error: &osspecv2.DatasetInputError{Kind: osspecv2.DatasetErrorKind("sync_failed"), Message: "boom"}},
			},
		},
	}

	for _, tc := range edgeCases {
		t.Run(tc.name, func(t *testing.T) {
			rule := &osspecv2.Rule{
				Key:          "TEST-1",
				Title:        "Parity check",
				RequiredData: tc.requiredData,
				Check: &osspecv2.Check{
					Engine: osspecv2.CheckEngine_REGO,
					Query:  "data.test.parity.result",
					Rego:   edgeModule,
				},
			}
			want, wantErr := osspecv2.EvaluateRule(nil, rule, osspecv2.EvaluateInput{
				Datasets: tc.datasets,
				Params:   tc.params,
			})
			terms := make(map[string]*ast.Term, len(tc.datasets))
			for k, ds := range tc.datasets {
				if ds.Error != nil {
					terms[k] = datasetErrorToASTTerm(string(ds.Error.Kind), ds.Error.Message)
				} else {
					rawRows := make([]json.RawMessage, len(ds.Rows))
					for i, r := range ds.Rows {
						b, err := json.Marshal(r)
						if err != nil {
							t.Fatalf("marshal row: %v", err)
						}
						rawRows[i] = b
					}
					term, err := datasetRowsToASTTerm(rawRows)
					if err != nil {
						t.Fatalf("datasetRowsToASTTerm: %v", err)
					}
					terms[k] = term
				}
			}
			got, gotErr := evaluateRuleCached(ctx, nil, rule, terms, tc.params)
			if (wantErr != nil) != (gotErr != nil) {
				t.Fatalf("err mismatch: got %v, want %v", gotErr, wantErr)
			}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("result mismatch:\ngot  %+v\nwant %+v", got, want)
			}
		})
	}

	// 2. Verify parity across all embedded Open SSPM spec rulesets (empty datasets & error datasets).
	desc := osspecv2.GeneratedDescriptor
	if len(desc.Rulesets) == 0 {
		t.Fatal("expected embedded rulesets")
	}
	checked := 0
	for i := range desc.Rulesets {
		rs := desc.Rulesets[i].Object.Ruleset
		for j := range rs.Rules {
			rule := rs.Rules[j]
			if rule.Check == nil || rule.Check.Engine != osspecv2.CheckEngine_REGO {
				continue
			}
			for _, withErr := range []bool{false, true} {
				datasets := make(map[string]osspecv2.DatasetInput, len(rule.RequiredData))
				terms := make(map[string]*ast.Term, len(rule.RequiredData))
				for _, key := range rule.RequiredData {
					if withErr {
						datasets[key] = osspecv2.DatasetInput{
							Error: &osspecv2.DatasetInputError{
								Kind:    osspecv2.DatasetErrorKind("sync_failed"),
								Message: "simulated sync failure",
							},
						}
						terms[key] = datasetErrorToASTTerm("sync_failed", "simulated sync failure")
					} else {
						datasets[key] = osspecv2.DatasetInput{Rows: []any{}}
						term, err := datasetRowsToASTTerm(nil)
						if err != nil {
							t.Fatalf("datasetRowsToASTTerm: %v", err)
						}
						terms[key] = term
					}
				}
				want, wantErr := osspecv2.EvaluateRule(&rs, &rule, osspecv2.EvaluateInput{Datasets: datasets})
				// Upstream open-sspm-spec formats missing reason_code via fmt.Sprint(nil) as "<nil>",
				// whereas evaluateRuleCached intentionally normalizes missing/nil reason_code to "".
				if want.ReasonCode == "<nil>" {
					want.ReasonCode = ""
				}
				got, gotErr := evaluateRuleCached(ctx, &rs, &rule, terms, nil)
				if (wantErr != nil) != (gotErr != nil) {
					t.Fatalf("%s/%s (withErr=%v) err mismatch: got %v, want %v", rs.Key, rule.Key, withErr, gotErr, wantErr)
				}
				if !reflect.DeepEqual(got, want) {
					t.Fatalf("%s/%s (withErr=%v) result mismatch:\ngot  %+v\nwant %+v", rs.Key, rule.Key, withErr, got, want)
				}
				checked++
			}
		}
	}
	if checked == 0 {
		t.Fatal("expected at least one embedded rego rule checked")
	}
}

func TestEvaluateResultFromMapTreatsMissingAndNilReasonCodeAsEmpty(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name   string
		result map[string]any
		want   string
	}{
		{name: "missing reason_code", result: map[string]any{"status": "pass"}, want: ""},
		{name: "nil reason_code", result: map[string]any{"status": "pass", "reason_code": nil}, want: ""},
		{name: "string reason_code", result: map[string]any{"status": "fail", "reason_code": " missing_mfa "}, want: "missing_mfa"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, err := evaluateResultFromMap(tc.result)
			if err != nil {
				t.Fatalf("evaluateResultFromMap() err = %v", err)
			}
			if got.ReasonCode != tc.want {
				t.Fatalf("ReasonCode = %q, want %q", got.ReasonCode, tc.want)
			}
		})
	}
}
