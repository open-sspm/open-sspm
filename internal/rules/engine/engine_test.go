package engine

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/golang-migrate/migrate/v4"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	runtimev2 "github.com/open-sspm/open-sspm-spec/gen/go/opensspm/runtime/v2"
	osspecv2 "github.com/open-sspm/open-sspm-spec/gen/go/opensspm/spec/v2"
	"github.com/open-sspm/open-sspm/internal/db/gen"
	"github.com/open-sspm/open-sspm/internal/findings"
	"github.com/open-sspm/open-sspm/internal/testdb"
)

type fakeDatasets struct {
	data map[string][]any
	errs map[string]runtimev2.DatasetErrorKind
}

func (f *fakeDatasets) GetDataset(ctx context.Context, ref runtimev2.DatasetRef) runtimev2.DatasetResult {
	_ = ctx

	key := ref.Dataset
	if f.errs != nil {
		if kind, ok := f.errs[key]; ok {
			return runtimev2.DatasetResult{Error: &runtimev2.DatasetError{Kind: kind}}
		}
	}

	rows, ok := f.data[key]
	if !ok {
		return runtimev2.DatasetResult{Error: &runtimev2.DatasetError{Kind: runtimev2.DatasetErrorKind_MISSING_DATASET}}
	}

	raw := make([]json.RawMessage, 0, len(rows))
	for _, row := range rows {
		b, err := json.Marshal(row)
		if err != nil {
			return runtimev2.DatasetResult{Error: &runtimev2.DatasetError{Kind: runtimev2.DatasetErrorKind_ENGINE_ERROR, Message: err.Error()}}
		}
		raw = append(raw, json.RawMessage(b))
	}
	return runtimev2.DatasetResult{Rows: raw}
}

func TestEvalCheck(t *testing.T) {
	t.Parallel()

	sharedPolicyDoc, err := json.Marshal(osspecv2.RulesetDoc{
		Ruleset: osspecv2.Ruleset{Policy: &osspecv2.RegoPolicy{Rego: idleTimeoutRego}},
	})
	if err != nil {
		t.Fatalf("marshal ruleset definition: %v", err)
	}

	cases := []struct {
		name              string
		datasets          *fakeDatasets
		rulesetDefinition []byte
		rule              osspecv2.Rule
		wantStatus        string
		wantErrorKind     string
	}{
		{
			name: "rego pass",
			datasets: &fakeDatasets{
				data: map[string][]any{
					"okta:policies/sign-on": {
						map[string]any{"id": "a", "session": map[string]any{"max_idle_minutes": float64(10)}},
						map[string]any{"id": "b", "session": map[string]any{"max_idle_minutes": float64(15)}},
					},
				},
			},
			rule:       regoRule("Idle timeout", []string{"okta:policies/sign-on"}, idleTimeoutRego, map[string]any{"max_idle_minutes": float64(15)}),
			wantStatus: "pass",
		},
		{
			name: "uses shared ruleset policy",
			datasets: &fakeDatasets{
				data: map[string][]any{
					"okta:policies/sign-on": {
						map[string]any{"id": "a", "session": map[string]any{"max_idle_minutes": float64(15)}},
					},
				},
			},
			rulesetDefinition: sharedPolicyDoc,
			rule:              regoRule("Idle timeout", []string{"okta:policies/sign-on"}, "", map[string]any{"max_idle_minutes": float64(15)}),
			wantStatus:        "pass",
		},
		{
			name: "rego fail",
			datasets: &fakeDatasets{
				data: map[string][]any{
					"okta:policies/sign-on": {
						map[string]any{"id": "a", "session": map[string]any{"max_idle_minutes": float64(30)}},
					},
				},
			},
			rule:       regoRule("Idle timeout", []string{"okta:policies/sign-on"}, idleTimeoutRego, map[string]any{"max_idle_minutes": float64(15)}),
			wantStatus: "fail",
		},
		{
			name: "missing dataset is policy unknown",
			datasets: &fakeDatasets{
				data: map[string][]any{},
				errs: map[string]runtimev2.DatasetErrorKind{
					"missing": runtimev2.DatasetErrorKind_MISSING_DATASET,
				},
			},
			rule:          regoRule("Missing dataset", []string{"missing"}, datasetErrorRego, nil),
			wantStatus:    "unknown",
			wantErrorKind: "",
		},
		{
			name:     "manual rule is unknown",
			datasets: &fakeDatasets{data: map[string][]any{}},
			rule: osspecv2.Rule{
				Title:      "Manual control",
				Monitoring: osspecv2.Monitoring{Status: osspecv2.MonitoringStatus_MANUAL},
			},
			wantStatus: "unknown",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := &Engine{Datasets: tc.datasets}
			ev, err := e.evalCheckWithCache(context.Background(), tc.rulesetDefinition, "rs", "rule", tc.rule, map[string]any{}, nil)
			if err != nil {
				t.Fatalf("evalCheckWithCache error: %v", err)
			}
			if ev == nil || ev.Status != tc.wantStatus || ev.ErrorKind != tc.wantErrorKind {
				t.Fatalf("evalCheckWithCache() = %+v, want status=%q errorKind=%q", ev, tc.wantStatus, tc.wantErrorKind)
			}
		})
	}
}

func TestRulesetOverrideFallsBackToAggregateSourceName(t *testing.T) {
	testdb.WithDatabase(t, testdb.Options{NamePrefix: "rules_engine_overrides"}, func(ctx context.Context, pool *pgxpool.Pool, migrator *migrate.Migrate) {
		testdb.MigrateUp(t, migrator)

		q := gen.New(pool)
		e := &Engine{Q: q}
		ruleset := seedEngineRuleset(t, ctx, q)
		scopeKind := "connector_instance"
		sourceKind := "okta"
		sourceName := "example.okta.com"

		if _, err := q.UpsertRulesetOverride(ctx, gen.UpsertRulesetOverrideParams{
			RulesetID:  ruleset.ID,
			ScopeKind:  scopeKind,
			SourceKind: sourceKind,
			SourceName: "",
			Enabled:    false,
		}); err != nil {
			t.Fatalf("UpsertRulesetOverride(aggregate) err = %v", err)
		}
		disabled, err := e.isRulesetDisabled(ctx, ruleset.ID, scopeKind, sourceKind, sourceName)
		if err != nil {
			t.Fatalf("isRulesetDisabled(aggregate fallback) err = %v", err)
		}
		if !disabled {
			t.Fatalf("ruleset override did not fall back from source %q to aggregate source", sourceName)
		}

		if _, err := q.UpsertRulesetOverride(ctx, gen.UpsertRulesetOverrideParams{
			RulesetID:  ruleset.ID,
			ScopeKind:  scopeKind,
			SourceKind: sourceKind,
			SourceName: sourceName,
			Enabled:    true,
		}); err != nil {
			t.Fatalf("UpsertRulesetOverride(exact) err = %v", err)
		}
		disabled, err = e.isRulesetDisabled(ctx, ruleset.ID, scopeKind, sourceKind, sourceName)
		if err != nil {
			t.Fatalf("isRulesetDisabled(exact) err = %v", err)
		}
		if disabled {
			t.Fatalf("exact ruleset override did not win over aggregate fallback")
		}
	})
}

func TestEngineRunSelectsScopedInputs(t *testing.T) {
	testdb.WithDatabase(t, testdb.Options{NamePrefix: "rules_engine_inputs"}, func(ctx context.Context, pool *pgxpool.Pool, migrator *migrate.Migrate) {
		testdb.MigrateUp(t, migrator)
		q := gen.New(pool)
		rs, missing := seedEngineRule(t, ctx, q)
		disabled := seedRule(t, ctx, q, rs.ID, "disabled")
		enabled := seedRule(t, ctx, q, rs.ID, "enabled")
		expires := seedRule(t, ctx, q, rs.ID, "expires")
		now := time.Date(2026, time.May, 21, 12, 0, 0, 0, time.UTC)
		c := Context{ScopeKind: rs.ScopeKind, SourceKind: "okta", SourceName: "example.okta.com", EvaluatedAt: now}
		aggregate := c
		aggregate.SourceName = ""

		override := func(rule gen.Rule, source string, enabled bool) {
			t.Helper()
			if _, err := q.UpsertRuleOverride(ctx, gen.UpsertRuleOverrideParams{
				RuleID: rule.ID, ScopeKind: c.ScopeKind, SourceKind: c.SourceKind, SourceName: source,
				Enabled: enabled, Params: []byte(`{"limit":2}`),
			}); err != nil {
				t.Fatal(err)
			}
		}
		override(missing, "other.okta.com", false)
		override(disabled, "", false)
		attestRule(t, ctx, q, c, disabled.ID, "fail")
		override(enabled, "", false)
		override(enabled, c.SourceName, true)
		attestRule(t, ctx, q, aggregate, enabled.ID, "pass")
		override(expires, "", true)
		attestRule(t, ctx, q, aggregate, expires.ID, "pass")
		if _, err := q.UpsertRuleAttestation(ctx, gen.UpsertRuleAttestationParams{
			RuleID: expires.ID, ScopeKind: c.ScopeKind, SourceKind: c.SourceKind, SourceName: c.SourceName,
			Status: "fail", Notes: "exact", ExpiresAt: pgtype.Timestamptz{Time: now, Valid: true},
		}); err != nil {
			t.Fatal(err)
		}

		e := Engine{Q: q, DB: pool}
		if err := e.Run(ctx, c); err != nil {
			t.Fatal(err)
		}
		assertEngineCount(t, ctx, pool, `SELECT count(*) FROM findings WHERE ruleset_id = $1`, 4, rs.Key)
		for key, want := range map[string]string{
			missing.Key:  "unknown",
			disabled.Key: "not_applicable",
			enabled.Key:  "pass",
			expires.Key:  "fail",
		} {
			var got string
			if err := pool.QueryRow(ctx, `SELECT output #>> '{rule_result,status}' FROM findings
				WHERE ruleset_id = $1 AND rule_id = $2`, rs.Key, key).Scan(&got); err != nil {
				t.Fatal(err)
			}
			if got != want {
				t.Errorf("%s status = %q, want %q", key, got, want)
			}
		}
		assertEngineCount(t, ctx, pool, `SELECT count(*) FROM findings WHERE rule_id = $1
			AND output #>> '{evidence,attestation,notes}' = 'exact'`, 1, expires.Key)

		c.EvaluatedAt = now.Add(time.Microsecond)
		if err := e.Run(ctx, c); err != nil {
			t.Fatal(err)
		}
		assertEngineCount(t, ctx, pool, `SELECT count(*) FROM findings WHERE rule_id = $1
			AND output #>> '{rule_result,status}' = 'unknown'
			AND output #>> '{evidence,params,limit}' = '2'
			AND output #> '{evidence,attestation}' IS NULL`, 1, expires.Key)

		if err := e.Run(ctx, aggregate); err != nil {
			t.Fatal(err)
		}
		assertEngineCount(t, ctx, pool, `SELECT count(*) FROM findings WHERE scope_source_name = ''
			AND rule_id = $1 AND output #>> '{rule_result,status}' = 'not_applicable'`, 1, enabled.Key)
		assertEngineCount(t, ctx, pool, `SELECT count(*) FROM findings WHERE scope_source_name = ''
			AND rule_id = $1 AND output #>> '{rule_result,status}' = 'pass'`, 1, expires.Key)
	})
}

func TestRuleFindingResultKeepsActionableNonPassStatusesOpen(t *testing.T) {
	ruleset := gen.Ruleset{Key: "cis.okta.idaas_stig.v2"}
	rule := &gen.ListRuleEvaluationInputsRow{Key: "mfa-required", Title: "MFA required", Severity: "high"}
	evalCtx := Context{ScopeKind: "connector_instance", SourceKind: "okta", SourceName: "example.okta.com"}
	evalCtx.EvaluatedAt = time.Date(2026, time.May, 21, 12, 0, 0, 0, time.UTC)

	for _, tc := range []struct {
		status string
		want   findings.Status
	}{
		{status: "fail", want: findings.StatusOpen},
		{status: "error", want: findings.StatusOpen},
		{status: "unknown", want: findings.StatusOpen},
		{status: "pass", want: findings.StatusResolved},
		{status: "not_applicable", want: findings.StatusResolved},
		{status: "skipped", want: findings.StatusResolved},
	} {
		got := ruleFindingResult(ruleset, rule, evalCtx, Evaluation{
			Status:          tc.status,
			EvidenceSummary: tc.status,
			EvidenceJSON:    []byte(`{}`),
		})
		if ids, ok := got.Output["rule_result"].(map[string]any)["affected_resource_ids"].([]string); !ok || ids == nil || len(ids) != 0 {
			t.Fatalf("affected_resource_ids = %#v, want empty array", ids)
		}
		if got.Status != tc.want {
			t.Fatalf("status %q mapped to %q, want %q", tc.status, got.Status, tc.want)
		}
	}
}

func TestEngineRunFindingTransitions(t *testing.T) {
	testdb.WithDatabase(t, testdb.Options{NamePrefix: "rules_engine_batch"}, func(ctx context.Context, pool *pgxpool.Pool, migrator *migrate.Migrate) {
		testdb.MigrateUp(t, migrator)
		q := gen.New(pool)
		rs, first := seedEngineRule(t, ctx, q)
		second := seedRule(t, ctx, q, rs.ID, "second")
		opened := time.Date(2026, time.May, 21, 13, 0, 0, 0, time.UTC)
		e := Engine{Q: q, DB: pool, Now: func() time.Time { return opened }}
		c := Context{ScopeKind: rs.ScopeKind, SourceKind: "okta", SourceName: "example.okta.com"}
		for _, id := range []int64{first.ID, second.ID} {
			attestRule(t, ctx, q, c, id, "fail")
		}
		for range 2 {
			if err := e.Run(ctx, c); err != nil {
				t.Fatal(err)
			}
			assertEngineCount(t, ctx, pool, `SELECT count(*) FROM findings WHERE ruleset_id = $1 AND status = 'open' AND first_seen_at = $2`, 2, rs.Key, opened)
			assertEngineCount(t, ctx, pool, `SELECT count(*) FROM finding_events WHERE actor_id = $1`, 2, rs.Key)
		}

		c.EvaluatedAt = opened.Add(time.Hour)
		for _, id := range []int64{first.ID, second.ID} {
			attestRule(t, ctx, q, c, id, "pass")
		}
		if err := e.Run(ctx, c); err != nil {
			t.Fatal(err)
		}
		assertEngineCount(t, ctx, pool, `SELECT count(*) FROM findings WHERE ruleset_id = $1 AND status = 'resolved'
			AND first_seen_at = $2 AND last_seen_at = $3 AND resolved_at = $3`, 2, rs.Key, opened, c.EvaluatedAt)
		assertEngineCount(t, ctx, pool, `SELECT count(*) FROM finding_events WHERE actor_id = $1 AND old_status = 'open' AND event_type = 'resolved'`, 2, rs.Key)
	})
}

func TestEngineRunPreservesTransitionsForDuplicateFindingKeys(t *testing.T) {
	testdb.WithDatabase(t, testdb.Options{NamePrefix: "rules_engine_duplicate"}, func(ctx context.Context, pool *pgxpool.Pool, migrator *migrate.Migrate) {
		testdb.MigrateUp(t, migrator)
		q := gen.New(pool)
		rs := seedEngineRuleset(t, ctx, q)
		// Insert in reverse key order. Both rules normalize to the same finding.
		second := seedRule(t, ctx, q, rs.ID, "mfa-required ")
		first := seedRule(t, ctx, q, rs.ID, "mfa-required")
		c := Context{ScopeKind: rs.ScopeKind, SourceKind: "okta", SourceName: "example.okta.com"}
		attestRule(t, ctx, q, c, first.ID, "fail")
		attestRule(t, ctx, q, c, second.ID, "pass")
		e := Engine{Q: q, DB: pool}
		if err := e.Run(ctx, c); err != nil {
			t.Fatal(err)
		}
		assertEngineCount(t, ctx, pool, `SELECT count(*) FROM findings WHERE ruleset_id = $1 AND status = 'resolved'`, 1, rs.Key)
		assertEngineCount(t, ctx, pool, `SELECT count(*) FROM finding_events WHERE actor_id = $1 AND event_type = 'opened'`, 1, rs.Key)
		assertEngineCount(t, ctx, pool, `SELECT count(*) FROM finding_events WHERE actor_id = $1 AND old_status = 'open' AND event_type = 'resolved'`, 1, rs.Key)
	})
}

func TestEngineRunKeepsValidFindingsOnInvalidRule(t *testing.T) {
	testdb.WithDatabase(t, testdb.Options{NamePrefix: "rules_engine_tx"}, func(ctx context.Context, pool *pgxpool.Pool, migrator *migrate.Migrate) {
		testdb.MigrateUp(t, migrator)
		q := gen.New(pool)
		rs, rule := seedEngineRule(t, ctx, q)
		seedRule(t, ctx, q, rs.ID, " ")
		for _, tc := range []struct {
			source string
			db     *pgxpool.Pool
		}{{"fallback", pool}, {"no-tx", nil}} {
			e := Engine{Q: q, DB: tc.db}
			c := Context{ScopeKind: rs.ScopeKind, SourceKind: "okta", SourceName: tc.source}
			if err := e.Run(ctx, c); !errors.Is(err, findings.ErrInvalidResult) {
				t.Fatalf("%s: Run() err = %v, want invalid finding", tc.source, err)
			}
			assertEngineCount(t, ctx, pool, `SELECT count(*) FROM findings WHERE ruleset_id = $1 AND source_name = $2`, 1, rs.Key, tc.source)
			assertEngineCount(t, ctx, pool, `SELECT count(*) FROM findings WHERE ruleset_id = $1 AND source_name = $2 AND rule_id = $3`, 1, rs.Key, tc.source, rule.Key)
		}
	})
}

func attestRule(t *testing.T, ctx context.Context, q *gen.Queries, c Context, ruleID int64, status string) {
	t.Helper()
	if _, err := q.UpsertRuleAttestation(ctx, gen.UpsertRuleAttestationParams{
		RuleID:     ruleID,
		ScopeKind:  c.ScopeKind,
		SourceKind: c.SourceKind,
		SourceName: c.SourceName,
		Status:     status,
	}); err != nil {
		t.Fatal(err)
	}
}

func seedEngineRule(t *testing.T, ctx context.Context, q *gen.Queries) (gen.Ruleset, gen.Rule) {
	t.Helper()
	ruleset := seedEngineRuleset(t, ctx, q)
	return ruleset, seedRule(t, ctx, q, ruleset.ID, "mfa-required")
}

func seedEngineRuleset(t *testing.T, ctx context.Context, q *gen.Queries) gen.Ruleset {
	t.Helper()
	ruleset, err := q.UpsertRuleset(ctx, gen.UpsertRulesetParams{
		Key:            "cis.okta.idaas_stig.v2",
		Name:           "CIS Okta",
		Description:    "Okta STIG",
		Source:         "test",
		SourceVersion:  "v2",
		SourceDate:     pgtype.Date{Time: time.Date(2026, time.May, 1, 0, 0, 0, 0, time.UTC), Valid: true},
		ScopeKind:      "connector_instance",
		ConnectorKind:  pgtype.Text{String: "okta", Valid: true},
		Status:         "active",
		DefinitionHash: "test-hash",
		DefinitionJson: []byte(`{"key":"cis.okta.idaas_stig.v2"}`),
	})
	if err != nil {
		t.Fatalf("UpsertRuleset() err = %v", err)
	}
	return ruleset
}

func seedRule(t *testing.T, ctx context.Context, q *gen.Queries, rulesetID int64, key string) gen.Rule {
	t.Helper()
	rule, err := q.UpsertRule(ctx, gen.UpsertRuleParams{
		RulesetID:        rulesetID,
		Key:              key,
		Title:            "MFA required",
		Summary:          "Summary",
		Category:         "identity",
		Severity:         "high",
		MonitoringStatus: "manual",
		IsActive:         true,
		DefinitionJson:   []byte(`{"monitoring":{"status":"manual"},"parameters":{"limit":1}}`),
	})
	if err != nil {
		t.Fatalf("UpsertRule() err = %v", err)
	}
	return rule
}

func assertEngineCount(t *testing.T, ctx context.Context, pool *pgxpool.Pool, query string, want int, args ...any) {
	t.Helper()
	var got int
	if err := pool.QueryRow(ctx, query, args...).Scan(&got); err != nil {
		t.Fatalf("count query err = %v", err)
	}
	if got != want {
		t.Fatalf("count = %d, want %d", got, want)
	}
}

func regoRule(title string, requiredData []string, rego string, defaults map[string]any) osspecv2.Rule {
	rule := osspecv2.Rule{
		Key:          "rule",
		Title:        title,
		Monitoring:   osspecv2.Monitoring{Status: osspecv2.MonitoringStatus_AUTOMATED},
		RequiredData: requiredData,
		Check: &osspecv2.Check{
			Engine:  osspecv2.CheckEngine_REGO,
			Package: "opensspm.tests",
			Query:   "data.opensspm.tests.result",
			Rego:    rego,
		},
	}
	if defaults != nil {
		rule.Parameters = defaults
	}
	return rule
}

const idleTimeoutRego = `package opensspm.tests

rows := object.get(object.get(input.datasets, "okta:policies/sign-on", {}), "rows", [])
passed := [r |
  r := rows[_]
  object.get(object.get(r, "session", {}), "max_idle_minutes", 999999) <= input.params.max_idle_minutes
]

result := {
  "status": "pass",
  "selected_count": count(rows),
  "passed_count": count(passed),
  "count_value": count(passed),
} if {
  count(rows) > 0
  count(passed) == count(rows)
}

result := {
  "status": "fail",
  "selected_count": count(rows),
  "passed_count": count(passed),
  "count_value": count(passed),
} if {
  count(rows) > 0
  count(passed) != count(rows)
}`

const datasetErrorRego = `package opensspm.tests

result := {"status": "unknown", "reason_code": sprintf("dataset_%s", [kind])} if {
  err := object.get(object.get(input.datasets, "missing", {}), "error", null)
  err != null
  kind := object.get(err, "kind", "engine_error")
}`
