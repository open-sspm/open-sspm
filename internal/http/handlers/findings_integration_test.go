package handlers

import (
	"context"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/labstack/echo/v5"
	"github.com/open-sspm/open-sspm/internal/connectors/configstore"
	"github.com/open-sspm/open-sspm/internal/db/gen"
	"github.com/open-sspm/open-sspm/internal/findings"
	"github.com/open-sspm/open-sspm/internal/http/viewmodels"
)

type rulesetReadCounter struct {
	gen.DBTX
	total, overrides int
}

func (db *rulesetReadCounter) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	db.total++
	return db.DBTX.Query(ctx, sql, args...)
}

func (db *rulesetReadCounter) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	db.total++
	if strings.Contains(sql, "-- name: GetRulesetOverride :one") {
		db.overrides++
	}
	return db.DBTX.QueryRow(ctx, sql, args...)
}

func TestHandleFindingsRulesetAggregatesAllConfiguredSources(t *testing.T) {
	withCommandSearchTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries, h *Handlers) {
		upsertCommandSearchConnectorConfig(t, ctx, pool, configstore.KindOkta, true, configstore.OktaConfig{
			Domain: "example.okta.com",
			Token:  "okta-token",
		})
		seedFindingsHandlerConnectorSource(t, ctx, q, "second.okta.com", true)
		seedFindingsHandlerConnectorSource(t, ctx, q, "retired.okta.com", false)

		ruleset := seedRulesetForFindingsHandler(t, ctx, q)
		rule := seedRuleForFindingsHandler(t, ctx, q, ruleset.ID, "001-aggregate")

		evaluatedAt := time.Date(2026, time.May, 21, 9, 0, 0, 0, time.UTC)
		writer := findings.NewWriter(q)
		if err := writer.Write(ctx, canonicalRuleFindingForHandler(ruleset.Key, rule, "pass", findings.StatusResolved, evaluatedAt)); err != nil {
			t.Fatalf("Write(example pass) err = %v", err)
		}
		if err := writer.Write(ctx, canonicalRuleFindingForHandlerSource(ruleset.Key, rule, "second.okta.com", "fail", findings.StatusOpen, evaluatedAt.Add(time.Minute))); err != nil {
			t.Fatalf("Write(second fail) err = %v", err)
		}
		if err := writer.Write(ctx, canonicalRuleFindingForHandlerSource(ruleset.Key, rule, "retired.okta.com", "error", findings.StatusResolved, evaluatedAt.Add(2*time.Minute))); err != nil {
			t.Fatalf("Write(retired error) err = %v", err)
		}

		catalog, response := newTestContext(http.MethodGet, "http://example.com/findings")
		if err := h.HandleFindings(catalog); err != nil {
			t.Fatal(err)
		}
		catalogBody := response.Body.String()
		for _, want := range []string{"1 failing", "1 of 1", "May 21, 2026", "/findings/rulesets/" + ruleset.Key + "?status=fail"} {
			assertContains(t, catalogBody, want)
		}
		c, _ := newTestContext(http.MethodGet, "http://example.com/findings/rulesets/"+ruleset.Key)
		data, err := h.buildFindingsRulesetViewData(ctx, c, ruleset, false, nil)
		if err != nil {
			t.Fatalf("buildFindingsRulesetViewData() err = %v", err)
		}
		if data.SourceName != "" {
			t.Fatalf("SourceName = %q, want empty all-configured scope", data.SourceName)
		}
		if len(data.Rules) != 1 || data.Failed != 1 || data.Total != 1 {
			t.Fatalf("rules = %d, want 1", len(data.Rules))
		}
		if got := data.Rules[0].Status; got != "fail" {
			t.Fatalf("rule status = %q, want fail", got)
		}
		filtered, _ := newTestContext(http.MethodGet, "http://example.com/findings/rulesets/"+ruleset.Key+"?q=001-aggregate&status=pass")
		matches, err := h.buildFindingsRulesetViewData(ctx, filtered, ruleset, true, nil)
		if err != nil {
			t.Fatal(err)
		}
		if matches.Total != 1 || matches.Failed != 1 || len(matches.Rules) != 0 {
			t.Fatal("status tabs must count matching rules before the status filter")
		}
		if got := matches.Query.WithStatus("fail").Href(); !strings.HasSuffix(got, "?q=001-aggregate&status=fail") {
			t.Fatalf("switching tabs lost the search: %s", got)
		}
		unmatched, _ := newTestContext(http.MethodGet, "http://example.com/findings/rulesets/"+ruleset.Key+"?q=missing-rule")
		matches, err = h.buildFindingsRulesetViewData(ctx, unmatched, ruleset, true, nil)
		if err != nil || matches.Total != 0 || matches.Failed != 0 {
			t.Fatalf("unmatched query returned counts: %d / %d (%v)", matches.Failed, matches.Total, err)
		}
		if got := data.Rules[0].EvidenceSummary; got != "1 fail, 0 error, 0 unknown, 0 not applicable, 1 pass" {
			t.Fatalf("evidence summary = %q", got)
		}

		seedRuleForFindingsHandler(t, ctx, q, ruleset.ID, "002-unrelated")
		path := "/findings/rulesets/" + ruleset.Key
		card, rec := newTestContext(http.MethodGet, path+"?status=pass&q=001-aggregate")
		card.SetPathValues(echo.PathValues{{Name: "rulesetKey", Value: ruleset.Key}})
		card.Request().Header.Set("HX-Request", "true")
		card.Request().Header.Set("HX-Target", "rules-card")
		previous, redirect := newTestContext(http.MethodPost, "/")
		setFlashToast(previous, viewmodels.ToastViewData{Title: "Saved"})
		card.Request().AddCookie(redirect.Result().Cookies()[0])
		counter := &rulesetReadCounter{DBTX: pool}
		h.Q = gen.New(counter)
		if err := h.HandleFindingsRuleset(card); err != nil {
			t.Fatal(err)
		}
		if counter.overrides != 0 {
			t.Fatalf("rules-card read the shell override %d times", counter.overrides)
		}
		if counter.total != 2 {
			t.Fatalf("rules-card reads with caches disabled = %d, want only the ruleset and current rules", counter.total)
		}
		if hasSetCookie(rec, flashToastCookieName) {
			t.Fatal("rules-card consumed a flash toast meant for the next page")
		}
		if rec.Code != http.StatusOK || rec.Header().Get("HX-Push-Url") != path+"?q=001-aggregate&status=pass" {
			t.Fatalf("card status = %d, push URL = %q", rec.Code, rec.Header().Get("HX-Push-Url"))
		}
		vary := parseVaryHeader(rec.Header().Get("Vary"))
		if vary["hx-request"] != 1 || vary["hx-target"] != 1 {
			t.Fatalf("card Vary = %v", vary)
		}
		body := rec.Body.String()
		assertContains(t, body, "All rules 1")
		assertContains(t, body, "Failing 1")
		assertContains(t, body, "No matching rules")
		assertNotContains(t, body, "← All rulesets")
	})
}

func TestHandleFindingsRulesetShellOverride(t *testing.T) {
	withCommandSearchTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries, h *Handlers) {
		upsertCommandSearchConnectorConfig(t, ctx, pool, configstore.KindOkta, true, configstore.OktaConfig{Domain: "example.okta.com", Token: "demo"})
		rs := seedRulesetForFindingsHandler(t, ctx, q)
		if _, err := q.UpsertRulesetOverride(ctx, gen.UpsertRulesetOverrideParams{
			RulesetID: rs.ID, ScopeKind: rs.ScopeKind, SourceKind: "okta", SourceName: "example.okta.com", Enabled: false,
		}); err != nil {
			t.Fatal(err)
		}

		path := "/findings/rulesets/" + rs.Key
		params := echo.PathValues{{Name: "rulesetKey", Value: rs.Key}}
		page, rec := newTestContext(http.MethodGet, path)
		page.SetPathValues(params)
		page.Request().Header.Set("HX-Target", "rules-card")
		counter := &rulesetReadCounter{DBTX: pool}
		h.Q = gen.New(counter)
		if err := h.HandleFindingsRuleset(page); err != nil {
			t.Fatal(err)
		}
		if counter.overrides != 1 {
			t.Fatalf("full page override reads = %d, want 1", counter.overrides)
		}
		if rec.Code != http.StatusOK || rec.Header().Get("HX-Push-Url") != "" {
			t.Fatalf("page status = %d, push URL = %q", rec.Code, rec.Header().Get("HX-Push-Url"))
		}
		assertContains(t, rec.Body.String(), "This ruleset is disabled.")

		post, rec := newFormTestContext(http.MethodPost, path+"/override", url.Values{"enabled": {"true"}})
		post.SetPathValues(params)
		post.Request().Header.Set("HX-Request", "true")
		post.Request().Header.Set("HX-Target", "rules-card")
		if err := h.HandleFindingsRulesetOverride(post); err != nil {
			t.Fatal(err)
		}
		if rec.Code != http.StatusOK {
			t.Fatalf("override status = %d", rec.Code)
		}
		assertContains(t, rec.Body.String(), "← All rulesets")
		assertNotContains(t, rec.Body.String(), "This ruleset is disabled.")
	})
}

func TestHandleFindingsRuleUsesConcreteConnectorSourceScope(t *testing.T) {
	withCommandSearchTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries, h *Handlers) {
		upsertCommandSearchConnectorConfig(t, ctx, pool, configstore.KindOkta, true, configstore.OktaConfig{
			Domain: "example.okta.com",
			Token:  "okta-token",
		})

		ruleset := seedRulesetForFindingsHandler(t, ctx, q)
		rule := seedRuleForFindingsHandler(t, ctx, q, ruleset.ID, "001-detail")

		evaluatedAt := time.Date(2026, time.May, 21, 9, 0, 0, 0, time.UTC)
		canonical := canonicalRuleFindingForHandler(ruleset.Key, rule, "fail", findings.StatusOpen, evaluatedAt)
		canonical.Output["evidence"] = map[string]any{
			"schema_version": 1,
			"check": map[string]any{
				"type": "manual",
			},
		}
		if err := findings.NewWriter(q).Write(ctx, canonical); err != nil {
			t.Fatalf("Write(canonical detail) err = %v", err)
		}
		if _, err := q.UpsertRuleOverride(ctx, gen.UpsertRuleOverrideParams{
			RuleID:     rule.ID,
			ScopeKind:  "connector_instance",
			SourceKind: "okta",
			SourceName: "example.okta.com",
			Params:     []byte(`{"source":"exact"}`),
			Enabled:    false,
		}); err != nil {
			t.Fatalf("UpsertRuleOverride() err = %v", err)
		}
		if _, err := q.UpsertRuleAttestation(ctx, gen.UpsertRuleAttestationParams{
			RuleID:     rule.ID,
			ScopeKind:  "connector_instance",
			SourceKind: "okta",
			SourceName: "example.okta.com",
			Status:     "not_applicable",
			Notes:      "source-specific attestation",
			ExpiresAt:  pgtype.Timestamptz{Time: evaluatedAt.Add(24 * time.Hour), Valid: true},
		}); err != nil {
			t.Fatalf("UpsertRuleAttestation() err = %v", err)
		}

		c, rec := newTestContext(http.MethodGet, "http://example.com/findings/rulesets/"+ruleset.Key+"/rules/"+rule.Key)
		c.SetPathValues(echo.PathValues{
			{Name: "rulesetKey", Value: ruleset.Key},
			{Name: "ruleKey", Value: rule.Key},
		})

		if err := h.HandleFindingsRule(c); err != nil {
			t.Fatalf("HandleFindingsRule() err = %v", err)
		}
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want %d; body=%s", rec.Code, http.StatusOK, rec.Body.String())
		}

		body := rec.Body.String()
		for _, want := range []string{"example.okta.com", "canonical fail", "source-specific attestation"} {
			if !strings.Contains(body, want) {
				t.Fatalf("body missing %q:\n%s", want, body)
			}
		}
		if strings.Contains(body, "Unknown") {
			t.Fatalf("rule detail fell back to unknown status:\n%s", body)
		}
	})
}

func TestFindingsRuleSettingsResolveIndependently(t *testing.T) {
	withCommandSearchTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries, h *Handlers) {
		rs := seedRulesetForFindingsHandler(t, ctx, q)
		seedRuleForFindingsHandler(t, ctx, q, rs.ID, "other")
		rule := seedRuleForFindingsHandler(t, ctx, q, rs.ID, "settings")
		current := gen.GetFindingRuleCurrentByRulesetKeyAndRuleKeyRow{
			ID: rule.ID, DefinitionJson: []byte(`{"parameters":{"limit":5}}`),
		}
		view := func(scope findingsScope) viewmodels.FindingsRuleViewData {
			t.Helper()
			c, _ := newTestContext(http.MethodGet, "http://example.com/findings/rulesets/"+rs.Key+"/rules/"+rule.Key)
			data, err := h.buildFindingsRuleViewData(ctx, c, rs, current, scope, nil)
			if err != nil {
				t.Fatal(err)
			}
			return data
		}
		checkDefaults := func(scope findingsScope) {
			t.Helper()
			data := view(scope)
			o := data.RuleOverride
			if !data.RulesetOverrideEnabled || !o.Enabled || o.CurrentParamsPretty != "" ||
				len(o.Fields) != 1 || o.Fields[0].DefaultValue != "5" || o.Fields[0].OverrideValue != "" ||
				data.Attestation != (viewmodels.FindingsRuleAttestationViewData{}) {
				t.Fatalf("unexpected settings for %+v: ruleset=%t override=%+v attestation=%+v", scope, data.RulesetOverrideEnabled, o, data.Attestation)
			}
		}

		alpha := findingsScope{ScopeKind: "connector_instance", SourceKind: "okta", SourceName: "alpha"}
		checkDefaults(alpha)
		if _, err := pool.Exec(ctx, `
			INSERT INTO ruleset_overrides (ruleset_id, scope_kind, source_kind, source_name, enabled)
			VALUES ($1, 'connector_instance', 'okta', '', false),
			       ($1, 'connector_instance', 'okta', 'alpha', true)`, rs.ID); err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, `
			INSERT INTO rule_overrides (rule_id, scope_kind, source_kind, source_name, enabled, params)
			VALUES ($1, 'connector_instance', 'okta', '', false, '{"limit":10}'),
			       ($1, 'connector_instance', 'okta', 'beta', true, '{}')`, rule.ID); err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, `
			INSERT INTO rule_attestations (rule_id, scope_kind, source_kind, source_name, status, notes, expires_at)
			VALUES ($1, 'connector_instance', 'okta', '', 'pass', 'fallback', NULL),
			       ($1, 'connector_instance', 'okta', 'alpha', 'fail', ' expired ', '2020-01-02 04:05+02')`, rule.ID); err != nil {
			t.Fatal(err)
		}

		a := view(alpha)
		if !a.RulesetOverrideEnabled || a.RuleOverride.Enabled || len(a.RuleOverride.Fields) != 1 || a.RuleOverride.Fields[0].OverrideValue != "10" {
			t.Fatalf("alpha should inherit only the rule override: ruleset=%t override=%+v", a.RulesetOverrideEnabled, a.RuleOverride)
		}
		if att := a.Attestation; att.Status != "fail" || att.Notes != "expired" || att.ExpiresAtInput != "2020-01-02T02:05" || att.ExpiresAt.Label != "Jan 2, 2020 02:05 UTC" {
			t.Fatalf("expected expired exact attestation in UTC, got %+v", att)
		}
		b := view(findingsScope{ScopeKind: "connector_instance", SourceKind: "okta", SourceName: "beta"})
		if b.RulesetOverrideEnabled || !b.RuleOverride.Enabled || b.RuleOverride.CurrentParamsPretty != "{}" ||
			b.Attestation != (viewmodels.FindingsRuleAttestationViewData{Status: "pass", Notes: "fallback"}) {
			t.Fatalf("beta should inherit ruleset and attestation: ruleset=%t override=%+v attestation=%+v", b.RulesetOverrideEnabled, b.RuleOverride, b.Attestation)
		}
		unnamed := view(findingsScope{ScopeKind: "connector_instance", SourceKind: "okta"})
		if unnamed.RulesetOverrideEnabled || unnamed.RuleOverride.Enabled || unnamed.Attestation != b.Attestation {
			t.Fatal("unnamed scope inherited a named source's settings")
		}
		checkDefaults(findingsScope{ScopeKind: "connector_instance", SourceKind: "github", SourceName: "beta"})
		checkDefaults(findingsScope{ScopeKind: "global", SourceKind: "okta", SourceName: "beta"})
	})
}

func TestHandleFindingsRuleAttestationWritesConcreteConnectorSource(t *testing.T) {
	withCommandSearchTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries, h *Handlers) {
		upsertCommandSearchConnectorConfig(t, ctx, pool, configstore.KindOkta, true, configstore.OktaConfig{
			Domain: "example.okta.com",
			Token:  "okta-token",
		})

		ruleset := seedRulesetForFindingsHandler(t, ctx, q)
		rule := seedRuleForFindingsHandler(t, ctx, q, ruleset.ID, "001-attestation")

		c, rec := newTestContext(http.MethodPost, "http://example.com/findings/rulesets/"+ruleset.Key+"/rules/"+rule.Key+"/attestation")
		c.Request().Header.Set(echo.HeaderContentType, echo.MIMEApplicationForm)
		c.Request().Body = http.NoBody
		c.Request().PostForm = url.Values{
			"status":     {"fail"},
			"expires_at": {""},
			"notes":      {"saved under concrete source"},
		}
		c.SetPathValues(echo.PathValues{
			{Name: "rulesetKey", Value: ruleset.Key},
			{Name: "ruleKey", Value: rule.Key},
		})

		if err := h.HandleFindingsRuleAttestation(c); err != nil {
			t.Fatalf("HandleFindingsRuleAttestation() err = %v", err)
		}
		if rec.Code < 300 || rec.Code > 399 {
			t.Fatalf("status = %d, want redirect; body=%s", rec.Code, rec.Body.String())
		}

		var concreteCount, emptyCount int
		if err := pool.QueryRow(ctx, `
			SELECT
			  count(*) FILTER (WHERE source_name = 'example.okta.com')::int,
			  count(*) FILTER (WHERE source_name = '')::int
			FROM rule_attestations
			WHERE rule_id = $1
			  AND scope_kind = 'connector_instance'
			  AND source_kind = 'okta'
		`, rule.ID).Scan(&concreteCount, &emptyCount); err != nil {
			t.Fatalf("count attestations: %v", err)
		}
		if concreteCount != 1 || emptyCount != 0 {
			t.Fatalf("attestation counts concrete=%d empty=%d, want concrete=1 empty=0", concreteCount, emptyCount)
		}
	})
}

func seedRulesetForFindingsHandler(t *testing.T, ctx context.Context, q *gen.Queries) gen.Ruleset {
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
		DefinitionHash: "handler-test",
		DefinitionJson: []byte(`{"key":"cis.okta.idaas_stig.v2"}`),
	})
	if err != nil {
		t.Fatalf("UpsertRuleset() err = %v", err)
	}
	return ruleset
}

func seedRuleForFindingsHandler(t *testing.T, ctx context.Context, q *gen.Queries, rulesetID int64, key string) gen.Rule {
	t.Helper()
	rule, err := q.UpsertRule(ctx, gen.UpsertRuleParams{
		RulesetID:        rulesetID,
		Key:              key,
		Title:            "Rule " + key,
		Summary:          "Summary " + key,
		Category:         "identity",
		Severity:         "medium",
		MonitoringStatus: "automated",
		IsActive:         true,
		DefinitionJson:   []byte(`{"check":{"type":"manual"}}`),
	})
	if err != nil {
		t.Fatalf("UpsertRule(%s) err = %v", key, err)
	}
	return rule
}

func canonicalRuleFindingForHandler(rulesetKey string, rule gen.Rule, currentStatus string, status findings.Status, evaluatedAt time.Time) findings.FindingResult {
	return canonicalRuleFindingForHandlerSource(rulesetKey, rule, "example.okta.com", currentStatus, status, evaluatedAt)
}

func canonicalRuleFindingForHandlerSource(rulesetKey string, rule gen.Rule, sourceName string, currentStatus string, status findings.Status, evaluatedAt time.Time) findings.FindingResult {
	result := findings.FindingResult{
		Status:            status,
		BaseSeverity:      strings.TrimSpace(rule.Severity),
		EffectiveSeverity: strings.TrimSpace(rule.Severity),
		SeveritySource:    findings.SeveritySourcePolicy,
		Title:             strings.TrimSpace(rule.Title),
		Summary:           "canonical " + currentStatus,
		Evidence:          "canonical " + currentStatus,
		Source:            findings.SourceRef{Kind: "okta", Name: sourceName},
		Scope: findings.ScopeRef{
			Kind:       "connector_instance",
			SourceKind: "okta",
			SourceName: sourceName,
		},
		Entity:   findings.EntityRef{Kind: "ruleset_scope", ID: "connector_instance:okta:" + sourceName, Name: sourceName},
		Resource: findings.ResourceRef{Kind: "rule", ID: rule.Key, Name: rule.Title},
		Policy: findings.PolicyRef{
			BundleID:      rulesetKey,
			BundleVersion: "v2",
			ID:            rule.Key,
			Title:         rule.Title,
			RuleID:        rule.Key,
			RulesetID:     rulesetKey,
		},
		Output: map[string]any{
			"rule_result": map[string]any{
				"status":      currentStatus,
				"sync_run_id": "42",
			},
		},
		EvaluatedAt: evaluatedAt,
	}
	result.Key = findings.BuildKey(result)
	return result
}

func seedFindingsHandlerConnectorSource(t *testing.T, ctx context.Context, q *gen.Queries, sourceName string, configured bool) {
	t.Helper()
	if err := q.UpsertConnectorSourceState(ctx, gen.UpsertConnectorSourceStateParams{
		SourceKind:       "okta",
		SourceName:       sourceName,
		Enabled:          configured,
		Configured:       configured,
		DiscoveryEnabled: configured,
	}); err != nil {
		t.Fatalf("UpsertConnectorSourceState(%s) err = %v", sourceName, err)
	}
}

func TestFindingsNeverInfersAnAttestation(t *testing.T) {
	withCommandSearchTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries, h *Handlers) {
		upsertCommandSearchConnectorConfig(t, ctx, pool, configstore.KindOkta, true, configstore.OktaConfig{Domain: "example.okta.com", Token: "demo"})
		rs := seedRulesetForFindingsHandler(t, ctx, q)
		rule := seedRuleForFindingsHandler(t, ctx, q, rs.ID, "explicit")
		settings := gen.GetFindingRuleSettingsParams{
			RulesetID: rs.ID, RuleID: rule.ID,
			ScopeKind: "connector_instance", SourceKind: "okta", SourceName: "example.okta.com",
		}
		current := func() string {
			t.Helper()
			row, err := q.GetFindingRuleSettings(ctx, settings)
			if err != nil {
				t.Fatal(err)
			}
			return row.AttestationStatus
		}
		if current() != "" {
			t.Fatal("expected no attestation before review")
		}
		c, rec := newFormTestContext(http.MethodPost, "http://example.com/findings/rulesets/"+rs.Key+"/rules/"+rule.Key+"/attestation", url.Values{"notes": {"pending review"}})
		(*c).SetPathValues(echo.PathValues{{Name: "rulesetKey", Value: rs.Key}, {Name: "ruleKey", Value: rule.Key}})
		if err := h.HandleFindingsRuleAttestation(c); err != nil {
			t.Fatal(err)
		}
		assertContains(t, rec.Body.String(), "Invalid attestation status")
		assertContains(t, rec.Body.String(), "No attestation recorded.")
		if current() != "" {
			t.Fatal("empty status wrote an attestation")
		}
	})
}

func TestEvidencePreservesZeroPassed(t *testing.T) {
	data := parseEvidence([]byte(`{"schema_version":1,"selection":{"selected":10,"passed":0}}`))
	if data.SelectionTotal != nil || data.SelectionSelected == nil || *data.SelectionSelected != 10 || data.SelectionPassed == nil || *data.SelectionPassed != 0 {
		t.Fatal("expected ten selected, zero passed and no total")
	}
}
