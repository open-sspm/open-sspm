package views

import (
	"strings"
	"testing"

	"github.com/open-sspm/open-sspm/internal/http/viewmodels"
)

func TestEmptyRulesExplainHowToRecoverOnce(t *testing.T) {
	t.Parallel()
	var data viewmodels.FindingsRulesetViewData
	data.Query.BasePath = "/findings/rulesets/example"
	initial := componentText(t, TableResults(FindingsRulesTableConfig(data)))
	if !strings.Contains(initial, "This ruleset has no active rules.") || strings.Contains(initial, "Clear filters") {
		t.Errorf("unexpected empty ruleset message %q", initial)
	}
	data.Query.Q = "missing"
	filtered := componentText(t, TableResults(FindingsRulesTableConfig(data)))
	if strings.Count(filtered, "No matching rules") != 1 || strings.Count(filtered, "Clear filters") != 1 || strings.Contains(filtered, "No rules found") {
		t.Errorf("unexpected empty search message %q", filtered)
	}
}

func TestTableResultSummaryDistinguishesEmptyAndFilteredLists(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		cfg  TableFrameConfig
		want string
	}{
		{TableFrameConfig{}, "No results"},
		{TableFrameConfig{ResultNoun: "rules"}, "No rules"},
		{TableFrameConfig{ResultNoun: "rules", HasFilters: true}, "No matching rules"},
		{TableFrameConfig{Total: 1, HasFilters: true}, "1 result"},
		{TableFrameConfig{Total: 21, ShowingFrom: 21, ShowingTo: 21}, "Result 21 of 21"},
	} {
		if got := TableResultSummary(tt.cfg); got != tt.want {
			t.Errorf("TableResultSummary(%+v) = %q, want %q", tt.cfg, got, tt.want)
		}
	}
}
