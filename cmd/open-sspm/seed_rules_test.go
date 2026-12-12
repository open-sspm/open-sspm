package main

import (
	"bytes"
	"testing"
)

func TestLoadRulesFromOpenSSPMDescriptor_SaneAndDeterministic(t *testing.T) {
	t.Parallel()

	first, err := loadRulesFromOpenSSPMDescriptor()
	if err != nil {
		t.Fatalf("load rulesets: %v", err)
	}
	if len(first) == 0 {
		t.Fatal("expected at least 1 ruleset")
	}

	second, err := loadRulesFromOpenSSPMDescriptor()
	if err != nil {
		t.Fatalf("reload rulesets: %v", err)
	}
	if len(second) != len(first) {
		t.Fatalf("ruleset count changed between loads: first=%d second=%d", len(first), len(second))
	}

	secondByKey := make(map[string]LoadedRuleset, len(second))
	for _, ls := range second {
		secondByKey[ls.Ruleset.Key] = ls
	}
	for _, a := range first {
		b, ok := secondByKey[a.Ruleset.Key]
		if !ok {
			t.Fatalf("ruleset missing on second load: %s", a.Ruleset.Key)
		}
		if a.Ruleset.DefinitionHash != b.Ruleset.DefinitionHash || !bytes.Equal(a.Ruleset.DefinitionJson, b.Ruleset.DefinitionJson) {
			t.Fatalf("%s: ruleset hash/json changed between loads", a.Ruleset.Key)
		}
		if len(a.Rules) != len(b.Rules) {
			t.Fatalf("%s: rule count changed between loads: first=%d second=%d", a.Ruleset.Key, len(a.Rules), len(b.Rules))
		}
		bRules := make(map[string]SeedRule, len(b.Rules))
		for _, r := range b.Rules {
			bRules[r.Key] = r
		}
		for _, r := range a.Rules {
			other, ok := bRules[r.Key]
			if !ok || !bytes.Equal(r.DefinitionJson, other.DefinitionJson) {
				t.Fatalf("%s/%s: rule changed between loads", a.Ruleset.Key, r.Key)
			}
		}
	}
}
