package evaluator

import (
	"testing"
	"time"
)

func TestEvaluateEventProducesEventSignal(t *testing.T) {
	t.Parallel()

	eval, err := NewEventEvaluator(nil)
	if err != nil {
		t.Fatalf("NewEventEvaluator() err = %v", err)
	}
	result, err := eval.Evaluate(EventInput{
		SourceKind:      "okta",
		SourceName:      "example.okta.com",
		ProviderEventID: "evt-1",
		EventType:       "app.oauth2.signon",
		Category:        "discovery.oauth_grant",
		Action:          "app.oauth2.signon",
		Outcome:         "success",
		OccurredAt:      time.Date(2026, time.May, 16, 12, 0, 0, 0, time.UTC),
	})
	if err != nil {
		t.Fatalf("Evaluate() err = %v", err)
	}
	if len(result.Signals) != 1 {
		t.Fatalf("signals = %+v, want one signal", result.Signals)
	}
	if result.Signals[0].ID != "event.oauth_grant" {
		t.Fatalf("signal id = %q, want event.oauth_grant", result.Signals[0].ID)
	}
	if result.PolicyPackID != "opensspm.event.v1" || result.PolicyPackVersion == "" {
		t.Fatalf("policy pack = %q/%q, want canonical event pack", result.PolicyPackID, result.PolicyPackVersion)
	}
}
