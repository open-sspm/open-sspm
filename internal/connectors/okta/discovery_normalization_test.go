package okta

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/open-sspm/open-sspm/internal/discovery"
)

func TestNormalizeOktaDiscoveryVendorName(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, time.January, 1, 12, 0, 0, 0, time.UTC)

	tests := []struct {
		name         string
		event        SystemLogEvent
		wantVendor   string
		wantCategory string
	}{
		{
			name:       "falls back to app name when domain vendor is unavailable",
			event:      SystemLogEvent{ID: "evt-1", EventType: "user.authentication.sso", Published: now, AppID: "0oa1", AppName: "Payroll Tool"},
			wantVendor: "Payroll Tool",
		},
		{
			name:       "keeps domain-derived vendor when domain is present",
			event:      SystemLogEvent{ID: "evt-2", EventType: "user.authentication.sso", Published: now, AppID: "0oa2", AppName: "Payroll Tool", AppDomain: "https://sub.acme.com/path"},
			wantVendor: "Acme",
		},
		{
			name:         "carries inferred app category on sources and events",
			event:        SystemLogEvent{ID: "evt-3", EventType: "user.authentication.sso", Published: now, AppID: "0oa3", AppName: "GitHub Enterprise", AppDomain: "https://github.com/login"},
			wantCategory: "developer_tools",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			sources, events := NormalizeDiscoveryEvents([]SystemLogEvent{tc.event}, "dev-123.okta.com", now)
			if len(sources) != 1 || len(events) != 1 {
				t.Fatalf("got %d sources and %d events, want 1 each", len(sources), len(events))
			}
			if tc.wantVendor != "" && (sources[0].SourceVendorName != tc.wantVendor || events[0].SourceVendorName != tc.wantVendor) {
				t.Fatalf("vendor = (%q, %q), want %q", sources[0].SourceVendorName, events[0].SourceVendorName, tc.wantVendor)
			}
			if tc.wantCategory != "" && (sources[0].SourceCategory != tc.wantCategory || events[0].SourceCategory != tc.wantCategory) {
				t.Fatalf("category = (%q, %q), want %q", sources[0].SourceCategory, events[0].SourceCategory, tc.wantCategory)
			}
		})
	}
}

func TestOktaDiscoveryFixturesNormalize(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		path           string
		envelope       string
		wantExternalID string
		wantSignalKind string
	}{
		{"event hook sso", "event_hook_sso.json", "event_hook", "evt-sso-1", discovery.SignalKindIDPSSO},
		{"event hook consent", "event_hook_consent.json", "event_hook", "evt-consent-1", discovery.SignalKindOAuth},
		{"event hook membership", "event_hook_membership.json", "event_hook", "evt-membership-1", discovery.SignalKindAssignment},
		{"system log oauth signon", "systemlog_app_oauth2_signon.json", "", "evt-systemlog-signon-1", discovery.SignalKindIDPSSO},
		{"eventbridge detail", "eventbridge_systemlog.json", "eventbridge", "evt-eventbridge-signon-1", discovery.SignalKindIDPSSO},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			raw := readOktaFixture(t, tc.path)
			switch tc.envelope {
			case "event_hook":
				var env struct {
					Data struct {
						Events []json.RawMessage `json:"events"`
					} `json:"data"`
				}
				if err := json.Unmarshal(raw, &env); err != nil {
					t.Fatalf("decode event hook fixture: %v", err)
				}
				if len(env.Data.Events) != 1 {
					t.Fatalf("fixture events = %d, want 1", len(env.Data.Events))
				}
				raw = env.Data.Events[0]
			case "eventbridge":
				var env struct {
					Detail json.RawMessage `json:"detail"`
				}
				if err := json.Unmarshal(raw, &env); err != nil {
					t.Fatalf("decode EventBridge fixture: %v", err)
				}
				raw = env.Detail
			}

			event, err := MapSystemLogEventJSON(raw)
			if err != nil {
				t.Fatalf("MapSystemLogEventJSON(): %v", err)
			}
			_, events := NormalizeDiscoveryEvents([]SystemLogEvent{event}, "dev-123.okta.com", time.Now().UTC())
			if len(events) != 1 || events[0].EventExternalID != tc.wantExternalID || events[0].SignalKind != tc.wantSignalKind {
				t.Fatalf("events = %+v, want id=%q kind=%q", events, tc.wantExternalID, tc.wantSignalKind)
			}
		})
	}
}

func readOktaFixture(t *testing.T, name string) []byte {
	t.Helper()

	raw, err := os.ReadFile(filepath.Join("testdata", name))
	if err != nil {
		t.Fatalf("read fixture %s: %v", name, err)
	}
	return raw
}

func TestMapSystemLogEventJSON(t *testing.T) {
	t.Parallel()

	raw := []byte(`{
		"uuid": "evt-json-1",
		"eventType": "user.authentication.sso",
		"published": "2026-01-01T12:00:00Z",
		"outcome": {"result": "SUCCESS", "reason": "OK"},
		"actor": {"id": "00u1", "alternateId": "alice@example.com", "displayName": "Alice Example"},
		"target": [{
			"id": "0oa1",
			"type": "AppInstance",
			"alternateId": "https://app.example.com/login",
			"displayName": "Example App",
			"detailEntry": {"appId": "0oa-detail", "appName": "Detail App", "domain": "https://detail.example.com"}
		}],
		"debugContext": {"debugData": {"scopes": "openid profile email"}}
	}`)

	event, err := MapSystemLogEventJSON(raw)
	if err != nil {
		t.Fatalf("MapSystemLogEventJSON(): %v", err)
	}
	if event.ID != "evt-json-1" || event.EventType != "user.authentication.sso" ||
		event.AppID != "0oa1" || event.AppName != "Example App" || event.AppDomain != "https://app.example.com/login" ||
		event.ActorEmail != "alice@example.com" || event.OutcomeResult != "SUCCESS" || event.OutcomeReason != "OK" {
		t.Fatalf("unexpected mapped event: %+v", event)
	}
	if got := event.GrantedScopes; len(got) != 3 || got[0] != "openid" || got[1] != "profile" || got[2] != "email" {
		t.Fatalf("GrantedScopes = %#v, want [openid profile email]", got)
	}
}

func TestNormalizeOktaDiscoverySignalKinds(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, time.January, 1, 12, 0, 0, 0, time.UTC)
	_, events := NormalizeDiscoveryEvents([]SystemLogEvent{
		{ID: "sso-1", EventType: "user.authentication.sso", Published: now, AppID: "0oa-sso", AppName: "SSO App"},
		{ID: "oauth-1", EventType: "app.oauth2.as.consent.grant", Published: now, AppID: "0oa-oauth", AppName: "OAuth App"},
		{ID: "assign-1", EventType: "application.user_membership.add", Published: now, AppID: "0oa-assign", AppName: "Assigned App"},
		{ID: "ignored-1", EventType: "policy.lifecycle.update", Published: now, AppID: "0oa-policy", AppName: "Policy App"},
		{ID: "no-app", EventType: "user.authentication.sso", Published: now},
	}, "dev-123.okta.com", now)

	if len(events) != 3 {
		t.Fatalf("len(events) = %d, want 3", len(events))
	}
	got := map[string]string{}
	for _, event := range events {
		got[event.EventExternalID] = event.SignalKind
	}
	want := map[string]string{
		"sso-1":    discovery.SignalKindIDPSSO,
		"oauth-1":  discovery.SignalKindOAuth,
		"assign-1": discovery.SignalKindAssignment,
	}
	for id, wantKind := range want {
		if got[id] != wantKind {
			t.Fatalf("signal[%q] = %q, want %q", id, got[id], wantKind)
		}
	}
	if got["ignored-1"] != "" || got["no-app"] != "" {
		t.Fatalf("unexpected ignored signals in %v", got)
	}
}

func TestOktaStateRefreshSignalKinds(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name      string
		eventType string
		wantKind  string
		wantOK    bool
	}{
		{"app membership add", "application.user_membership.add", "app_assignment", true},
		{"app membership remove", "application.user_membership.remove", "app_assignment", true},
		{"group membership add", "group.user_membership.add", "group_membership", true},
		{"user lifecycle", "user.lifecycle.deactivate", "user", true},
		{"user account", "user.account.update_profile", "user", true},
		{"group lifecycle", "group.lifecycle.update", "group", true},
		{"application lifecycle", "application.lifecycle.update", "app", true},
		{"policy lifecycle ignored", "policy.lifecycle.update", "", false},
		{"sso ignored for state refresh", "user.authentication.sso", "", false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gotKind, gotOK := StateRefreshSignalKind(SystemLogEvent{EventType: tc.eventType})
			if gotOK != tc.wantOK || gotKind != tc.wantKind {
				t.Fatalf("StateRefreshSignalKind(%q) = %q/%v, want %q/%v", tc.eventType, gotKind, gotOK, tc.wantKind, tc.wantOK)
			}
		})
	}
}

func TestShouldIngestOktaEventInboxEventIncludesStateRefreshOnlyEvents(t *testing.T) {
	t.Parallel()

	if !ShouldIngestEventInboxEvent(SystemLogEvent{EventType: "user.authentication.sso", AppID: "0oa1"}) {
		t.Fatalf("SSO event with app target should be ingested")
	}
	if !ShouldIngestEventInboxEvent(SystemLogEvent{EventType: "user.lifecycle.deactivate"}) {
		t.Fatalf("state-refresh event should be ingested")
	}
	if ShouldIngestEventInboxEvent(SystemLogEvent{EventType: "policy.lifecycle.update", AppID: "0oa1"}) {
		t.Fatalf("policy lifecycle event should not be ingested")
	}
}
