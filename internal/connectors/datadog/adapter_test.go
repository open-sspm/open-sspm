package datadog

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	datadogsdk "github.com/DataDog/datadog-api-client-go/v2/api/datadog"
	datadogv2 "github.com/DataDog/datadog-api-client-go/v2/api/datadogV2"
	"github.com/open-sspm/open-sspm/internal/connectors/registry"
)

func TestMapDatadogAccountUsesFallbacksAndDetectsServiceAccounts(t *testing.T) {
	t.Parallel()

	lastLogin := time.Date(2026, 4, 8, 10, 30, 0, 0, time.UTC)

	user := datadogv2.NewUser()
	user.SetId("u-1")
	userAttrs := datadogv2.NewUserAttributes()
	userAttrs.SetName("Alice Example")
	userAttrs.SetDisabled(false)
	userAttrs.SetLastLoginTime(lastLogin)
	user.SetAttributes(*userAttrs)

	mappedUser, err := mapDatadogAccount(*user)
	if err != nil {
		t.Fatalf("mapDatadogAccount(user): %v", err)
	}
	if mappedUser.ExternalID != "u-1" || mappedUser.DisplayName != "Alice Example" || mappedUser.Status != "Active" ||
		mappedUser.AccountKind != registry.AccountKindHuman || mappedUser.EntityCategory != registry.EntityCategoryUser ||
		mappedUser.LastLoginAt == nil || !mappedUser.LastLoginAt.Equal(lastLogin) {
		t.Fatalf("unexpected mapped user: %+v", mappedUser)
	}

	serviceAccount := datadogv2.NewUser()
	serviceAccount.SetId("sa-1")
	serviceAttrs := datadogv2.NewUserAttributes()
	serviceAttrs.SetServiceAccount(true)
	serviceAttrs.SetHandle("robot@example.com")
	serviceAttrs.SetDisabled(true)
	serviceAccount.SetAttributes(*serviceAttrs)

	mappedService, err := mapDatadogAccount(*serviceAccount)
	if err != nil {
		t.Fatalf("mapDatadogAccount(service account): %v", err)
	}
	if mappedService.ExternalID != "service_account:sa-1" || mappedService.Email != "robot@example.com" ||
		mappedService.DisplayName != "robot@example.com" || mappedService.Status != "Inactive" ||
		mappedService.AccountKind != registry.AccountKindService || mappedService.EntityCategory != registry.EntityCategoryServiceAccount {
		t.Fatalf("unexpected mapped service account: %+v", mappedService)
	}
}

func TestSDKAdapterAPIErrorsIncludeBodyMessageAndResponseDetails(t *testing.T) {
	t.Parallel()

	adapter := newTestSDKAdapter(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-Request-Id", "req-123")
		w.Header().Set("X-RateLimit-Remaining", "9")
		w.Header().Set("X-RateLimit-Limit", "10")
		w.Header().Set("X-RateLimit-Reset", "30")
		w.Header().Set("Retry-After", "5")
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte(`{"errors":["invalid API key"]}`))
	})

	calls := []struct {
		path   string
		prefix string
		err    error
	}{
		{"/api/v2/users", "list datadog accounts", func() error { _, err := adapter.ListAccounts(context.Background()); return err }()},
		{"/api/v2/roles", "list datadog roles", func() error { _, err := adapter.ListRoles(context.Background()); return err }()},
		{"/api/v2/roles/role-1/users", "list datadog role members", func() error { _, err := adapter.ListRoleMembers(context.Background(), "role-1"); return err }()},
	}
	for _, tc := range calls {
		if tc.err == nil {
			t.Fatalf("%s: expected error", tc.prefix)
		}
		msg := tc.err.Error()
		for _, want := range []string{tc.prefix, "403 Forbidden", "invalid API key", "request_id=req-123", "rate_remaining=9", "rate_limit=10", "rate_reset=30", "retry_after=5", "url=http://", tc.path} {
			if !strings.Contains(msg, want) {
				t.Fatalf("error %q missing %q", msg, want)
			}
		}
	}
}

func TestDatadogAPIErrorMessageTruncatesPlainTextFallback(t *testing.T) {
	t.Parallel()

	message := datadogAPIErrorMessage([]byte(strings.Repeat("x", 350)))
	if len(message) != 303 || !strings.HasSuffix(message, "...") {
		t.Fatalf("message = %q (len=%d), want len 303 with ellipsis", message, len(message))
	}
}

func TestDatadogAPIErrorMessageDropsHTMLFallback(t *testing.T) {
	t.Parallel()

	if message := datadogAPIErrorMessage([]byte("<html><body>gateway error</body></html>")); message != "" {
		t.Fatalf("message = %q, want empty string for HTML fallback", message)
	}
}

func TestSDKAdapterListAccountsPaginatesUntilShortPage(t *testing.T) {
	t.Parallel()

	var calls int
	adapter := newTestSDKAdapter(t, func(w http.ResponseWriter, r *http.Request) {
		calls++
		if r.Header.Get("DD-API-KEY") != "api-key" || r.Header.Get("DD-APPLICATION-KEY") != "app-key" {
			t.Errorf("auth headers = (%q, %q), want (api-key, app-key)", r.Header.Get("DD-API-KEY"), r.Header.Get("DD-APPLICATION-KEY"))
			http.Error(w, "bad auth", http.StatusUnauthorized)
			return
		}
		if r.URL.Path != "/api/v2/users" {
			t.Errorf("path = %q, want /api/v2/users", r.URL.Path)
			http.Error(w, "bad path", http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch got := r.URL.Query().Get("page[number]"); got {
		case "0":
			_, _ = w.Write([]byte(datadogUsersResponseJSON(0, datadogPageSize)))
		case "1":
			_, _ = w.Write([]byte(datadogUsersResponseJSON(datadogPageSize, 1)))
		default:
			t.Errorf("page[number] = %q, want 0 or 1", got)
			http.Error(w, "bad page", http.StatusBadRequest)
			return
		}
	})

	accounts, err := adapter.ListAccounts(context.Background())
	if err != nil {
		t.Fatalf("ListAccounts(): %v", err)
	}
	if len(accounts) != datadogPageSize+1 || calls != 2 {
		t.Fatalf("got %d accounts in %d calls, want %d in 2", len(accounts), calls, datadogPageSize+1)
	}
	if accounts[0].ExternalID != "u-0" || accounts[len(accounts)-1].ExternalID != "u-100" {
		t.Fatalf("unexpected account boundaries: first=%q last=%q", accounts[0].ExternalID, accounts[len(accounts)-1].ExternalID)
	}
}

func TestSDKAdapterListRoles(t *testing.T) {
	t.Parallel()

	adapter := newTestSDKAdapter(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v2/roles" {
			t.Errorf("path = %q, want /api/v2/roles", r.URL.Path)
			http.Error(w, "bad path", http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch got := r.URL.Query().Get("page[number]"); got {
		case "0":
			_, _ = w.Write([]byte(`{"data":[{"id":"role-1","type":"roles","attributes":{"name":"Admin"}}]}`))
		case "1":
			_, _ = w.Write([]byte(`{"data":[]}`))
		default:
			t.Errorf("page[number] = %q, want 0 or 1", got)
			http.Error(w, "bad page", http.StatusBadRequest)
			return
		}
	})

	roles, err := adapter.ListRoles(context.Background())
	if err != nil {
		t.Fatalf("ListRoles(): %v", err)
	}
	if len(roles) != 1 || roles[0].ID != "role-1" || roles[0].Name != "Admin" {
		t.Fatalf("unexpected roles: %#v", roles)
	}
}

func TestSDKAdapterListRoleMembersCanonicalizesServiceAccounts(t *testing.T) {
	t.Parallel()

	adapter := newTestSDKAdapter(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v2/roles/role-1/users" {
			t.Errorf("path = %q, want /api/v2/roles/role-1/users", r.URL.Path)
			http.Error(w, "bad path", http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch got := r.URL.Query().Get("page[number]"); got {
		case "0":
			_, _ = w.Write([]byte(`{"data":[` +
				`{"id":"u-1","attributes":{"handle":"alice@example.com"}},` +
				`{"id":"sa-1","attributes":{"service_account":true,"email":"ci@example.com"}}` +
				`]}`))
		case "1":
			_, _ = w.Write([]byte(`{"data":[]}`))
		default:
			t.Errorf("page[number] = %q, want 0 or 1", got)
			http.Error(w, "bad page", http.StatusBadRequest)
			return
		}
	})

	memberIDs, err := adapter.ListRoleMembers(context.Background(), "role-1")
	if err != nil {
		t.Fatalf("ListRoleMembers(): %v", err)
	}
	if len(memberIDs) != 2 || memberIDs[0] != "u-1" || memberIDs[1] != "service_account:sa-1" {
		t.Fatalf("memberIDs = %#v, want [u-1 service_account:sa-1]", memberIDs)
	}
}

func TestMapDatadogAuditEventTraversesNestedAttributes(t *testing.T) {
	t.Parallel()

	payload := `{
		"id": "audit-1",
		"type": "audit",
		"attributes": {
			"timestamp": "2026-04-08T10:30:00Z",
			"message": "User updated API key",
			"service": "api_keys",
			"attributes": {
				"action": "modified",
				"evt": {"name": "Access Management"},
				"usr": {"id": "usr-42", "email": "alice@example.com", "name": "Alice Admin"},
				"asset": {"id": "key-99", "name": "prod-ingest-key"}
			}
		}
	}`
	var item datadogv2.AuditLogsEvent
	if err := json.Unmarshal([]byte(payload), &item); err != nil {
		t.Fatalf("json.Unmarshal(AuditLogsEvent): %v", err)
	}

	got, err := mapDatadogAuditEvent(item)
	if err != nil {
		t.Fatalf("mapDatadogAuditEvent(): %v", err)
	}
	if got.ID != "audit-1" || got.Action != "modified" ||
		got.ActorID != "usr-42" || got.ActorEmail != "alice@example.com" || got.ActorName != "Alice Admin" ||
		got.TargetID != "key-99" || got.TargetName != "prod-ingest-key" {
		t.Fatalf("unexpected mapped audit event: %+v", got)
	}

	// Falls back to evt.name when action/operation/audit.action are absent.
	fallbackPayload := `{
		"id": "audit-2",
		"type": "audit",
		"attributes": {
			"message": "Fallback message",
			"attributes": {
				"evt": {"name": "api_key.created"}
			}
		}
	}`
	var fallbackItem datadogv2.AuditLogsEvent
	if err := json.Unmarshal([]byte(fallbackPayload), &fallbackItem); err != nil {
		t.Fatalf("json.Unmarshal(fallback): %v", err)
	}
	gotFallback, err := mapDatadogAuditEvent(fallbackItem)
	if err != nil {
		t.Fatalf("mapDatadogAuditEvent(fallback): %v", err)
	}
	if gotFallback.Action != "api_key.created" {
		t.Fatalf("fallback action = %q, want api_key.created", gotFallback.Action)
	}

	// Flat dotted keys continue to work as fallback.
	flat := map[string]any{"evt.name": "flat.action", "usr.email": "flat@example.com"}
	if got := firstDatadogAuditAttr(flat, "evt.name"); got != "flat.action" {
		t.Fatalf("flat lookup = %q, want flat.action", got)
	}
	if got := firstDatadogAuditAttr(flat, "usr.email"); got != "flat@example.com" {
		t.Fatalf("flat usr.email = %q, want flat@example.com", got)
	}
}

func newTestSDKAdapter(t *testing.T, handler http.HandlerFunc) *sdkAdapter {
	t.Helper()

	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)

	cfg := datadogsdk.NewConfiguration()
	cfg.HTTPClient = server.Client()
	cfg.Servers = datadogsdk.ServerConfigurations{{URL: server.URL}, {URL: server.URL}, {URL: server.URL}}

	return &sdkAdapter{
		client: datadogsdk.NewAPIClient(cfg),
		site:   "datadoghq.com",
		apiKey: "api-key",
		appKey: "app-key",
	}
}

func datadogUsersResponseJSON(start, count int) string {
	var body strings.Builder
	body.WriteString(`{"data":[`)
	for i := range count {
		if i > 0 {
			body.WriteByte(',')
		}
		id := strconv.Itoa(start + i)
		body.WriteString(`{"id":"u-` + id + `","attributes":{"handle":"user-` + id + `@example.com","status":"Active"}}`)
	}
	body.WriteString(`]}`)
	return body.String()
}
