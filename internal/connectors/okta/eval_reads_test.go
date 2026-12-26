package okta

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	sdk "github.com/okta/okta-sdk-golang/v9/okta"
	"github.com/open-sspm/open-sspm/internal/connectors/oktaapi"
)

func TestClient_ListOktaSignOnPolicyRules_SuccessAndPagination(t *testing.T) {
	t.Parallel()

	const policyID = "p1"
	const token = "testtoken"

	var baseURL string
	var requestCount atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requestCount.Add(1)

		if got := r.Header.Get("Authorization"); got != "SSWS "+token {
			t.Errorf("Authorization header = %q, want %q", got, "SSWS "+token)
		}
		if got := r.Header.Get("Accept"); got != "application/json" {
			t.Errorf("Accept header = %q, want %q", got, "application/json")
		}
		if got := r.URL.Path; got != "/api/v1/policies/"+policyID+"/rules" {
			t.Errorf("path = %q, want %q", got, "/api/v1/policies/"+policyID+"/rules")
		}
		if got := r.URL.Query().Get("limit"); got != "200" {
			t.Errorf("limit = %q, want %q", got, "200")
		}

		after := r.URL.Query().Get("after")
		switch after {
		case "":
			w.Header().Set("Link", fmt.Sprintf("<%s/api/v1/policies/%s/rules?after=abc>; rel=\"next\"", baseURL, policyID))
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`[{"id":"r1","name":"Rule 1","status":"ACTIVE","priority":1,"system":false,"actions":{"signon":{"session":{"maxSessionIdleMinutes":10,"maxSessionLifetimeMinutes":100,"usePersistentCookie":true}}}}]`))
		case "abc":
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`[{"id":"r2","name":"Rule 2","status":"INACTIVE","priority":2,"system":true}]`))
		default:
			t.Errorf("unexpected after=%q", after)
			http.Error(w, "unexpected after", http.StatusInternalServerError)
		}
	}))
	defer srv.Close()
	baseURL = srv.URL

	c := &Client{BaseURL: srv.URL, Token: token}
	rules, err := c.ListOktaSignOnPolicyRules(context.Background(), policyID)
	if err != nil {
		t.Fatalf("ListOktaSignOnPolicyRules() err = %v", err)
	}
	if got, want := len(rules), 2; got != want {
		t.Fatalf("len(rules) = %d, want %d", got, want)
	}
	if got := requestCount.Load(); got != 2 {
		t.Fatalf("requestCount = %d, want %d", got, 2)
	}

	if got, want := rules[0].ID, "r1"; got != want {
		t.Fatalf("rules[0].ID = %q, want %q", got, want)
	}
	if rules[0].Session.MaxSessionIdleMinutes == nil || *rules[0].Session.MaxSessionIdleMinutes != 10 {
		t.Fatalf("rules[0].Session.MaxSessionIdleMinutes = %v, want %d", rules[0].Session.MaxSessionIdleMinutes, 10)
	}
	if rules[0].Session.MaxSessionLifetimeMinutes == nil || *rules[0].Session.MaxSessionLifetimeMinutes != 100 {
		t.Fatalf("rules[0].Session.MaxSessionLifetimeMinutes = %v, want %d", rules[0].Session.MaxSessionLifetimeMinutes, 100)
	}
	if rules[0].Session.UsePersistentCookie == nil || *rules[0].Session.UsePersistentCookie != true {
		t.Fatalf("rules[0].Session.UsePersistentCookie = %v, want %v", rules[0].Session.UsePersistentCookie, true)
	}

	if got, want := rules[1].ID, "r2"; got != want {
		t.Fatalf("rules[1].ID = %q, want %q", got, want)
	}
	if rules[1].Session.MaxSessionIdleMinutes != nil {
		t.Fatalf("rules[1].Session.MaxSessionIdleMinutes = %v, want nil", rules[1].Session.MaxSessionIdleMinutes)
	}
}

func TestClient_ListOktaSignOnPolicyRules_InvalidJSONReturnsNonAPIError(t *testing.T) {
	t.Parallel()

	const policyID = "p1"

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`this is not json`))
	}))
	defer srv.Close()

	c := &Client{BaseURL: srv.URL, Token: "testtoken"}
	_, err := c.ListOktaSignOnPolicyRules(context.Background(), policyID)
	if err == nil {
		t.Fatalf("ListOktaSignOnPolicyRules() err = nil, want non-nil")
	}
	if _, ok := errors.AsType[*oktaapi.APIError](err); ok {
		t.Fatalf("err is oktaapi.APIError, want non-API error: %v", err)
	}
	if got := err.Error(); got == "" || !strings.Contains(got, "decode okta sign-on policy rules") {
		t.Fatalf("err = %q, want decode context", got)
	}
}

func TestClient_ListOktaSignOnPolicyRules_APIErrorIncludesSummary(t *testing.T) {
	t.Parallel()

	const policyID = "p1"

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte(`{"errorSummary":"forbidden"}`))
	}))
	defer srv.Close()

	c := &Client{BaseURL: srv.URL, Token: "testtoken"}
	_, err := c.ListOktaSignOnPolicyRules(context.Background(), policyID)
	if err == nil {
		t.Fatalf("ListOktaSignOnPolicyRules() err = nil, want non-nil")
	}
	var apiErr *oktaapi.APIError
	if !errors.As(err, &apiErr) {
		t.Fatalf("err = %T, want oktaapi.APIError", err)
	}
	if got, want := apiErr.StatusCode, http.StatusForbidden; got != want {
		t.Fatalf("apiErr.StatusCode = %d, want %d", got, want)
	}
	if got, want := apiErr.Summary, "forbidden"; got != want {
		t.Fatalf("apiErr.Summary = %q, want %q", got, want)
	}
}

func TestClient_ListSystemLogEventsSince_TerminatesOnEmptyPageWithNextLink(t *testing.T) {
	t.Parallel()

	var requests atomic.Int32
	var sawUntil atomic.Bool
	var baseURL string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := requests.Add(1)
		if r.URL.Path != "/api/v1/logs" {
			http.NotFound(w, r)
			return
		}
		if r.URL.Query().Get("until") != "" {
			sawUntil.Store(true)
		}
		w.Header().Set("Content-Type", "application/json")
		switch n {
		case 1:
			w.Header().Set("Link", fmt.Sprintf(`<%s/api/v1/logs?after=cursor-2>; rel="next"`, baseURL))
			_, _ = w.Write([]byte(`[{"uuid":"evt-1","eventType":"user.authentication.sso","published":"2026-05-01T10:00:00Z"}]`))
		case 2:
			// Simulate Okta polling behavior that keeps emitting rel="next" on empty pages.
			w.Header().Set("Link", fmt.Sprintf(`<%s/api/v1/logs?after=cursor-3>; rel="next"`, baseURL))
			_, _ = w.Write([]byte(`[]`))
		default:
			t.Errorf("unexpected extra pagination request #%d", n)
			http.Error(w, "infinite loop", http.StatusInternalServerError)
		}
	}))
	defer srv.Close()
	baseURL = srv.URL

	client := newTestOktaSDKClient(t, srv)
	events, err := client.ListSystemLogEventsSince(context.Background(), time.Date(2026, time.May, 1, 9, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatalf("ListSystemLogEventsSince(): %v", err)
	}
	if sawUntil.Load() {
		t.Fatal("ListSystemLogEventsSince must not set bounded until parameter in polling mode")
	}
	if got := requests.Load(); got != 2 {
		t.Fatalf("requests = %d, want 2", got)
	}
	if len(events) != 1 || events[0].ID != "evt-1" {
		t.Fatalf("events = %+v, want single evt-1", events)
	}
}

func TestClient_ListSystemLogEventsSince_ErrorsOnRepeatedNextLink(t *testing.T) {
	t.Parallel()

	var baseURL string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Link", fmt.Sprintf(`<%s/api/v1/logs?after=stuck-cursor>; rel="next"`, baseURL))
		_, _ = w.Write([]byte(`[{"uuid":"evt-1","eventType":"user.authentication.sso","published":"2026-05-01T10:00:00Z"}]`))
	}))
	defer srv.Close()
	baseURL = srv.URL

	client := newTestOktaSDKClient(t, srv)
	_, err := client.ListSystemLogEventsSince(context.Background(), time.Date(2026, time.May, 1, 9, 0, 0, 0, time.UTC))
	if err == nil || !strings.Contains(err.Error(), "repeated next link") {
		t.Fatalf("ListSystemLogEventsSince() err = %v, want repeated next link error", err)
	}
}

func TestClient_ListSystemLogEventsSince_StopsOnBusyTenantAtStopAt(t *testing.T) {
	t.Parallel()

	stopAt := time.Date(2026, time.May, 1, 10, 0, 0, 0, time.UTC)
	var requests atomic.Int32
	var baseURL string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := requests.Add(1)
		w.Header().Set("Content-Type", "application/json")
		// Busy tenant: always returns a new event and a unique next cursor.
		w.Header().Set("Link", fmt.Sprintf(`<%s/api/v1/logs?after=cursor-%d>; rel="next"`, baseURL, n+1))
		published := stopAt.Add(-2 * time.Minute)
		if n == 2 {
			published = stopAt.Add(time.Second)
		}
		_, _ = fmt.Fprintf(w, `[{"uuid":"evt-%d","eventType":"user.authentication.sso","published":"%s"}]`, n, published.Format(time.RFC3339))
	}))
	defer srv.Close()
	baseURL = srv.URL

	client := newTestOktaSDKClient(t, srv)
	events, err := client.listSystemLogEventsSince(context.Background(), stopAt.Add(-10*time.Minute), stopAt, 10)
	if err != nil {
		t.Fatalf("listSystemLogEventsSince(): %v", err)
	}
	if got := requests.Load(); got != 2 {
		t.Fatalf("requests = %d, want 2 (stopped once published >= stopAt)", got)
	}
	if len(events) != 2 || events[0].ID != "evt-1" || events[1].ID != "evt-2" {
		t.Fatalf("events = %+v, want [evt-1 evt-2]", events)
	}
}

func TestClient_ListSystemLogEventsSince_StopsAtPageCapWithPartialResults(t *testing.T) {
	t.Parallel()

	stopAt := time.Date(2026, time.May, 1, 10, 0, 0, 0, time.UTC)
	var requests atomic.Int32
	var baseURL string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := requests.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Link", fmt.Sprintf(`<%s/api/v1/logs?after=cursor-%d>; rel="next"`, baseURL, n+1))
		_, _ = fmt.Fprintf(w, `[{"uuid":"evt-%d","eventType":"user.authentication.sso","published":"%s"}]`, n, stopAt.Add(-time.Hour).Format(time.RFC3339))
	}))
	defer srv.Close()
	baseURL = srv.URL

	client := newTestOktaSDKClient(t, srv)
	events, err := client.listSystemLogEventsSince(context.Background(), stopAt.Add(-2*time.Hour), stopAt, 3)
	if err != nil {
		t.Fatalf("listSystemLogEventsSince() err = %v, want partial batch without error", err)
	}
	if got := requests.Load(); got != 3 {
		t.Fatalf("requests = %d, want 3", got)
	}
	if len(events) != 3 || events[0].ID != "evt-1" || events[2].ID != "evt-3" {
		t.Fatalf("events = %+v, want [evt-1 evt-2 evt-3]", events)
	}
}

func newTestOktaSDKClient(t *testing.T, srv *httptest.Server) *Client {
	t.Helper()
	targetURL, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatalf("url.Parse(srv.URL): %v", err)
	}
	httpClient := &http.Client{
		Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			clone := req.Clone(req.Context())
			clone.URL.Scheme = targetURL.Scheme
			clone.URL.Host = targetURL.Host
			clone.Host = targetURL.Host
			return srv.Client().Transport.RoundTrip(clone)
		}),
	}
	cfg, err := sdk.NewConfiguration(
		sdk.WithOrgUrl("https://example.okta.com"),
		sdk.WithToken("test-token"),
		sdk.WithCache(false),
		sdk.WithHttpClientPtr(httpClient),
	)
	if err != nil {
		t.Fatalf("sdk.NewConfiguration(): %v", err)
	}
	return &Client{BaseURL: "https://example.okta.com", Token: "test-token", api: sdk.NewAPIClient(cfg)}
}

func TestOktaParseAccessPolicyRuleVerificationMethodParsesAuthMethodChainNext(t *testing.T) {
	t.Parallel()

	raw := json.RawMessage(`{
		"type": "AUTH_METHOD_CHAIN",
		"chains": [{
			"authenticationMethods": [{"key": "okta_password", "method": "password"}],
			"next": [{
				"authenticationMethods": [{"key": "webauthn", "method": "webauthn", "phishingResistant": "REQUIRED", "userVerification": "REQUIRED"}]
			}]
		}]
	}`)

	got := oktaParseAccessPolicyRuleVerificationMethod(raw)
	if got.Type != "AUTH_METHOD_CHAIN" || len(got.Chains) != 1 || len(got.Chains[0].Next) != 1 {
		t.Fatalf("unexpected parsed verification method: %+v", got)
	}
	step2 := got.Chains[0].Next[0].AuthenticationMethods
	if len(step2) != 1 || step2[0].Key != "webauthn" || step2[0].PhishingResistant != "REQUIRED" || step2[0].UserVerification != "REQUIRED" {
		t.Fatalf("unexpected step2 auth methods: %+v", step2)
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
