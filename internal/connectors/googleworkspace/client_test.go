package googleworkspace

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/open-sspm/open-sspm/internal/connectors/configstore"
	"golang.org/x/oauth2"
)

var (
	testRSAKeyOnce sync.Once
	testRSAKeyPEM  string
	testRSAKeyErr  error
)

func TestParseGoogleTime(t *testing.T) {
	t.Parallel()

	rfc := "2026-02-20T10:00:00Z"
	if got := parseGoogleTime(rfc); got.Format(time.RFC3339) != rfc {
		t.Fatalf("parseGoogleTime(%q) = %q, want %q", rfc, got.Format(time.RFC3339), rfc)
	}
	if got := parseGoogleTime("1768884000000"); got.IsZero() {
		t.Fatalf("parseGoogleTime(unix ms) returned zero time")
	}
	if got := parseGoogleTime("not-a-time"); !got.IsZero() {
		t.Fatalf("parseGoogleTime(invalid) should return zero")
	}
}

func TestListUsersPaginates(t *testing.T) {
	t.Parallel()

	var usersCalls atomic.Int32
	client, tokenCalls, _ := newTestServiceAccountClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/admin/directory/v1/users" {
			t.Errorf("unexpected path %q", r.URL.Path)
			http.NotFound(w, r)
			return
		}
		usersCalls.Add(1)
		if got := strings.TrimSpace(r.Header.Get("Authorization")); got != "Bearer access-token" {
			t.Errorf("authorization header = %q, want Bearer access-token", got)
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch strings.TrimSpace(r.URL.Query().Get("pageToken")) {
		case "":
			_, _ = io.WriteString(w, `{"users":[{"id":"u-1","primaryEmail":"Alice@example.com","name":{"fullName":"Alice A"}}],"nextPageToken":"p2"}`)
		case "p2":
			_, _ = io.WriteString(w, `{"users":[{"id":"u-2","primaryEmail":"Bob@example.com","name":{"fullName":"Bob B"}}]}`)
		default:
			t.Errorf("unexpected pageToken %q", r.URL.Query().Get("pageToken"))
			http.Error(w, "unexpected pageToken", http.StatusBadRequest)
		}
	})

	users, err := client.ListUsers(context.Background(), "C0123")
	if err != nil {
		t.Fatalf("ListUsers() error = %v", err)
	}
	if len(users) != 2 || users[0].ID != "u-1" || users[1].ID != "u-2" {
		t.Fatalf("unexpected users: %+v", users)
	}
	if tokenCalls.Load() != 1 || usersCalls.Load() != 2 {
		t.Fatalf("calls token=%d users=%d, want 1 and 2", tokenCalls.Load(), usersCalls.Load())
	}
}

func TestDoAuthorizedJSONRequestRetries429(t *testing.T) {
	t.Parallel()

	var apiCalls atomic.Int32
	client, _, baseURL := newTestServiceAccountClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/retry" {
			t.Errorf("unexpected path %q", r.URL.Path)
			http.NotFound(w, r)
			return
		}
		if apiCalls.Add(1) == 1 {
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = io.WriteString(w, `{"error":"rate_limited"}`)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"ok":true}`)
	})

	body, status, err := client.doAuthorizedJSONRequest(context.Background(), http.MethodGet, baseURL+"/retry", nil)
	if err != nil {
		t.Fatalf("doAuthorizedJSONRequest() error = %v", err)
	}
	if status != http.StatusOK || strings.TrimSpace(string(body)) != `{"ok":true}` || apiCalls.Load() != 2 {
		t.Fatalf("status=%d body=%q apiCalls=%d", status, strings.TrimSpace(string(body)), apiCalls.Load())
	}
}

func TestDeleteOAuthTokenGrantUsesDeleteEndpoint(t *testing.T) {
	t.Parallel()

	var deleteCalls atomic.Int32
	client, _, _ := newTestServiceAccountClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/admin/directory/v1/users/user-1/tokens/client-1" {
			t.Errorf("unexpected path %q", r.URL.Path)
			http.NotFound(w, r)
			return
		}
		deleteCalls.Add(1)
		if r.Method != http.MethodDelete {
			t.Errorf("method = %q, want DELETE", r.Method)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		if got := strings.TrimSpace(r.Header.Get("Authorization")); got != "Bearer access-token" {
			t.Errorf("authorization header = %q, want Bearer access-token", got)
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})

	if err := client.DeleteOAuthTokenGrant(context.Background(), "user-1", "client-1"); err != nil {
		t.Fatalf("DeleteOAuthTokenGrant() error = %v", err)
	}
	if deleteCalls.Load() != 1 {
		t.Fatalf("delete calls = %d, want 1", deleteCalls.Load())
	}
}

func TestDeleteOAuthTokenGrantTreatsNotFoundAsSuccess(t *testing.T) {
	t.Parallel()

	client, _, _ := newTestServiceAccountClient(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNotFound)
		_, _ = io.WriteString(w, `{"error":"not_found"}`)
	})

	if err := client.DeleteOAuthTokenGrant(context.Background(), "user-1", "missing-client"); err != nil {
		t.Fatalf("DeleteOAuthTokenGrant() error = %v, want nil on 404", err)
	}
}

func TestSignedAssertionADCUsesSignJWT(t *testing.T) {
	t.Parallel()

	var authHeader, claimsPayload string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasSuffix(r.URL.Path, ":signJwt") {
			t.Errorf("unexpected path %q", r.URL.Path)
			http.NotFound(w, r)
			return
		}
		authHeader = strings.TrimSpace(r.Header.Get("Authorization"))
		var req struct {
			Payload string `json:"payload"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Errorf("decode signJwt request: %v", err)
			http.Error(w, "invalid json", http.StatusBadRequest)
			return
		}
		claimsPayload = req.Payload
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"signedJwt":"signed-jwt-value"}`)
	}))
	t.Cleanup(server.Close)

	cfg := configstore.GoogleWorkspaceConfig{
		CustomerID:          "C0123",
		DelegatedAdminEmail: "admin@example.com",
		AuthType:            configstore.GoogleWorkspaceAuthTypeADC,
		ServiceAccountEmail: "svc-account@example.iam.gserviceaccount.com",
	}
	client, err := NewClientWithOptions(cfg, ClientOptions{
		HTTPClient:            server.Client(),
		TokenURL:              "https://oauth2.googleapis.com/token",
		IAMCredentialsBaseURL: server.URL,
		ADCTokenSource: oauth2.StaticTokenSource(
			&oauth2.Token{AccessToken: "adc-access-token", Expiry: time.Now().Add(10 * time.Minute)},
		),
	})
	if err != nil {
		t.Fatalf("NewClientWithOptions() error = %v", err)
	}

	signedJWT, err := client.signedAssertion(context.Background())
	if err != nil {
		t.Fatalf("signedAssertion() error = %v", err)
	}
	if signedJWT != "signed-jwt-value" || authHeader != "Bearer adc-access-token" {
		t.Fatalf("signedJWT=%q authHeader=%q", signedJWT, authHeader)
	}

	var claims map[string]any
	if err := json.Unmarshal([]byte(claimsPayload), &claims); err != nil {
		t.Fatalf("decode IAM claims payload: %v", err)
	}
	if sub, _ := claims["sub"].(string); strings.TrimSpace(sub) != "admin@example.com" {
		t.Fatalf("claims[sub] = %q, want admin@example.com", sub)
	}
	if iss, _ := claims["iss"].(string); strings.TrimSpace(iss) != "svc-account@example.iam.gserviceaccount.com" {
		t.Fatalf("claims[iss] = %q, want svc-account@example.iam.gserviceaccount.com", iss)
	}
}

func TestListGroupMembersReturnsEmptyOnNotFound(t *testing.T) {
	t.Parallel()

	client, _, _ := newTestServiceAccountClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/admin/directory/v1/groups/group-1/members" {
			t.Errorf("unexpected path %q", r.URL.Path)
			http.NotFound(w, r)
			return
		}
		w.WriteHeader(http.StatusNotFound)
		_, _ = io.WriteString(w, `{"error":"not_found"}`)
	})

	members, err := client.ListGroupMembers(context.Background(), "group-1")
	if err != nil {
		t.Fatalf("ListGroupMembers() error = %v", err)
	}
	if len(members) != 0 {
		t.Fatalf("len(members) = %d, want 0", len(members))
	}
}

func newTestServiceAccountClient(t *testing.T, handler http.HandlerFunc) (*Client, *atomic.Int32, string) {
	t.Helper()

	var tokenCalls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/token" {
			tokenCalls.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"access_token":"access-token","expires_in":3600}`)
			return
		}
		handler(w, r)
	}))
	t.Cleanup(server.Close)

	client, err := NewClientWithOptions(testServiceAccountConfig(t, server.URL+"/token"), ClientOptions{
		HTTPClient:       server.Client(),
		DirectoryBaseURL: server.URL + "/admin/directory/v1",
		TokenURL:         server.URL + "/token",
	})
	if err != nil {
		t.Fatalf("NewClientWithOptions() error = %v", err)
	}
	return client, &tokenCalls, server.URL
}

func TestNewClientWithOptionsHonorsExplicitTokenURLOverServiceAccountJSON(t *testing.T) {
	t.Parallel()

	var overrideTokenCalls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/override-token":
			overrideTokenCalls.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"access_token":"override-tok","expires_in":3600}`)
		case "/admin/directory/v1/users":
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"users":[]}`)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)

	// Embed a completely different token_uri in the service account JSON to ensure opts.TokenURL wins.
	cfg := testServiceAccountConfig(t, "http://127.0.0.1:1/should-not-be-used")
	client, err := NewClientWithOptions(cfg, ClientOptions{
		HTTPClient:       server.Client(),
		DirectoryBaseURL: server.URL + "/admin/directory/v1",
		TokenURL:         server.URL + "/override-token",
	})
	if err != nil {
		t.Fatalf("NewClientWithOptions() error = %v", err)
	}
	if _, err := client.ListUsers(context.Background(), "C0123"); err != nil {
		t.Fatalf("ListUsers() error = %v", err)
	}
	if got := overrideTokenCalls.Load(); got != 1 {
		t.Fatalf("override token endpoint calls = %d, want 1", got)
	}
}

func TestDoAuthorizedJSONRequestRetriesOnceAfter401WithFreshToken(t *testing.T) {
	t.Parallel()

	var tokenSeq atomic.Int32
	var apiCalls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/token" {
			n := tokenSeq.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"access_token":"tok-`+string(rune('0'+n))+`","expires_in":3600}`)
			return
		}
		apiCalls.Add(1)
		if r.Header.Get("Authorization") == "Bearer tok-1" {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = io.WriteString(w, `{"error":"expired"}`)
			return
		}
		if r.Header.Get("Authorization") != "Bearer tok-2" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"users":[]}`)
	}))
	t.Cleanup(server.Close)

	client, err := NewClientWithOptions(testServiceAccountConfig(t, server.URL+"/token"), ClientOptions{
		HTTPClient:       server.Client(),
		DirectoryBaseURL: server.URL + "/admin/directory/v1",
		TokenURL:         server.URL + "/token",
	})
	if err != nil {
		t.Fatalf("NewClientWithOptions() error = %v", err)
	}
	if _, err := client.ListUsers(context.Background(), "C0123"); err != nil {
		t.Fatalf("ListUsers() after 401 retry error = %v", err)
	}
	if got := tokenSeq.Load(); got != 2 {
		t.Fatalf("token fetches = %d, want 2", got)
	}
	if got := apiCalls.Load(); got != 2 {
		t.Fatalf("api calls = %d, want 2", got)
	}
}

func testServiceAccountConfig(t *testing.T, tokenURL string) configstore.GoogleWorkspaceConfig {
	t.Helper()

	return configstore.GoogleWorkspaceConfig{
		CustomerID:          "C0123",
		DelegatedAdminEmail: "admin@example.com",
		AuthType:            configstore.GoogleWorkspaceAuthTypeServiceAccountJSON,
		ServiceAccountJSON:  testServiceAccountJSON(t, tokenURL),
	}
}

func testServiceAccountJSON(t *testing.T, tokenURL string) string {
	t.Helper()

	testRSAKeyOnce.Do(func() {
		privateKey, err := rsa.GenerateKey(rand.Reader, 2048)
		if err != nil {
			testRSAKeyErr = err
			return
		}
		pkcs8Bytes, err := x509.MarshalPKCS8PrivateKey(privateKey)
		if err != nil {
			testRSAKeyErr = err
			return
		}
		testRSAKeyPEM = string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: pkcs8Bytes}))
	})
	if testRSAKeyErr != nil {
		t.Fatalf("generate test RSA key: %v", testRSAKeyErr)
	}

	payload, err := json.Marshal(map[string]string{
		"client_email": "svc-account@example.iam.gserviceaccount.com",
		"private_key":  testRSAKeyPEM,
		"token_uri":    tokenURL,
	})
	if err != nil {
		t.Fatalf("json.Marshal() error = %v", err)
	}
	return string(payload)
}
