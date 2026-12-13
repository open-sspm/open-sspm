package authn

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/labstack/echo/v5"
	"github.com/open-sspm/open-sspm/internal/auth"
)

func TestSanitizeNext(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		in   string
		want string
	}{
		{name: "empty", in: "", want: ""},
		{name: "whitespace", in: "   ", want: ""},
		{name: "root", in: "/", want: ""},
		{name: "ok_path", in: "/findings", want: "/findings"},
		{name: "ok_path_query", in: "/findings?foo=bar", want: "/findings?foo=bar"},
		{name: "ok_root_query", in: "/?foo=bar", want: "/?foo=bar"},
		{name: "absolute_url", in: "https://evil.example/", want: ""},
		{name: "protocol_relative", in: "//evil.example/", want: ""},
		{name: "triple_slash", in: "///evil.example/", want: ""},
		{name: "backslash", in: "/\\evil.example/", want: ""},
		{name: "encoded_slash", in: "/%2f%2fevil.example/", want: ""},
		{name: "encoded_backslash", in: "/%5cevil.example/", want: ""},
		{name: "login_path", in: "/login", want: ""},
		{name: "login_subpath", in: "/login/reset", want: ""},
		{name: "newline", in: "/\n/evil", want: ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if got := SanitizeNext(tt.in); got != tt.want {
				t.Fatalf("SanitizeNext(%q)=%q; want %q", tt.in, got, tt.want)
			}
		})
	}
}

func TestHandleUnauthUsesHXRedirectForHTMXRequests(t *testing.T) {
	e := echo.New()
	req := httptest.NewRequest(http.MethodGet, "/settings/users", nil)
	req.Header.Set("HX-Request", "true")
	rec := httptest.NewRecorder()
	c := e.NewContext(req, rec)

	if err := handleUnauth(c); err != nil {
		t.Fatalf("handleUnauth() error = %v", err)
	}

	if got := rec.Header().Get("HX-Redirect"); got != "/login?next=%2Fsettings%2Fusers" {
		t.Fatalf("HX-Redirect = %q", got)
	}
	if got := rec.Code; got != http.StatusOK {
		t.Fatalf("status = %d, want %d", got, http.StatusOK)
	}
	if !strings.Contains(strings.ToLower(rec.Header().Get(echo.HeaderVary)), "hx-request") {
		t.Fatalf("Vary missing HX-Request: %q", rec.Header().Get(echo.HeaderVary))
	}
}

func TestAuthUserCacheInvalidationGenerationPreventsStaleWriteBack(t *testing.T) {
	cache := &authUserCache{
		entries: make(map[int64]cachedAuthUser),
		ttl:     5 * time.Second,
	}

	startGen := cache.currentGen()

	// Simulate an invalidation occurring while a DB read is in flight.
	cache.mu.Lock()
	cache.gen++
	delete(cache.entries, 42)
	cache.mu.Unlock()

	cache.set(42, auth.Principal{UserID: 42, Email: "stale@example.com", Role: "admin"}, startGen)
	if _, ok := cache.get(42); ok {
		t.Fatal("stale in-flight principal repopulated cache after invalidation")
	}

	freshGen := cache.currentGen()
	cache.set(42, auth.Principal{UserID: 42, Email: "fresh@example.com", Role: "viewer"}, freshGen)
	got, ok := cache.get(42)
	if !ok || got.Role != "viewer" {
		t.Fatalf("cache.get(42) = (%+v, %v), want role viewer", got, ok)
	}
}
