package httpapp

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/alexedwards/scs/v2"
	"github.com/labstack/echo/v5"
	"github.com/open-sspm/open-sspm/internal/config"
	"github.com/open-sspm/open-sspm/internal/http/handlers"
	"github.com/open-sspm/open-sspm/internal/http/views"
)

func TestRevalidateStaticAssetsDisablesFreshCacheReuse(t *testing.T) {
	e := echo.New()
	req := httptest.NewRequest(http.MethodGet, "http://example.com/static/app.entry.js", nil)
	rec := httptest.NewRecorder()
	c := e.NewContext(req, rec)

	err := revalidateStaticAssets(func(c *echo.Context) error {
		return c.NoContent(http.StatusOK)
	})(c)
	if err != nil {
		t.Fatalf("revalidateStaticAssets() error = %v", err)
	}
	if got := rec.Header().Get("Cache-Control"); got != "no-cache" {
		t.Fatalf("Cache-Control = %q, want no-cache", got)
	}
}

func TestRevalidateStaticAssetsForVersionMatchesContentFingerprintOnly(t *testing.T) {
	e := echo.New()
	mw := revalidateStaticAssetsForVersion("abc123def4567890")

	cases := []struct {
		name string
		url  string
		want string
	}{
		{
			name: "matching version gets immutable cache",
			url:  "http://example.com/static/app.entry.js?v=abc123def4567890",
			want: "public, max-age=31536000, immutable",
		},
		{
			name: "mismatched rolling deploy version gets no-cache",
			url:  "http://example.com/static/app.entry.js?v=newerversion",
			want: "no-cache",
		},
		{
			name: "unversioned vendor asset gets no-cache",
			url:  "http://example.com/static/vendor/htmx.min.js",
			want: "no-cache",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, tc.url, nil)
			rec := httptest.NewRecorder()
			c := e.NewContext(req, rec)
			if err := mw(func(c *echo.Context) error {
				return c.NoContent(http.StatusOK)
			})(c); err != nil {
				t.Fatalf("middleware error = %v", err)
			}
			if got := rec.Header().Get("Cache-Control"); got != tc.want {
				t.Fatalf("Cache-Control = %q, want %q", got, tc.want)
			}
		})
	}
}

type stubSessionBackingStore struct {
	commits int
	deletes int
	stops   int
}

func (s *stubSessionBackingStore) FindCtx(context.Context, string) ([]byte, bool, error) {
	return []byte("session-v1"), true, nil
}

func (s *stubSessionBackingStore) CommitCtx(context.Context, string, []byte, time.Time) error {
	s.commits++
	return nil
}

func (s *stubSessionBackingStore) DeleteCtx(context.Context, string) error {
	s.deletes++
	return nil
}

func (s *stubSessionBackingStore) StopCleanup() {
	s.stops++
}

func TestThrottledSessionStoreWritesFirstCommitAndStopCleanupOnce(t *testing.T) {
	base := &stubSessionBackingStore{}
	store := newThrottledSessionStoreWithBase(base, 10*time.Minute)
	ctx := context.Background()
	now := time.Now()

	// FindCtx must not suppress the first commit in a fresh process.
	if _, ok, err := store.FindCtx(ctx, "tok-1"); err != nil || !ok {
		t.Fatalf("FindCtx() = (%v, %v), want (true, nil)", ok, err)
	}
	if err := store.CommitCtx(ctx, "tok-1", []byte("session-v1"), now.Add(12*time.Hour)); err != nil {
		t.Fatalf("first CommitCtx() error = %v", err)
	}
	if base.commits != 1 {
		t.Fatalf("first commit count = %d, want 1", base.commits)
	}

	// Unchanged payload within touch interval skips redundant UPSERT.
	if err := store.CommitCtx(ctx, "tok-1", []byte("session-v1"), now.Add(12*time.Hour+time.Minute)); err != nil {
		t.Fatalf("second CommitCtx() error = %v", err)
	}
	if base.commits != 1 {
		t.Fatalf("throttled commit count = %d, want 1", base.commits)
	}

	// Payload mutation writes through immediately.
	if err := store.CommitCtx(ctx, "tok-1", []byte("session-v2"), now.Add(12*time.Hour+2*time.Minute)); err != nil {
		t.Fatalf("mutated CommitCtx() error = %v", err)
	}
	if base.commits != 2 {
		t.Fatalf("mutated commit count = %d, want 2", base.commits)
	}

	// Advancing expiry past touchInterval writes through even if payload unchanged.
	if err := store.CommitCtx(ctx, "tok-1", []byte("session-v2"), now.Add(12*time.Hour+15*time.Minute)); err != nil {
		t.Fatalf("expiry-extended CommitCtx() error = %v", err)
	}
	if base.commits != 3 {
		t.Fatalf("expiry-extended commit count = %d, want 3", base.commits)
	}

	// DeleteCtx clears cache so a subsequent commit writes through.
	if err := store.DeleteCtx(ctx, "tok-1"); err != nil {
		t.Fatalf("DeleteCtx() error = %v", err)
	}
	if base.deletes != 1 {
		t.Fatalf("deletes = %d, want 1", base.deletes)
	}

	// StopCleanup is idempotent and never calls underlying StopCleanup twice.
	store.StopCleanup()
	store.StopCleanup()
	if base.stops != 1 {
		t.Fatalf("StopCleanup calls = %d, want 1", base.stops)
	}
}

func TestNewEchoUsesTrustedXFFIPExtractor(t *testing.T) {
	e := newEcho(config.Config{})

	if got := realIPForRequest(e, "10.0.0.5:4321", "198.51.100.20, 10.0.0.4"); got != "198.51.100.20" {
		t.Fatalf("real ip = %q, want %q", got, "198.51.100.20")
	}
}

func TestNewEchoIgnoresSpoofedXFFOnDirectRequests(t *testing.T) {
	e := newEcho(config.Config{})

	if got := realIPForRequest(e, "203.0.113.10:4321", "198.51.100.20"); got != "203.0.113.10" {
		t.Fatalf("real ip = %q, want %q", got, "203.0.113.10")
	}
}

func TestNewEchoTrustsConfiguredPublicProxyRange(t *testing.T) {
	e := newEcho(config.Config{TrustedProxyCIDRs: []string{"35.191.0.0/16"}})

	if got := realIPForRequest(e, "35.191.42.10:4321", "198.51.100.20, 35.191.42.10"); got != "198.51.100.20" {
		t.Fatalf("real ip = %q, want %q", got, "198.51.100.20")
	}
}

func realIPForRequest(e *echo.Echo, remoteAddr, forwardedFor string) string {
	req := httptest.NewRequest(http.MethodGet, "http://example.com/test", nil)
	req.RemoteAddr = remoteAddr
	req.Header.Set(echo.HeaderXForwardedFor, forwardedFor)
	rec := httptest.NewRecorder()
	c := e.NewContext(req, rec)
	return c.RealIP()
}

func TestBrowserMiddlewareMarksBrowserRequests(t *testing.T) {
	e := echo.New()
	es := &EchoServer{
		h: &handlers.Handlers{
			Cfg: config.Config{AuthCookieSecure: true},
		},
		e: e,
	}
	req := httptest.NewRequest(http.MethodGet, "http://example.com/test", nil)
	rec := httptest.NewRecorder()
	c := e.NewContext(req, rec)

	err := es.browserRequestMiddleware()(func(c *echo.Context) error {
		marked, _ := c.Get(handlers.ContextKeyBrowserRequest).(bool)
		if !marked {
			t.Fatal("browser request context marker was not set")
		}
		cookieSecure, ok := c.Get(handlers.ContextKeyAuthCookieSecure).(bool)
		if !ok || !cookieSecure {
			t.Fatalf("auth cookie secure context = (%v, %v), want (true, true)", cookieSecure, ok)
		}
		return nil
	})(c)
	if err != nil {
		t.Fatalf("browser marker middleware: %v", err)
	}
}

func TestSecurityHeadersScriptCSPDoesNotAllowUnsafeInline(t *testing.T) {
	e := echo.New()
	req := httptest.NewRequest(http.MethodGet, "http://example.com/", nil)
	rec := httptest.NewRecorder()
	c := e.NewContext(req, rec)

	err := securityHeadersMiddleware(func(c *echo.Context) error {
		return c.String(http.StatusOK, "ok")
	})(c)
	if err != nil {
		t.Fatalf("securityHeadersMiddleware() error = %v", err)
	}

	csp := rec.Header().Get("Content-Security-Policy")
	var rendered strings.Builder
	if err := views.AppImportMapScript().Render(context.Background(), &rendered); err != nil {
		t.Fatalf("render import map: %v", err)
	}
	script := strings.TrimSuffix(strings.TrimPrefix(rendered.String(), `<script type="importmap">`), `</script>`)
	sum := sha256.Sum256([]byte(script))
	want := "script-src 'self' 'sha256-" + base64.StdEncoding.EncodeToString(sum[:]) + "'"
	if !strings.Contains(csp, want) {
		t.Fatalf("CSP script-src hash does not match rendered import map: got %q, want %q", csp, want)
	}
	if strings.Contains(csp, "script-src 'self' 'unsafe-inline'") {
		t.Fatalf("CSP still allows unsafe inline scripts: %q", csp)
	}
}

func TestHTTPErrorHandler(t *testing.T) {
	cases := []struct {
		name            string
		url             string
		requestID       string
		err             error
		wantStatus      int
		wantExactBody   string
		wantContains    []string
		wantNotContains []string
	}{
		{
			name:            "internal error hides details and includes request reference",
			url:             "http://example.com/test",
			requestID:       "req-123",
			err:             errors.New("very sensitive error"),
			wantStatus:      http.StatusInternalServerError,
			wantContains:    []string{"Internal server error", "Reference: req-123", "Code: " + handlers.InternalErrorCode},
			wantNotContains: []string{"very sensitive"},
		},
		{
			name:          "ignores canceled request",
			url:           "http://example.com/test",
			err:           context.Canceled,
			wantStatus:    http.StatusOK,
			wantExactBody: "",
		},
		{
			name:            "not found hides message",
			url:             "http://example.com/missing",
			err:             echo.NewHTTPError(http.StatusNotFound, "leaky not found"),
			wantStatus:      http.StatusNotFound,
			wantContains:    []string{"404 page not found"},
			wantNotContains: []string{"leaky"},
		},
		{
			name:            "bad request uses generic status text",
			url:             "http://example.com/bad",
			err:             echo.NewHTTPError(http.StatusBadRequest, "leaky bad request"),
			wantStatus:      http.StatusBadRequest,
			wantExactBody:   http.StatusText(http.StatusBadRequest),
			wantNotContains: []string{"leaky"},
		},
	}
	if got := httpStatusFromError(echo.ErrForbidden); got != http.StatusForbidden {
		t.Fatalf("httpStatusFromError(ErrForbidden) = %d, want %d", got, http.StatusForbidden)
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e := echo.New()
			e.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))

			req := httptest.NewRequest(http.MethodGet, tc.url, nil)
			rec := httptest.NewRecorder()
			c := e.NewContext(req, rec)
			if tc.requestID != "" {
				c.Set(handlers.ContextKeyRequestID, tc.requestID)
			}

			es := &EchoServer{h: &handlers.Handlers{}, e: e}
			es.httpErrorHandler(c, tc.err)

			if rec.Code != tc.wantStatus {
				t.Fatalf("status=%d want %d", rec.Code, tc.wantStatus)
			}
			body := rec.Body.String()
			for _, bad := range tc.wantNotContains {
				if strings.Contains(body, bad) {
					t.Fatalf("response leaked %q: %q", bad, body)
				}
			}
			for _, want := range tc.wantContains {
				if !strings.Contains(body, want) {
					t.Fatalf("response missing %q: %q", want, body)
				}
			}
			if tc.wantExactBody != "" || tc.err == context.Canceled {
				if got := strings.TrimSpace(body); got != tc.wantExactBody {
					t.Fatalf("body=%q want %q", got, tc.wantExactBody)
				}
			}
		})
	}
}

func TestRouteSurfacesOwnBrowserMiddleware(t *testing.T) {
	e := echo.New()
	e.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	es := &EchoServer{h: &handlers.Handlers{Sessions: scs.New()}, e: e}
	es.registerRoutes()

	t.Run("ingest has no browser csrf session or redirect", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "http://example.com/ingest/okta/events", strings.NewReader(`{"data":{"events":[]}}`))
		req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
		rec := httptest.NewRecorder()

		e.ServeHTTP(rec, req)

		if rec.Code == http.StatusForbidden {
			t.Fatalf("ingest POST was blocked by browser CSRF")
		}
		if rec.Code >= 300 && rec.Code < 400 {
			t.Fatalf("ingest POST redirected to %q", rec.Header().Get(echo.HeaderLocation))
		}
		if got := rec.Header().Get(echo.HeaderSetCookie); strings.Contains(got, "oss_session") || strings.Contains(strings.ToLower(got), "csrf") {
			t.Fatalf("ingest POST received browser cookies: %q", got)
		}
	})

	t.Run("identity review posts keep browser csrf protection", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "http://example.com/identity-resolution/candidates/123/accept", nil)
		rec := httptest.NewRecorder()

		e.ServeHTTP(rec, req)

		if rec.Code != http.StatusBadRequest && rec.Code != http.StatusForbidden {
			t.Fatalf("identity review POST status = %d, want CSRF rejection", rec.Code)
		}
	})

	t.Run("web gets browser login redirect", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "http://example.com/global-view", nil)
		rec := httptest.NewRecorder()

		e.ServeHTTP(rec, req)

		if rec.Code != http.StatusSeeOther {
			t.Fatalf("web status = %d, want %d", rec.Code, http.StatusSeeOther)
		}
		if got := rec.Header().Get(echo.HeaderLocation); got != "/login?next=%2Fglobal-view" {
			t.Fatalf("web redirect = %q", got)
		}
	})

	t.Run("web mutations keep csrf protection", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "http://example.com/settings/resync", nil)
		rec := httptest.NewRecorder()

		e.ServeHTTP(rec, req)

		if rec.Code != http.StatusBadRequest && rec.Code != http.StatusForbidden {
			t.Fatalf("web mutation status = %d, want CSRF rejection", rec.Code)
		}
	})
}
