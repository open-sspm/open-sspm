package httpapp

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/alexedwards/scs/v2"
	"github.com/labstack/echo/v5"
	"github.com/open-sspm/open-sspm/internal/config"
	"github.com/open-sspm/open-sspm/internal/http/handlers"
	"github.com/open-sspm/open-sspm/internal/http/views"
)

func TestNewEchoUsesDefaultLogger(t *testing.T) {
	var out bytes.Buffer
	oldDefault := slog.Default()
	t.Cleanup(func() { slog.SetDefault(oldDefault) })
	slog.SetDefault(slog.New(slog.NewJSONHandler(&out, nil)).With("app", "open-sspm", "command", "open-sspm api"))

	e := newEcho(config.Config{})
	e.Logger.Info("logger wiring check")

	line := strings.TrimSpace(out.String())
	if line == "" {
		t.Fatal("expected logger output")
	}
	var payload map[string]any
	if err := json.Unmarshal([]byte(line), &payload); err != nil {
		t.Fatalf("json.Unmarshal() error = %v", err)
	}
	if got := payload["app"]; got != "open-sspm" {
		t.Fatalf("app = %v, want %q", got, "open-sspm")
	}
	if got := payload["command"]; got != "open-sspm api" {
		t.Fatalf("command = %v, want %q", got, "open-sspm api")
	}
	if got := payload["component"]; got != "http" {
		t.Fatalf("component = %v, want %q", got, "http")
	}
}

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

func TestHTTPErrorHandlerInternalErrorIsGeneric(t *testing.T) {
	e := echo.New()
	e.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))

	req := httptest.NewRequest(http.MethodGet, "http://example.com/test", nil)
	rec := httptest.NewRecorder()
	c := e.NewContext(req, rec)
	c.Set(handlers.ContextKeyRequestID, "req-123")

	es := &EchoServer{h: &handlers.Handlers{}, e: e}
	es.httpErrorHandler(c, errors.New("very sensitive error"))

	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status=%d want %d", rec.Code, http.StatusInternalServerError)
	}

	body := rec.Body.String()
	if strings.Contains(body, "very sensitive") {
		t.Fatalf("response leaked error details: %q", body)
	}
	if !strings.Contains(body, "Internal server error") {
		t.Fatalf("response missing generic message: %q", body)
	}
	if !strings.Contains(body, "Reference: req-123") {
		t.Fatalf("response missing request reference: %q", body)
	}
	if !strings.Contains(body, "Code: "+handlers.InternalErrorCode) {
		t.Fatalf("response missing error code: %q", body)
	}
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

func TestHTTPErrorHandlerIgnoresRequestCanceled(t *testing.T) {
	e := echo.New()
	e.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))

	req := httptest.NewRequest(http.MethodGet, "http://example.com/test", nil)
	rec := httptest.NewRecorder()
	c := e.NewContext(req, rec)

	es := &EchoServer{h: &handlers.Handlers{}, e: e}
	es.httpErrorHandler(c, context.Canceled)

	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d want untouched default %d", rec.Code, http.StatusOK)
	}
	if got := rec.Body.String(); got != "" {
		t.Fatalf("body=%q want empty", got)
	}
}

func TestHTTPErrorHandlerNotFoundDoesNotLeakMessage(t *testing.T) {
	e := echo.New()
	e.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))

	req := httptest.NewRequest(http.MethodGet, "http://example.com/missing", nil)
	rec := httptest.NewRecorder()
	c := e.NewContext(req, rec)

	es := &EchoServer{h: &handlers.Handlers{}, e: e}
	es.httpErrorHandler(c, echo.NewHTTPError(http.StatusNotFound, "leaky not found"))

	if rec.Code != http.StatusNotFound {
		t.Fatalf("status=%d want %d", rec.Code, http.StatusNotFound)
	}

	body := rec.Body.String()
	if strings.Contains(body, "leaky") {
		t.Fatalf("response leaked error details: %q", body)
	}
	if !strings.Contains(body, "404 page not found") {
		t.Fatalf("response missing not found message: %q", body)
	}
}

func TestHTTPErrorHandlerEchoErrNotFoundUsesNotFoundStatus(t *testing.T) {
	e := echo.New()
	e.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))

	req := httptest.NewRequest(http.MethodGet, "http://example.com/missing", nil)
	rec := httptest.NewRecorder()
	c := e.NewContext(req, rec)

	es := &EchoServer{h: &handlers.Handlers{}, e: e}
	es.httpErrorHandler(c, echo.ErrNotFound)

	if rec.Code != http.StatusNotFound {
		t.Fatalf("status=%d want %d", rec.Code, http.StatusNotFound)
	}

	body := rec.Body.String()
	if !strings.Contains(body, "404 page not found") {
		t.Fatalf("response missing not found message: %q", body)
	}
}

func TestHTTPStatusFromErrorUsesStatusCoder(t *testing.T) {
	if got := httpStatusFromError(echo.ErrNotFound); got != http.StatusNotFound {
		t.Fatalf("status=%d want %d", got, http.StatusNotFound)
	}
	if got := httpStatusFromError(echo.ErrForbidden); got != http.StatusForbidden {
		t.Fatalf("status=%d want %d", got, http.StatusForbidden)
	}
	if got := httpStatusFromError(errors.New("boom")); got != http.StatusInternalServerError {
		t.Fatalf("status=%d want %d", got, http.StatusInternalServerError)
	}
}

func TestFaviconRedirectSetsHTMLContentType(t *testing.T) {
	e := echo.New()
	e.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	es := &EchoServer{h: &handlers.Handlers{}, e: e}
	es.registerRoutes()

	req := httptest.NewRequest(http.MethodGet, "http://example.com/favicon.ico", nil)
	rec := httptest.NewRecorder()
	e.ServeHTTP(rec, req)

	if rec.Code != http.StatusMovedPermanently {
		t.Fatalf("status=%d want %d", rec.Code, http.StatusMovedPermanently)
	}
	if got := rec.Header().Get(echo.HeaderLocation); got != "/static/favicon.ico" {
		t.Fatalf("location=%q want %q", got, "/static/favicon.ico")
	}
	if got := rec.Header().Get(echo.HeaderContentType); got != echo.MIMETextHTMLCharsetUTF8 {
		t.Fatalf("content-type=%q want %q", got, echo.MIMETextHTMLCharsetUTF8)
	}
}

func TestRegisterRoutesKeepsCapabilityFirstSurface(t *testing.T) {
	e := echo.New()
	e.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	es := &EchoServer{h: &handlers.Handlers{}, e: e}
	es.registerRoutes()

	paths := make(map[string]struct{})
	for _, route := range e.Router().Routes() {
		paths[route.Path] = struct{}{}
	}

	for _, want := range []string{
		"/assigned-apps",
		"/oauth-apps",
		"/non-human-identities",
		"/accounts/okta",
		"/accounts/needs-anchor/github/:org",
		"/app-assets/:id/governance",
	} {
		if _, ok := paths[want]; !ok {
			t.Fatalf("capability-first route %q not registered", want)
		}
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

func TestHTTPErrorHandlerBadRequestUsesStatusText(t *testing.T) {
	e := echo.New()
	e.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))

	req := httptest.NewRequest(http.MethodGet, "http://example.com/bad", nil)
	rec := httptest.NewRecorder()
	c := e.NewContext(req, rec)

	es := &EchoServer{h: &handlers.Handlers{}, e: e}
	es.httpErrorHandler(c, echo.NewHTTPError(http.StatusBadRequest, "leaky bad request"))

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status=%d want %d", rec.Code, http.StatusBadRequest)
	}

	body := rec.Body.String()
	if strings.Contains(body, "leaky") {
		t.Fatalf("response leaked error details: %q", body)
	}
	if got := strings.TrimSpace(body); got != http.StatusText(http.StatusBadRequest) {
		t.Fatalf("body=%q want %q", got, http.StatusText(http.StatusBadRequest))
	}
}

func TestStaticServesAssetsAndBlocksTraversal(t *testing.T) {
	t.Parallel()

	tmpDir := t.TempDir()
	staticDir := filepath.Join(tmpDir, "static")
	if err := os.MkdirAll(staticDir, 0o755); err != nil {
		t.Fatalf("mkdir static dir: %v", err)
	}

	const safeName = "app.txt"
	const safeContent = "safe-content"
	if err := os.WriteFile(filepath.Join(staticDir, safeName), []byte(safeContent), 0o600); err != nil {
		t.Fatalf("write safe file: %v", err)
	}

	const outsideName = "outside.txt"
	const outsideContent = "outside-secret"
	if err := os.WriteFile(filepath.Join(tmpDir, outsideName), []byte(outsideContent), 0o600); err != nil {
		t.Fatalf("write outside file: %v", err)
	}

	e := echo.New()
	e.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	e.Static("/static", staticDir)

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "http://example.com/static/"+safeName, nil)
	e.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("safe static status=%d want %d", rec.Code, http.StatusOK)
	}
	if got := rec.Body.String(); !strings.Contains(got, safeContent) {
		t.Fatalf("safe static body=%q missing %q", got, safeContent)
	}

	tests := []struct {
		name string
		path string
	}{
		{name: "dotdot-slash", path: "/static/../" + outsideName},
		{name: "url-encoded-dotdot-slash", path: "/static/%2e%2e%2f" + outsideName},
		{name: "url-encoded-windows-separator", path: "/static/..%5c..%5c" + outsideName},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodGet, "http://example.com"+tt.path, nil)
			e.ServeHTTP(rec, req)

			if rec.Code == http.StatusOK {
				t.Fatalf("traversal path %q unexpectedly returned 200", tt.path)
			}
			if strings.Contains(rec.Body.String(), outsideContent) {
				t.Fatalf("traversal path %q leaked outside file content", tt.path)
			}
		})
	}
}
