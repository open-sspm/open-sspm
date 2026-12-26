package handlers

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/a-h/templ"
	"github.com/labstack/echo/v5"
	"github.com/open-sspm/open-sspm/internal/http/viewmodels"
)

func TestRenderErrorVariants(t *testing.T) {
	cases := []struct {
		name            string
		url             string
		headers         map[string]string
		browser         bool
		requestID       string
		raw             bool
		err             error
		wantContentType string
		wantErrorPage   string
		wantContains    []string
		wantNotContains []string
	}{
		{
			name:            "plain request hides internal details",
			url:             "http://example.com/test",
			requestID:       "req-123",
			err:             errors.New("db password=secret"),
			wantContentType: echo.MIMETextPlainCharsetUTF8,
			wantContains:    []string{"Internal server error", "Reference: req-123", "Code: " + InternalErrorCode},
			wantNotContains: []string{"db password", "secret"},
		},
		{
			name:            "browser navigation renders styled error page without leaking details",
			url:             "http://example.com/test",
			headers:         map[string]string{echo.HeaderAccept: echo.MIMETextHTML},
			browser:         true,
			requestID:       "req-123",
			err:             errors.New("db password=secret"),
			wantContentType: echo.MIMETextHTMLCharsetUTF8,
			wantErrorPage:   "1",
			wantContains:    []string{"Something went wrong", "Copy request reference", "req-123", "Back to Posture", "Try again"},
			wantNotContains: []string{"db password", "secret"},
		},
		{
			name:            "boosted navigation renders styled error page",
			url:             "http://example.com/test",
			headers:         map[string]string{"HX-Request": "true", "HX-Boosted": "true"},
			browser:         true,
			err:             errors.New("database unavailable"),
			wantContentType: echo.MIMETextHTMLCharsetUTF8,
			wantErrorPage:   "1",
		},
		{
			name:            "targeted htmx request stays plain text",
			url:             "http://example.com/test",
			headers:         map[string]string{echo.HeaderAccept: echo.MIMETextHTML, "HX-Request": "true", "HX-Target": "results"},
			browser:         true,
			err:             errors.New("database unavailable"),
			wantContentType: echo.MIMETextPlainCharsetUTF8,
		},
		{
			name:            "raw error keeps browser download plain text",
			url:             "http://example.com/export",
			headers:         map[string]string{echo.HeaderAccept: echo.MIMETextHTML},
			browser:         true,
			raw:             true,
			err:             errors.New("database unavailable"),
			wantContentType: echo.MIMETextPlainCharsetUTF8,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e := echo.New()
			e.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))

			req := httptest.NewRequest(http.MethodGet, tc.url, nil)
			for k, v := range tc.headers {
				req.Header.Set(k, v)
			}
			rec := httptest.NewRecorder()
			c := e.NewContext(req, rec)
			if tc.browser {
				c.Set(ContextKeyBrowserRequest, true)
			}
			if tc.requestID != "" {
				c.Set(ContextKeyRequestID, tc.requestID)
			}

			h := &Handlers{}
			var err error
			if tc.raw {
				err = h.RenderRawError(c, tc.err)
			} else {
				err = h.RenderError(c, tc.err)
			}
			if err != nil {
				t.Fatalf("render error: %v", err)
			}
			if rec.Code != http.StatusInternalServerError {
				t.Fatalf("status=%d want %d", rec.Code, http.StatusInternalServerError)
			}
			if got := rec.Header().Get(echo.HeaderContentType); got != tc.wantContentType {
				t.Fatalf("content-type=%q want %q", got, tc.wantContentType)
			}
			if got := rec.Header().Get(HeaderErrorPage); got != tc.wantErrorPage {
				t.Fatalf("%s=%q want %q", HeaderErrorPage, got, tc.wantErrorPage)
			}
			body := rec.Body.String()
			for _, want := range tc.wantContains {
				if !strings.Contains(body, want) {
					t.Fatalf("response missing %q: %s", want, body)
				}
			}
			for _, bad := range tc.wantNotContains {
				if strings.Contains(body, bad) {
					t.Fatalf("response leaked %q: %q", bad, body)
				}
			}
		})
	}
}

func TestRenderNotFoundVariants(t *testing.T) {
	cases := []struct {
		name            string
		headers         map[string]string
		render          func(*Handlers, *echo.Context) error
		wantContentType string
		wantErrorPage   string
		wantContains    []string
	}{
		{
			name: "plain not found",
			render: func(_ *Handlers, c *echo.Context) error {
				return RenderNotFound(c)
			},
			wantContentType: echo.MIMETextPlainCharsetUTF8,
		},
		{
			name: "full not found page",
			render: func(h *Handlers, c *echo.Context) error {
				return h.renderNotFoundPage(c, viewmodels.LayoutData{Title: "Not found"})
			},
			wantContentType: echo.MIMETextHTMLCharsetUTF8,
			wantErrorPage:   "1",
			wantContains:    []string{"Page not found", "Back to Posture"},
		},
		{
			name:    "targeted htmx page not found stays plain text",
			headers: map[string]string{echo.HeaderAccept: echo.MIMETextHTML, "HX-Request": "true", "HX-Target": "results"},
			render: func(h *Handlers, c *echo.Context) error {
				return h.RenderPageNotFound(c)
			},
			wantContentType: echo.MIMETextPlainCharsetUTF8,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e := echo.New()
			e.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))

			req := httptest.NewRequest(http.MethodGet, "http://example.com/missing", nil)
			for k, v := range tc.headers {
				req.Header.Set(k, v)
			}
			rec := httptest.NewRecorder()
			c := e.NewContext(req, rec)

			if err := tc.render(&Handlers{}, c); err != nil {
				t.Fatalf("render not found: %v", err)
			}
			if rec.Code != http.StatusNotFound {
				t.Fatalf("status=%d want %d", rec.Code, http.StatusNotFound)
			}
			if got := rec.Header().Get(echo.HeaderContentType); got != tc.wantContentType {
				t.Fatalf("content-type=%q want %q", got, tc.wantContentType)
			}
			if got := rec.Header().Get(HeaderErrorPage); got != tc.wantErrorPage {
				t.Fatalf("%s=%q want %q", HeaderErrorPage, got, tc.wantErrorPage)
			}
			for _, want := range tc.wantContains {
				if !strings.Contains(rec.Body.String(), want) {
					t.Fatalf("response missing %q: %s", want, rec.Body.String())
				}
			}
		})
	}
}

func TestRenderComponentIgnoresClientCanceledRender(t *testing.T) {
	e := echo.New()
	e.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))

	req := httptest.NewRequest(http.MethodGet, "http://example.com/test", nil)
	rec := httptest.NewRecorder()
	c := e.NewContext(req, rec)

	h := &Handlers{}
	component := templ.ComponentFunc(func(context.Context, io.Writer) error {
		return context.Canceled
	})
	if err := h.RenderComponent(c, component); err != nil {
		t.Fatalf("RenderComponent: %v", err)
	}
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d want untouched default %d", rec.Code, http.StatusOK)
	}
	if got := rec.Body.String(); got != "" {
		t.Fatalf("body=%q want empty", got)
	}
}

func TestLogHTTPErrorSanitizesControlCharacters(t *testing.T) {
	t.Parallel()

	var buf bytes.Buffer
	e := echo.New()
	e.Logger = slog.New(slog.NewJSONHandler(&buf, nil))

	req := httptest.NewRequest(http.MethodGet, "http://example.com/safe%0aforged%0d%1b%5b31m", nil)
	rec := httptest.NewRecorder()
	c := e.NewContext(req, rec)
	c.Set(ContextKeyRequestID, "req-1\nfake")

	h := &Handlers{}
	h.logHTTPError(c, errors.New("boom\nsecond-line\u0085\u2028\x1b[0m"))

	var entry map[string]any
	if err := json.Unmarshal(buf.Bytes(), &entry); err != nil {
		t.Fatalf("unmarshal log json: %v (raw=%q)", err, buf.String())
	}
	if got := entry["path"]; got != "/safeforged[31m" {
		t.Fatalf("path=%q want %q", got, "/safeforged[31m")
	}
	if got := entry["request_id"]; got != "req-1fake" {
		t.Fatalf("request_id=%q want %q", got, "req-1fake")
	}
	if got := entry["error"]; got != "boomsecond-line[0m" {
		t.Fatalf("error=%q want %q", got, "boomsecond-line[0m")
	}
}

func TestRecoveryListRestoresOnlyParentFilters(t *testing.T) {
	for _, tc := range []struct{ path, previous, want string }{
		{"/credentials/7", "https://example.test/credentials?q=build+bot&page=3&next=%2Fbad", "/credentials?page=3&q=build+bot"},
		{"/identities/6", "https://other.test/identities?q=wrong", "/identities"},
		{"/identities/6", "https://example.test/identities?privileged=1&identity_type=human", "/identities?identity_type=human&privileged=1"},
		{"/credentials/7", "https://example.test/credentials?newer_days=45&expires_in_days=30&expiry_state=", "/credentials?expires_in_days=30&expiry_state=&newer_days=45"},
		{"/resources/google_workspace/customer/google_group/eng", "https://example.test/accounts/google-workspace/groups?q=eng", "/accounts/google-workspace/groups?q=eng"},
		{"/resources/google_workspace/customer/other/eng", "https://example.test/accounts/google-workspace/groups?q=eng", "/"},
		{"/app-assets/21", "https://example.test/credentials?q=elsewhere", "/app-assets"},
		{"/discovery/apps/6", "https://example.test/discovery/hotspots?source_kind=okta", "/discovery/hotspots?source_kind=okta"},
		{"/findings/rulesets/key/rules/rule", "https://example.test/findings/rulesets/key?status=fail", "/findings/rulesets/key?status=fail"},
		{"/missing", "https://example.test/missing", "/"},
	} {
		req := httptest.NewRequest(http.MethodGet, "https://example.test"+tc.path, nil)
		req.Header.Set("HX-Current-URL", tc.previous)
		if got, _ := recoveryList(req); got != tc.want {
			t.Errorf("%s recovery = %q, want %q", tc.path, got, tc.want)
		}
	}
}

func TestPageErrorDoesNotOfferToReplayPost(t *testing.T) {
	c, rec := newTestContext(http.MethodPost, "http://example.test/credentials/123")
	if err := (&Handlers{}).renderInternalErrorPage(c, "example-id"); err != nil {
		t.Fatal(err)
	}
	assertNotContains(t, rec.Body.String(), "Try again")
	assertContains(t, rec.Body.String(), "Back to Credentials")
}

func TestRenderComponentStatusBuffersAndLogsRenderError(t *testing.T) {
	t.Parallel()

	var logBuf bytes.Buffer
	e := echo.New()
	e.Logger = slog.New(slog.NewJSONHandler(&logBuf, nil))

	req := httptest.NewRequest(http.MethodGet, "http://example.com/test", nil)
	rec := httptest.NewRecorder()
	c := e.NewContext(req, rec)

	h := &Handlers{}
	component := templ.ComponentFunc(func(_ context.Context, w io.Writer) error {
		_, _ = io.WriteString(w, "partial")
		return errors.New("template exploded")
	})
	if err := h.RenderComponentStatus(c, http.StatusUnprocessableEntity, component); err != nil {
		t.Fatalf("RenderComponentStatus() err = %v", err)
	}
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusInternalServerError)
	}
	if !strings.Contains(logBuf.String(), "template exploded") {
		t.Fatalf("expected render error to be logged, got %q", logBuf.String())
	}
}

func TestRenderForbiddenNegotiatesHTMXAndAcceptHeaders(t *testing.T) {
	t.Parallel()

	h := &Handlers{}

	t.Run("targeted HTMX request gets plain 403 and Vary", func(t *testing.T) {
		e := echo.New()
		req := httptest.NewRequest(http.MethodPost, "http://example.com/settings/users", nil)
		req.Header.Set(echo.HeaderAccept, echo.MIMETextHTML)
		req.Header.Set("HX-Request", "true")
		rec := httptest.NewRecorder()
		c := e.NewContext(req, rec)

		if err := h.RenderForbidden(c); err != nil {
			t.Fatalf("RenderForbidden() err = %v", err)
		}
		if rec.Code != http.StatusForbidden {
			t.Fatalf("status = %d, want 403", rec.Code)
		}
		if ct := rec.Header().Get(echo.HeaderContentType); !strings.HasPrefix(ct, "text/plain") {
			t.Fatalf("Content-Type = %q, want text/plain", ct)
		}
		if vary := strings.ToLower(rec.Header().Get("Vary")); !strings.Contains(vary, "hx-request") || !strings.Contains(vary, "accept") {
			t.Fatalf("Vary = %q, want Accept and HX-Request", rec.Header().Get("Vary"))
		}
	})

	t.Run("non-HTML client gets plain 403 and Vary", func(t *testing.T) {
		e := echo.New()
		req := httptest.NewRequest(http.MethodGet, "http://example.com/settings/users", nil)
		req.Header.Set(echo.HeaderAccept, "application/json")
		rec := httptest.NewRecorder()
		c := e.NewContext(req, rec)

		if err := h.RenderForbidden(c); err != nil {
			t.Fatalf("RenderForbidden() err = %v", err)
		}
		if rec.Code != http.StatusForbidden {
			t.Fatalf("status = %d, want 403", rec.Code)
		}
		if ct := rec.Header().Get(echo.HeaderContentType); !strings.HasPrefix(ct, "text/plain") {
			t.Fatalf("Content-Type = %q, want text/plain", ct)
		}
	})
}
