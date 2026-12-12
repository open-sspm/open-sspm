package handlers

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/a-h/templ"
	"github.com/labstack/echo/v5"
	"github.com/open-sspm/open-sspm/internal/http/viewmodels"
)

func newTestContext(method, target string) (*echo.Context, *httptest.ResponseRecorder) {
	e := echo.New()
	req := httptest.NewRequest(method, target, nil)
	rec := httptest.NewRecorder()
	c := e.NewContext(req, rec)
	return c, rec
}

func parseVaryHeader(value string) map[string]int {
	parts := strings.Split(value, ",")
	out := make(map[string]int, len(parts))
	for _, part := range parts {
		token := strings.ToLower(strings.TrimSpace(part))
		if token == "" {
			continue
		}
		out[token]++
	}
	return out
}

func staticTestComponent(body string) templ.Component {
	return templ.ComponentFunc(func(_ context.Context, w io.Writer) error {
		_, err := io.WriteString(w, body)
		return err
	})
}

func TestAddVary(t *testing.T) {
	t.Run("merges deduplicated headers", func(t *testing.T) {
		c, _ := newTestContext(http.MethodGet, "http://example.com/")
		c.Response().Header().Set(echo.HeaderVary, "Accept-Encoding")
		addVary(c, "HX-Request", "hx-target", "Accept-Encoding")

		got := parseVaryHeader(c.Response().Header().Get(echo.HeaderVary))
		for _, key := range []string{"accept-encoding", "hx-request", "hx-target"} {
			if got[key] != 1 {
				t.Fatalf("Vary missing %s: %v", key, got)
			}
		}
	})

	t.Run("preserves wildcard", func(t *testing.T) {
		c, _ := newTestContext(http.MethodGet, "http://example.com/")
		c.Response().Header().Set(echo.HeaderVary, "*")
		addVary(c, "HX-Request")

		if got := c.Response().Header().Get(echo.HeaderVary); got != "*" {
			t.Fatalf("Vary = %q, want *", got)
		}
	})
}

func TestRenderListWithHX(t *testing.T) {
	cases := []struct {
		name       string
		targetID   string
		headers    map[string]string
		wantStatus int
		wantBody   string
	}{
		{name: "non-htmx renders full", targetID: "okta-accounts-results", wantStatus: http.StatusOK, wantBody: "full"},
		{name: "matching target renders fragment", targetID: "okta-accounts-results", headers: map[string]string{"HX-Request": "true", "HX-Target": "okta-accounts-results"}, wantStatus: http.StatusOK, wantBody: "fragment"},
		{name: "mismatched target rejects with 400", targetID: "okta-accounts-results", headers: map[string]string{"HX-Request": "true", "HX-Target": "other-results"}, wantStatus: http.StatusBadRequest},
		{name: "boosted request renders full", targetID: "identity-resolution-results", headers: map[string]string{"HX-Request": "true", "HX-Boosted": "true"}, wantStatus: http.StatusOK, wantBody: "full"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c, rec := newTestContext(http.MethodGet, "http://example.com/accounts/okta")
			for k, v := range tc.headers {
				c.Request().Header.Set(k, v)
			}
			if err := (&Handlers{}).renderListWithHX(c, tc.targetID, staticTestComponent("fragment"), staticTestComponent("full")); err != nil {
				t.Fatalf("renderListWithHX() error = %v", err)
			}
			if rec.Code != tc.wantStatus {
				t.Fatalf("status = %d, want %d", rec.Code, tc.wantStatus)
			}
			vary := parseVaryHeader(rec.Header().Get(echo.HeaderVary))
			if vary["hx-request"] != 1 || vary["hx-target"] != 1 {
				t.Fatalf("Vary missing HX-Request/HX-Target: %q", rec.Header().Get(echo.HeaderVary))
			}
			body := rec.Body.String()
			if tc.wantBody != "" && body != tc.wantBody {
				t.Fatalf("body = %q, want %q", body, tc.wantBody)
			}
			if tc.wantStatus == http.StatusBadRequest && (strings.Contains(body, "full") || strings.Contains(body, "fragment")) {
				t.Fatalf("body rendered page content for mismatched target: %q", body)
			}
		})
	}
}

func TestSetResponseToastUsesHXTriggerForHTMXRequests(t *testing.T) {
	c, _ := newTestContext(http.MethodPost, "http://example.com/settings/users")
	c.Request().Header.Set("HX-Request", "true")

	setResponseToast(c, viewmodels.ToastViewData{
		Category:    "success",
		Title:       "Saved",
		Description: "Done",
	})

	trigger := c.Response().Header().Get("HX-Trigger")
	if !strings.Contains(trigger, `"osspm:toast"`) {
		t.Fatalf("HX-Trigger missing toast event: %q", trigger)
	}
	if !strings.Contains(trigger, `"category":"success"`) || !strings.Contains(trigger, `"title":"Saved"`) {
		t.Fatalf("HX-Trigger toast payload not normalized for JS: %q", trigger)
	}
	if cookie := c.Response().Header().Get(echo.HeaderSetCookie); cookie != "" {
		t.Fatalf("Set-Cookie = %q, want empty for HTMX toast", cookie)
	}
}

func TestAddHXTriggerMergesPlainExistingTriggerHeader(t *testing.T) {
	c, _ := newTestContext(http.MethodPost, "http://example.com/settings")
	c.Response().Header().Set("HX-Trigger", "refresh, other-event")

	addHXTrigger(c, "osspm:toast", ToastPayload{Category: "success", Title: "Saved"})

	trigger := c.Response().Header().Get("HX-Trigger")
	for _, want := range []string{`"refresh"`, `"other-event"`, `"osspm:toast"`, `"title":"Saved"`} {
		if !strings.Contains(trigger, want) {
			t.Fatalf("HX-Trigger = %q, missing %s", trigger, want)
		}
	}
}

func TestRedirectWithFlash(t *testing.T) {
	cases := []struct {
		name           string
		headers        map[string]string
		secureCookie   bool
		wantHXLocation string
		wantHXRedirect string
		wantTrigger    bool
		wantCookie     bool
	}{
		{
			name:           "boosted htmx uses HX-Location and trigger toast",
			headers:        map[string]string{"HX-Request": "true", "HX-Boosted": "true"},
			wantHXLocation: "/findings/rulesets/demo",
			wantTrigger:    true,
		},
		{
			name:           "non-boosted htmx uses HX-Redirect and secure flash cookie",
			headers:        map[string]string{"HX-Request": "true"},
			secureCookie:   true,
			wantHXRedirect: "/findings/rulesets/demo",
			wantCookie:     true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c, rec := newTestContext(http.MethodPost, "http://example.com/findings/rulesets/demo/override")
			for k, v := range tc.headers {
				c.Request().Header.Set(k, v)
			}
			if tc.secureCookie {
				c.Set(ContextKeyAuthCookieSecure, true)
			}
			if err := redirectWithFlash(c, "/findings/rulesets/demo", viewmodels.ToastViewData{Category: "success", Title: "Saved"}); err != nil {
				t.Fatalf("redirectWithFlash() error = %v", err)
			}
			if rec.Code != http.StatusOK {
				t.Fatalf("status = %d, want %d", rec.Code, http.StatusOK)
			}
			if got := rec.Header().Get("HX-Location"); got != tc.wantHXLocation {
				t.Fatalf("HX-Location = %q, want %q", got, tc.wantHXLocation)
			}
			if got := rec.Header().Get("HX-Redirect"); got != tc.wantHXRedirect {
				t.Fatalf("HX-Redirect = %q, want %q", got, tc.wantHXRedirect)
			}
			trigger := rec.Header().Get("HX-Trigger")
			if tc.wantTrigger && !strings.Contains(trigger, `"osspm:toast"`) {
				t.Fatalf("HX-Trigger missing toast: %q", trigger)
			}
			if !tc.wantTrigger && trigger != "" {
				t.Fatalf("HX-Trigger = %q, want empty", trigger)
			}
			if tc.wantCookie {
				cookie := rec.Header().Get(echo.HeaderSetCookie)
				if !strings.Contains(cookie, flashToastCookieName+"=") || !strings.Contains(cookie, "Secure") {
					t.Fatalf("Set-Cookie = %q, want secure %s flash cookie", cookie, flashToastCookieName)
				}
			}
		})
	}
}
