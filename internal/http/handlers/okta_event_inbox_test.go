package handlers

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/labstack/echo/v5"
	"github.com/open-sspm/open-sspm/internal/connectors/configstore"
	"github.com/open-sspm/open-sspm/internal/db/gen"
)

func TestHandleOktaEventInboxPreAuthValidation(t *testing.T) {
	h := &Handlers{}
	cases := []struct {
		name     string
		call     func() error
		wantCode int
	}{
		{
			name: "event hook post rejects missing authorization",
			call: func() error {
				c, _ := newOktaIngestContext(http.MethodPost, "http://example.com/ingest/okta/events", `{"data":{"events":[]}}`)
				return h.HandleOktaEventHookPost(c)
			},
			wantCode: http.StatusUnauthorized,
		},
		{
			name: "event hook post requires JSON content type",
			call: func() error {
				c, _ := newOktaIngestContext(http.MethodPost, "http://example.com/ingest/okta/events", `{"data":{"events":[]}}`)
				c.Request().Header.Del(echo.HeaderContentType)
				c.Request().Header.Set(echo.HeaderAuthorization, "hook-secret")
				return h.HandleOktaEventHookPost(c)
			},
			wantCode: http.StatusUnsupportedMediaType,
		},
		{
			name: "event hook verify rejects missing challenge",
			call: func() error {
				c, _ := newOktaIngestContext(http.MethodGet, "http://example.com/ingest/okta/events", "")
				c.Request().Header.Set(echo.HeaderAuthorization, "hook-secret")
				return h.HandleOktaEventHookVerify(c)
			},
			wantCode: http.StatusBadRequest,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assertEchoHTTPErrorCode(t, tc.call(), tc.wantCode)
		})
	}
}

func TestHandleOktaEventHookVerify(t *testing.T) {
	withCommandSearchTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, _ *gen.Queries, h *Handlers) {
		t.Run("missing authorization without config is unauthorized", func(t *testing.T) {
			c, _ := newOktaIngestContext(http.MethodGet, "http://example.com/ingest/okta/events", "")
			c.Request().Header.Set("x-okta-verification-challenge", "challenge-123")
			assertEchoHTTPErrorCode(t, h.HandleOktaEventHookVerify(c), http.StatusUnauthorized)
		})

		upsertEventInboxConfig(t, ctx, pool)

		t.Run("verifies challenge with authorization", func(t *testing.T) {
			c, rec := newOktaIngestContext(http.MethodGet, "http://example.com/ingest/okta/events", "")
			c.Request().Header.Set("x-okta-verification-challenge", "challenge-123")
			c.Request().Header.Set(echo.HeaderAuthorization, "hook-secret")

			if err := h.HandleOktaEventHookVerify(c); err != nil {
				t.Fatalf("HandleOktaEventHookVerify(): %v", err)
			}
			if rec.Code != http.StatusOK {
				t.Fatalf("status = %d, want %d; body=%s", rec.Code, http.StatusOK, rec.Body.String())
			}
			if got := strings.TrimSpace(rec.Body.String()); got != `{"verification":"challenge-123"}` {
				t.Fatalf("body = %s, want verification JSON", got)
			}
		})

		t.Run("allows missing authorization when configured", func(t *testing.T) {
			c, rec := newOktaIngestContext(http.MethodGet, "http://example.com/ingest/okta/events", "")
			c.Request().Header.Set("x-okta-verification-challenge", "challenge-123")

			if err := h.HandleOktaEventHookVerify(c); err != nil {
				t.Fatalf("HandleOktaEventHookVerify(): %v", err)
			}
			if rec.Code != http.StatusOK {
				t.Fatalf("status = %d, want %d; body=%s", rec.Code, http.StatusOK, rec.Body.String())
			}
		})
	})
}

func TestHandleOktaEventHookPost(t *testing.T) {
	withCommandSearchTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, _ *gen.Queries, h *Handlers) {
		t.Run("queues discovery events", func(t *testing.T) {
			upsertEventInboxConfig(t, ctx, pool)
			body := `{
				"eventId": "delivery-1",
				"data": {
					"events": [{
						"uuid": "evt-hook-1",
						"eventType": "user.authentication.sso",
						"published": "2026-01-01T12:00:00Z",
						"actor": {"id": "00u1", "alternateId": "alice@example.com", "displayName": "Alice"},
						"target": [{"id": "0oa1", "type": "AppInstance", "alternateId": "https://app.example.com", "displayName": "Example App"}]
					}]
				}
			}`
			c, rec := newOktaIngestContext(http.MethodPost, "http://example.com/ingest/okta/events", body)
			c.Request().Header.Set(echo.HeaderAuthorization, "hook-secret")

			if err := h.HandleOktaEventHookPost(c); err != nil {
				t.Fatalf("HandleOktaEventHookPost(): %v", err)
			}
			if rec.Code != http.StatusNoContent {
				t.Fatalf("status = %d, want %d; body=%s", rec.Code, http.StatusNoContent, rec.Body.String())
			}
			assertGenericEventInboxRow(t, ctx, pool, "okta", "acme.okta.com", "event_hook", "provider:evt-hook-1")
		})

		t.Run("drops non-discovery events before storage", func(t *testing.T) {
			upsertEventInboxConfig(t, ctx, pool)
			var beforeCount int
			if err := pool.QueryRow(ctx, `SELECT count(*) FROM event_inbox`).Scan(&beforeCount); err != nil {
				t.Fatalf("count event_inbox before: %v", err)
			}
			body := `{"eventId":"delivery-ignore","data":{"events":[{"uuid":"evt-ignore","eventType":"policy.lifecycle.update","published":"2026-01-01T12:00:00Z"}]}}`
			c, rec := newOktaIngestContext(http.MethodPost, "http://example.com/ingest/okta/events", body)
			c.Request().Header.Set(echo.HeaderAuthorization, "hook-secret")
			if err := h.HandleOktaEventHookPost(c); err != nil {
				t.Fatalf("HandleOktaEventHookPost(): %v", err)
			}
			if rec.Code != http.StatusNoContent {
				t.Fatalf("status = %d, want %d", rec.Code, http.StatusNoContent)
			}
			var afterCount int
			if err := pool.QueryRow(ctx, `SELECT count(*) FROM event_inbox`).Scan(&afterCount); err != nil {
				t.Fatalf("count event_inbox after: %v", err)
			}
			if afterCount != beforeCount {
				t.Fatalf("event_inbox count = %d, want %d", afterCount, beforeCount)
			}
		})

		t.Run("rejects bad authorization", func(t *testing.T) {
			upsertEventInboxConfig(t, ctx, pool)
			c, _ := newOktaIngestContext(http.MethodPost, "http://example.com/ingest/okta/events", `{"data":{"events":[]}}`)
			c.Request().Header.Set(echo.HeaderAuthorization, "wrong")
			assertEchoHTTPErrorCode(t, h.HandleOktaEventHookPost(c), http.StatusForbidden)
		})

		t.Run("queues state refresh events when discovery polling disabled", func(t *testing.T) {
			upsertEventInboxConfigWith(t, ctx, pool, true, configstore.OktaConfig{
				Domain:           "acme.okta.com",
				Token:            "okta-token",
				DiscoveryEnabled: false,
				EventInboxMode:   configstore.OktaEventInboxModeHybrid,
				EventHookEnabled: true,
				EventHookSecret:  "hook-secret",
			})
			body := `{
				"eventId": "delivery-user-refresh",
				"data": {
					"events": [{
						"uuid": "evt-user-refresh-discovery-off",
						"eventType": "user.lifecycle.deactivate",
						"published": "2026-01-01T12:00:00Z",
						"actor": {"id": "00u1", "alternateId": "alice@example.com", "displayName": "Alice"}
					}]
				}
			}`
			c, rec := newOktaIngestContext(http.MethodPost, "http://example.com/ingest/okta/events", body)
			c.Request().Header.Set(echo.HeaderAuthorization, "hook-secret")

			if err := h.HandleOktaEventHookPost(c); err != nil {
				t.Fatalf("HandleOktaEventHookPost(): %v", err)
			}
			if rec.Code != http.StatusNoContent {
				t.Fatalf("status = %d, want %d; body=%s", rec.Code, http.StatusNoContent, rec.Body.String())
			}
			assertGenericEventInboxRow(t, ctx, pool, "okta", "acme.okta.com", "event_hook", "provider:evt-user-refresh-discovery-off")
		})

		disabledCases := []struct {
			name  string
			setup func()
		}{
			{
				name: "connector disabled",
				setup: func() {
					h.Cfg.EventInboxEnabled = true
					upsertEventInboxConfigWith(t, ctx, pool, false, configstore.OktaConfig{
						Domain: "acme.okta.com", Token: "okta-token", DiscoveryEnabled: true,
						EventInboxMode: configstore.OktaEventInboxModeHybrid, EventHookEnabled: true, EventHookSecret: "hook-secret",
					})
				},
			},
			{
				name: "mode does not enable event hook",
				setup: func() {
					h.Cfg.EventInboxEnabled = true
					upsertEventInboxConfigWith(t, ctx, pool, true, configstore.OktaConfig{
						Domain: "acme.okta.com", Token: "okta-token", DiscoveryEnabled: true,
						EventInboxMode: configstore.OktaEventInboxModePolling, EventHookEnabled: true, EventHookSecret: "hook-secret",
					})
				},
			},
			{
				name: "global ingest disabled",
				setup: func() {
					upsertEventInboxConfig(t, ctx, pool)
					h.Cfg.EventInboxEnabled = false
				},
			},
		}
		for _, tc := range disabledCases {
			t.Run("rejects "+tc.name, func(t *testing.T) {
				prevEnabled := h.Cfg.EventInboxEnabled
				t.Cleanup(func() { h.Cfg.EventInboxEnabled = prevEnabled })
				tc.setup()
				c, _ := newOktaIngestContext(http.MethodPost, "http://example.com/ingest/okta/events", `{"data":{"events":[]}}`)
				c.Request().Header.Set(echo.HeaderAuthorization, "hook-secret")
				assertEchoHTTPErrorCode(t, h.HandleOktaEventHookPost(c), http.StatusForbidden)
			})
		}
	})
}

func TestHandleOktaEventBridgePost(t *testing.T) {
	withCommandSearchTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, _ *gen.Queries, h *Handlers) {
		upsertEventInboxConfig(t, ctx, pool)

		t.Run("queues event", func(t *testing.T) {
			body := `{
				"id": "eventbridge-delivery-1",
				"detail-type": "SystemLog",
				"source": "aws.partner/okta.com/acme/event-stream",
				"detail": {
					"uuid": "evt-eventbridge-1",
					"eventType": "app.oauth2.signon",
					"published": "2026-01-01T12:00:00Z",
					"actor": {"id": "00u1", "alternateId": "alice@example.com", "displayName": "Alice"},
					"target": [{"id": "0oa1", "type": "AppInstance", "alternateId": "https://oidc.example.com", "displayName": "OIDC App"}]
				}
			}`
			c, rec := newOktaIngestContext(http.MethodPost, "http://example.com/ingest/okta/eventbridge", body)
			c.Request().Header.Set(echo.HeaderAuthorization, "eventbridge-secret")

			if err := h.HandleOktaEventBridgePost(c); err != nil {
				t.Fatalf("HandleOktaEventBridgePost(): %v", err)
			}
			if rec.Code != http.StatusNoContent {
				t.Fatalf("status = %d, want %d; body=%s", rec.Code, http.StatusNoContent, rec.Body.String())
			}
			assertGenericEventInboxRow(t, ctx, pool, "okta", "acme.okta.com", "eventbridge", "provider:evt-eventbridge-1")
		})

		t.Run("rejects unexpected source", func(t *testing.T) {
			body := `{
				"id": "eventbridge-delivery-1",
				"detail-type": "SystemLog",
				"source": "custom.example",
				"detail": {
					"uuid": "evt-eventbridge-1",
					"eventType": "app.oauth2.signon",
					"published": "2026-01-01T12:00:00Z",
					"actor": {"id": "00u1", "alternateId": "alice@example.com", "displayName": "Alice"},
					"target": [{"id": "0oa1", "type": "AppInstance", "alternateId": "https://oidc.example.com", "displayName": "OIDC App"}]
				}
			}`
			c, _ := newOktaIngestContext(http.MethodPost, "http://example.com/ingest/okta/eventbridge", body)
			c.Request().Header.Set(echo.HeaderAuthorization, "eventbridge-secret")
			assertEchoHTTPErrorCode(t, h.HandleOktaEventBridgePost(c), http.StatusBadRequest)
		})
	})
}

func assertEchoHTTPErrorCode(t *testing.T, err error, want int) {
	t.Helper()
	httpErr, ok := err.(*echo.HTTPError)
	if !ok {
		t.Fatalf("error = %T %[1]v, want *echo.HTTPError", err)
	}
	if httpErr.Code != want {
		t.Fatalf("status = %d, want %d", httpErr.Code, want)
	}
}

func upsertEventInboxConfig(t *testing.T, ctx context.Context, pool *pgxpool.Pool) {
	t.Helper()

	upsertEventInboxConfigWith(t, ctx, pool, true, configstore.OktaConfig{
		Domain:             "acme.okta.com",
		Token:              "okta-token",
		DiscoveryEnabled:   true,
		EventInboxMode:     configstore.OktaEventInboxModeHybrid,
		EventHookEnabled:   true,
		EventHookSecret:    "hook-secret",
		EventBridgeEnabled: true,
		EventBridgeSecret:  "eventbridge-secret",
	})
}

func upsertEventInboxConfigWith(t *testing.T, ctx context.Context, pool *pgxpool.Pool, enabled bool, cfg configstore.OktaConfig) {
	t.Helper()

	upsertCommandSearchConnectorConfig(t, ctx, pool, configstore.KindOkta, enabled, cfg)
}

func newOktaIngestContext(method, target, body string) (*echo.Context, *httptest.ResponseRecorder) {
	e := echo.New()
	req := httptest.NewRequest(method, target, strings.NewReader(body))
	req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
	rec := httptest.NewRecorder()
	return e.NewContext(req, rec), rec
}

func assertGenericEventInboxRow(t *testing.T, ctx context.Context, pool *pgxpool.Pool, sourceKind, sourceName, channel, dedupeKey string) {
	t.Helper()

	var gotStatus string
	if err := pool.QueryRow(ctx, `
		SELECT status::text
		FROM event_inbox
		WHERE source_kind = $1
		  AND source_name = $2
		  AND channel = $3
		  AND dedupe_key = $4
	`, sourceKind, sourceName, channel, dedupeKey).Scan(&gotStatus); err != nil {
		t.Fatalf("select event_inbox row: %v", err)
	}
	if gotStatus != "queued" {
		t.Fatalf("generic event_inbox status = %q, want queued", gotStatus)
	}
}
