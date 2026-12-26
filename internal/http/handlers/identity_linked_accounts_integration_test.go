package handlers

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/labstack/echo/v5"
	"github.com/open-sspm/open-sspm/internal/db/gen"
)

// Fail just the selected sqlc query, independent of other identity page reads.
type failingIdentityQuery struct {
	gen.DBTX
	name string
}

func (db failingIdentityQuery) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	if strings.HasPrefix(sql, "-- name: "+db.name+" ") {
		return nil, errors.New("injected identity query failure")
	}
	return db.DBTX.Query(ctx, sql, args...)
}

func TestHandleIdentityShowLinkedAccountsSection(t *testing.T) {
	withCommandSearchTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, _ *gen.Queries, h *Handlers) {
		runID := insertCommandSearchSyncRun(t, ctx, pool, "github", "acme")
		id := insertCommandSearchIdentity(t, ctx, pool, "human", "person@example.com", "Example Person")
		link := func(name string) int64 {
			accountID := insertCommandSearchAccount(t, ctx, pool, runID, commandSearchAccountSeed{
				SourceKind: "github", SourceName: "acme", ExternalID: name, Email: name + "@example.com",
				DisplayName: name, Status: "active", AccountKind: "human", EntityCategory: "user", RawJSON: `{}`,
			})
			insertCommandSearchIdentityAccountLink(t, ctx, pool, id, accountID)
			return accountID
		}
		zero, granted := link("alpha"), link("zulu")
		expired, pending := link("expired"), link("pending")
		if _, err := pool.Exec(ctx, `UPDATE accounts SET expired_at = now() WHERE id = $1`, expired); err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, `UPDATE accounts SET last_observed_run_id = NULL WHERE id = $1`, pending); err != nil {
			t.Fatal(err)
		}
		for _, resource := range []string{"repo-one", "repo-two", "repo-three"} {
			insertDashboardEntitlement(t, ctx, pool, runID, granted, "repo", resource, "read", `{}`)
		}
		if _, err := pool.Exec(ctx, `INSERT INTO entitlements (app_user_id, kind, resource, last_observed_run_id, expired_at)
			VALUES ($1, 'repo', 'expired', $2, now()), ($1, 'repo', 'pending', NULL, NULL)`, zero, runID); err != nil {
			t.Fatal(err)
		}

		request := func(identityID int64, query string) *httptest.ResponseRecorder {
			value := strconv.FormatInt(identityID, 10)
			c, rec := newTestContext(http.MethodGet, "/identities/"+value+query)
			c.SetPath("/identities/:id")
			c.SetPathValues(echo.PathValues{{Name: "id", Value: value}})
			c.Request().Header.Set("HX-Request", "true")
			c.Request().Header.Set("HX-Target", "identity-linked-accounts-section")
			if err := h.HandleIdentityShow(c); err != nil {
				t.Fatal(err)
			}
			return rec
		}

		h.Q = gen.New(failingIdentityQuery{pool, "ListEntitlementsForAccountIDs"})
		rec := request(id, "?admin=1&entitlement_q=absent")
		body := withoutLineBreakHints(rec.Body.String())
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200: %s", rec.Code, body)
		}
		for _, want := range []string{"2 total", "zulu@example.com", "alpha@example.com", ">3<", ">0<"} {
			assertContains(t, body, want)
		}
		if strings.Index(body, "zulu@example.com") > strings.Index(body, "alpha@example.com") {
			t.Fatal("account with more grants should sort first")
		}
		filtered := request(id, "?account_q=alpha").Body.String()
		assertContains(t, filtered, "1 shown")
		assertContains(t, filtered, "alpha@example.com")
		assertNotContains(t, filtered, "zulu@example.com")

		h.Q = gen.New(failingIdentityQuery{pool, "ListLinkedAccountsWithGrantCountsForIdentity"})
		rec = request(id, "?account_q=alpha")
		if rec.Code != http.StatusInternalServerError || rec.Header().Get("X-Lazy-Error") != "1" {
			t.Fatalf("expected retryable section failure, got %d: %s", rec.Code, rec.Body.String())
		}
		assertContains(t, rec.Body.String(), "data-hx-lazy-retry")
		assertContains(t, rec.Body.String(), "?account_q=alpha")
		service := insertCommandSearchIdentity(t, ctx, pool, "service", "service@example.com", "Service")
		if rec := request(service, ""); rec.Code != http.StatusSeeOther {
			t.Fatalf("expected redirect before section failure, got %d", rec.Code)
		}
	})
}
