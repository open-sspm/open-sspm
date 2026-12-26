package handlers

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/labstack/echo/v5"
	"github.com/open-sspm/open-sspm/internal/db/gen"
)

type resourceQueryCounter struct {
	gen.DBTX
	reads int
}

func (db *resourceQueryCounter) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	db.reads++
	return db.DBTX.Query(ctx, sql, args...)
}

func (db *resourceQueryCounter) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	db.reads++
	return db.DBTX.QueryRow(ctx, sql, args...)
}

func TestHandleResourceShowSkipsNavigationForFragments(t *testing.T) {
	withCommandSearchTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries, h *Handlers) {
		ruleset := seedRulesetForFindingsHandler(t, ctx, q)
		db := &resourceQueryCounter{DBTX: pool}
		h.Q = gen.New(db)
		e := echo.New()
		e.GET("/resources/:sourceKind/:sourceName/:resourceKind/*", h.HandleResourceShow)
		const path = "/resources/github/acme/repository/acme/api?q=alice"
		for _, target := range []string{"resource-access-frame", "resource-access-results", "other"} {
			t.Run(target, func(t *testing.T) {
				db.reads = 0
				req := httptest.NewRequest(http.MethodGet, path+"&page=9", nil)
				req.Header.Set("HX-Request", "true")
				req.Header.Set("HX-Target", target)
				rec := httptest.NewRecorder()
				e.ServeHTTP(rec, req)
				if rec.Code != http.StatusOK {
					t.Fatalf("status = %d, want 200", rec.Code)
				}
				vary := parseVaryHeader(rec.Header().Get("Vary"))
				if vary["hx-request"] != 1 || vary["hx-target"] != 1 {
					t.Errorf("Vary = %v, want HX-Request and HX-Target", vary)
				}
				assertContains(t, rec.Body.String(), "No matching access records")
				if target == "other" {
					assertContains(t, rec.Body.String(), ruleset.Name)
					if got := rec.Header().Get("HX-Push-Url"); got != "" {
						t.Errorf("full page pushed URL %q", got)
					}
					return
				}
				if db.reads != 2 {
					t.Errorf("got %d queries, want only access count and page", db.reads)
				}
				if got := rec.Header().Get("HX-Push-Url"); got != path {
					t.Errorf("HX-Push-Url = %q, want %q", got, path)
				}
				assertNotContains(t, rec.Body.String(), ruleset.Name)
			})
		}
	})
}
