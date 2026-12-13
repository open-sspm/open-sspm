package handlers

import (
	"context"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/open-sspm/open-sspm/internal/auth"
	"github.com/open-sspm/open-sspm/internal/db/gen"
	"github.com/open-sspm/open-sspm/internal/http/authn"
)

func TestNonHumanIdentitiesRefererInfoAcceptsSameHostnameWithPortDifferences(t *testing.T) {
	tests := []struct {
		name        string
		requestHost string
		referer     string
	}{
		{
			name:        "request host includes port",
			requestHost: "example.com:443",
			referer:     "https://example.com/non-human-identities?freshness_state=stale",
		},
		{
			name:        "referer includes port",
			requestHost: "example.com",
			referer:     "https://example.com:8443/non-human-identities?freshness_state=stale",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c, _ := newTestContext(http.MethodGet, "http://example.com/non-human-identities")
			c.Request().Host = tt.requestHost
			c.Request().Header.Set("Referer", tt.referer)

			info, ok := nonHumanIdentitiesRefererInfo(c)
			if !ok {
				t.Fatalf("nonHumanIdentitiesRefererInfo() ok = false, want true")
			}
			if info.path != "/non-human-identities" {
				t.Fatalf("path = %q, want %q", info.path, "/non-human-identities")
			}
		})
	}
}

func TestNonHumanIdentitiesRefererInfoRejectsDifferentHostname(t *testing.T) {
	c, _ := newTestContext(http.MethodGet, "http://example.com/non-human-identities")
	c.Request().Header.Set("Referer", "http://other.example.com/non-human-identities")

	if _, ok := nonHumanIdentitiesRefererInfo(c); ok {
		t.Fatalf("nonHumanIdentitiesRefererInfo() ok = true, want false")
	}
}

type blockingAnalyticsDB struct {
	calls atomic.Int32
}

func (b *blockingAnalyticsDB) Exec(ctx context.Context, _ string, _ ...any) (pgconn.CommandTag, error) {
	b.calls.Add(1)
	<-ctx.Done()
	return pgconn.CommandTag{}, ctx.Err()
}

func (b *blockingAnalyticsDB) Query(context.Context, string, ...any) (pgx.Rows, error) {
	return nil, context.Canceled
}

func (b *blockingAnalyticsDB) QueryRow(context.Context, string, ...any) pgx.Row {
	return nil
}

func TestHandlersCloseRespectsShutdownDeadline(t *testing.T) {
	db := &blockingAnalyticsDB{}
	h := &Handlers{
		Q:              gen.New(db),
		AsyncAnalytics: true,
	}

	c, _ := newTestContext(http.MethodGet, "http://example.com/non-human-identities")
	c.Set(authn.ContextKeyPrincipal, auth.Principal{UserID: 7, Role: "admin"})

	for range 10 {
		h.insertNonHumanIdentitiesEvent(c, nonHumanIdentitiesEventInventoryView, "", "", "", "")
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	start := time.Now()
	h.Close(shutdownCtx)
	elapsed := time.Since(start)

	if elapsed > 500*time.Millisecond {
		t.Fatalf("Close() took %s, expected shutdown deadline (~50ms) to abort stalled analytics drain", elapsed)
	}
	if calls := db.calls.Load(); calls > 1 {
		t.Fatalf("Exec calls = %d, want <= 1 after shutdown context expires", calls)
	}
}
