package oktaapi

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func TestDefaultHTTPClientHasTimeout(t *testing.T) {
	t.Parallel()

	if defaultHTTPClient.Timeout <= 0 {
		t.Fatalf("defaultHTTPClient.Timeout = %v, want > 0", defaultHTTPClient.Timeout)
	}
}

func TestGetJSONRetries429AndSucceeds(t *testing.T) {
	t.Parallel()

	var attempts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := attempts.Add(1)
		if n == 1 {
			w.Header().Set("X-Rate-Limit-Reset", "0")
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"errorSummary":"too many requests"}`))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"ok-1"}`))
	}))
	t.Cleanup(srv.Close)

	type item struct {
		ID string `json:"id"`
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	got, err := GetJSON[item](ctx, srv.URL, "token-1", "/api/v1/test")
	if err != nil {
		t.Fatalf("GetJSON() after 429 retry error = %v", err)
	}
	if got.ID != "ok-1" {
		t.Fatalf("GetJSON().ID = %q, want ok-1", got.ID)
	}
	if gotAttempts := attempts.Load(); gotAttempts != 2 {
		t.Fatalf("attempts = %d, want 2", gotAttempts)
	}
}

func TestRateLimitRetryDelayRespectsHeadersAndCap(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, time.May, 1, 12, 0, 0, 0, time.UTC)

	respRetryAfter := &http.Response{Header: http.Header{"Retry-After": []string{"5"}}}
	if got := rateLimitRetryDelay(respRetryAfter, 0, now); got != 5*time.Second {
		t.Fatalf("Retry-After 5s delay = %v, want 5s", got)
	}

	respHuge := &http.Response{Header: http.Header{"Retry-After": []string{"999"}}}
	if got := rateLimitRetryDelay(respHuge, 0, now); got != maxRateLimitBackoff {
		t.Fatalf("Retry-After cap delay = %v, want %v", got, maxRateLimitBackoff)
	}

	respReset := &http.Response{Header: http.Header{"X-Rate-Limit-Reset": []string{"1777636807"}}}
	wantReset := time.Unix(1777636807, 0).Sub(now)
	if got := rateLimitRetryDelay(respReset, 0, now); got != wantReset {
		t.Fatalf("X-Rate-Limit-Reset delay = %v, want %v", got, wantReset)
	}
}
