package oktaapi

import (
	"context"
	"errors"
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
			w.Header().Set("Retry-After", "0")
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

func TestGetJSONStopsRetryingWhenRetryAfterExceedsCap(t *testing.T) {
	t.Parallel()

	var attempts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempts.Add(1)
		w.Header().Set("Retry-After", "180")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte(`{"errorSummary":"rate limit exceeded"}`))
	}))
	t.Cleanup(srv.Close)

	type item struct {
		ID string `json:"id"`
	}
	_, err := GetJSON[item](context.Background(), srv.URL, "token-1", "/api/v1/test")
	var apiErr *APIError
	if !errors.As(err, &apiErr) || apiErr.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("GetJSON(Retry-After: 180) err = %v, want 429 APIError", err)
	}
	if got := attempts.Load(); got != 1 {
		t.Fatalf("attempts = %d, want 1 (must not hammer server before Retry-After)", got)
	}
}

func TestRateLimitRetryDelayRespectsHeadersAndCap(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, time.May, 1, 12, 0, 0, 0, time.UTC)

	respRetryAfter := &http.Response{Header: http.Header{"Retry-After": []string{"45"}}}
	if got, ok := rateLimitRetryDelay(respRetryAfter, 0, now); !ok || got != 45*time.Second {
		t.Fatalf("Retry-After 45s = (%v, %v), want (45s, true)", got, ok)
	}

	respHuge := &http.Response{Header: http.Header{"Retry-After": []string{"180"}}}
	if _, ok := rateLimitRetryDelay(respHuge, 0, now); ok {
		t.Fatalf("Retry-After 180s should stop retrying (ok=false)")
	}

	respReset := &http.Response{Header: http.Header{"X-Rate-Limit-Reset": []string{"1777636807"}}}
	wantReset := time.Unix(1777636807, 0).Sub(now)
	if got, ok := rateLimitRetryDelay(respReset, 0, now); !ok || got != wantReset {
		t.Fatalf("X-Rate-Limit-Reset = (%v, %v), want (%v, true)", got, ok, wantReset)
	}

	// X-Rate-Limit-Reset above cap must stop retrying instead of firing early.
	respResetHuge := &http.Response{Header: http.Header{
		"Date":               []string{now.Format(http.TimeFormat)},
		"X-Rate-Limit-Reset": []string{"1777636980"}, // +180s
	}}
	if _, ok := rateLimitRetryDelay(respResetHuge, 0, now); ok {
		t.Fatalf("X-Rate-Limit-Reset +180s should stop retrying (ok=false)")
	}

	// HTTP-date Retry-After above cap must also stop retrying.
	respDateHuge := &http.Response{Header: http.Header{
		"Date":        []string{now.Format(http.TimeFormat)},
		"Retry-After": []string{now.Add(180 * time.Second).Format(http.TimeFormat)},
	}}
	if _, ok := rateLimitRetryDelay(respDateHuge, 0, now); ok {
		t.Fatalf("Retry-After HTTP-date +180s should stop retrying (ok=false)")
	}

	// Response Date header shields against slow local clocks at the start of a 60s window.
	slowLocalClock := now.Add(-10 * time.Second)
	respResetWithDate := &http.Response{Header: http.Header{
		"Date":               []string{now.Format(http.TimeFormat)},
		"X-Rate-Limit-Reset": []string{"1777636860"}, // +60s relative to server Date, +70s relative to slowLocalClock
	}}
	if got, ok := rateLimitRetryDelay(respResetWithDate, 0, slowLocalClock); !ok || got != 60*time.Second {
		t.Fatalf("X-Rate-Limit-Reset with Date header = (%v, %v), want (60s, true)", got, ok)
	}
}
