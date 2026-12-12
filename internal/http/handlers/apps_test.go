package handlers

import (
	"errors"
	"testing"
	"time"
)

func TestOktaAppStatusesCache(t *testing.T) {
	current := time.Date(2026, time.April, 12, 10, 0, 0, 0, time.UTC)
	cache := oktaAppStatusesCache{now: func() time.Time { return current }}

	calls := 0
	wantErr := errors.New("boom")
	fetch := func() ([]string, error) {
		calls++
		switch calls {
		case 1:
			return nil, wantErr
		case 2:
			return []string{"active", "inactive"}, nil
		default:
			return []string{"active", "inactive", "pending"}, nil
		}
	}

	// Error is not cached.
	if _, err := cache.get(fetch); !errors.Is(err, wantErr) {
		t.Fatalf("cache.get() error = %v, want %v", err, wantErr)
	}

	// Fresh values are cached and returned as defensive copies.
	first, err := cache.get(fetch)
	if err != nil {
		t.Fatalf("cache.get() first = %v", err)
	}
	second, err := cache.get(fetch)
	if err != nil {
		t.Fatalf("cache.get() second = %v", err)
	}
	if calls != 2 {
		t.Fatalf("fetch calls = %d, want 2", calls)
	}
	first[0] = "mutated"
	third, err := cache.get(fetch)
	if err != nil {
		t.Fatalf("cache.get() third = %v", err)
	}
	if third[0] != "active" || second[0] != "active" {
		t.Fatalf("cached status mutated: second=%q third=%q, want active", second[0], third[0])
	}

	// Entry refreshes after TTL expiry.
	current = current.Add(oktaAppStatusesCacheTTL)
	refreshed, err := cache.get(fetch)
	if err != nil {
		t.Fatalf("cache.get() after ttl = %v", err)
	}
	if calls != 3 || len(refreshed) != 3 {
		t.Fatalf("after ttl: calls=%d len=%d, want 3 and 3", calls, len(refreshed))
	}
}
