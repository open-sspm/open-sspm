package handlers

import (
	"errors"
	"slices"
	"testing"
	"time"
)

func TestOktaAssignmentGroups(t *testing.T) {
	groups := []string{"Sales", "Engineering"}
	if got := oktaAssignmentGroups(" group ", groups); !slices.Equal(got, []string{"Engineering", "Sales"}) {
		t.Errorf("group labels = %v, want sorted labels", got)
	}
	if got := oktaAssignmentGroups("USER", groups); len(got) != 0 {
		t.Errorf("direct assignment labels = %v, want none", got)
	}
	if got := oktaAssignmentGroups("GROUP", nil); !slices.Equal(got, []string{"(unknown)"}) {
		t.Errorf("unresolved group labels = %v, want (unknown)", got)
	}
}

func TestOktaAppStatusesCache(t *testing.T) {
	current := time.Date(2026, time.April, 12, 10, 0, 0, 0, time.UTC)
	cache := sliceTTLCache[string]{now: func() time.Time { return current }}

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
	if _, err := cache.get("acme.okta.com", oktaAppStatusesCacheTTL, fetch); !errors.Is(err, wantErr) {
		t.Fatalf("cache.get() error = %v, want %v", err, wantErr)
	}

	// Fresh values are cached per source and returned as defensive copies.
	first, err := cache.get("acme.okta.com", oktaAppStatusesCacheTTL, fetch)
	if err != nil {
		t.Fatalf("cache.get() first = %v", err)
	}
	second, err := cache.get("acme.okta.com", oktaAppStatusesCacheTTL, fetch)
	if err != nil {
		t.Fatalf("cache.get() second = %v", err)
	}
	if calls != 2 {
		t.Fatalf("fetch calls = %d, want 2", calls)
	}
	first[0] = "mutated"
	third, err := cache.get("acme.okta.com", oktaAppStatusesCacheTTL, fetch)
	if err != nil {
		t.Fatalf("cache.get() third = %v", err)
	}
	if third[0] != "active" || second[0] != "active" {
		t.Fatalf("cached status mutated: second=%q third=%q, want active", second[0], third[0])
	}

	// Different source name does not reuse another source's cached entry.
	other, err := cache.get("other.okta.com", oktaAppStatusesCacheTTL, func() ([]string, error) {
		return []string{"staged"}, nil
	})
	if err != nil || len(other) != 1 || other[0] != "staged" {
		t.Fatalf("other source statuses = %v (err=%v), want [staged]", other, err)
	}

	// Entry refreshes after TTL expiry.
	current = current.Add(oktaAppStatusesCacheTTL)
	refreshed, err := cache.get("acme.okta.com", oktaAppStatusesCacheTTL, fetch)
	if err != nil {
		t.Fatalf("cache.get() after ttl = %v", err)
	}
	if calls != 3 || len(refreshed) != 3 {
		t.Fatalf("after ttl: calls=%d len=%d, want 3 and 3", calls, len(refreshed))
	}
}
