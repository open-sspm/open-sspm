package handlers

import "testing"

func TestDiscoveryOwnerOnlyShowsDistinctEmail(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name, email, firstLine, secondLine, inline string
	}{
		{"", " ", "—", "", "—"},
		{"", " a@example.com ", "a@example.com", "", "a@example.com"},
		{" A@example.com ", "a@example.com", "a@example.com", "", "a@example.com"},
		{" Alex ", "", "Alex", "", "Alex"},
		{" Alex ", " a@example.com ", "Alex", "a@example.com", "Alex (a@example.com)"},
	} {
		first, second := discoveryOwnerNameEmail(tt.name, tt.email)
		if first != tt.firstLine || second != tt.secondLine {
			t.Errorf("owner lines for %q, %q = %q, %q, want %q, %q", tt.name, tt.email, first, second, tt.firstLine, tt.secondLine)
		}
		if got := discoveryOwnerLabel(tt.name, tt.email); got != tt.inline {
			t.Errorf("owner label for %q, %q = %q, want %q", tt.name, tt.email, got, tt.inline)
		}
	}
}
