package views

import "testing"

func TestProductIconFor(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		input       string
		wantIcon    bool
		wantSlug    string
		wantInitial string
	}{
		{name: "vendored simple icon", input: "GitHub", wantIcon: true, wantSlug: "github"},
		{name: "connector alias", input: "google_workspace", wantIcon: true, wantSlug: "google"},
		{name: "fallback initial", input: "Internal Payroll Portal", wantIcon: false, wantInitial: "I"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			icon := ProductIconFor(tt.input)
			if icon.HasIcon() != tt.wantIcon {
				t.Fatalf("HasIcon() = %v, want %v (%+v)", icon.HasIcon(), tt.wantIcon, icon)
			}
			if tt.wantIcon {
				if icon.Slug != tt.wantSlug {
					t.Fatalf("Slug = %q, want %q", icon.Slug, tt.wantSlug)
				}
				if icon.Path == "" {
					t.Fatal("expected non-empty vendored SVG path data")
				}
				return
			}
			if got := icon.Initial(); got != tt.wantInitial {
				t.Fatalf("Initial() = %q, want %q", got, tt.wantInitial)
			}
		})
	}
}
