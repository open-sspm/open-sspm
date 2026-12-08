package connectordisplay

import "testing"

func TestHumanizeTokenKeepsAcronymsAndBrands(t *testing.T) {
	t.Parallel()

	cases := map[string]string{
		"aws_permission_set":     "AWS permission set",
		"entra_directory_role":   "Entra directory role",
		"github_pat_request":     "GitHub PAT request",
		"google_workspace_group": "Google Workspace group",
		"okta_user_id":           "Okta user ID",
		"ACTIVE":                 "Active",
		"Add owner to app":       "Add owner to app",
		"":                       "—",
	}
	for input, want := range cases {
		if got := HumanizeToken(input); got != want {
			t.Errorf("HumanizeToken(%q) = %q, want %q", input, got, want)
		}
	}
}
