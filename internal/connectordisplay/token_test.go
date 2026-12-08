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
		"oauth2-client:token.v1": "Oauth2 client token v1",
		"saml-2.0:idp_sso":       "SAML 2 0 idp SSO",
		"mfa_30d_policy":         "MFA 30d policy",
		"—":                      "—",
		"":                       "—",
	}
	for input, want := range cases {
		if got := HumanizeToken(input); got != want {
			t.Errorf("HumanizeToken(%q) = %q, want %q", input, got, want)
		}
	}
}
