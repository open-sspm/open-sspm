package connectordisplay

import (
	"strings"
	"unicode"
)

// tokenWordCasing keeps acronyms and brand names readable when machine
// tokens (snake_case, kebab-case, colon- or dot-separated) are shown to
// operators.
var tokenWordCasing = map[string]string{
	"api":       "API",
	"aws":       "AWS",
	"saas":      "SaaS",
	"azure":     "Azure",
	"datadog":   "Datadog",
	"entra":     "Entra",
	"gcp":       "GCP",
	"github":    "GitHub",
	"google":    "Google",
	"hashicorp": "HashiCorp",
	"iam":       "IAM",
	"id":        "ID",
	"ip":        "IP",
	"mfa":       "MFA",
	"microsoft": "Microsoft",
	"oauth":     "OAuth",
	"oidc":      "OIDC",
	"okta":      "Okta",
	"pat":       "PAT",
	"saml":      "SAML",
	"scim":      "SCIM",
	"slack":     "Slack",
	"ssh":       "SSH",
	"sso":       "SSO",
	"url":       "URL",
	"vault":     "Vault",
}

// HumanizeToken renders a machine token in sentence case and keeps known
// acronyms and brands cased, for example "aws_permission_set" becomes
// "AWS permission set" and "google_workspace_group" becomes
// "Google Workspace group". Values that already contain spaces are human
// text and are returned unchanged.
func HumanizeToken(value string) string {
	value = strings.TrimSpace(value)
	if value == "" || value == "—" {
		return "—"
	}
	if strings.ContainsFunc(value, unicode.IsSpace) {
		return value
	}
	words := strings.FieldsFunc(strings.ToLower(value), func(r rune) bool {
		return r == '_' || r == ':' || r == '-' || r == '.'
	})
	if len(words) == 0 {
		return value
	}
	for idx, word := range words {
		switch {
		case tokenWordCasing[word] != "":
			words[idx] = tokenWordCasing[word]
		case word == "workspace" && idx > 0 && words[idx-1] == "Google":
			words[idx] = "Workspace"
		case idx == 0:
			runes := []rune(word)
			runes[0] = unicode.ToUpper(runes[0])
			words[idx] = string(runes)
		}
	}
	return strings.Join(words, " ")
}
