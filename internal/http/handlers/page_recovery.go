package handlers

import (
	"net/http"
	"net/url"
	"strings"
)

// Return only to known list routes. The referrer may contribute filters, never
// the origin, redirect destination or a form action.
func recoveryList(r *http.Request) (string, string) {
	var path, label string
	switch p := r.URL.Path; {
	case strings.HasPrefix(p, "/identities/"):
		path, label = "/identities", "Identities"
	case strings.HasPrefix(p, "/non-human-identities/"):
		path, label = "/non-human-identities", "Non-human identities"
	case strings.HasPrefix(p, "/resources/google_workspace/"):
		_, resource, ok := strings.Cut(strings.TrimPrefix(p, "/resources/google_workspace/"), "/")
		if !ok || !strings.HasPrefix(resource, "google_group/") {
			return "/", "Posture"
		}
		path, label = "/accounts/google-workspace/groups", "Google Workspace groups"
	case strings.HasPrefix(p, "/accounts/okta/"):
		path, label = "/accounts/okta", "Okta accounts"
	case strings.HasPrefix(p, "/assigned-apps/"):
		path, label = "/assigned-apps", "Assigned apps"
	case strings.HasPrefix(p, "/app-assets/"), strings.HasPrefix(p, "/oauth-apps/"):
		path, label = "/app-assets", "App assets"
	case strings.HasPrefix(p, "/credentials/"):
		path, label = "/credentials", "Credentials"
	case strings.HasPrefix(p, "/discovery/apps/"):
		path, label = "/discovery/apps", "Discovered apps"
	case strings.HasPrefix(p, "/findings/rulesets/"):
		path, label = "/findings", "Findings"
		if key, _, ok := strings.Cut(strings.TrimPrefix(p, "/findings/rulesets/"), "/rules/"); ok && key != "" && key != "." && key != ".." && !strings.ContainsAny(key, "/\\") {
			path, label = "/findings/rulesets/"+url.PathEscape(key), "ruleset"
		}
	default:
		return "/", "Posture"
	}
	for _, previous := range []string{r.Header.Get("HX-Current-URL"), r.Referer()} {
		u, err := url.Parse(previous)
		if err != nil || u.User != nil || !strings.EqualFold(u.Host, r.Host) || (u.Scheme != "http" && u.Scheme != "https") {
			continue
		}
		if path == "/discovery/apps" && u.Path == "/discovery/hotspots" {
			path, label = "/discovery/hotspots", "Discovery hotspots"
		}
		if u.EscapedPath() != path {
			continue
		}
		values := u.Query()
		for key := range values {
			switch key {
			case "q", "page", "sort_by", "sort_dir", "source_kind", "source_name", "status", "state",
				"identity_type", "anchor_state", "privileged", "row_state", "activity_state", "principal_type", "owner_presence", "freshness_state",
				"asset", "asset_kind", "credential_kind", "expiry_state", "expires_in_days", "newer_days", "owner", "risk_level",
				"governance_state", "integration", "managed_state", "monitoring", "review_state", "severity":
			default:
				values.Del(key)
			}
		}
		if query := values.Encode(); query != "" {
			return path + "?" + query, label
		}
		break
	}
	return path, label
}
