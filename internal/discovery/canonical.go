package discovery

import (
	"net"
	"net/url"
	"strings"

	"golang.org/x/net/publicsuffix"
)

type appCategoryHint struct {
	category string
	domains  []string
	names    []string
}

type compiledCategoryNameHint struct {
	category string
	needle   string
}

var (
	appCategoryByDomain  map[string]string
	appCategoryNameHints []compiledCategoryNameHint
)

var appCategoryHints = []appCategoryHint{
	{
		category: "developer_tools",
		domains:  []string{"github.com", "gitlab.com", "bitbucket.org", "atlassian.com"},
		names:    []string{"github", "gitlab", "bitbucket", "jira", "confluence", "atlassian"},
	},
	{
		category: "collaboration",
		domains:  []string{"slack.com", "zoom.us", "notion.so", "miro.com", "figma.com"},
		names:    []string{"slack", "microsoft teams", "zoom", "notion", "miro", "figma"},
	},
	{
		category: "finance",
		domains:  []string{"intuit.com", "quickbooks.intuit.com", "bill.com", "stripe.com", "brex.com", "ramp.com"},
		names:    []string{"quickbooks", "intuit", "bill.com", "stripe", "brex", "ramp"},
	},
	{
		category: "hr",
		domains:  []string{"workday.com", "bamboohr.com", "gusto.com", "greenhouse.io", "lever.co"},
		names:    []string{"workday", "bamboohr", "gusto", "greenhouse", "lever"},
	},
	{
		category: "sales",
		domains:  []string{"salesforce.com", "hubspot.com", "zendesk.com", "intercom.com"},
		names:    []string{"salesforce", "hubspot", "zendesk", "intercom"},
	},
	{
		category: "identity_security",
		domains:  []string{"okta.com", "duo.com", "onelogin.com", "1password.com", "lastpass.com"},
		names:    []string{"okta", "duo", "onelogin", "1password", "lastpass"},
	},
	{
		category: "cloud_infrastructure",
		domains:  []string{"amazonaws.com", "azure.com"},
		names:    []string{"aws", "amazon web services", "google cloud", "azure"},
	},
	{
		category: "data_analytics",
		domains:  []string{"snowflake.com", "looker.com", "tableau.com", "databricks.com"},
		names:    []string{"snowflake", "looker", "tableau", "databricks"},
	},
}

func init() {
	appCategoryByDomain = make(map[string]string, 48)
	appCategoryNameHints = make([]compiledCategoryNameHint, 0, 48)
	for _, hint := range appCategoryHints {
		for _, d := range hint.domains {
			if norm := normalizeDomain(d); norm != "" {
				if _, exists := appCategoryByDomain[norm]; !exists {
					appCategoryByDomain[norm] = hint.category
				}
			}
		}
		for _, name := range hint.names {
			if norm := categoryMatchText(name); norm != "" {
				appCategoryNameHints = append(appCategoryNameHints, compiledCategoryNameHint{
					category: hint.category,
					needle:   " " + norm + " ",
				})
			}
		}
	}
}

// BuildMetadata returns canonical metadata for discovery rows.
func BuildMetadata(input CanonicalInput) AppMetadata {
	domain := normalizeDomain(input.SourceDomain)
	canonical := canonicalKeyWithDomain(input, domain)
	display := strings.TrimSpace(input.SourceAppName)
	if display == "" {
		display = strings.TrimSpace(input.SourceAppID)
	}
	if display == "" {
		display = "Unknown app"
	}
	vendorName := inferVendorName(strings.TrimSpace(input.SourceVendorName), domain)
	category := normalizeAppCategory(input.SourceCategory)
	if category == "" {
		category = inferAppCategory(input, domain, vendorName)
	}
	return AppMetadata{
		CanonicalKey: canonical,
		DisplayName:  display,
		Domain:       domain,
		VendorName:   vendorName,
		Category:     category,
	}
}

// CanonicalKey returns a deterministic MVP key for SaaS app identity.
func CanonicalKey(input CanonicalInput) string {
	return canonicalKeyWithDomain(input, normalizeDomain(input.SourceDomain))
}

func canonicalKeyWithDomain(input CanonicalInput, domain string) string {
	if domain != "" {
		return "domain:" + domain
	}
	sourceKind := strings.ToLower(strings.TrimSpace(input.SourceKind))
	sourceName := strings.ToLower(strings.TrimSpace(input.SourceName))
	sourceAppID := strings.TrimSpace(input.SourceAppID)

	if sourceKind == "entra" {
		if entraAppID := normalizeGUIDLike(input.EntraAppID); entraAppID != "" {
			return "entra_appid:" + entraAppID
		}
		if sourceAppID := normalizeGUIDLike(sourceAppID); sourceAppID != "" {
			return "entra_appid:" + sourceAppID
		}
	}

	if sourceKind == "okta" && sourceAppID != "" {
		if sourceName == "" {
			sourceName = "okta"
		}
		return "okta_app:" + sourceName + ":" + strings.ToLower(sourceAppID)
	}

	name := normalizeKeyName(input.SourceAppName)
	if name == "" {
		name = normalizeKeyName(sourceAppID)
	}
	if name == "" {
		name = "unknown"
	}
	if sourceKind == "" {
		sourceKind = "unknown"
	}
	return "name:" + name + ":" + sourceKind
}

func normalizeDomain(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}

	candidate := raw
	if strings.ContainsAny(candidate, ":/?#@ \t\r\n") {
		if !strings.Contains(candidate, "://") {
			candidate = "https://" + candidate
		}
		if u, err := url.Parse(candidate); err == nil && u.Host != "" {
			candidate = u.Host
		}
		candidate = strings.TrimSpace(candidate)
	}
	candidate = strings.TrimPrefix(candidate, "*.")
	candidate = strings.Trim(candidate, ".")
	candidate = strings.TrimSuffix(candidate, ":443")
	candidate = strings.TrimSuffix(candidate, ":80")
	if candidate == "" {
		return ""
	}
	candidate = strings.ToLower(candidate)
	if ip := net.ParseIP(candidate); ip != nil {
		return ""
	}
	if after, ok := strings.CutPrefix(candidate, "www."); ok {
		candidate = after
	}
	eTLD, err := publicsuffix.EffectiveTLDPlusOne(candidate)
	if err != nil {
		return candidate
	}
	return strings.TrimSpace(eTLD)
}

func normalizeGUIDLike(raw string) string {
	raw = strings.TrimSpace(strings.ToLower(raw))
	raw = strings.TrimPrefix(raw, "{")
	raw = strings.TrimSuffix(raw, "}")
	if raw == "" {
		return ""
	}
	// Keep conservative: only GUID-like tokens are treated as app IDs.
	if len(raw) != 36 {
		return ""
	}
	for i, r := range raw {
		switch {
		case r >= '0' && r <= '9':
		case r >= 'a' && r <= 'f':
		case r == '-' && (i == 8 || i == 13 || i == 18 || i == 23):
		default:
			return ""
		}
	}
	return raw
}

func normalizeKeyName(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	for i := 0; i < len(raw); i++ {
		if raw[i] >= 0x80 {
			raw = strings.ToLower(raw)
			break
		}
	}
	var b strings.Builder
	b.Grow(min(len(raw), 64))
	needDash := false
	for i := 0; i < len(raw) && b.Len() < 64; i++ {
		c := raw[i]
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		if (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') {
			if needDash && b.Len() > 0 {
				b.WriteByte('-')
				if b.Len() >= 64 {
					break
				}
			}
			b.WriteByte(c)
			needDash = false
		} else if b.Len() > 0 {
			needDash = true
		}
	}
	return b.String()
}

func inferVendorName(sourceVendorName, domain string) string {
	sourceVendorName = strings.TrimSpace(sourceVendorName)
	if sourceVendorName != "" {
		return sourceVendorName
	}
	return VendorLabelFromDomain(domain)
}

func inferAppCategory(input CanonicalInput, domain, vendorName string) string {
	if domain != "" {
		if cat, ok := appCategoryByDomain[domain]; ok {
			return cat
		}
	}

	text := categoryMatchText(input.SourceAppName, input.SourceVendorName, vendorName, input.SourceAppID)
	if text == "" {
		return ""
	}
	padded := " " + text + " "
	for _, hint := range appCategoryNameHints {
		if strings.Contains(padded, hint.needle) {
			return hint.category
		}
	}
	return ""
}

func normalizeAppCategory(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	for i := 0; i < len(raw); i++ {
		if raw[i] >= 0x80 {
			raw = strings.ToLower(raw)
			break
		}
	}
	var b strings.Builder
	b.Grow(len(raw))
	needUnderscore := false
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		if (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') {
			if needUnderscore && b.Len() > 0 {
				b.WriteByte('_')
			}
			b.WriteByte(c)
			needUnderscore = false
		} else if b.Len() > 0 {
			needUnderscore = true
		}
	}
	return b.String()
}

func categoryMatchText(parts ...string) string {
	var b strings.Builder
	needSpace := false
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		for i := 0; i < len(part); i++ {
			if part[i] >= 0x80 {
				part = strings.ToLower(part)
				break
			}
		}
		for i := 0; i < len(part); i++ {
			c := part[i]
			if c >= 'A' && c <= 'Z' {
				c += 'a' - 'A'
			}
			if (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') {
				if needSpace && b.Len() > 0 {
					b.WriteByte(' ')
				}
				b.WriteByte(c)
				needSpace = false
			} else if b.Len() > 0 {
				needSpace = true
			}
		}
		if b.Len() > 0 {
			needSpace = true
		}
	}
	return b.String()
}

// VendorLabelFromDomain derives a human-readable vendor label from a domain-like
// input (URL/host/domain). It returns an empty string when no label can be derived.
func VendorLabelFromDomain(raw string) string {
	domain := strings.ToLower(strings.TrimSpace(raw))
	if domain == "" {
		return ""
	}
	if idx := strings.Index(domain, "://"); idx >= 0 {
		domain = domain[idx+3:]
	}
	if idx := strings.Index(domain, "/"); idx >= 0 {
		domain = domain[:idx]
	}
	domain = strings.TrimPrefix(domain, "www.")
	domain = strings.Trim(domain, ".")
	if domain == "" {
		return ""
	}
	part := domain
	if idx := strings.Index(part, "."); idx > 0 {
		part = part[:idx]
	}
	part = strings.ReplaceAll(part, "-", " ")
	part = strings.TrimSpace(part)
	if part == "" {
		return ""
	}
	return strings.ToUpper(part[:1]) + part[1:]
}
