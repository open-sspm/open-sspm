package views

import (
	"maps"
	"strconv"
	"strings"

	"github.com/open-sspm/open-sspm/internal/http/querystate"
	"github.com/open-sspm/open-sspm/internal/http/viewmodels"
)

// SearchOnlyAskBar returns a minimal native search control with no structured
// filter vocabulary. Suitable for pages whose only filter is `q`.
func SearchOnlyAskBar(q querystate.BasicListQuery, placeholder, hxTarget string) AskBarConfig {
	return AskBarConfig{
		Placeholder: placeholder,
		AriaLabel:   "Filter results",
		SearchValue: strings.TrimSpace(q.Q),
		HxTarget:    hxTarget,
	}
}

// StateAskBar adds an `active`/`inactive` keyword vocabulary on top of search.
// Used by pages backed by querystate.BasicListQuery that read a `state` param.
func StateAskBar(q querystate.BasicListQuery, placeholder, hxTarget string) AskBarConfig {
	chips := []AskBarChip{}
	hidden := []AskBarHidden{}
	if v := strings.TrimSpace(q.State); v != "" {
		chips = append(chips, AskBarChip{
			Field:    "state",
			Value:    v,
			KeyLabel: "state",
			Label:    strings.ToLower(v),
		})
		hidden = append(hidden, AskBarHidden{Name: "state", Value: v})
	}
	return AskBarConfig{
		Placeholder: placeholder,
		AriaLabel:   "Filter results",
		SearchValue: strings.TrimSpace(q.Q),
		Chips:       chips,
		Hidden:      hidden,
		FieldParam: map[string]string{
			"search": "q",
			"state":  "state",
		},
		KeyLabel: map[string]string{
			"search": "",
			"state":  "state",
		},
		FieldLabel: map[string]string{
			"search": "Search",
			"state":  "State",
		},
		KeywordTokens: map[string]AskBarKeyword{
			"active":   {Field: "state", Value: "active", Label: "active"},
			"inactive": {Field: "state", Value: "inactive", Label: "inactive"},
		},
		FieldAliases: map[string]string{
			"state":  "state",
			"status": "state",
		},
		SingletonFields: []string{"state"},
		HxTarget:        hxTarget,
		SuggestionScope: "state",
	}
}

func ResourceAccessAskBar(data viewmodels.ResourceShowViewData) AskBarConfig {
	q := data.Query
	fieldParam := map[string]string{
		"search": "q", "permission": "permission", "kind": "kind", "link": "link",
		"identity": "identity_kind",
	}
	chips := []AskBarChip{}
	hidden := []AskBarHidden{}
	add := func(field, value, key, label, tone string) {
		if strings.TrimSpace(value) == "" {
			return
		}
		chips = append(chips, AskBarChip{Field: field, Value: value, KeyLabel: key, Label: label, Tone: tone})
		hidden = append(hidden, AskBarHidden{Name: fieldParam[field], Value: value})
	}
	add("permission", q.Permission, "permission", q.Permission, "")
	add("kind", q.Kind, "kind", q.Kind, "")
	linkLabel := strings.ReplaceAll(q.Link, "_", " ")
	if strings.EqualFold(strings.TrimSpace(q.Link), "anchored") {
		linkLabel = "linked"
	}
	add("link", q.Link, "link", linkLabel, "")
	add("identity", q.IdentityKind, "identity", q.IdentityKind, "")

	return AskBarConfig{
		Placeholder: "Search identity, email, or account",
		AriaLabel:   "Filter resource access",
		SearchValue: q.Q,
		Chips:       chips,
		Hidden:      hidden,
		FieldParam:  fieldParam,
		KeyLabel: map[string]string{
			"search": "", "permission": "permission", "kind": "kind", "link": "link",
			"identity": "identity",
		},
		FieldLabel: map[string]string{
			"search": "Search", "permission": "Permission", "kind": "Kind", "link": "Link state",
			"identity": "Identity type",
		},
		KeywordTokens: map[string]AskBarKeyword{
			"human":                  {Field: "identity", Value: "human", Label: "human"},
			"service":                {Field: "identity", Value: "service", Label: "service"},
			"linked":                 {Field: "link", Value: "anchored", Label: "linked", Tone: "ok"},
			"anchored":               {Field: "link", Value: "anchored", Label: "linked", Tone: "ok"},
			"unlinked":               {Field: "link", Value: "unlinked", Label: "unlinked", Tone: "warn"},
			"admin":                  {Field: "permission", Value: "admin", Label: "admin"},
			"member":                 {Field: "permission", Value: "member", Label: "member"},
			"owner":                  {Field: "permission", Value: "owner", Label: "owner"},
			"read":                   {Field: "permission", Value: "read", Label: "read"},
			"write":                  {Field: "permission", Value: "write", Label: "write"},
			"user":                   {Field: "permission", Value: "user", Label: "user"},
			"group-membership":       {Field: "kind", Value: "group_membership", Label: "group membership"},
			"application-assignment": {Field: "kind", Value: "application_assignment", Label: "application assignment"},
		},
		FieldAliases: map[string]string{
			"permission": "permission", "kind": "kind", "link": "link", "identity": "identity",
		},
		SingletonFields: []string{"permission", "kind", "link", "identity"},
		FreeTextFields:  []string{"permission", "kind", "link"},
		HasRightActions: true,
		HxTarget:        "#resource-access-frame",
		SuggestionScope: "resource-access",
	}
}

func FindingsRulesAskBar(data viewmodels.FindingsRulesetViewData) AskBarConfig {
	q := data.Query
	chips := []AskBarChip{}
	hidden := []AskBarHidden{}
	add := func(field, value, key, label, tone string) {
		if value == "" {
			return
		}
		chips = append(chips, AskBarChip{Field: field, Value: value, KeyLabel: key, Label: label, Tone: tone})
		hidden = append(hidden, AskBarHidden{Name: field, Value: value})
	}
	statusTone := ""
	if q.Status == "fail" || q.Status == "error" {
		statusTone = "danger"
	} else if q.Status == "pass" {
		statusTone = "ok"
	}
	add("status", q.Status, "status", strings.ReplaceAll(q.Status, "_", " "), statusTone)
	add("severity", q.Severity, "severity", q.Severity, severityFilterTone(q.Severity))
	add("monitoring", q.Monitoring, "monitoring", q.Monitoring, "")

	keywords := map[string]AskBarKeyword{}
	for _, value := range []string{"pass", "fail", "unknown", "error", "not_applicable"} {
		keywords[strings.ReplaceAll(value, "_", "-")] = AskBarKeyword{Field: "status", Value: value, Label: strings.ReplaceAll(value, "_", " ")}
	}
	for _, value := range []string{"critical", "high", "medium", "low", "info"} {
		keywords[value] = AskBarKeyword{Field: "severity", Value: value, Label: value, Tone: severityFilterTone(value)}
	}
	for _, value := range []string{"automated", "partial", "manual", "unsupported"} {
		keywords[value] = AskBarKeyword{Field: "monitoring", Value: value, Label: value}
	}

	return AskBarConfig{
		Placeholder:     "Search rule ID or summary",
		AriaLabel:       "Filter rules",
		SearchValue:     q.Q,
		Chips:           chips,
		Hidden:          hidden,
		FieldParam:      map[string]string{"search": "q", "status": "status", "severity": "severity", "monitoring": "monitoring"},
		KeyLabel:        map[string]string{"search": "", "status": "status", "severity": "severity", "monitoring": "monitoring"},
		FieldLabel:      map[string]string{"search": "Search", "status": "Status", "severity": "Severity", "monitoring": "Monitoring"},
		KeywordTokens:   keywords,
		FieldAliases:    map[string]string{"status": "status", "severity": "severity", "monitoring": "monitoring"},
		SingletonFields: []string{"status", "severity", "monitoring"},
		HasRightActions: false,
		HxTarget:        "#rules-card",
	}
}

func severityFilterTone(value string) string {
	switch value {
	case "critical", "high":
		return "danger"
	case "medium":
		return "warn"
	default:
		return ""
	}
}

// AppsAskBar is the askbar config for the assigned-apps page.
func AppsAskBar(data viewmodels.AppsViewData) AskBarConfig {
	q := data.Query

	chips := []AskBarChip{}
	hidden := []AskBarHidden{}
	if q.Integration != "" {
		chips = append(chips, AskBarChip{
			Field:    "integration",
			Value:    q.Integration,
			KeyLabel: "integration",
			Label:    strings.ReplaceAll(q.Integration, "_", " "),
		})
		hidden = append(hidden, AskBarHidden{Name: "integration", Value: q.Integration})
	}
	if q.Status != "" {
		chips = append(chips, AskBarChip{
			Field:    "status",
			Value:    q.Status,
			KeyLabel: "status",
			Label:    strings.ToLower(fallbackHumanized(q.Status)),
		})
		hidden = append(hidden, AskBarHidden{Name: "status", Value: q.Status})
	}

	keywords := map[string]AskBarKeyword{
		"connected":     {Field: "integration", Value: "connected", Label: "connected", Tone: "ok"},
		"not-connected": {Field: "integration", Value: "not_connected", Label: "not connected"},
		"unconnected":   {Field: "integration", Value: "not_connected", Label: "not connected"},
	}
	for _, status := range data.StatusOptions {
		key := strings.ToLower(strings.ReplaceAll(status, "_", "-"))
		if key == "" {
			continue
		}
		keywords[key] = AskBarKeyword{
			Field: "status",
			Value: status,
			Label: strings.ToLower(fallbackHumanized(status)),
		}
	}

	return AskBarConfig{
		Placeholder: "Search apps · connected · status:active",
		AriaLabel:   "Filter apps",
		SearchValue: strings.TrimSpace(q.Q),
		Chips:       chips,
		Hidden:      hidden,
		FieldParam: map[string]string{
			"search":      "q",
			"integration": "integration",
			"status":      "status",
		},
		KeyLabel: map[string]string{
			"search":      "",
			"integration": "integration",
			"status":      "status",
		},
		FieldLabel: map[string]string{
			"search":      "Search",
			"integration": "Integration",
			"status":      "Status",
		},
		KeywordTokens: keywords,
		FieldAliases: map[string]string{
			"integration": "integration",
			"status":      "status",
		},
		SingletonFields: []string{"integration", "status"},
		HxTarget:        "#apps-results",
		SuggestionScope: "apps",
	}
}

// CredentialsAskBar is the askbar config for the credentials page.
func CredentialsAskBar(data viewmodels.CredentialsViewData) AskBarConfig {
	q := data.Query

	chips := []AskBarChip{}
	hidden := []AskBarHidden{}
	if q.Source.Kind != "" {
		chips = append(chips, AskBarChip{
			Field:    "source_kind",
			Value:    q.Source.Kind,
			KeyLabel: "source",
			Label:    HumanizeConnectorKind(q.Source.Kind),
		})
		hidden = append(hidden, AskBarHidden{Name: "source_kind", Value: q.Source.Kind})
	}
	if q.CredentialKind != "" {
		chips = append(chips, AskBarChip{
			Field:    "credential_kind",
			Value:    q.CredentialKind,
			KeyLabel: "kind",
			Label:    credentialKindFilterLabel(q.CredentialKind),
		})
		hidden = append(hidden, AskBarHidden{Name: "credential_kind", Value: q.CredentialKind})
	}
	if q.Status != "" {
		tone := ""
		switch q.Status {
		case "expired", "revoked":
			tone = "danger"
		case "pending_approval":
			tone = "warn"
		}
		chips = append(chips, AskBarChip{
			Field:    "status",
			Value:    q.Status,
			KeyLabel: "status",
			Label:    strings.ToLower(HumanizeCredentialStatus(q.Status)),
			Tone:     tone,
		})
		hidden = append(hidden, AskBarHidden{Name: "status", Value: q.Status})
	}
	if q.RiskLevel != "" {
		chips = append(chips, AskBarChip{
			Field:    "risk_level",
			Value:    q.RiskLevel,
			KeyLabel: "risk",
			Label:    credentialRiskFilterLabel(q.RiskLevel),
			Tone:     credentialRiskFilterTone(q.RiskLevel),
		})
		hidden = append(hidden, AskBarHidden{Name: "risk_level", Value: q.RiskLevel})
	}
	// Suppress the implicit expiry_state=active chip when expires_in_days is
	// already driving the scope: the days chip carries the meaningful signal
	// and the two would otherwise render as near-duplicate "active" chips.
	// Hidden input still ships so the filter round-trips on submit.
	if q.ExpiryState != "" && !(q.ExpiryState == "active" && q.ExpiresInDays > 0) {
		tone := ""
		if q.ExpiryState == "expired" {
			tone = "danger"
		}
		chips = append(chips, AskBarChip{
			Field:    "expiry_state",
			Value:    q.ExpiryState,
			KeyLabel: "expiry",
			Label:    q.ExpiryState,
			Tone:     tone,
		})
	}
	if q.ExpiryState != "" {
		hidden = append(hidden, AskBarHidden{Name: "expiry_state", Value: q.ExpiryState})
	}
	if q.ExpiresInDays > 0 {
		days := strconv.Itoa(q.ExpiresInDays)
		chips = append(chips, AskBarChip{
			Field:    "expires_in_days",
			Value:    days,
			KeyLabel: "expires-in",
			Label:    "≤ " + days + "d",
			Tone:     "warn",
		})
		hidden = append(hidden, AskBarHidden{Name: "expires_in_days", Value: days})
	}
	if q.Owner != "" {
		chips = append(chips, AskBarChip{
			Field:    "owner",
			Value:    q.Owner,
			KeyLabel: "owner",
			Label:    q.Owner,
		})
		hidden = append(hidden, AskBarHidden{Name: "owner", Value: q.Owner})
	}
	if q.Asset != "" {
		chips = append(chips, AskBarChip{
			Field:    "asset",
			Value:    q.Asset,
			KeyLabel: "asset",
			Label:    q.Asset,
		})
		hidden = append(hidden, AskBarHidden{Name: "asset", Value: q.Asset})
	}
	if q.NewerThanDays > 0 {
		days := strconv.Itoa(q.NewerThanDays)
		chips = append(chips, AskBarChip{
			Field:    "newer_days",
			Value:    days,
			KeyLabel: "newer",
			Label:    days + "d",
		})
		hidden = append(hidden, AskBarHidden{Name: "newer_days", Value: days})
	}

	keywords := map[string]AskBarKeyword{
		"critical":         {Field: "risk_level", Value: "critical", Label: "critical", Tone: "danger"},
		"high":             {Field: "risk_level", Value: "high", Label: "high", Tone: "danger"},
		"critical-or-high": {Field: "risk_level", Value: "critical,high", Label: "critical or high", Tone: "danger"},
		"needs-action":     {Field: "risk_level", Value: "critical,high", Label: "critical or high", Tone: "danger"},
		"medium":           {Field: "risk_level", Value: "medium", Label: "medium", Tone: "warn"},
		"low":              {Field: "risk_level", Value: "low", Label: "low"},
		"expired":          {Field: "expiry_state", Value: "expired", Label: "expired", Tone: "danger"},
		"active":           {Field: "status", Value: "active", Label: "active"},
		"approved":         {Field: "status", Value: "approved", Label: "approved"},
		"pending":          {Field: "status", Value: "pending_approval", Label: "pending approval", Tone: "warn"},
		"pending-approval": {Field: "status", Value: "pending_approval", Label: "pending approval", Tone: "warn"},
		"revoked":          {Field: "status", Value: "revoked", Label: "revoked", Tone: "danger"},
		"pat":              {Field: "credential_kind", Value: "github_pat_request,github_pat_fine_grained", Label: "PAT"},
		"certificate":      {Field: "credential_kind", Value: "entra_certificate", Label: "certificate"},
		"cert":             {Field: "credential_kind", Value: "entra_certificate", Label: "certificate"},
		"secret":           {Field: "credential_kind", Value: "entra_client_secret", Label: "secret"},
		"owner-me":         {Field: "owner", Value: "me", Label: "me"},
		"7d":               {Field: "expires_in_days", Value: "7", Label: "< 7d", Tone: "warn"},
		"30d":              {Field: "expires_in_days", Value: "30", Label: "< 30d", Tone: "warn"},
		"90d":              {Field: "expires_in_days", Value: "90", Label: "< 90d", Tone: "warn"},
		"newer-7d":         {Field: "newer_days", Value: "7", Label: "7d"},
	}
	maps.Copy(keywords, programmaticSourceKeywords(data.Sources))

	hints := []AskBarGrammarHint{
		{
			Token:  "expires:<30d",
			Href:   q.SegmentExpiringSoon().Href(),
			Active: q.ExpiryState == "active" && q.ExpiresInDays > 0,
		},
		{
			Token:  "owner:me",
			Href:   q.WithOwner("me").Href(),
			Active: q.Owner == "me",
		},
		{
			Token:  "kind:PAT",
			Href:   q.WithCredentialKind("pat").Href(),
			Active: q.CredentialKind == querystate.NormalizeCredentialKindFilter("pat"),
		},
		{
			Token:  "asset:GitHub",
			Href:   q.WithAsset("GitHub").Href(),
			Active: strings.EqualFold(q.Asset, "GitHub"),
		},
		{
			Token:  "newer:7d",
			Href:   q.WithNewerThanDays(7).Href(),
			Active: q.NewerThanDays == 7,
		},
	}

	return AskBarConfig{
		Placeholder: "Search",
		AriaLabel:   "Filter credentials",
		SearchValue: strings.TrimSpace(q.Q),
		Chips:       chips,
		Hidden:      hidden,
		FieldParam: map[string]string{
			"search":          "q",
			"source_kind":     "source_kind",
			"credential_kind": "credential_kind",
			"status":          "status",
			"risk_level":      "risk_level",
			"expiry_state":    "expiry_state",
			"expires_in_days": "expires_in_days",
			"owner":           "owner",
			"asset":           "asset",
			"newer_days":      "newer_days",
		},
		KeyLabel: map[string]string{
			"search":          "",
			"source_kind":     "source",
			"credential_kind": "kind",
			"status":          "status",
			"risk_level":      "risk",
			"expiry_state":    "expiry",
			"expires_in_days": "expires",
			"owner":           "owner",
			"asset":           "asset",
			"newer_days":      "newer",
		},
		FieldLabel: map[string]string{
			"search":          "Search",
			"source_kind":     "Source",
			"credential_kind": "Credential kind",
			"status":          "Status",
			"risk_level":      "Risk",
			"expiry_state":    "Expiry",
			"expires_in_days": "Expires in",
			"owner":           "Owner",
			"asset":           "Asset",
			"newer_days":      "Newer than",
		},
		KeywordTokens: keywords,
		FieldAliases: map[string]string{
			"source":          "source_kind",
			"src":             "source_kind",
			"source_kind":     "source_kind",
			"kind":            "credential_kind",
			"credential_kind": "credential_kind",
			"status":          "status",
			"risk":            "risk_level",
			"risk_level":      "risk_level",
			"expiry":          "expiry_state",
			"expiry_state":    "expiry_state",
			"expires-in":      "expires_in_days",
			"expires":         "expires_in_days",
			"expires_in_days": "expires_in_days",
			"owner":           "owner",
			"asset":           "asset",
			"newer":           "newer_days",
			"newer_days":      "newer_days",
		},
		SingletonFields: []string{"source_kind", "credential_kind", "status", "risk_level", "expiry_state", "expires_in_days", "owner", "asset", "newer_days"},
		FreeTextFields:  []string{"owner", "asset"},
		GrammarHints:    hints,
		HasRightActions: true,
		HxTarget:        "#credentials-results",
		SuggestionScope: "credentials",
	}
}

func credentialKindFilterLabel(value string) string {
	value = querystate.NormalizeCredentialKindFilter(value)
	switch value {
	case "github_pat_request,github_pat_fine_grained":
		return "PAT"
	case "entra_certificate":
		return "certificate"
	case "entra_client_secret":
		return "secret"
	}
	labels := []string{}
	for part := range strings.SplitSeq(value, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		labels = append(labels, strings.ToLower(HumanizeCredentialKind(part)))
	}
	if len(labels) == 0 {
		return strings.TrimSpace(value)
	}
	return strings.Join(labels, " or ")
}

func credentialRiskFilterLabel(value string) string {
	value = querystate.NormalizeCredentialRiskLevel(value)
	labels := []string{}
	for part := range strings.SplitSeq(value, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		labels = append(labels, strings.ToLower(HumanizeCredentialRisk(part)))
	}
	if len(labels) == 0 {
		return strings.TrimSpace(value)
	}
	return strings.Join(labels, " or ")
}

func credentialRiskFilterTone(value string) string {
	value = querystate.NormalizeCredentialRiskLevel(value)
	for part := range strings.SplitSeq(value, ",") {
		switch strings.TrimSpace(part) {
		case "critical", "high":
			return "danger"
		}
	}
	for part := range strings.SplitSeq(value, ",") {
		if strings.TrimSpace(part) == "medium" {
			return "warn"
		}
	}
	return ""
}

// ConnectedAppsAskBar is the askbar config for the OAuth-apps page.
func ConnectedAppsAskBar(data viewmodels.ConnectedAppsViewData) AskBarConfig {
	q := data.Query

	chips := []AskBarChip{}
	hidden := []AskBarHidden{}
	if q.GovernanceState != "" {
		tone := ""
		switch q.GovernanceState {
		case "action_required":
			tone = "danger"
		case "in_review", "unreviewed":
			tone = "warn"
		case "approved":
			tone = "ok"
		}
		chips = append(chips, AskBarChip{
			Field:    "governance_state",
			Value:    q.GovernanceState,
			KeyLabel: "governance",
			Label:    strings.ToLower(HumanizeAppAssetGovernanceState(q.GovernanceState)),
			Tone:     tone,
		})
		hidden = append(hidden, AskBarHidden{Name: "governance_state", Value: q.GovernanceState})
	}

	return AskBarConfig{
		Placeholder: "Search OAuth apps",
		AriaLabel:   "Filter OAuth apps",
		SearchValue: strings.TrimSpace(q.Q),
		Chips:       chips,
		Hidden:      hidden,
		StaticHidden: []AskBarHidden{
			{Name: "source_kind", Value: "google_workspace"},
			{Name: "asset_kind", Value: "google_oauth_client"},
		},
		FieldParam: map[string]string{
			"search":           "q",
			"governance_state": "governance_state",
		},
		KeyLabel: map[string]string{
			"search":           "",
			"governance_state": "governance",
		},
		FieldLabel: map[string]string{
			"search":           "Search",
			"governance_state": "Governance",
		},
		KeywordTokens: map[string]AskBarKeyword{
			"unreviewed":      {Field: "governance_state", Value: "unreviewed", Label: "unreviewed", Tone: "warn"},
			"in-review":       {Field: "governance_state", Value: "in_review", Label: "in review", Tone: "warn"},
			"approved":        {Field: "governance_state", Value: "approved", Label: "approved", Tone: "ok"},
			"action-required": {Field: "governance_state", Value: "action_required", Label: "action required", Tone: "danger"},
			"ticketed":        {Field: "governance_state", Value: "ticketed", Label: "ticketed"},
		},
		FieldAliases: map[string]string{
			"governance":       "governance_state",
			"governance_state": "governance_state",
		},
		SingletonFields: []string{"governance_state"},
		HxTarget:        "#app-assets-results",
		SuggestionScope: "connected-apps",
	}
}

// AppAssetsAskBar is the askbar config for the app-assets inventory page.
func AppAssetsAskBar(data viewmodels.AppAssetsViewData) AskBarConfig {
	q := data.Query

	chips := []AskBarChip{}
	hidden := []AskBarHidden{}
	if q.Source.Kind != "" {
		chips = append(chips, AskBarChip{
			Field:    "source_kind",
			Value:    q.Source.Kind,
			KeyLabel: "source",
			Label:    HumanizeConnectorKind(q.Source.Kind),
		})
		hidden = append(hidden, AskBarHidden{Name: "source_kind", Value: q.Source.Kind})
	}
	if q.AssetKind != "" {
		chips = append(chips, AskBarChip{
			Field:    "asset_kind",
			Value:    q.AssetKind,
			KeyLabel: "kind",
			Label:    strings.ToLower(fallbackHumanized(q.AssetKind)),
		})
		hidden = append(hidden, AskBarHidden{Name: "asset_kind", Value: q.AssetKind})
	}

	keywords := programmaticSourceKeywords(data.Sources)
	for _, ak := range []struct{ value, label string }{
		{"entra_application", "Entra application"},
		{"entra_service_principal", "Entra service principal"},
		{"github_app_installation", "GitHub app installation"},
		{"google_oauth_client", "Google OAuth client"},
		{"vault_auth_mount", "Vault auth mount"},
		{"vault_secrets_mount", "Vault secrets mount"},
		{"vault_auth_role", "Vault auth role"},
	} {
		keywords[strings.ReplaceAll(ak.value, "_", "-")] = AskBarKeyword{
			Field: "asset_kind",
			Value: ak.value,
			Label: strings.ToLower(ak.label),
		}
	}

	return AskBarConfig{
		Placeholder: "Search app assets",
		AriaLabel:   "Filter app assets",
		SearchValue: strings.TrimSpace(q.Q),
		Chips:       chips,
		Hidden:      hidden,
		FieldParam: map[string]string{
			"search":      "q",
			"source_kind": "source_kind",
			"asset_kind":  "asset_kind",
		},
		KeyLabel: map[string]string{
			"search":      "",
			"source_kind": "source",
			"asset_kind":  "kind",
		},
		FieldLabel: map[string]string{
			"search":      "Search",
			"source_kind": "Source",
			"asset_kind":  "Asset kind",
		},
		KeywordTokens: keywords,
		FieldAliases: map[string]string{
			"source":      "source_kind",
			"src":         "source_kind",
			"source_kind": "source_kind",
			"kind":        "asset_kind",
			"asset":       "asset_kind",
			"asset_kind":  "asset_kind",
		},
		SingletonFields: []string{"source_kind", "asset_kind"},
		HxTarget:        "#app-assets-results",
		SuggestionScope: "app-assets",
	}
}

func programmaticSourceKeywords(sources []viewmodels.ProgrammaticSourceOption) map[string]AskBarKeyword {
	keywords := map[string]AskBarKeyword{}
	for _, src := range sources {
		kind := strings.TrimSpace(src.SourceKind)
		if kind == "" {
			continue
		}
		label := strings.TrimSpace(src.Label)
		if label == "" {
			label = HumanizeConnectorKind(kind)
		}
		for _, key := range programmaticSourceTokenKeys(kind) {
			addProgrammaticSourceKeyword(keywords, key, kind, label)
		}
	}
	return keywords
}

func addProgrammaticSourceKeyword(keywords map[string]AskBarKeyword, key, value, label string) {
	key = strings.ToLower(strings.TrimSpace(key))
	if key == "" {
		return
	}
	if _, exists := keywords[key]; exists {
		return
	}
	keywords[key] = AskBarKeyword{
		Field: "source_kind",
		Value: value,
		Label: label,
	}
}

func programmaticSourceTokenKeys(kind string) []string {
	normalized := strings.ToLower(strings.TrimSpace(kind))
	keys := []string{normalized}
	hyphenated := strings.ReplaceAll(normalized, "_", "-")
	if hyphenated != normalized {
		keys = append(keys, hyphenated)
	}
	switch normalized {
	case "github":
		keys = append(keys, "github")
	case "entra":
		keys = append(keys, "entra", "azure")
	case "google_workspace":
		keys = append(keys, "google", "workspace")
	case "hashicorp_vault":
		keys = append(keys, "vault")
	case "aws":
		keys = append(keys, "aws")
	}
	return keys
}

// DiscoveryAppsAskBar is the askbar config for the discovery-apps page.
func DiscoveryAppsAskBar(data viewmodels.DiscoveryAppsViewData) AskBarConfig {
	q := data.Query

	chips := []AskBarChip{}
	hidden := []AskBarHidden{}
	if q.Source.Kind != "" {
		chips = append(chips, AskBarChip{
			Field:    "source_kind",
			Value:    q.Source.Kind,
			KeyLabel: "source",
			Label:    HumanizeConnectorKind(q.Source.Kind),
		})
		hidden = append(hidden, AskBarHidden{Name: "source_kind", Value: q.Source.Kind})
	}
	if q.ManagedState != "" {
		tone := ""
		if q.ManagedState == "unmanaged" {
			tone = "warn"
		}
		chips = append(chips, AskBarChip{
			Field:    "managed_state",
			Value:    q.ManagedState,
			KeyLabel: "managed",
			Label:    q.ManagedState,
			Tone:     tone,
		})
		hidden = append(hidden, AskBarHidden{Name: "managed_state", Value: q.ManagedState})
	}
	if q.RiskLevel != "" {
		tone := ""
		switch q.RiskLevel {
		case "critical", "high":
			tone = "danger"
		case "medium":
			tone = "warn"
		}
		chips = append(chips, AskBarChip{
			Field:    "risk_level",
			Value:    q.RiskLevel,
			KeyLabel: "risk",
			Label:    q.RiskLevel,
			Tone:     tone,
		})
		hidden = append(hidden, AskBarHidden{Name: "risk_level", Value: q.RiskLevel})
	}
	if q.ReviewDisposition != "" {
		tone := ""
		if q.ReviewDisposition == "unreviewed" || q.ReviewDisposition == "replace" {
			tone = "warn"
		}
		chips = append(chips, AskBarChip{
			Field:    "review_state",
			Value:    q.ReviewDisposition,
			KeyLabel: "review",
			Label:    strings.ReplaceAll(q.ReviewDisposition, "_", " "),
			Tone:     tone,
		})
		hidden = append(hidden, AskBarHidden{Name: "review_state", Value: q.ReviewDisposition})
	}

	keywords := map[string]AskBarKeyword{
		"managed":    {Field: "managed_state", Value: "managed", Label: "managed"},
		"unmanaged":  {Field: "managed_state", Value: "unmanaged", Label: "unmanaged", Tone: "warn"},
		"critical":   {Field: "risk_level", Value: "critical", Label: "critical", Tone: "danger"},
		"high":       {Field: "risk_level", Value: "high", Label: "high", Tone: "danger"},
		"medium":     {Field: "risk_level", Value: "medium", Label: "medium", Tone: "warn"},
		"low":        {Field: "risk_level", Value: "low", Label: "low"},
		"unreviewed": {Field: "review_state", Value: "unreviewed", Label: "unreviewed", Tone: "warn"},
		"reviewing":  {Field: "review_state", Value: "under_review", Label: "under review"},
		"sanctioned": {Field: "review_state", Value: "sanctioned", Label: "sanctioned"},
		"tolerated":  {Field: "review_state", Value: "tolerated", Label: "tolerated"},
		"replace":    {Field: "review_state", Value: "replace", Label: "replace", Tone: "warn"},
	}
	for _, src := range data.SourceOptions {
		key := strings.ToLower(src.SourceKind)
		if key == "" {
			continue
		}
		if _, exists := keywords[key]; exists {
			continue
		}
		keywords[key] = AskBarKeyword{
			Field: "source_kind",
			Value: src.SourceKind,
			Label: src.Label,
		}
	}

	return AskBarConfig{
		Placeholder: "Search discovered apps",
		AriaLabel:   "Filter discovered apps",
		SearchValue: strings.TrimSpace(q.Q),
		Chips:       chips,
		Hidden:      hidden,
		FieldParam: map[string]string{
			"search":        "q",
			"source_kind":   "source_kind",
			"managed_state": "managed_state",
			"risk_level":    "risk_level",
			"review_state":  "review_state",
		},
		KeyLabel: map[string]string{
			"search":        "",
			"source_kind":   "source",
			"managed_state": "managed",
			"risk_level":    "risk",
			"review_state":  "review",
		},
		FieldLabel: map[string]string{
			"search":        "Search",
			"source_kind":   "Source",
			"managed_state": "Managed",
			"risk_level":    "Risk",
			"review_state":  "Review",
		},
		KeywordTokens: keywords,
		FieldAliases: map[string]string{
			"source":        "source_kind",
			"src":           "source_kind",
			"source_kind":   "source_kind",
			"managed":       "managed_state",
			"managed_state": "managed_state",
			"risk":          "risk_level",
			"risk_level":    "risk_level",
			"review":        "review_state",
			"review_state":  "review_state",
		},
		SingletonFields: []string{"source_kind", "managed_state", "risk_level", "review_state"},
		HxTarget:        "#discovery-apps-results",
		SuggestionScope: "discovery-apps",
	}
}

// NonHumanIdentitiesAskBar is the askbar config for the non-human identities
// page.
func NonHumanIdentitiesAskBar(data viewmodels.NonHumanIdentitiesViewData) AskBarConfig {
	q := data.Query

	chips := []AskBarChip{}
	hidden := []AskBarHidden{}
	if q.Source.Kind != "" {
		chips = append(chips, AskBarChip{
			Field:    "source_kind",
			Value:    q.Source.Kind,
			KeyLabel: "source",
			Label:    HumanizeConnectorKind(q.Source.Kind),
		})
		hidden = append(hidden, AskBarHidden{Name: "source_kind", Value: q.Source.Kind})
	}
	if q.PrincipalType != "" {
		chips = append(chips, AskBarChip{
			Field:    "principal_type",
			Value:    q.PrincipalType,
			KeyLabel: "type",
			Label:    strings.ToLower(HumanizeNonHumanPrincipalType(q.PrincipalType)),
		})
		hidden = append(hidden, AskBarHidden{Name: "principal_type", Value: q.PrincipalType})
	}
	if q.OwnerPresence != "" {
		tone := ""
		if q.OwnerPresence == "unknown" {
			tone = "warn"
		}
		chips = append(chips, AskBarChip{
			Field:    "owner_presence",
			Value:    q.OwnerPresence,
			KeyLabel: "owner",
			Label:    strings.ToLower(HumanizeNonHumanOwnerPresence(q.OwnerPresence)),
			Tone:     tone,
		})
		hidden = append(hidden, AskBarHidden{Name: "owner_presence", Value: q.OwnerPresence})
	}
	if q.GovernanceState != "" {
		tone := ""
		switch q.GovernanceState {
		case "action_required":
			tone = "danger"
		case "in_review", "unreviewed":
			tone = "warn"
		case "approved":
			tone = "ok"
		}
		chips = append(chips, AskBarChip{
			Field:    "governance_state",
			Value:    q.GovernanceState,
			KeyLabel: "governance",
			Label:    strings.ToLower(HumanizeAppAssetGovernanceState(q.GovernanceState)),
			Tone:     tone,
		})
		hidden = append(hidden, AskBarHidden{Name: "governance_state", Value: q.GovernanceState})
	}
	if q.RiskLevel != "" {
		tone := ""
		switch q.RiskLevel {
		case "critical", "high":
			tone = "danger"
		case "medium":
			tone = "warn"
		}
		chips = append(chips, AskBarChip{
			Field:    "risk_level",
			Value:    q.RiskLevel,
			KeyLabel: "risk",
			Label:    q.RiskLevel,
			Tone:     tone,
		})
		hidden = append(hidden, AskBarHidden{Name: "risk_level", Value: q.RiskLevel})
	}
	if q.ActivityState != "" {
		chips = append(chips, AskBarChip{
			Field:    "activity_state",
			Value:    q.ActivityState,
			KeyLabel: "seen",
			Label:    humanizeIdentityActivityState(q.ActivityState),
		})
		hidden = append(hidden, AskBarHidden{Name: "activity_state", Value: q.ActivityState})
	}
	if q.FreshnessState != "" {
		tone := ""
		if q.FreshnessState == "stale" {
			tone = "warn"
		}
		chips = append(chips, AskBarChip{
			Field:    "freshness_state",
			Value:    q.FreshnessState,
			KeyLabel: "freshness",
			Label:    q.FreshnessState,
			Tone:     tone,
		})
		hidden = append(hidden, AskBarHidden{Name: "freshness_state", Value: q.FreshnessState})
	}

	keywords := map[string]AskBarKeyword{
		"service":         {Field: "principal_type", Value: "service", Label: "service"},
		"services":        {Field: "principal_type", Value: "service", Label: "service"},
		"bot":             {Field: "principal_type", Value: "bot", Label: "bot"},
		"bots":            {Field: "principal_type", Value: "bot", Label: "bot"},
		"app":             {Field: "principal_type", Value: "app", Label: "app only"},
		"apps":            {Field: "principal_type", Value: "app", Label: "app only"},
		"owned":           {Field: "owner_presence", Value: "owned", Label: "owned", Tone: "ok"},
		"unassigned":      {Field: "owner_presence", Value: "unknown", Label: "unassigned", Tone: "warn"},
		"unowned":         {Field: "owner_presence", Value: "unknown", Label: "unassigned", Tone: "warn"},
		"no-owner":        {Field: "owner_presence", Value: "unknown", Label: "unassigned", Tone: "warn"},
		"unreviewed":      {Field: "governance_state", Value: "unreviewed", Label: "unreviewed", Tone: "warn"},
		"in-review":       {Field: "governance_state", Value: "in_review", Label: "in review", Tone: "warn"},
		"approved":        {Field: "governance_state", Value: "approved", Label: "approved", Tone: "ok"},
		"action-required": {Field: "governance_state", Value: "action_required", Label: "action required", Tone: "danger"},
		"ticketed":        {Field: "governance_state", Value: "ticketed", Label: "ticketed"},
		"critical":        {Field: "risk_level", Value: "critical", Label: "critical", Tone: "danger"},
		"high":            {Field: "risk_level", Value: "high", Label: "high", Tone: "danger"},
		"medium":          {Field: "risk_level", Value: "medium", Label: "medium", Tone: "warn"},
		"low":             {Field: "risk_level", Value: "low", Label: "low"},
		"recent":          {Field: "activity_state", Value: "recent", Label: "<30d"},
		"aging":           {Field: "activity_state", Value: "aging", Label: "30-89d"},
		"stale":           {Field: "activity_state", Value: "stale", Label: "stale (90d+)"},
		"never-seen":      {Field: "activity_state", Value: "never_seen", Label: "never seen"},
		"fresh":           {Field: "freshness_state", Value: "current", Label: "fresh"},
		"current":         {Field: "freshness_state", Value: "current", Label: "fresh"},
		"stale-evidence":  {Field: "freshness_state", Value: "stale", Label: "stale evidence", Tone: "warn"},
	}
	for _, src := range data.Sources {
		key := strings.ToLower(src.SourceKind)
		if key == "" {
			continue
		}
		if _, exists := keywords[key]; exists {
			continue
		}
		keywords[key] = AskBarKeyword{
			Field: "source_kind",
			Value: src.SourceKind,
			Label: src.Label,
		}
	}

	return AskBarConfig{
		Placeholder: "Search principals…",
		AriaLabel:   "Filter non-human identities",
		SearchValue: strings.TrimSpace(q.Q),
		Chips:       chips,
		Hidden:      hidden,
		FieldParam: map[string]string{
			"search":           "q",
			"source_kind":      "source_kind",
			"principal_type":   "principal_type",
			"owner_presence":   "owner_presence",
			"governance_state": "governance_state",
			"risk_level":       "risk_level",
			"activity_state":   "activity_state",
			"freshness_state":  "freshness_state",
		},
		KeyLabel: map[string]string{
			"search":           "",
			"source_kind":      "source",
			"principal_type":   "type",
			"owner_presence":   "owner",
			"governance_state": "governance",
			"risk_level":       "risk",
			"activity_state":   "seen",
			"freshness_state":  "freshness",
		},
		FieldLabel: map[string]string{
			"search":           "Search",
			"source_kind":      "Source",
			"principal_type":   "Type",
			"owner_presence":   "Owner",
			"governance_state": "Governance",
			"risk_level":       "Risk",
			"activity_state":   "Activity",
			"freshness_state":  "Freshness",
		},
		KeywordTokens: keywords,
		FieldAliases: map[string]string{
			"source":           "source_kind",
			"src":              "source_kind",
			"source_kind":      "source_kind",
			"type":             "principal_type",
			"kind":             "principal_type",
			"principal_type":   "principal_type",
			"owner":            "owner_presence",
			"owner_presence":   "owner_presence",
			"governance":       "governance_state",
			"governance_state": "governance_state",
			"risk":             "risk_level",
			"risk_level":       "risk_level",
			"activity":         "activity_state",
			"seen":             "activity_state",
			"activity_state":   "activity_state",
			"freshness":        "freshness_state",
			"freshness_state":  "freshness_state",
		},
		SingletonFields: []string{"source_kind", "principal_type", "owner_presence", "governance_state", "risk_level", "activity_state", "freshness_state"},
		HxTarget:        "#non-human-identities-inventory",
		SuggestionScope: "non-human-identities",
	}
}
