package views

import (
	"strings"

	"github.com/open-sspm/open-sspm/internal/http/viewmodels"
)

func ResourceAccessTableConfig(data viewmodels.ResourceShowViewData) TableFrameConfig {
	hasFilters := strings.TrimSpace(data.Query.Q) != "" || data.Query.FilterCount() > 0
	emptyKind := TableEmptyInitial
	emptyDescription := "No entitlements are currently associated with this resource."
	if hasFilters {
		emptyKind = TableEmptyFiltered
		emptyDescription = "No entitlements match the current search and filters."
	}
	return TableFrameConfig{
		ID:               "resource-access-frame",
		ResultsID:        "resource-access-results",
		Title:            "Access",
		Variant:          TableVariantDetail,
		Caption:          "People and accounts with access to this resource.",
		LoadingLabel:     "Updating access…",
		ResultNoun:       "access records",
		Total:            data.MatchingRows,
		ShowingFrom:      data.ShowingFrom,
		ShowingTo:        data.ShowingTo,
		HasRows:          data.HasRows,
		HasFilters:       hasFilters,
		ClearHref:        data.Query.BasePath,
		ClearLabel:       "Clear filters",
		ClearTarget:      "resource-access-frame",
		EmptyKind:        emptyKind,
		EmptyTitle:       "No access found",
		EmptyDescription: emptyDescription,
		Page:             data.Page,
		TotalPages:       data.TotalPages,
		PageHref:         ResourceAccessPageHref(data.Query),
	}
}

func FindingsRulesTableConfig(data viewmodels.FindingsRulesetViewData) TableFrameConfig {
	hasFilters := strings.TrimSpace(data.Query.Q) != "" || data.Query.FilterCount() > 0
	emptyKind := TableEmptyInitial
	emptyDescription := "This ruleset has no active rules."
	if hasFilters {
		emptyKind = TableEmptyFiltered
		emptyDescription = "No rules match the current search and filters."
	}
	return TableFrameConfig{
		ID:               "rules-card",
		ResultsID:        "rules-results",
		Variant:          TableVariantInventory,
		Caption:          "Rules in this ruleset with severity, monitoring, and current status.",
		LoadingLabel:     "Updating rules…",
		ResultNoun:       "rules",
		Total:            int64(len(data.Rules)),
		HasRows:          data.HasRules,
		HasFilters:       hasFilters,
		ClearHref:        data.Query.BasePath,
		ClearLabel:       "Clear filters",
		ClearTarget:      "rules-card",
		EmptyKind:        emptyKind,
		EmptyTitle:       "No rules found",
		EmptyDescription: emptyDescription,
	}
}

func AppAssetsTableConfig(data viewmodels.AppAssetsViewData) TableFrameConfig {
	hasFilters := data.Query.HasFilters()
	emptyKind := TableEmptyInitial
	if hasFilters {
		emptyKind = TableEmptyFiltered
	}
	cfg := TableFrameConfig{
		ResultsID:        "app-assets-results",
		Variant:          TableVariantInventory,
		Caption:          "Programmatic app assets with type, source, owner counts, credential counts, and last-seen time.",
		LoadingLabel:     "Updating app assets…",
		ResultNoun:       "app assets",
		Total:            data.TotalCount,
		ShowingFrom:      data.ShowingFrom,
		ShowingTo:        data.ShowingTo,
		HasRows:          data.HasItems,
		HasFilters:       hasFilters,
		ClearHref:        "/app-assets",
		ClearTarget:      "app-assets-results",
		EmptyKind:        emptyKind,
		EmptyTitle:       "No app assets found",
		EmptyDescription: data.EmptyStateMsg,
		Page:             data.Page,
		TotalPages:       data.TotalPages,
		PageHref:         AppAssetsPageHref(data.Query),
	}
	if len(data.Sources) == 0 {
		cfg.EmptyTitle = "No app asset sources available"
		cfg.HasFilters = false
		cfg.EmptyKind = TableEmptyInitial
	} else if !hasFilters {
		cfg.EmptyDescription = "No app assets have been synced from the enabled sources yet."
	}
	if data.Layout.IsAdmin && len(data.Sources) == 0 {
		cfg.EmptyActionHref = "/settings/connectors"
		cfg.EmptyActionLabel = "Configure connectors"
	}
	return cfg
}

func NonHumanIdentitiesTableConfig(data viewmodels.NonHumanIdentitiesViewData) TableFrameConfig {
	hasFilters := data.Query.HasFilters()
	emptyKind := TableEmptyInitial
	if hasFilters {
		emptyKind = TableEmptyFiltered
	}
	return TableFrameConfig{
		ResultsID:        "non-human-identities-inventory",
		Variant:          TableVariantInventory,
		Caption:          "Non-human principals with ownership, credential risk, and activity.",
		LoadingLabel:     "Updating non-human identities…",
		ResultNoun:       "non-human identities",
		Total:            data.TotalCount,
		ShowingFrom:      data.ShowingFrom,
		ShowingTo:        data.ShowingTo,
		HasRows:          data.HasItems,
		HasFilters:       hasFilters,
		ClearHref:        "/non-human-identities",
		ClearTarget:      "non-human-identities-inventory",
		EmptyKind:        emptyKind,
		EmptyTitle:       "No non-human identities",
		EmptyDescription: data.EmptyStateMsg,
		Page:             data.Page,
		TotalPages:       data.TotalPages,
		PageHref:         NonHumanIdentitiesPageHref(data.Query),
	}
}

func ConnectorsTableConfig(total int) TableFrameConfig {
	return TableFrameConfig{
		ResultsID:        "connectors-table-results",
		Variant:          TableVariantOperational,
		Caption:          "Available connectors, configuration status, enabled state, and identity source settings.",
		LoadingLabel:     "Updating connectors…",
		ResultNoun:       "connectors",
		Total:            int64(total),
		HasRows:          true,
		EmptyKind:        TableEmptyInitial,
		EmptyTitle:       "No connectors available",
		EmptyDescription: "No connectors are available.",
	}
}

func ConnectorHealthTableConfig(data viewmodels.ConnectorHealthViewData) TableFrameConfig {
	return TableFrameConfig{
		ID:               "connector-health-frame",
		ResultsID:        "connector-health-results",
		ResultSummary:    data.SummaryLabel,
		Variant:          TableVariantOperational,
		Caption:          "Connector health, recent successful runs, success rates, durations, and actions.",
		LoadingLabel:     "Updating connector health…",
		ResultNoun:       "connectors",
		Total:            int64(len(data.Items)),
		HasRows:          len(data.Items) > 0,
		EmptyKind:        TableEmptyInitial,
		EmptyTitle:       "No connector health data",
		EmptyDescription: "Enable a connector to begin collecting health information.",
	}
}

func ResourceAccessColumns() []TableColumnConfig {
	return []TableColumnConfig{
		{Label: "Identity", Priority: TableColumnPrimary, SortKey: "identity"},
		{Label: "Account", Priority: TableColumnPrimary, SortKey: "account"},
		{Label: "Permission", Priority: TableColumnSecondary, SortKey: "permission"},
		{Label: "Kind", Priority: TableColumnSecondary, SortKey: "kind"},
		{Label: "Link reason", Priority: TableColumnOptional},
	}
}

func ResourceAccessSortConfig(data viewmodels.ResourceShowViewData) TableSortConfig {
	return TableSortConfig{
		ActiveKey: data.Query.SortBy,
		Direction: data.Query.SortDir,
		TargetID:  "resource-access-frame",
		HrefForSort: func(key, direction string) string {
			return data.Query.WithSort(key, direction).Href()
		},
	}
}

func FindingsRulesColumns() []TableColumnConfig {
	return []TableColumnConfig{
		{Label: "Rule", Priority: TableColumnPrimary},
		{Label: "Severity", Priority: TableColumnSecondary},
		{Label: "Monitoring", Priority: TableColumnSecondary},
		{Label: "Status", Priority: TableColumnPrimary},
	}
}

func AppAssetsColumns() []TableColumnConfig {
	return []TableColumnConfig{
		{Label: "Asset", Priority: TableColumnPrimary, Class: "w-[55%]"},
		{Label: "Owners", Priority: TableColumnSecondary, Align: TableColumnAlignEnd, Class: "w-[12%]"},
		{Label: "Credentials", Priority: TableColumnSecondary, Align: TableColumnAlignEnd, Class: "w-[15%]"},
		{Label: "Last seen", Priority: TableColumnSecondary, Align: TableColumnAlignEnd, Class: "w-[18%]"},
	}
}

func NonHumanIdentitiesColumns() []TableColumnConfig {
	return []TableColumnConfig{
		{Label: "Principal", Priority: TableColumnPrimary},
		{Label: "Owner or contact", Priority: TableColumnSecondary},
		{Label: "Risk", Priority: TableColumnPrimary},
		{Label: "Last seen", Priority: TableColumnSecondary},
		{Label: "Links", Priority: TableColumnOptional, Align: TableColumnAlignEnd},
	}
}

func ConnectorsColumns() []TableColumnConfig {
	return []TableColumnConfig{
		{Label: "Connector", Priority: TableColumnPrimary},
		{Label: "Configuration", Priority: TableColumnSecondary},
		{Label: "Enabled", Priority: TableColumnPrimary},
		{Label: "Use as identity source", Priority: TableColumnSecondary},
		{Label: "Actions", Priority: TableColumnPrimary, Align: TableColumnAlignEnd},
	}
}

func ConnectorHealthColumns(lookback string) []TableColumnConfig {
	return []TableColumnConfig{
		{Label: "Connector", Priority: TableColumnPrimary},
		{Label: "Health", Priority: TableColumnPrimary},
		{Label: "Last success", Priority: TableColumnSecondary},
		{Label: "Last run", Priority: TableColumnSecondary},
		{Label: lookback + " success", Priority: TableColumnOptional},
		{Label: lookback + " avg (success)", Priority: TableColumnOptional},
		{Label: "Actions", Priority: TableColumnPrimary, Align: TableColumnAlignEnd},
	}
}
