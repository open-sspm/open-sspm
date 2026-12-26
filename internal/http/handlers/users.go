package handlers

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/labstack/echo/v5"
	"github.com/open-sspm/open-sspm/internal/connectors/registry"
	"github.com/open-sspm/open-sspm/internal/db/gen"
	"github.com/open-sspm/open-sspm/internal/http/querystate"
	"github.com/open-sspm/open-sspm/internal/http/viewmodels"
	"github.com/open-sspm/open-sspm/internal/http/views"
	identitydomain "github.com/open-sspm/open-sspm/internal/identity"
)

func (h *Handlers) HandleOktaAccounts(c *echo.Context) error {
	ctx := c.Request().Context()
	layout, stateView, err := h.LayoutData(ctx, c, "Okta Accounts")
	if err != nil {
		return h.RenderError(c, err)
	}
	const perPage = 20

	queryState := querystate.ParseBasicListQuery("/accounts/okta", c.Request().URL.Query(), querystate.BasicListOptions{
		StateAliases:   []string{"status"},
		NormalizeState: normalizeActiveInactiveState,
	})
	page := queryState.Page

	okta := stateView.Okta()
	sourceName := okta.SourceName()
	if !okta.Configured() || !okta.Enabled() || sourceName == "" {
		unavailablePagination := newPaginatedListState(0, page, perPage)
		message := connectorUnavailableMessage("Okta", okta.Configured(), okta.Enabled())
		data := viewmodels.OktaAccountsViewData{
			PaginatedListPageData: unavailablePagination.PageData(layout, 0, message),
			Query:                 queryState,
			HasUsers:              false,
		}
		return h.renderListWithHX(c, "okta-accounts-results", views.OktaAccountsPageResults(data), views.OktaAccountsPage(data))
	}

	totalCount, err := h.Q.CountOktaAccountsByQueryAndState(ctx, gen.CountOktaAccountsByQueryAndStateParams{
		SourceName: sourceName,
		Query:      queryState.Q,
		State:      queryState.State,
	})
	if err != nil {
		return h.RenderError(c, err)
	}

	pagination := newPaginatedListState(totalCount, page, perPage)
	users, err := listPageIfMatches(ctx, totalCount, h.Q.ListOktaAccountsPageByQueryAndState, gen.ListOktaAccountsPageByQueryAndStateParams{
		SourceName: sourceName,
		Query:      queryState.Q,
		State:      queryState.State,
		PageLimit:  int32(perPage),
		PageOffset: int32(pagination.Offset()),
	})
	if err != nil {
		return h.RenderError(c, err)
	}

	emptyState := "No Okta accounts synced yet."
	if queryState.HasFilters() {
		emptyState = "No Okta accounts match the current search."
	}

	data := viewmodels.OktaAccountsViewData{
		PaginatedListPageData: pagination.PageData(layout, len(users), emptyState),
		Users:                 users,
		Query:                 queryState,
		HasUsers:              len(users) > 0,
	}

	return h.renderListWithHX(c, "okta-accounts-results", views.OktaAccountsPageResults(data), views.OktaAccountsPage(data))
}

func (h *Handlers) HandleOktaAccountShow(c *echo.Context) error {
	idStr := strings.TrimSpace(c.Param("id"))
	if idStr == "" {
		return h.RenderPageNotFound(c)
	}
	id, err := strconv.ParseInt(idStr, 10, 64)
	if err != nil {
		return h.RenderPageNotFound(c)
	}
	ctx := c.Request().Context()
	layout, stateView, err := h.LayoutData(ctx, c, "Okta Account")
	if err != nil {
		return h.RenderError(c, err)
	}
	okta := stateView.Okta()
	configuredSourceName := okta.SourceName()
	if !okta.Configured() || !okta.Enabled() || configuredSourceName == "" {
		return h.RenderPageNotFound(c)
	}
	user, err := h.Q.GetOktaAccount(ctx, id)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return h.RenderPageNotFound(c)
		}
		return h.RenderError(c, err)
	}
	if !strings.EqualFold(strings.TrimSpace(user.SourceName), configuredSourceName) ||
		!strings.EqualFold(strings.TrimSpace(user.EntityCategory), registry.EntityCategoryUser) {
		return h.RenderPageNotFound(c)
	}

	entitlements, err := h.Q.ListEntitlementLabelsForAccountIDs(ctx, gen.ListEntitlementLabelsForAccountIDsParams{
		AccountIds: []int64{user.ID},
		Kind:       "group_membership",
	})
	if err != nil {
		return h.RenderError(c, err)
	}
	groupBadges, groupNamesByExternalID := oktaGroupBadgesFromEntitlements(entitlements)

	assignments, err := h.Q.ListOktaAppAssignmentsFromEntitlementsForAccount(ctx, user.ID)
	if err != nil {
		return h.RenderError(c, err)
	}

	groupAssignedAppSet := make(map[string]struct{})
	for _, assignment := range assignments {
		if strings.EqualFold(strings.TrimSpace(assignment.Scope), "GROUP") {
			if externalID := strings.TrimSpace(assignment.OktaAppExternalID); externalID != "" {
				groupAssignedAppSet[externalID] = struct{}{}
			}
		}
	}

	groupAssignedAppExternalIDs := make([]string, 0, len(groupAssignedAppSet))
	for externalID := range groupAssignedAppSet {
		groupAssignedAppExternalIDs = append(groupAssignedAppExternalIDs, externalID)
	}
	sort.Strings(groupAssignedAppExternalIDs)

	appGroupAssignments := []gen.ListOktaAppGrantingGroupsFromEntitlementsForAccountAppsRow{}
	if len(groupAssignedAppExternalIDs) > 0 {
		appGroupAssignments, err = h.Q.ListOktaAppGrantingGroupsFromEntitlementsForAccountApps(ctx, gen.ListOktaAppGrantingGroupsFromEntitlementsForAccountAppsParams{
			OktaAccountID:      user.ID,
			OktaAppExternalIds: groupAssignedAppExternalIDs,
		})
		if err != nil {
			return h.RenderError(c, err)
		}
	}

	appGroupExternalIDs := make(map[string][]string)
	for _, row := range appGroupAssignments {
		externalID := strings.TrimSpace(row.OktaGroupExternalID)
		if externalID == "" {
			continue
		}
		appExternalID := strings.TrimSpace(row.OktaAppExternalID)
		if appExternalID == "" {
			continue
		}
		appGroupExternalIDs[appExternalID] = append(appGroupExternalIDs[appExternalID], externalID)
	}

	oktaAssignments := make([]viewmodels.OktaAssignmentView, 0, len(assignments))
	for _, assignment := range assignments {
		appLabel := assignment.AppLabel
		if appLabel == "" {
			appLabel = assignment.OktaAppExternalID
		}
		assignedVia := "Unknown"
		scope := strings.ToUpper(strings.TrimSpace(assignment.Scope))
		if scope == "USER" {
			assignedVia = "Direct"
		} else if scope == "GROUP" {
			assignedVia = "Group"
		}
		var groups []string
		if scope == "GROUP" {
			for _, externalID := range appGroupExternalIDs[assignment.OktaAppExternalID] {
				if name, ok := groupNamesByExternalID[externalID]; ok && name != "" {
					groups = append(groups, name)
				}
			}
			sort.Strings(groups)
			if len(groups) == 0 {
				groups = []string{"(unknown)"}
			}
		}
		oktaAssignments = append(oktaAssignments, viewmodels.OktaAssignmentView{
			AppLabel: appLabel,
			AppName:  assignment.AppName,
			AppHref: func() string {
				href := IntegratedAppHref(assignment.IntegrationKind)
				if href == "" {
					if externalID := strings.TrimSpace(assignment.OktaAppExternalID); externalID != "" {
						href = views.AppDetailURL("", assignment.OktaAppSourceName, externalID)
					}
				}
				return href
			}(),
			AssignedVia: assignedVia,
			Groups:      groups,
			Attributes:  SummarizeProfileAttributes(profileJSONBytes(assignment.ProfileJson)),
		})
	}

	identityHref, identityName := h.identityBacklinkForAccount(ctx, user.ID)

	data := viewmodels.SourceAccountShowViewData{
		Layout:         layout,
		Account:        user,
		LastLoginAt:    calendarDateWithRelativeDisplay(user.LastLoginAt),
		LastObservedAt: calendarDateWithRelativeDisplay(user.LastObservedAt),
		IdentityHref:   identityHref,
		IdentityName:   identityName,
		OktaSection: &viewmodels.OktaInspectorSection{
			Groups:          groupBadges,
			Assignments:     oktaAssignments,
			AssignmentCount: len(oktaAssignments),
		},
	}

	return h.RenderComponent(c, views.OktaAccountShowPage(data))
}

func oktaGroupBadgesFromEntitlements(entitlements []gen.ListEntitlementLabelsForAccountIDsRow) ([]viewmodels.OktaGroupBadge, map[string]string) {
	groupNames := make(map[string]string)
	for _, entitlement := range entitlements {
		badge, ok := oktaGroupBadgeFromEntitlement(entitlement)
		if !ok {
			continue
		}
		groupNames[badge.ExternalID] = badge.Name
	}

	badges := make([]viewmodels.OktaGroupBadge, 0, len(groupNames))
	for externalID, name := range groupNames {
		badges = append(badges, viewmodels.OktaGroupBadge{
			Name:       name,
			ExternalID: externalID,
		})
	}
	sort.Slice(badges, func(i, j int) bool {
		return strings.ToLower(badges[i].Name) < strings.ToLower(badges[j].Name)
	})
	return badges, groupNames
}

func oktaGroupBadgeFromEntitlement(entitlement gen.ListEntitlementLabelsForAccountIDsRow) (viewmodels.OktaGroupBadge, bool) {
	externalID := oktaGroupExternalIDFromEntitlementResource(entitlement.Resource)
	rawName, rawExternalID := oktaGroupDetailsFromEntitlementRaw(entitlement.RawJson)
	if externalID == "" {
		externalID = rawExternalID
	}
	if externalID == "" {
		return viewmodels.OktaGroupBadge{}, false
	}
	name := rawName
	if name == "" {
		name = externalID
	}
	return viewmodels.OktaGroupBadge{Name: name, ExternalID: externalID}, true
}

func oktaGroupExternalIDFromEntitlementResource(resource string) string {
	resource = strings.TrimSpace(resource)
	if after, ok := strings.CutPrefix(resource, "group:"); ok {
		return strings.TrimSpace(after)
	}
	return resource
}

func oktaGroupDetailsFromEntitlementRaw(raw []byte) (string, string) {
	if len(raw) == 0 {
		return "", ""
	}
	var envelope struct {
		Attributes struct {
			Target struct {
				ExternalID  string `json:"external_id"`
				DisplayName string `json:"display_name"`
			} `json:"target"`
		} `json:"attributes"`
	}
	if err := json.Unmarshal(raw, &envelope); err == nil {
		return strings.TrimSpace(envelope.Attributes.Target.DisplayName), strings.TrimSpace(envelope.Attributes.Target.ExternalID)
	}
	return "", ""
}

// identityBacklinkForAccount keeps the inspector usable even if the optional
// identity label or the entire backlink is unavailable.
func (h *Handlers) identityBacklinkForAccount(ctx context.Context, accountID int64) (string, string) {
	backlink, err := h.Q.GetIdentityBacklinkForAccount(ctx, accountID)
	if err != nil {
		if ctx.Err() != nil || errors.Is(err, pgx.ErrNoRows) {
			return "", ""
		}
		slog.Warn("identity backlink lookup failed", "account_id", accountID, "err", err)
		// Try the link alone in case only the identity label is unavailable.
		link, err := h.Q.GetIdentityAccountLinkByAccountID(ctx, accountID)
		if err == nil {
			return "/identities/" + strconv.FormatInt(link.IdentityID, 10), ""
		}
		if ctx.Err() == nil && !errors.Is(err, pgx.ErrNoRows) {
			slog.Warn("identity backlink fallback failed", "account_id", accountID, "err", err)
		}
		return "", ""
	}

	href := "/identities/" + strconv.FormatInt(backlink.LinkedIdentityID, 10)
	if !backlink.IdentityID.Valid {
		return href, ""
	}
	return href, identityNamePrimary(backlink.DisplayName.String, backlink.PrimaryEmail.String, backlink.IdentityID.Int64)
}

func (h *Handlers) HandleGitHubUsers(c *echo.Context) error {
	inventory, err := h.buildSourceAccountInventoryPage(c, sourceAccountInventoryOptions{
		Title:              "GitHub Users",
		BasePath:           "/accounts/github",
		ConnectorName:      "GitHub",
		ConnectorKind:      "github",
		SyncedEmptyState:   "No GitHub users synced yet.",
		FilteredEmptyState: "No GitHub users match the current search.",
		Count: func(ctx context.Context, sourceName, query string) (int64, error) {
			return h.Q.CountGitHubUsersBySourceAndQuery(ctx, gen.CountGitHubUsersBySourceAndQueryParams{
				SourceKind: "github",
				SourceName: sourceName,
				Query:      query,
			})
		},
		List: func(ctx context.Context, sourceName, query string, offset, limit int) ([]sourceAccountInventoryAccount, error) {
			users, err := h.Q.ListGitHubUsersPageBySourceAndQuery(ctx, gen.ListGitHubUsersPageBySourceAndQueryParams{
				SourceKind: "github",
				SourceName: sourceName,
				Query:      query,
				PageLimit:  int32(limit),
				PageOffset: int32(offset),
			})
			if err != nil {
				return nil, err
			}

			accounts := make([]sourceAccountInventoryAccount, 0, len(users))
			for _, user := range users {
				accounts = append(accounts, sourceAccountInventoryAccount{
					ID:          user.ID,
					ExternalID:  strings.TrimSpace(user.ExternalID),
					DisplayName: strings.TrimSpace(user.DisplayName),
					IdentityID:  user.IdentityID,
				})
			}
			return accounts, nil
		},
	})
	if err != nil {
		return h.RenderError(c, err)
	}

	items := make([]viewmodels.GitHubUserListItem, 0, len(inventory.Accounts))
	for _, user := range inventory.Accounts {
		items = append(items, viewmodels.GitHubUserListItem{
			ExternalID:  user.ExternalID,
			DisplayName: user.DisplayName,
			IdentityID:  user.IdentityID,
		})
	}

	data := viewmodels.GitHubUsersViewData{
		SourceAccountInventoryPageData: inventory.PageData,
		Users:                          items,
	}

	return h.renderListWithHX(c, "github-users-results", views.GitHubUsersPageResults(data), views.GitHubUsersPage(data))
}

func (h *Handlers) HandleDatadogUsers(c *echo.Context) error {
	ctx := c.Request().Context()
	layout, stateView, err := h.LayoutData(ctx, c, "Datadog Users")
	if err != nil {
		return h.RenderError(c, err)
	}

	const perPage = 20
	queryState := querystate.ParseBasicListQuery("/accounts/datadog", c.Request().URL.Query(), querystate.BasicListOptions{
		NormalizeState: normalizeActiveInactiveState,
	})
	page := queryState.Page
	unavailablePagination := newPaginatedListState(0, page, perPage)
	datadog := stateView.Datadog()
	sourceName := datadog.SourceName()

	if !datadog.Configured() || !datadog.Enabled() || sourceName == "" {
		message := connectorUnavailableMessage("Datadog", datadog.Configured(), datadog.Enabled())
		data := viewmodels.DatadogUsersViewData{
			PaginatedListPageData: unavailablePagination.PageData(layout, 0, message),
			Query:                 queryState,
			HasUsers:              false,
		}
		return h.renderListWithHX(c, "datadog-users-results", views.DatadogUsersPageResults(data), views.DatadogUsersPage(data))
	}

	totalCount, err := h.Q.CountSourceAccountsBySourceAndQueryAndState(ctx, gen.CountSourceAccountsBySourceAndQueryAndStateParams{
		SourceKind:     "datadog",
		SourceName:     sourceName,
		EntityCategory: registry.EntityCategoryUser,
		Query:          queryState.Q,
		State:          queryState.State,
	})
	if err != nil {
		return h.RenderError(c, err)
	}

	pagination := newPaginatedListState(totalCount, page, perPage)
	users, err := listPageIfMatches(ctx, totalCount, h.Q.ListSourceAccountsPageBySourceAndQueryAndState, gen.ListSourceAccountsPageBySourceAndQueryAndStateParams{
		SourceKind:     "datadog",
		SourceName:     sourceName,
		EntityCategory: registry.EntityCategoryUser,
		Query:          queryState.Q,
		State:          queryState.State,
		PageLimit:      int32(perPage),
		PageOffset:     int32(pagination.Offset()),
	})
	if err != nil {
		return h.RenderError(c, err)
	}

	accountIDs := make([]int64, 0, len(users))
	for _, user := range users {
		accountIDs = append(accountIDs, user.ID)
	}

	rolesByAccountID := make(map[int64][]string)
	if len(accountIDs) > 0 {
		ents, err := h.Q.ListEntitlementLabelsForAccountIDs(ctx, gen.ListEntitlementLabelsForAccountIDsParams{
			AccountIds: accountIDs,
			Kind:       "datadog_role",
		})
		if err != nil {
			return h.RenderError(c, err)
		}
		for _, ent := range ents {
			label := strings.TrimSpace(identitydomain.DisplayResourceLabel(ent.Resource, ent.RawJson))
			if label == "" {
				continue
			}
			rolesByAccountID[ent.AccountID] = append(rolesByAccountID[ent.AccountID], label)
		}
	}

	items := make([]viewmodels.DatadogUserListItem, 0, len(users))
	for _, user := range users {
		userName := registry.FirstNonEmptyTrimmed(user.DisplayName, user.Email, user.ExternalID)
		status := datadogUserStatus(user.ID, user.ExternalID, user.RawJson)

		roles := rolesByAccountID[user.ID]
		sort.Strings(roles)
		roles = slices.Compact(roles)
		rolesDisplay := strings.Join(roles, ", ")

		items = append(items, viewmodels.DatadogUserListItem{
			UserName:     userName,
			Status:       status,
			RolesDisplay: rolesDisplay,
		})
	}

	emptyState := "No Datadog users synced yet."
	if queryState.HasFilters() {
		emptyState = "No Datadog users match the current search."
	}

	data := viewmodels.DatadogUsersViewData{
		PaginatedListPageData: pagination.PageData(layout, len(items), emptyState),
		Users:                 items,
		Query:                 queryState,
		HasUsers:              len(items) > 0,
	}
	return h.renderListWithHX(c, "datadog-users-results", views.DatadogUsersPageResults(data), views.DatadogUsersPage(data))
}

// HandleGitHubAccountsNeedingAnchor renders the GitHub accounts that still need an authoritative identity anchor.
func (h *Handlers) HandleGitHubAccountsNeedingAnchor(c *echo.Context) error {
	return h.renderSourceAccountsNeedingAnchor(c, sourceAccountsNeedingAnchorOptions{
		Title:              "Unlinked GitHub Accounts",
		BasePath:           "/accounts/needs-anchor/github/" + strings.TrimSpace(c.Param("org")),
		ConnectorName:      "GitHub",
		ConnectorKind:      "github",
		SourceKind:         "github",
		EntityCategory:     registry.EntityCategoryUser,
		SyncedEmptyState:   "All GitHub accounts are linked to an identity.",
		FilteredEmptyState: "No unlinked GitHub accounts match the current search.",
		ResolveSourceName: func(c *echo.Context, configuredSourceName string) (string, error) {
			org := strings.TrimSpace(c.Param("org"))
			if org == "" {
				return "", errSourceAccountNeedsAnchorNotFound
			}
			if org != configuredSourceName {
				return "", errSourceAccountNeedsAnchorNotFound
			}
			return org, nil
		},
	})
}

// HandleDatadogAccountsNeedingAnchor renders the Datadog accounts that still need an authoritative identity anchor.
func (h *Handlers) HandleDatadogAccountsNeedingAnchor(c *echo.Context) error {
	return h.renderSourceAccountsNeedingAnchor(c, sourceAccountsNeedingAnchorOptions{
		Title:              "Unlinked Datadog Accounts",
		BasePath:           "/accounts/needs-anchor/datadog/" + strings.TrimSpace(c.Param("site")),
		ConnectorName:      "Datadog",
		ConnectorKind:      "datadog",
		SourceKind:         "datadog",
		EntityCategory:     registry.EntityCategoryUser,
		SyncedEmptyState:   "All Datadog accounts are linked to an identity.",
		FilteredEmptyState: "No unlinked Datadog accounts match the current search.",
		ResolveSourceName: func(c *echo.Context, configuredSourceName string) (string, error) {
			site := strings.TrimSpace(c.Param("site"))
			if site == "" {
				return "", errSourceAccountNeedsAnchorNotFound
			}
			if site != configuredSourceName {
				return "", errSourceAccountNeedsAnchorNotFound
			}
			return site, nil
		},
	})
}

func connectorUnavailableMessage(connectorName string, configured, enabled bool) string {
	connectorName = strings.TrimSpace(connectorName)
	if connectorName == "" {
		connectorName = "Connector"
	}
	if configured && !enabled {
		return connectorName + " sync is disabled. Enable it in Connectors."
	}
	return connectorName + " is not configured yet. Add credentials in Connectors."
}

func datadogUserStatus(accountID int64, externalID string, rawJSON []byte) string {
	var payload struct {
		Status string `json:"status"`
	}
	if err := json.Unmarshal(rawJSON, &payload); err != nil {
		slog.Warn("datadog user raw_json parse failed", "account_id", accountID, "external_id", strings.TrimSpace(externalID), "err", err)
		return ""
	}
	return strings.TrimSpace(payload.Status)
}
