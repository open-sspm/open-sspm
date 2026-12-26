package handlers

import (
	"errors"
	"strings"

	"github.com/labstack/echo/v5"
	"github.com/open-sspm/open-sspm/internal/db/gen"
	"github.com/open-sspm/open-sspm/internal/http/querystate"
	"github.com/open-sspm/open-sspm/internal/http/viewmodels"
	"github.com/open-sspm/open-sspm/internal/http/views"
)

const sourceAccountsNeedingAnchorPerPage = 20

var errSourceAccountNeedsAnchorNotFound = errors.New("source account needing anchor not found")

type sourceAccountsNeedingAnchorOptions struct {
	Title                string
	BasePath             string
	ConnectorName        string
	ConnectorKind        string
	SourceKind           string
	EntityCategory       string
	SyncedEmptyState     string
	FilteredEmptyState   string
	UnavailableMessageFn func(configured, enabled bool) string
	ResolveSourceName    func(c *echo.Context, configuredSourceName string) (string, error)
}

func (h *Handlers) renderSourceAccountsNeedingAnchor(c *echo.Context, opts sourceAccountsNeedingAnchorOptions) error {
	ctx := c.Request().Context()
	layout, stateView, err := h.LayoutData(ctx, c, opts.Title)
	if err != nil {
		return h.renderSourceAccountsNeedingAnchorError(c, err)
	}

	query := querystate.ParseBasicListQuery(opts.BasePath, c.Request().URL.Query(), querystate.BasicListOptions{})
	pagination := newPaginatedListState(0, query.Page, sourceAccountsNeedingAnchorPerPage)
	configured := stateView.Configured(opts.ConnectorKind)
	enabled := stateView.Enabled(opts.ConnectorKind)
	configuredSourceName := stateView.SourceName(opts.ConnectorKind)
	data := viewmodels.SourceAccountsNeedingAnchorPageData{
		ConnectorName: opts.ConnectorName,
		SourceKind:    opts.SourceKind,
		ResultsID:     strings.ReplaceAll(opts.SourceKind, "_", "-") + "-needs-anchor-results",
		Query:         query,
	}
	render := func() error {
		return h.renderListWithHX(c, data.ResultsID, views.SourceAccountsNeedingAnchorResults(data), views.SourceAccountsNeedingAnchorPage(data))
	}
	if !configured || !enabled || configuredSourceName == "" {
		msg := resolveSourceUnavailableMessage(opts.ConnectorName, opts.UnavailableMessageFn, configured, enabled)
		if st := stateView.Raw(opts.ConnectorKind); st != nil && st.ConfigError != "" {
			msg = "Can’t read the saved configuration for " + opts.ConnectorName + "."
		}
		data.PaginatedListPageData = pagination.PageData(layout, 0, msg)
		return render()
	}

	sourceName, err := opts.resolveSourceName(c, configuredSourceName)
	if err != nil {
		return h.renderSourceAccountsNeedingAnchorError(c, err)
	}

	configuredKinds, configuredNames := configuredIdentitySourcePairsFromView(stateView)
	totalCount, err := h.Q.CountSourceAccountsNeedingAnchorBySourceAndQuery(ctx, gen.CountSourceAccountsNeedingAnchorBySourceAndQueryParams{
		ConfiguredSourceKinds: configuredKinds,
		ConfiguredSourceNames: configuredNames,
		SourceKind:            opts.SourceKind,
		SourceName:            sourceName,
		EntityCategory:        opts.EntityCategory,
		Query:                 query.Q,
	})
	if err != nil {
		return h.renderSourceAccountsNeedingAnchorError(c, err)
	}

	pagination = newPaginatedListState(totalCount, query.Page, sourceAccountsNeedingAnchorPerPage)
	users, err := listPageIfMatches(ctx, totalCount, h.Q.ListSourceAccountsNeedingAnchorPageBySourceAndQuery, gen.ListSourceAccountsNeedingAnchorPageBySourceAndQueryParams{
		ConfiguredSourceKinds: configuredKinds,
		ConfiguredSourceNames: configuredNames,
		SourceKind:            opts.SourceKind,
		SourceName:            sourceName,
		EntityCategory:        opts.EntityCategory,
		Query:                 query.Q,
		PageLimit:             int32(sourceAccountsNeedingAnchorPerPage),
		PageOffset:            int32(pagination.Offset()),
	})
	if err != nil {
		return h.renderSourceAccountsNeedingAnchorError(c, err)
	}

	emptyState := opts.SyncedEmptyState
	if query.HasFilters() {
		emptyState = opts.FilteredEmptyState
	}

	data.PaginatedListPageData = pagination.PageData(layout, len(users), emptyState)
	data.SourceName = sourceName
	data.Users = users
	data.HasUsers = len(users) > 0
	return render()
}

func (h *Handlers) renderSourceAccountsNeedingAnchorError(c *echo.Context, err error) error {
	if errors.Is(err, errSourceAccountNeedsAnchorNotFound) {
		return h.RenderPageNotFound(c)
	}

	return h.RenderError(c, err)
}

func (opts sourceAccountsNeedingAnchorOptions) resolveSourceName(c *echo.Context, configuredSourceName string) (string, error) {
	if opts.ResolveSourceName == nil {
		return configuredSourceName, nil
	}
	return opts.ResolveSourceName(c, configuredSourceName)
}
