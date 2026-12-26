package handlers

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/labstack/echo/v5"
	"github.com/open-sspm/open-sspm/internal/connectors/registry"
	"github.com/open-sspm/open-sspm/internal/db/gen"
	"github.com/open-sspm/open-sspm/internal/http/connectorui"
	"github.com/open-sspm/open-sspm/internal/http/querystate"
	"github.com/open-sspm/open-sspm/internal/http/viewmodels"
	"github.com/open-sspm/open-sspm/internal/http/views"
)

// Use the same configured instance on each step. An old tab must not make
// accounts from a replaced tenant, organization or AWS instance actionable.
func manualLinkAccount(ctx context.Context, q *gen.Queries, states connectorStateView, id int64) (gen.GetManualLinkAccountRow, error) {
	kinds, names := programmaticConfiguredSourcePairs(availableIdentitySourcePairs(states))
	account, err := q.GetManualLinkAccount(ctx, gen.GetManualLinkAccountParams{
		ConfiguredSourceKinds: kinds,
		ConfiguredSourceNames: names,
		AccountID:             id,
	})
	if err != nil {
		return account, err
	}
	if !states.Enabled(account.SourceKind) || !states.Configured(account.SourceKind) || states.SourceName(account.SourceKind) != account.SourceName {
		return account, pgx.ErrNoRows
	}
	return account, nil
}

func manualLinkTargets(ctx context.Context, q *gen.Queries, states connectorStateView, search string, id int64) ([]gen.ListManualLinkTargetsRow, error) {
	kinds, names := programmaticConfiguredSourcePairs(availableIdentitySourcePairs(states))
	return q.ListManualLinkTargets(ctx, gen.ListManualLinkTargetsParams{
		ConfiguredSourceKinds: kinds, ConfiguredSourceNames: names, Query: search, IdentityID: id,
	})
}

// Preserve the queue search and page without trusting an arbitrary return URL.
func manualLinkQueueHref(account gen.GetManualLinkAccountRow, back string) string {
	path := connectorui.ConnectorNeedsAnchorHref(NormalizeConnectorKind(account.SourceKind), account.SourceName)
	if u, err := url.Parse(back); err == nil && u.EscapedPath() == path {
		return querystate.ParseBasicListQuery(path, u.Query(), querystate.BasicListOptions{}).Href()
	}
	return path
}

func (h *Handlers) HandleLinkTargets(c *echo.Context) error {
	addVary(c, "HX-Request", "HX-Target")
	ctx := c.Request().Context()
	id, err := strconv.ParseInt(c.QueryParam("account_id"), 10, 64)
	if err != nil || id < 1 {
		return h.RenderPageNotFound(c)
	}
	states, err := h.LoadConnectorStateView(ctx)
	if err != nil {
		return h.RenderError(c, err)
	}
	account, err := manualLinkAccount(ctx, h.Q, states, id)
	if errors.Is(err, pgx.ErrNoRows) {
		return h.RenderPageNotFound(c)
	}
	if err != nil {
		return h.RenderError(c, err)
	}
	data := viewmodels.LinkTargetsViewData{
		Layout:       h.PartialLayoutData(c, "Link account"),
		Account:      account,
		AccountLabel: registry.FirstNonEmptyTrimmed(account.DisplayName, account.Email, account.ExternalID),
		QueueHref:    manualLinkQueueHref(account, c.QueryParam("back")),
		Search:       strings.TrimSpace(c.QueryParam("q")),
	}
	if account.SourceKind == "github" {
		data.AccountLabel = account.ExternalID
	}
	if data.Search != "" {
		data.Targets, err = manualLinkTargets(ctx, h.Q, states, data.Search, 0)
		if err != nil {
			return h.RenderError(c, err)
		}
		if len(data.Targets) > 10 {
			data.Targets = data.Targets[:10]
			data.More = true
		}
	}
	if isHX(c) && !isHXBoosted(c) {
		if isHXTarget(c, "link-matches-"+strconv.FormatInt(id, 10)) {
			return h.RenderComponent(c, views.LinkMatches(data))
		}
		return h.RenderComponent(c, views.LinkPicker(data))
	}
	data.Layout, _, err = h.LayoutData(ctx, c, "Link account")
	if err != nil {
		return h.RenderError(c, err)
	}
	return h.RenderComponent(c, views.LinkPickerPage(data))
}

func (h *Handlers) HandleCreateLink(c *echo.Context) error {
	if c.Request().Method != http.MethodPost {
		return c.NoContent(http.StatusMethodNotAllowed)
	}
	accountID, accountErr := strconv.ParseInt(c.FormValue("account_id"), 10, 64)
	identityID, identityErr := strconv.ParseInt(c.FormValue("identity_id"), 10, 64)
	previousID, previousErr := strconv.ParseInt(c.FormValue("previous_identity_id"), 10, 64)
	if accountErr != nil || identityErr != nil || previousErr != nil || accountID < 1 || identityID < 1 || previousID < 0 {
		return c.String(http.StatusBadRequest, "Choose an account and identity before linking.")
	}
	ctx := c.Request().Context()
	states, err := h.LoadConnectorStateView(ctx)
	if err != nil {
		return h.RenderError(c, err)
	}
	var account gen.GetManualLinkAccountRow
	err = h.WithTx(ctx, func(q *gen.Queries) error {
		// Candidate review locks the suggestion before the account. Invalidate
		// pending suggestions in that order so an old review cannot replace
		// this decision. No candidate was accepted through this path. All of
		// these updates roll back if the account or target changed.
		if err := q.SupersedeCompetingIdentityMatchCandidates(ctx, gen.SupersedeCompetingIdentityMatchCandidatesParams{
			AccountID: accountID, AcceptedCandidateID: 0,
		}); err != nil {
			return err
		}
		if _, err := q.GetAccountForIdentityResolutionUpdate(ctx, accountID); err != nil {
			return err
		}
		if _, err := q.GetIdentityForIdentityResolutionUpdate(ctx, identityID); err != nil {
			return err
		}
		// Hold the existing link so a concurrent delete cannot become an insert.
		if previousID > 0 {
			if _, err := q.GetIdentityAccountLinkByAccountIDForUpdate(ctx, accountID); err != nil {
				return err
			}
		}
		current, err := manualLinkAccount(ctx, q, states, accountID)
		if err != nil {
			return err
		}
		account = current
		if current.CurrentIdentityID != previousID {
			return pgx.ErrNoRows
		}
		targets, err := manualLinkTargets(ctx, q, states, "", identityID)
		if err != nil {
			return err
		}
		if len(targets) != 1 {
			return pgx.ErrNoRows
		}
		affected, err := q.ConfirmManualAccountLink(ctx, gen.ConfirmManualAccountLinkParams{
			AccountID: accountID, IdentityID: identityID, PreviousIdentityID: previousID,
		})
		if err != nil {
			return err
		}
		if affected != 1 {
			return pgx.ErrNoRows
		}
		return nil
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return redirectWithFlash(c, "/global-view", viewmodels.ToastViewData{
			Category: "warning", Title: "Account not linked", Description: "The account or identity changed. Reopen the unlinked accounts list and check the match.",
		})
	}
	if err != nil {
		return h.RenderError(c, err)
	}
	return redirectWithFlash(c, manualLinkQueueHref(account, c.FormValue("back")), viewmodels.ToastViewData{
		Category: "success", Title: "Account linked", Description: account.ExternalID + " was linked to the selected identity.",
	})
}
