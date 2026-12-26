package handlers

import (
	"strings"
	"time"

	"github.com/labstack/echo/v5"
	"github.com/open-sspm/open-sspm/internal/connectors/configstore"
	"github.com/open-sspm/open-sspm/internal/connectors/registry"
	"github.com/open-sspm/open-sspm/internal/http/connectorui"
	"github.com/open-sspm/open-sspm/internal/http/viewmodels"
	"github.com/open-sspm/open-sspm/internal/http/views"
	"github.com/open-sspm/open-sspm/internal/identity"
)

func (h *Handlers) HandleGlobalView(c *echo.Context) error {
	ctx := c.Request().Context()
	layout, _, err := h.LayoutData(ctx, c, "Sources")
	if err != nil {
		return h.RenderError(c, err)
	}

	states, err := h.Registry.LoadStatesWithMetrics(ctx, h.Q)
	if err != nil {
		return h.RenderError(c, err)
	}

	runs, err := h.Q.ListLatestSuccessfulSyncRunsBySource(ctx)
	if err != nil {
		return h.RenderError(c, err)
	}
	now := time.Now()
	latest := make(map[string]viewmodels.TimeDisplay, len(runs))
	for _, run := range runs {
		latest[identity.SourceKey(run.SourceKind, run.SourceName)] = relativeWithTitleDisplay(now, run.LastSuccessAt, "Never", "")
	}
	cards := make([]viewmodels.GlobalViewAppCard, 0, len(states))
	for _, state := range states {
		card := h.buildGlobalViewCard(state)
		if card.IsActive {
			card.LastSync = latest[identity.SourceKey(configstore.NormalizeSourceKind(card.Kind), state.SourceName)]
			if card.LastSync.Label == "" {
				card.LastSync.Label = "Never"
			}
		} else if !layout.IsAdmin {
			card.PrimaryHref = ""
		} else if state.ConfigError != "" {
			card.PrimaryHref = "/settings/connectors"
			card.PrimaryLabel = "Check settings"
		}
		cards = append(cards, card)
	}

	data := viewmodels.GlobalViewData{
		Layout: layout,
		Cards:  cards,
	}

	return h.RenderComponent(c, views.GlobalViewPage(data))
}

func (h *Handlers) buildGlobalViewCard(state registry.ConnectorState) viewmodels.GlobalViewAppCard {
	def := state.Definition
	presenter := connectorui.NewStatePresenter(state)

	active := state.Configured && state.Enabled && strings.TrimSpace(state.ConfigError) == ""

	return viewmodels.GlobalViewAppCard{
		Kind:           def.Kind(),
		Name:           def.DisplayName(),
		Subtitle:       presenter.Subtitle(),
		StatusLabel:    state.StatusLabel(),
		StatusClass:    presenter.StatusClass(),
		IsActive:       active,
		Coverage:       presenter.Coverage(),
		PrimaryHref:    presenter.PrimaryHref(),
		PrimaryLabel:   presenter.PrimaryLabel(),
		SecondaryHref:  presenter.SecondaryHref(),
		SecondaryLabel: presenter.SecondaryLabel(),
	}
}
