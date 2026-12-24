package handlers

import (
	"context"
	"sort"
	"strings"
	"time"

	"github.com/labstack/echo/v5"
	"github.com/open-sspm/open-sspm/internal/db/gen"
	"github.com/open-sspm/open-sspm/internal/http/viewmodels"
	"github.com/open-sspm/open-sspm/internal/http/views"
	"golang.org/x/sync/errgroup"
)

// HandleDashboard renders the dashboard page.
func (h *Handlers) HandleDashboard(c *echo.Context) error {
	addVary(c, "HX-Request", "HX-Target")

	ctx := c.Request().Context()
	isPartial := isHX(c) && isHXTarget(c, "dashboard-content")
	layout, stateView, err := h.inventoryLayout(ctx, c, "Posture", isPartial)
	if err != nil {
		return h.RenderError(c, err)
	}

	var (
		identityCount            int64
		suspendedHumanIdentities int64
		discoveryAppCount        int64
		unreviewedDiscoveryApps  int64
		appAssetCount            int64
		credentialsAttention     viewmodels.DashboardCredentialsAttention
		connectorHealth          viewmodels.ConnectorHealthViewData
		rulesetSummaries         []gen.ListFindingRulesetSummariesRow
	)

	g, gctx := errgroup.WithContext(ctx)

	g.Go(func() error {
		total, suspended, err := h.dashboardIdentitySummary(gctx, stateView)
		if err != nil {
			return err
		}
		identityCount = total
		suspendedHumanIdentities = suspended
		return nil
	})
	g.Go(func() error {
		total, unreviewed, err := h.dashboardDiscoverySummary(gctx)
		if err != nil {
			return err
		}
		discoveryAppCount = total
		unreviewedDiscoveryApps = unreviewed
		return nil
	})
	g.Go(func() error {
		count, err := h.dashboardAppAssetCount(gctx, stateView)
		if err != nil {
			return err
		}
		appAssetCount = count
		return nil
	})
	g.Go(func() error {
		att, err := h.dashboardCredentialsAttention(gctx, stateView)
		if err != nil {
			return err
		}
		credentialsAttention = att
		return nil
	})
	g.Go(func() error {
		health, err := buildConnectorHealthViewData(h.Cfg, h.Q, gctx, stateView.States(), h.Syncer != nil)
		if err != nil {
			return err
		}
		connectorHealth = health
		return nil
	})
	g.Go(func() error {
		rows, err := h.Q.ListFindingRulesetSummaries(gctx)
		if err != nil {
			return err
		}
		rulesetSummaries = rows
		return nil
	})

	if err := g.Wait(); err != nil {
		return h.RenderError(c, err)
	}

	frameworkPosture := make([]viewmodels.DashboardFrameworkPostureItem, 0, len(rulesetSummaries))
	findingSeverity := viewmodels.DashboardFindingSeverity{}
	for _, row := range rulesetSummaries {
		findingSeverity.Evaluated += row.EvaluatedRules
		findingSeverity.Open += row.OpenFail
		findingSeverity.Critical += row.CriticalFail
		findingSeverity.High += row.HighFail
		findingSeverity.Medium += row.MediumFail
		findingSeverity.Low += row.LowFail
		findingSeverity.Informational += row.InfoFail

		if row.TotalRules == 0 || row.EvaluatedRules == 0 {
			continue
		}

		key := strings.TrimSpace(row.RulesetKey)
		name := strings.TrimSpace(row.RulesetName)
		if name == "" {
			name = key
		}

		frameworkPosture = append(frameworkPosture, viewmodels.DashboardFrameworkPostureItem{
			Key:         key,
			Name:        name,
			PassedCount: row.PassedRules,
			TotalCount:  row.TotalRules,
			PassPercent: dashboardPercent(row.PassedRules, row.TotalRules),
			BadgeLabel:  dashboardFrameworkBadgeLabel(name),
			Href:        "/findings/rulesets/" + key,
		})
	}

	sort.SliceStable(frameworkPosture, func(i, j int) bool {
		if frameworkPosture[i].PassPercent != frameworkPosture[j].PassPercent {
			return frameworkPosture[i].PassPercent < frameworkPosture[j].PassPercent
		}
		if frameworkPosture[i].TotalCount != frameworkPosture[j].TotalCount {
			return frameworkPosture[i].TotalCount > frameworkPosture[j].TotalCount
		}
		return frameworkPosture[i].Name < frameworkPosture[j].Name
	})
	if len(frameworkPosture) > 5 {
		frameworkPosture = frameworkPosture[:5]
	}

	data := viewmodels.DashboardViewData{
		Layout:                     layout,
		IdentityCount:              identityCount,
		IdentityAvailable:          len(availableIdentitySourcePairs(stateView)) > 0,
		ProgrammaticAvailable:      len(availableProgrammaticSources(stateView)) > 0,
		DiscoveryAvailable:         discoveryAppCount > 0 || len(discoverySourceOptions(stateView)) > 0,
		EnabledConnectorCount:      connectorHealth.EnabledCount,
		DiscoveryAppCount:          discoveryAppCount,
		AppAssetCount:              appAssetCount,
		CredentialsAttention:       credentialsAttention,
		UnreviewedDiscoveryApps:    unreviewedDiscoveryApps,
		SuspendedHumanIdentities:   suspendedHumanIdentities,
		ConnectorsNeedingAttention: int64(connectorHealth.NeedsAttentionCount),
		FindingSeverity:            findingSeverity,
		FrameworkPosture:           frameworkPosture,
	}

	if isPartial {
		return h.RenderComponent(c, views.DashboardContent(data))
	}
	return h.RenderComponent(c, views.DashboardPage(data))
}

func dashboardAccumulateFindingSeverity(summary *viewmodels.DashboardFindingSeverity, rows []gen.ListFindingRulesetCurrentByRulesetKeyRow) {
	for _, row := range rows {
		if !row.CurrentEvaluatedAt.Valid {
			continue
		}
		summary.Evaluated++
		if strings.TrimSpace(row.CurrentStatus) != "fail" {
			continue
		}
		summary.Open++
		switch strings.ToUpper(strings.TrimSpace(row.Severity)) {
		case "CRITICAL", "CAT I", "CAT 1":
			summary.Critical++
		case "HIGH", "CAT II", "CAT 2":
			summary.High++
		case "MEDIUM", "CAT III", "CAT 3":
			summary.Medium++
		case "LOW":
			summary.Low++
		default:
			summary.Informational++
		}
	}
}

func (h *Handlers) dashboardIdentitySummary(ctx context.Context, stateView connectorStateView) (int64, int64, error) {
	sourcePairs := availableIdentitySourcePairs(stateView)
	if len(sourcePairs) == 0 {
		return 0, 0, nil
	}

	configuredKinds, configuredNames := identityConfiguredSourcePairs(sourcePairs)
	summary, err := h.Q.SummarizeIdentitiesForDashboard(ctx, gen.SummarizeIdentitiesForDashboardParams{
		ConfiguredSourceKinds: configuredKinds,
		ConfiguredSourceNames: configuredNames,
	})
	if err != nil {
		return 0, 0, err
	}
	return summary.TotalCount, summary.SuspendedHumanCount, nil
}

// Discovery and its dashboard link both use the persisted, configured source scope.
func (h *Handlers) dashboardDiscoverySummary(ctx context.Context) (int64, int64, error) {
	summary, err := h.Q.SummarizeDiscoveryAppsForDashboard(ctx)
	if err != nil {
		return 0, 0, err
	}
	return summary.TotalCount, summary.UnreviewedCount, nil
}

func (h *Handlers) dashboardCredentialsAttention(ctx context.Context, stateView connectorStateView) (viewmodels.DashboardCredentialsAttention, error) {
	sources := availableProgrammaticSources(stateView)
	if len(sources) == 0 {
		return viewmodels.DashboardCredentialsAttention{}, nil
	}
	kinds, names := programmaticConfiguredSourcePairs(sources)
	summary, err := h.Q.SummarizeCredentialsBySourcesAndQuery(ctx, gen.SummarizeCredentialsBySourcesAndQueryParams{
		ConfiguredSourceKinds: kinds,
		ConfiguredSourceNames: names,
		EvaluatedAt:           pgTimestamptz(time.Now().UTC()),
	})
	if err != nil {
		return viewmodels.DashboardCredentialsAttention{}, err
	}

	return viewmodels.DashboardCredentialsAttention{
		Total:    summary.Critical + summary.High,
		Critical: summary.Critical,
		High:     summary.High,
	}, nil
}

func (h *Handlers) dashboardAppAssetCount(ctx context.Context, stateView connectorStateView) (int64, error) {
	sourcePairs := availableProgrammaticSources(stateView)
	if len(sourcePairs) == 0 {
		return 0, nil
	}

	configuredKinds, configuredNames := programmaticConfiguredSourcePairs(sourcePairs)
	return h.Q.CountAppAssetsBySourcesAndQueryAndKind(ctx, gen.CountAppAssetsBySourcesAndQueryAndKindParams{
		ConfiguredSourceKinds: configuredKinds,
		ConfiguredSourceNames: configuredNames,
	})
}

func dashboardFrameworkBadgeLabel(name string) string {
	name = strings.TrimSpace(name)
	if name == "" {
		return "FW"
	}

	upper := strings.ToUpper(name)
	if strings.HasPrefix(upper, "CIS") {
		return "CIS"
	}

	parts := strings.Fields(upper)
	if len(parts) >= 2 {
		return safePrefix(parts[0], 1) + safePrefix(parts[1], 1)
	}
	if len(parts) == 1 {
		return safePrefix(parts[0], 2)
	}
	return "FW"
}

func safePrefix(s string, n int) string {
	if n <= 0 {
		return ""
	}
	r := []rune(strings.TrimSpace(s))
	if len(r) == 0 {
		return ""
	}
	if len(r) < n {
		n = len(r)
	}
	return string(r[:n])
}

func dashboardPercent(numerator, denominator int64) int {
	if denominator <= 0 || numerator <= 0 {
		return 0
	}
	percent := int((numerator * 100) / denominator)
	if percent > 100 {
		return 100
	}
	return percent
}

// HandleHealthz returns a simple health check response.
func (h *Handlers) HandleHealthz(c *echo.Context) error {
	return c.String(200, "ok")
}
