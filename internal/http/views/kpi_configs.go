package views

import (
	"github.com/open-sspm/open-sspm/internal/http/viewmodels"
)

// DashboardAttentionCards turns the dashboard's cross-product action queues
// into ordinary deep links. The destination pages own filtering and remain
// usable without HTMX.
func DashboardAttentionCards(data viewmodels.DashboardViewData) []KPICard {
	credentials := data.CredentialsAttention
	connectors := data.ConnectorsNeedingAttention

	connectorCaption := "enabled connectors need attention"
	if data.EnabledConnectorCount == 0 {
		connectorCaption = "no enabled connectors"
	} else if connectors == 1 {
		connectorCaption = "enabled connector needs attention"
	} else if n := int64(len(data.Layout.UnreadableConnectors)); connectors == 0 && n > 0 {
		connectorCaption = "sync issues · " + FormatInt64(n) + " unreadable " + Pluralize(n, "configuration", "configurations")
	} else if connectors == 0 {
		connectorCaption = "all enabled connectors healthy"
	}
	health := KPICard{
		Label: "Connector health", Metric: FormatInt64(connectors),
		MetricTone: kpiToneFromCount(connectors, "danger"), Caption: connectorCaption,
	}
	if data.Layout.IsAdmin {
		health.Href = "/settings/connector-health"
	}

	return []KPICard{
		{
			Label:      "Critical or high credentials",
			Metric:     dashboardCount(credentials.Total, data.ProgrammaticAvailable),
			MetricTone: kpiToneFromCount(credentials.Total, "danger"),
			Breakdown: []KPIBreakdownSegment{
				{Label: "critical", Count: credentials.Critical, Tone: "critical"},
				{Label: "high", Count: credentials.High, Tone: "warn"},
			},
			Href: "/credentials?risk_level=critical%2Chigh",
		},
		{
			Label:      "Unreviewed apps",
			Metric:     dashboardCount(data.UnreviewedDiscoveryApps, data.DiscoveryAvailable),
			MetricTone: kpiToneFromCount(data.UnreviewedDiscoveryApps, "warn"),
			Href:       "/discovery/apps?review_state=unreviewed",
		},
		{
			Label:      "Suspended people",
			Metric:     dashboardCount(data.SuspendedHumanIdentities, data.IdentityAvailable),
			MetricTone: kpiToneFromCount(data.SuspendedHumanIdentities, "warn"),
			Href:       "/identities?identity_type=human&status=suspended",
		},
		health,
	}
}

func dashboardCount(count int64, available bool) string {
	if !available {
		return "Unavailable"
	}
	return FormatInt64(count)
}

func kpiToneFromCount(count int64, tone string) string {
	if count <= 0 {
		return ""
	}
	return tone
}
