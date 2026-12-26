package views

import (
	"bytes"
	"context"
	"strings"
	"testing"
)

func TestKPICardOmitsLeadingBreakdownSeparator(t *testing.T) {
	t.Parallel()

	var body bytes.Buffer
	err := kpiCard(KPICard{
		Label:  "Needs action",
		Metric: "5",
		Href:   "/credentials?risk_level=critical%2Chigh",
		Breakdown: []KPIBreakdownSegment{
			{Label: "critical", Count: 0, Tone: "critical"},
			{Label: "high", Count: 2, Tone: "warn"},
			{Label: "warning", Count: 3, Tone: "neutral"},
		},
	}).Render(context.Background(), &body)
	if err != nil {
		t.Fatalf("render kpiCard: %v", err)
	}

	html := body.String()
	legendIdx := strings.Index(html, `class="osspm-kpi-breakdown-legend"`)
	if legendIdx == -1 {
		t.Fatalf("KPI breakdown legend missing: %s", html)
	}
	legend := html[legendIdx:]
	if got := strings.Count(legend, `osspm-kpi-breakdown-legend-sep`); got != 1 {
		t.Fatalf("separator count = %d, want 1 in legend: %s", got, legend)
	}
	firstItem := strings.Index(legend, `osspm-kpi-breakdown-legend-item`)
	firstSep := strings.Index(legend, `osspm-kpi-breakdown-legend-sep`)
	if firstItem == -1 || firstSep == -1 || firstSep < firstItem {
		t.Fatalf("breakdown legend rendered a leading separator before the first item: %s", legend)
	}
}
