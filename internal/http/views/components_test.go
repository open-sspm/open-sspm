package views

import (
	"bytes"
	"context"
	"strings"
	"testing"
)

func TestPageHeaderWithoutDescriptionCollapsesWhenEmpty(t *testing.T) {
	t.Parallel()

	var body bytes.Buffer
	if err := PageHeader("").Render(context.Background(), &body); err != nil {
		t.Fatalf("render page header: %v", err)
	}

	html := body.String()
	if !strings.Contains(html, "empty:hidden") {
		t.Fatalf("empty page header should render a collapsible action row: %s", html)
	}
	if strings.Contains(html, "md:flex-row") {
		t.Fatalf("empty page header should not render the outer spacing wrapper: %s", html)
	}
}

func TestKPIStripUsesAriaCurrentAndOmitsLeadingBreakdownSeparator(t *testing.T) {
	t.Parallel()

	var body bytes.Buffer
	err := KPIStrip([]KPICard{
		{
			Label:  "Needs action",
			Metric: "5",
			Href:   "/credentials?risk_level=critical%2Chigh",
			Active: true,
			Breakdown: []KPIBreakdownSegment{
				{Label: "critical", Count: 0, Tone: "critical"},
				{Label: "high", Count: 2, Tone: "warn"},
				{Label: "warning", Count: 3, Tone: "neutral"},
			},
		},
		{
			Label:  "In scope",
			Metric: "12",
			Href:   "/credentials",
			Active: false,
		},
	}).Render(context.Background(), &body)
	if err != nil {
		t.Fatalf("render KPIStrip: %v", err)
	}

	html := body.String()
	if strings.Contains(html, "aria-pressed=") {
		t.Fatalf("KPI card link should not emit invalid aria-pressed attribute: %s", html)
	}
	if got := strings.Count(html, `aria-current="true"`); got != 1 {
		t.Fatalf("aria-current=\"true\" count = %d, want 1 (active card only): %s", got, html)
	}
	if strings.Contains(html, `aria-current=""`) {
		t.Fatalf("inactive KPI card should omit aria-current: %s", html)
	}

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
