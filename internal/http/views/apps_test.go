package views

import (
	"bytes"
	"context"
	"strings"
	"testing"

	"github.com/open-sspm/open-sspm/internal/http/viewmodels"
)

func TestAppRowMobileExposesSuggestedMappingAction(t *testing.T) {
	t.Parallel()

	var body bytes.Buffer
	app := viewmodels.AppListItem{
		Label:         "GitHub Enterprise",
		SourceName:    "okta-main",
		ExternalID:    "app-42",
		SuggestedKind: "github",
	}
	if err := AppRowMobile(app, true, "csrf-token", false).Render(context.Background(), &body); err != nil {
		t.Fatalf("render mobile app row: %v", err)
	}

	html := body.String()
	for _, want := range []string{
		`action="/assigned-apps/map"`,
		`aria-label="Map GitHub for GitHub Enterprise"`,
		`name="okta_app_external_id" value="app-42"`,
	} {
		if !strings.Contains(html, want) {
			t.Fatalf("mobile app row missing mapping action %q: %s", want, html)
		}
	}
}

func TestAppRowMobileHidesSuggestedMappingActionFromNonAdmins(t *testing.T) {
	t.Parallel()

	var body bytes.Buffer
	app := viewmodels.AppListItem{Label: "GitHub", SuggestedKind: "github"}
	if err := AppRowMobile(app, false, "csrf-token", false).Render(context.Background(), &body); err != nil {
		t.Fatalf("render mobile app row: %v", err)
	}

	if strings.Contains(body.String(), `action="/assigned-apps/map"`) {
		t.Fatalf("non-admin mobile app row should not expose mapping action: %s", body.String())
	}
}

func TestAppRowMobileRendersStatusOnlyWhenShowStatusIsTrue(t *testing.T) {
	t.Parallel()

	app := viewmodels.AppListItem{
		Label:      "Slack",
		SourceName: "okta-main",
		ExternalID: "app-7",
		Status:     "INACTIVE",
	}

	var withStatus bytes.Buffer
	if err := AppRowMobile(app, false, "csrf-token", true).Render(context.Background(), &withStatus); err != nil {
		t.Fatalf("render mobile app row with status: %v", err)
	}
	if !strings.Contains(withStatus.String(), "Inactive") {
		t.Fatalf("mobile app row with showStatus=true should render humanized status: %s", withStatus.String())
	}

	var withoutStatus bytes.Buffer
	if err := AppRowMobile(app, false, "csrf-token", false).Render(context.Background(), &withoutStatus); err != nil {
		t.Fatalf("render mobile app row without status: %v", err)
	}
	if strings.Contains(withoutStatus.String(), "Inactive") {
		t.Fatalf("mobile app row with showStatus=false should hide status: %s", withoutStatus.String())
	}
}
