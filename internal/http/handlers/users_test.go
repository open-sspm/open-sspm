package handlers

import (
	"testing"

	"github.com/open-sspm/open-sspm/internal/db/gen"
)

func TestOktaGroupBadgesFromEntitlementsUsesGenericMemberships(t *testing.T) {
	t.Parallel()

	entitlements := []gen.ListEntitlementsForAccountIDsRow{
		{
			Kind:     "group_membership",
			Resource: "group:00g-eng",
			RawJson:  []byte(`{"attributes":{"target":{"external_id":"00g-eng","display_name":"Engineering"}}}`),
		},
		{
			Kind:     "application_assignment",
			Resource: "0oa-payroll",
		},
		{
			Kind:     "group_membership",
			Resource: "group:00g-it",
		},
	}

	badges, names := oktaGroupBadgesFromEntitlements(entitlements)
	if len(badges) != 2 {
		t.Fatalf("badges len = %d, want 2: %+v", len(badges), badges)
	}
	if badges[0].Name != "00g-it" || badges[0].ExternalID != "00g-it" {
		t.Fatalf("first badge = %+v, want 00g-it/00g-it", badges[0])
	}
	if badges[1].Name != "Engineering" || badges[1].ExternalID != "00g-eng" {
		t.Fatalf("second badge = %+v, want Engineering/00g-eng", badges[1])
	}
	if names["00g-eng"] != "Engineering" || names["00g-it"] != "00g-it" {
		t.Fatalf("names = %+v, want generic group membership names", names)
	}
}
