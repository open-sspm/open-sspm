package viewmodels

import "testing"

func TestBuildIdentityShowHref(t *testing.T) {
	t.Parallel()

	if got := BuildIdentityShowHref("/identities/42", IdentityShowQuery{
		AccountSort: IdentityLinkedAccountSortGrants,
	}); got != "/identities/42" {
		t.Fatalf("default href = %q, want base path", got)
	}

	got := BuildIdentityShowHref("/identities/42", IdentityShowQuery{
		AccountQuery:       "alice@example.com",
		EntitlementQuery:   "admin role",
		AccountSort:        IdentityLinkedAccountSortActivity,
		EntitlementAdmin:   true,
		EntitlementDormant: true,
		EntitlementSource:  "entra",
	})
	want := "/identities/42?account_q=alice%40example.com&account_sort=activity&admin=1&dormant=1&entitlement_q=admin+role&source_kind=entra"
	if got != want {
		t.Fatalf("filtered href = %q, want %q", got, want)
	}
}
