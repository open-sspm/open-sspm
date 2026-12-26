package handlers

import (
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/open-sspm/open-sspm/internal/connectors/configstore"
	"github.com/open-sspm/open-sspm/internal/connectors/registry"
	"github.com/open-sspm/open-sspm/internal/db/gen"
)

func TestIdentityEntitlementDormancyUsesAccountLastLogin(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 5, 16, 12, 0, 0, 0, time.UTC)
	tests := []struct {
		name             string
		accountLastLogin pgtype.Timestamptz
		entObservedAt    pgtype.Timestamptz
		wantDormant      bool
	}{
		{
			name:             "stale account is dormant even when grant was synced recently",
			accountLastLogin: validTimestamptz(now.Add(-61 * 24 * time.Hour)),
			entObservedAt:    validTimestamptz(now.Add(-1 * time.Hour)),
			wantDormant:      true,
		},
		{
			name:             "recent account is active even when grant sync timestamp is old",
			accountLastLogin: validTimestamptz(now.Add(-24 * time.Hour)),
			entObservedAt:    validTimestamptz(now.Add(-90 * 24 * time.Hour)),
			wantDormant:      false,
		},
		{
			name:             "missing account activity is not treated as dormant",
			accountLastLogin: pgtype.Timestamptz{},
			entObservedAt:    validTimestamptz(now.Add(-90 * 24 * time.Hour)),
			wantDormant:      false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			account := gen.Account{
				ID:          42,
				SourceKind:  "github",
				SourceName:  "acme",
				ExternalID:  "github-user-1",
				LastLoginAt: tt.accountLastLogin,
			}
			entitlement := gen.ListEntitlementsForAccountIDsRow{
				AccountID:      account.ID,
				Kind:           "github_team_repo_permission",
				Resource:       "github_repo:acme/private-repo",
				Permission:     "read",
				LastObservedAt: tt.entObservedAt,
			}

			view := identityEntitlementView(account, entitlement, now, connectorStateView{})
			if view.Dormant != tt.wantDormant {
				t.Fatalf("Dormant = %v, want %v", view.Dormant, tt.wantDormant)
			}
			if got, want := view.AccountActivityUnix, timestamptzUnix(tt.accountLastLogin); got != want {
				t.Fatalf("AccountActivityUnix = %d, want account last-login unix %d", got, want)
			}
		})
	}
}

func validTimestamptz(t time.Time) pgtype.Timestamptz {
	return pgtype.Timestamptz{Time: t, Valid: true}
}

func TestMaxIdentityActivityIgnoresSyncObservation(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 5, 16, 12, 0, 0, 0, time.UTC)
	accounts := []gen.Account{
		{
			ID:             1,
			LastObservedAt: validTimestamptz(now.Add(-1 * time.Hour)),
		},
		{
			ID:          2,
			LastLoginAt: validTimestamptz(now.Add(-3 * 24 * time.Hour)),
		},
	}

	got := maxIdentityActivity(accounts)
	if !got.Valid {
		t.Fatal("maxIdentityActivity() returned invalid timestamp")
	}
	if want := accounts[1].LastLoginAt.Time; !got.Time.Equal(want) {
		t.Fatalf("maxIdentityActivity() = %s, want last login %s", got.Time, want)
	}

	got = maxIdentityActivity([]gen.Account{{ID: 3, LastObservedAt: validTimestamptz(now)}})
	if got.Valid {
		t.Fatalf("maxIdentityActivity() should ignore sync-only observation, got %s", got.Time)
	}
}

func TestLinkedAccountDetailHrefScopesOktaLinks(t *testing.T) {
	t.Parallel()

	oktaDef := commandSearchTestDefinition{kind: configstore.KindOkta, displayName: "Okta", role: registry.RoleIdP}
	enabledView := newConnectorStateView([]registry.ConnectorState{{
		Definition: oktaDef,
		Configured: true,
		Enabled:    true,
		SourceName: "acme.okta.com",
	}})
	disabledView := newConnectorStateView([]registry.ConnectorState{{
		Definition: oktaDef,
		Configured: true,
		Enabled:    false,
		SourceName: "acme.okta.com",
	}})

	activeUser := gen.Account{ID: 7, SourceKind: "okta", SourceName: "acme.okta.com", EntityCategory: registry.EntityCategoryUser}
	if got := linkedAccountDetailHref(activeUser, enabledView); got != "/accounts/okta/7" {
		t.Fatalf("active Okta user href = %q, want /accounts/okta/7", got)
	}
	if got := linkedAccountDetailHref(activeUser, disabledView); got != "" {
		t.Fatalf("disabled Okta user href = %q, want empty", got)
	}
	retiredUser := gen.Account{ID: 8, SourceKind: "okta", SourceName: "retired.okta.com", EntityCategory: registry.EntityCategoryUser}
	if got := linkedAccountDetailHref(retiredUser, enabledView); got != "" {
		t.Fatalf("retired Okta user href = %q, want empty", got)
	}
	groupAcct := gen.Account{ID: 9, SourceKind: "okta", SourceName: "acme.okta.com", EntityCategory: registry.EntityCategoryGroup}
	if got := linkedAccountDetailHref(groupAcct, enabledView); got != "" {
		t.Fatalf("Okta group href = %q, want empty", got)
	}
}
