package entra

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/open-sspm/open-sspm/internal/connectors/registry"
)

func TestBuildCredentialAuditEventRowsMapsCredentialAuditFields(t *testing.T) {
	t.Parallel()

	rows, err := buildCredentialAuditEventRows([]DirectoryAuditEvent{
		mustParseDirectoryAudit(t, `{
			"id":"event-1",
			"category":"ApplicationManagement",
			"result":"success",
			"activityDisplayName":"Add application password credential",
			"activityDateTime":"2026-02-07T23:00:00Z",
			"initiatedBy":{"user":{"id":"user-1","displayName":"Alice Admin","userPrincipalName":"alice@example.com"}},
			"targetResources":[{"id":"app-1","displayName":"Payroll App","type":"Application","modifiedProperties":[{"displayName":"PasswordCredentials","newValue":"{\"keyId\":\"cred-1\"}"}]}]
		}`),
	})
	if err != nil {
		t.Fatalf("buildCredentialAuditEventRows() error = %v", err)
	}
	if len(rows) != 1 {
		t.Fatalf("len(rows)=%d want 1", len(rows))
	}

	row := rows[0]
	if row.EventExternalID != "event-1" ||
		row.ActorKind != "entra_user" || row.ActorExternalID != "user-1" ||
		row.TargetKind != "entra_application" || row.TargetExternalID != "app-1" ||
		row.CredentialKind != "entra_client_secret" || row.CredentialExternalID != "cred-1" ||
		!row.EventTime.Valid {
		t.Fatalf("unexpected credential audit row: %+v", row)
	}
}

func TestBuildCredentialAuditEventRowsSkipsInvalidOrIrrelevantEvents(t *testing.T) {
	t.Parallel()

	rows, err := buildCredentialAuditEventRows([]DirectoryAuditEvent{
		mustParseDirectoryAudit(t, `{"id":"sign-in-1","category":"SignInLogs","activityDisplayName":"User signed in","activityDateTime":"2026-02-07T23:00:00Z"}`),
		mustParseDirectoryAudit(t, `{"id":"event-2","category":"ApplicationManagement","activityDisplayName":"Add application password credential"}`),
	})
	if err != nil {
		t.Fatalf("buildCredentialAuditEventRows() error = %v", err)
	}
	if len(rows) != 0 {
		t.Fatalf("len(rows)=%d want 0", len(rows))
	}
}

func TestExtractCredentialExternalIDNestedJSON(t *testing.T) {
	t.Parallel()

	got := extractCredentialExternalID(`"{\"keyId\":\"123e4567-e89b-12d3-a456-426614174000\"}"`)
	want := "123e4567-e89b-12d3-a456-426614174000"
	if got != want {
		t.Fatalf("extractCredentialExternalID=%q want %q", got, want)
	}
}

func TestGraphObservedAtOrNowUsesValidity(t *testing.T) {
	t.Parallel()

	fallback := time.Date(2026, 2, 8, 12, 34, 56, 0, time.UTC)

	if invalid := graphObservedAtOrNow("not-a-time", fallback); !invalid.Equal(fallback) {
		t.Fatalf("invalid timestamp fallback = %s want %s", invalid.Format(time.RFC3339Nano), fallback.Format(time.RFC3339Nano))
	}
	if zero := graphObservedAtOrNow("0001-01-01T00:00:00Z", fallback); !zero.IsZero() {
		t.Fatalf("valid zero timestamp parsed as %s, expected zero value", zero.Format(time.RFC3339Nano))
	}
	want := time.Date(2026, 2, 8, 11, 22, 33, 0, time.UTC)
	if valid := graphObservedAtOrNow("2026-02-08T11:22:33Z", fallback); !valid.Equal(want) {
		t.Fatalf("valid timestamp parsed as %s want %s", valid.Format(time.RFC3339Nano), want.Format(time.RFC3339Nano))
	}
}

func TestBuildOwnerRowsPrefixesServicePrincipalOwnerExternalID(t *testing.T) {
	t.Parallel()

	rows, err := buildOwnerRows("entra_application", "app-1", []DirectoryOwner{
		mustParseDirectoryOwner(t, `{"id":"owner-sp-1","@odata.type":"#microsoft.graph.servicePrincipal","displayName":"Owner Service Principal","appId":"owner-client-app"}`),
	})
	if err != nil {
		t.Fatalf("buildOwnerRows() error = %v", err)
	}
	if len(rows) != 1 || rows[0].OwnerExternalID != entraServicePrincipalExternalID("owner-sp-1") {
		t.Fatalf("unexpected owner rows: %+v", rows)
	}
}

type stubEntraClient struct {
	assignmentsBySP            map[string][]ServicePrincipalAppRoleAssignment
	groupMembersByID           map[string][]User
	transitiveGroupMembersByID map[string][]User
	directoryRoles             []DirectoryRole
	directoryRoleAssignments   []DirectoryRoleAssignment
	lookupUsersByIDs           func(context.Context, []string) ([]User, error)
}

func (s stubEntraClient) ListApplications(context.Context) ([]Application, error) {
	panic("unexpected call")
}

func (s stubEntraClient) ListServicePrincipals(context.Context) ([]ServicePrincipal, error) {
	panic("unexpected call")
}

func (s stubEntraClient) ListServicePrincipalAssignedTo(_ context.Context, servicePrincipalID string) ([]ServicePrincipalAppRoleAssignment, error) {
	return s.assignmentsBySP[servicePrincipalID], nil
}

func (s stubEntraClient) ListDirectoryAudits(context.Context, *time.Time) ([]DirectoryAuditEvent, error) {
	panic("unexpected call")
}

func (s stubEntraClient) ListDirectoryRoles(context.Context) ([]DirectoryRole, error) {
	return s.directoryRoles, nil
}

func (s stubEntraClient) ListDirectoryRoleAssignments(context.Context) ([]DirectoryRoleAssignment, error) {
	return s.directoryRoleAssignments, nil
}

func (s stubEntraClient) ListGroupUserMembers(_ context.Context, groupID string) ([]User, error) {
	return s.groupMembersByID[groupID], nil
}

func (s stubEntraClient) ListGroupTransitiveUserMembers(_ context.Context, groupID string) ([]User, error) {
	if s.transitiveGroupMembersByID != nil {
		return s.transitiveGroupMembersByID[groupID], nil
	}
	return s.groupMembersByID[groupID], nil
}

func (s stubEntraClient) ListApplicationOwners(context.Context, string) ([]DirectoryOwner, error) {
	panic("unexpected call")
}

func (s stubEntraClient) ListServicePrincipalOwners(context.Context, string) ([]DirectoryOwner, error) {
	panic("unexpected call")
}

func (s stubEntraClient) ListSignIns(context.Context, *time.Time) ([]SignInEvent, error) {
	panic("unexpected call")
}

func (s stubEntraClient) ListOAuth2PermissionGrants(context.Context) ([]OAuth2PermissionGrant, error) {
	panic("unexpected call")
}

func (s stubEntraClient) LookupUsersByIDs(ctx context.Context, ids []string) ([]User, error) {
	if s.lookupUsersByIDs == nil {
		panic("unexpected call")
	}
	return s.lookupUsersByIDs(ctx, ids)
}

func TestResolveGrantActorsReturnsDistinctResolvedUsers(t *testing.T) {
	t.Parallel()

	var gotIDs []string
	integration := &EntraIntegration{
		client: stubEntraClient{
			lookupUsersByIDs: func(_ context.Context, ids []string) ([]User, error) {
				gotIDs = append(gotIDs, ids...)
				return []User{mustParseUser(t, `{"id":"user-1","displayName":"Alice"}`)}, nil
			},
		},
	}

	var events []registry.Event
	users := integration.resolveGrantActors(context.Background(), func(event registry.Event) {
		events = append(events, event)
	}, []OAuth2PermissionGrant{
		mustParseGrant(t, `{"id":"grant-1","principalId":" user-1 "}`),
		mustParseGrant(t, `{"id":"grant-2","principalId":""}`),
		mustParseGrant(t, `{"id":"grant-3","principalId":"user-2"}`),
		mustParseGrant(t, `{"id":"grant-4","principalId":"user-1"}`),
	})

	if len(gotIDs) != 2 || gotIDs[0] != "user-1" || gotIDs[1] != "user-2" {
		t.Fatalf("gotIDs=%v want [user-1 user-2]", gotIDs)
	}
	if len(users) != 1 || entityID(users[0]) != "user-1" {
		t.Fatalf("users=%v want [{ID:user-1}]", users)
	}
	if len(events) != 2 ||
		events[0].Stage != "resolve-grant-actors" || !strings.Contains(events[0].Message, "resolving 2 Entra grant actors") ||
		events[1].Stage != "resolve-grant-actors" || !strings.Contains(events[1].Message, "resolved 1 Entra grant actors") || events[1].Err != nil {
		t.Fatalf("unexpected events: %+v", events)
	}
}

func TestResolveGrantActorsLookupFailureIsNonFatal(t *testing.T) {
	t.Parallel()

	lookupErr := errors.New("graph api failed")
	integration := &EntraIntegration{
		client: stubEntraClient{
			lookupUsersByIDs: func(_ context.Context, ids []string) ([]User, error) {
				if len(ids) != 1 || ids[0] != "user-1" {
					t.Fatalf("ids=%v want [user-1]", ids)
				}
				return nil, lookupErr
			},
		},
	}

	var events []registry.Event
	users := integration.resolveGrantActors(context.Background(), func(event registry.Event) {
		events = append(events, event)
	}, []OAuth2PermissionGrant{mustParseGrant(t, `{"id":"grant-1","principalId":"user-1"}`)})

	if users != nil {
		t.Fatalf("users=%v want nil", users)
	}
	if len(events) != 2 || events[1].Stage != "resolve-grant-actors" || !errors.Is(events[1].Err, lookupErr) ||
		!strings.Contains(events[1].Message, "skipping grant actor enrichment") {
		t.Fatalf("unexpected events: %+v", events)
	}
}
