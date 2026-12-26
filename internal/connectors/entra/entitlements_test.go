package entra

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/open-sspm/open-sspm/internal/connectors/registry"
)

const (
	appRoleSPID                       = "11111111-1111-1111-1111-111111111111"
	appRoleUser1ID                    = "22222222-2222-2222-2222-222222222222"
	appRoleUser2ID                    = "33333333-3333-3333-3333-333333333333"
	appRoleUser3ID                    = "44444444-4444-4444-4444-444444444444"
	appRoleGroup1                     = "55555555-5555-5555-5555-555555555555"
	appRoleGroup2                     = "66666666-6666-6666-6666-666666666666"
	appRoleID                         = "77777777-7777-7777-7777-777777777777"
	appRoleAssigneeServicePrincipalID = "88888888-8888-8888-8888-888888888888"
)

func TestCollectEntraAppRoleEntitlementsBuildsEffectiveUserAccess(t *testing.T) {
	t.Parallel()

	integration := &EntraIntegration{
		client: stubEntraClient{
			assignmentsBySP: map[string][]ServicePrincipalAppRoleAssignment{
				appRoleSPID: {
					mustParseAppRoleAssignment(t, `{"id":"assign-1","principalId":"`+appRoleUser1ID+`","principalType":"User","resourceId":"`+appRoleSPID+`","resourceDisplayName":"Zendesk","appRoleId":"`+appRoleID+`"}`),
					mustParseAppRoleAssignment(t, `{"id":"assign-2","principalId":"`+appRoleGroup1+`","principalType":"Group","principalDisplayName":"Engineering","resourceId":"`+appRoleSPID+`","resourceDisplayName":"Zendesk","appRoleId":"`+appRoleID+`"}`),
					mustParseAppRoleAssignment(t, `{"id":"assign-3","principalId":"`+appRoleGroup2+`","principalType":"Group","principalDisplayName":"Security","resourceId":"`+appRoleSPID+`","resourceDisplayName":"Zendesk","appRoleId":"`+appRoleID+`"}`),
					mustParseAppRoleAssignment(t, `{"id":"assign-4","principalId":"`+appRoleUser2ID+`","principalType":"User","resourceId":"`+appRoleSPID+`","resourceDisplayName":"Zendesk","appRoleId":"`+entraDefaultAppRoleID+`"}`),
					mustParseAppRoleAssignment(t, `{"id":"assign-5","principalId":"`+appRoleAssigneeServicePrincipalID+`","principalType":"ServicePrincipal","resourceId":"`+appRoleSPID+`","resourceDisplayName":"Zendesk","appRoleId":"`+appRoleID+`"}`),
				},
			},
			groupMembersByID: map[string][]User{
				appRoleGroup1: {
					mustParseUser(t, `{"id":"`+appRoleUser1ID+`"}`),
					mustParseUser(t, `{"id":"`+appRoleUser3ID+`"}`),
				},
				appRoleGroup2: {
					mustParseUser(t, `{"id":"`+appRoleUser1ID+`"}`),
				},
			},
		},
	}

	rows, err := integration.collectEntraAppRoleEntitlements(context.Background(), func(registry.Event) {}, []ServicePrincipal{
		mustParseServicePrincipal(t, `{"id":"`+appRoleSPID+`","displayName":"Zendesk","appRoles":[{"id":"`+appRoleID+`","displayName":"Agent","value":"agent"}]}`),
	})
	if err != nil {
		t.Fatalf("collectEntraAppRoleEntitlements() error = %v", err)
	}
	if len(rows) != 4 {
		t.Fatalf("len(rows)=%d want 4", len(rows))
	}

	byAccount := make(map[string]registry.EntitlementRow, len(rows))
	for _, row := range rows {
		byAccount[row.AccountExternalID+"|"+row.Permission] = row
	}

	type appRolePayload struct {
		ServicePrincipalName string               `json:"service_principal_name"`
		RoleName             string               `json:"role_name"`
		AppRoleID            string               `json:"app_role_id"`
		AppRoleValue         string               `json:"app_role_value"`
		AppRoleDisplayName   string               `json:"app_role_display_name"`
		AssignmentSource     string               `json:"assignment_source"`
		GrantingGroups       []entraGrantingGroup `json:"granting_groups"`
	}
	decode := func(row registry.EntitlementRow) appRolePayload {
		t.Helper()
		var p appRolePayload
		if err := json.Unmarshal(row.RawJSON, &p); err != nil {
			t.Fatalf("json.Unmarshal(row.RawJSON): %v", err)
		}
		return p
	}

	direct := byAccount[appRoleUser1ID+"|Agent"]
	if direct.Kind != "entra_app_role" || direct.Resource != "entra_service_principal:"+appRoleSPID {
		t.Fatalf("unexpected direct row: %+v", direct)
	}
	if p := decode(direct); p.AssignmentSource != entraAssignmentSourceDirect || len(p.GrantingGroups) != 2 ||
		p.ServicePrincipalName != "Zendesk" || p.RoleName != "Agent" || p.AppRoleDisplayName != "Agent" || p.AppRoleValue != "agent" {
		t.Fatalf("unexpected direct payload: %+v", p)
	}

	if p := decode(byAccount[appRoleUser3ID+"|Agent"]); p.AssignmentSource != entraAssignmentSourceGroup ||
		len(p.GrantingGroups) != 1 || p.GrantingGroups[0].ID != appRoleGroup1 {
		t.Fatalf("unexpected group grant payload: %+v", p)
	}

	if p := decode(byAccount[appRoleUser2ID+"|Default access"]); p.AppRoleID != entraDefaultAppRoleID || p.AssignmentSource != entraAssignmentSourceDirect {
		t.Fatalf("unexpected default access payload: %+v", p)
	}

	spAssignee := byAccount[entraServicePrincipalExternalID(appRoleAssigneeServicePrincipalID)+"|Agent"]
	if spAssignee.AccountExternalID != entraServicePrincipalExternalID(appRoleAssigneeServicePrincipalID) {
		t.Fatalf("spAssignee.AccountExternalID=%q want %q", spAssignee.AccountExternalID, entraServicePrincipalExternalID(appRoleAssigneeServicePrincipalID))
	}
	if p := decode(spAssignee); p.AssignmentSource != entraAssignmentSourceDirect || len(p.GrantingGroups) != 0 {
		t.Fatalf("unexpected sp assignee payload: %+v", p)
	}
}

func TestCollectEntraAppRoleEntitlementsKeepsDistinctRolesWithSharedName(t *testing.T) {
	t.Parallel()

	const duplicateRoleUserID = "99999999-9999-9999-9999-999999999999"
	const duplicateRoleID1 = "aaaaaaaa-1111-1111-1111-111111111111"
	const duplicateRoleID2 = "bbbbbbbb-2222-2222-2222-222222222222"

	integration := &EntraIntegration{
		client: stubEntraClient{
			assignmentsBySP: map[string][]ServicePrincipalAppRoleAssignment{
				appRoleSPID: {
					mustParseAppRoleAssignment(t, `{"id":"assign-dup-1","principalId":"`+duplicateRoleUserID+`","principalType":"User","resourceId":"`+appRoleSPID+`","resourceDisplayName":"Zendesk","appRoleId":"`+duplicateRoleID1+`"}`),
					mustParseAppRoleAssignment(t, `{"id":"assign-dup-2","principalId":"`+duplicateRoleUserID+`","principalType":"User","resourceId":"`+appRoleSPID+`","resourceDisplayName":"Zendesk","appRoleId":"`+duplicateRoleID2+`"}`),
				},
			},
		},
	}

	rows, err := integration.collectEntraAppRoleEntitlements(context.Background(), func(registry.Event) {}, []ServicePrincipal{
		mustParseServicePrincipal(t, `{"id":"`+appRoleSPID+`","displayName":"Zendesk","appRoles":[{"id":"`+duplicateRoleID1+`","displayName":"Agent","value":"agent"},{"id":"`+duplicateRoleID2+`","displayName":"Agent","value":"agent"}]}`),
	})
	if err != nil {
		t.Fatalf("collectEntraAppRoleEntitlements() error = %v", err)
	}
	if len(rows) != 2 {
		t.Fatalf("len(rows)=%d want 2", len(rows))
	}

	seenPermissions := make(map[string]struct{}, len(rows))
	seenRoleIDs := make(map[string]struct{}, len(rows))
	for _, row := range rows {
		if row.AccountExternalID != duplicateRoleUserID {
			t.Fatalf("row.AccountExternalID=%q want %q", row.AccountExternalID, duplicateRoleUserID)
		}
		seenPermissions[row.Permission] = struct{}{}

		var payload struct {
			RoleName  string `json:"role_name"`
			AppRoleID string `json:"app_role_id"`
		}
		if err := json.Unmarshal(row.RawJSON, &payload); err != nil {
			t.Fatalf("json.Unmarshal(row.RawJSON): %v", err)
		}
		if payload.RoleName != "Agent" {
			t.Fatalf("payload.RoleName=%q want %q", payload.RoleName, "Agent")
		}
		seenRoleIDs[payload.AppRoleID] = struct{}{}
	}

	if len(seenPermissions) != 2 {
		t.Fatalf("len(seenPermissions)=%d want 2", len(seenPermissions))
	}
	if _, ok := seenRoleIDs[duplicateRoleID1]; !ok {
		t.Fatalf("missing app role id %q", duplicateRoleID1)
	}
	if _, ok := seenRoleIDs[duplicateRoleID2]; !ok {
		t.Fatalf("missing app role id %q", duplicateRoleID2)
	}
}

func TestCollectEntraAppRoleEntitlementsSkipsNestedGroupMembers(t *testing.T) {
	t.Parallel()

	integration := &EntraIntegration{
		client: stubEntraClient{
			assignmentsBySP: map[string][]ServicePrincipalAppRoleAssignment{
				appRoleSPID: {
					mustParseAppRoleAssignment(t, `{"id":"assign-nested-1","principalId":"`+appRoleGroup1+`","principalType":"Group","principalDisplayName":"Engineering","resourceId":"`+appRoleSPID+`","resourceDisplayName":"Zendesk","appRoleId":"`+appRoleID+`"}`),
				},
			},
			groupMembersByID: map[string][]User{appRoleGroup1: nil},
			transitiveGroupMembersByID: map[string][]User{
				appRoleGroup1: {mustParseUser(t, `{"id":"`+appRoleUser3ID+`"}`)},
			},
		},
	}

	rows, err := integration.collectEntraAppRoleEntitlements(context.Background(), func(registry.Event) {}, []ServicePrincipal{
		mustParseServicePrincipal(t, `{"id":"`+appRoleSPID+`","displayName":"Zendesk","appRoles":[{"id":"`+appRoleID+`","displayName":"Agent","value":"agent"}]}`),
	})
	if err != nil {
		t.Fatalf("collectEntraAppRoleEntitlements() error = %v", err)
	}
	if len(rows) != 0 {
		t.Fatalf("len(rows)=%d want 0", len(rows))
	}
}

func TestEntraEntitlementWorkerPoolsReturnContextCanceled(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	integration := &EntraIntegration{
		client: stubEntraClient{
			assignmentsBySP: map[string][]ServicePrincipalAppRoleAssignment{
				appRoleSPID: {
					mustParseAppRoleAssignment(t, `{"id":"assign-1","principalId":"`+appRoleUser1ID+`","principalType":"User","resourceId":"`+appRoleSPID+`","appRoleId":"`+appRoleID+`"}`),
				},
			},
			groupMembersByID: map[string][]User{
				appRoleGroup1: {mustParseUser(t, `{"id":"`+appRoleUser1ID+`"}`)},
			},
		},
	}

	if _, err := integration.collectEntraAppRoleEntitlements(ctx, func(registry.Event) {}, []ServicePrincipal{
		mustParseServicePrincipal(t, `{"id":"`+appRoleSPID+`","displayName":"Zendesk","appRoles":[{"id":"`+appRoleID+`","displayName":"Agent","value":"agent"}]}`),
	}); !errors.Is(err, context.Canceled) {
		t.Fatalf("collectEntraAppRoleEntitlements(canceled) err = %v, want context.Canceled", err)
	}

	if err := fetchEntraGroupMembers(
		ctx,
		func(registry.Event) {},
		[]string{appRoleGroup1},
		"listing %d groups",
		"groups",
		integration.client.ListGroupUserMembers,
		func(string, []User) {},
	); !errors.Is(err, context.Canceled) {
		t.Fatalf("fetchEntraGroupMembers(canceled) err = %v, want context.Canceled", err)
	}
}

func TestCollectEntraDirectoryRoleEntitlementsBuildsRows(t *testing.T) {
	t.Parallel()

	integration := &EntraIntegration{
		client: stubEntraClient{
			directoryRoles: []DirectoryRole{
				mustParseDirectoryRole(t, `{"id":"role-def-1","displayName":"Global Administrator","templateId":"tmpl-1"}`),
				mustParseDirectoryRole(t, `{"id":"role-def-2","displayName":"Scoped Custom Role"}`),
			},
			directoryRoleAssignments: []DirectoryRoleAssignment{
				mustParseDirectoryRoleAssignment(t, `{"id":"assign-1","principalId":"user-1","roleDefinitionId":"role-def-1","directoryScopeId":"/","principal":{"id":"user-1","@odata.type":"#microsoft.graph.user"}}`),
				mustParseDirectoryRoleAssignment(t, `{"id":"assign-2","principalId":"group-1","roleDefinitionId":"role-def-2","directoryScopeId":"/administrativeUnits/au-1","principal":{"id":"group-1","displayName":"Privileged Ops","@odata.type":"#microsoft.graph.group"}}`),
				mustParseDirectoryRoleAssignment(t, `{"id":"assign-3","principalId":"sp-1","roleDefinitionId":"role-def-1","directoryScopeId":"/","principal":{"id":"sp-1","displayName":"Automation SP","@odata.type":"#microsoft.graph.servicePrincipal"}}`),
				mustParseDirectoryRoleAssignment(t, `{"id":"assign-4","principalId":"user-3","roleDefinitionId":"role-def-missing","directoryScopeId":"/","principal":{"id":"user-3","@odata.type":"#microsoft.graph.user"}}`),
				mustParseDirectoryRoleAssignment(t, `{"id":"assign-5","principalId":"user-4","roleDefinitionId":"role-def-1","directoryScopeId":"/"}`),
			},
			groupMembersByID: map[string][]User{
				"group-1": {
					mustParseUser(t, `{"id":"user-1"}`),
					mustParseUser(t, `{"id":"user-1"}`),
					mustParseUser(t, `{"id":"user-2"}`),
				},
			},
		},
	}

	rows, err := integration.collectEntraDirectoryRoleEntitlements(context.Background(), func(registry.Event) {})
	if err != nil {
		t.Fatalf("collectEntraDirectoryRoleEntitlements() error = %v", err)
	}
	if len(rows) != 5 {
		t.Fatalf("len(rows)=%d want 5 (nil-principal assignment should be skipped)", len(rows))
	}

	byAccountAndResource := make(map[string]registry.EntitlementRow, len(rows))
	for _, row := range rows {
		if row.Kind != "entra_directory_role" || row.Permission != entraDirectoryRolePermission {
			t.Fatalf("unexpected row kind/permission: %+v", row)
		}
		byAccountAndResource[row.AccountExternalID+"|"+row.Resource] = row
	}

	type dirRolePayload struct {
		RoleName         string               `json:"role_name"`
		RoleDefinitionID string               `json:"role_definition_id"`
		RoleTemplateID   string               `json:"role_template_id"`
		RoleDisplayName  string               `json:"role_display_name"`
		AssignmentSource string               `json:"assignment_source"`
		GrantingGroups   []entraGrantingGroup `json:"granting_groups"`
		DirectoryScopes  []string             `json:"directory_scope_ids"`
	}
	decode := func(key string) dirRolePayload {
		t.Helper()
		row, ok := byAccountAndResource[key]
		if !ok {
			t.Fatalf("missing directory role entitlement %q", key)
		}
		var p dirRolePayload
		if err := json.Unmarshal(row.RawJSON, &p); err != nil {
			t.Fatalf("json.Unmarshal(%s): %v", key, err)
		}
		return p
	}

	if p := decode("user-1|entra_directory_role:tmpl-1"); p.RoleName != "Global Administrator" ||
		p.RoleDefinitionID != "role-def-1" || p.RoleTemplateID != "tmpl-1" || p.RoleDisplayName != "Global Administrator" ||
		p.AssignmentSource != entraAssignmentSourceDirect || len(p.DirectoryScopes) != 1 || p.DirectoryScopes[0] != "/" {
		t.Fatalf("unexpected global role payload: %+v", p)
	}

	if p := decode("user-2|entra_directory_role:role-def-2"); p.RoleName != "Scoped Custom Role" ||
		p.RoleDefinitionID != "role-def-2" || p.RoleTemplateID != "" || p.RoleDisplayName != "Scoped Custom Role" ||
		p.AssignmentSource != entraAssignmentSourceGroup || len(p.GrantingGroups) != 1 || p.GrantingGroups[0].ID != "group-1" ||
		len(p.DirectoryScopes) != 1 || p.DirectoryScopes[0] != "/administrativeUnits/au-1" {
		t.Fatalf("unexpected custom role payload: %+v", p)
	}

	if p := decode(entraServicePrincipalExternalID("sp-1") + "|entra_directory_role:tmpl-1"); p.RoleDefinitionID != "role-def-1" ||
		p.AssignmentSource != entraAssignmentSourceDirect {
		t.Fatalf("unexpected service principal role payload: %+v", p)
	}

	if p := decode("user-3|entra_directory_role:role-def-missing"); p.RoleDefinitionID != "role-def-missing" ||
		p.RoleTemplateID != "" || p.RoleName != "role-def-missing" || p.RoleDisplayName != "role-def-missing" ||
		p.AssignmentSource != entraAssignmentSourceDirect || len(p.DirectoryScopes) != 1 || p.DirectoryScopes[0] != "/" {
		t.Fatalf("unexpected fallback role payload: %+v", p)
	}

	if _, exists := byAccountAndResource["user-4|entra_directory_role:tmpl-1"]; exists {
		t.Fatalf("expected assignment without expanded principal to be skipped")
	}
}
