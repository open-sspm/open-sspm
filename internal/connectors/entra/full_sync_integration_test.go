package entra

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/golang-migrate/migrate/v4"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-sspm/open-sspm/internal/connectors/registry"
	"github.com/open-sspm/open-sspm/internal/db/gen"
	"github.com/open-sspm/open-sspm/internal/discovery"
	"github.com/open-sspm/open-sspm/internal/testdb"
)

type fullSyncTestClient struct {
	applications               []Application
	servicePrincipals          []ServicePrincipal
	assignmentsBySP            map[string][]ServicePrincipalAppRoleAssignment
	directoryRoles             []DirectoryRole
	directoryRoleAssignments   []DirectoryRoleAssignment
	users                      []User
	groups                     []Group
	groupMembersByID           map[string][]User
	applicationOwnersByID      map[string][]DirectoryOwner
	servicePrincipalOwnersByID map[string][]DirectoryOwner
	directoryAudits            []DirectoryAuditEvent
	directoryAuditsErr         error
	signIns                    []SignInEvent
	grants                     []OAuth2PermissionGrant
	lookupUsersByID            map[string]User
	deltaUsers                 *DeltaResult[User]
	deltaGroups                *DeltaResult[Group]
	deltaApplications          *DeltaResult[Application]
	deltaServicePrincipals     *DeltaResult[ServicePrincipal]
	deltaUsersFunc             func(context.Context, string) (DeltaResult[User], error)
	deltaGroupsFunc            func(context.Context, string) (DeltaResult[Group], error)
	deltaApplicationsFunc      func(context.Context, string) (DeltaResult[Application], error)
	deltaServicePrincipalsFunc func(context.Context, string) (DeltaResult[ServicePrincipal], error)
}

func (c fullSyncTestClient) ListApplications(context.Context) ([]Application, error) {
	return c.applications, nil
}
func (c fullSyncTestClient) ListServicePrincipals(context.Context) ([]ServicePrincipal, error) {
	return c.servicePrincipals, nil
}
func (c fullSyncTestClient) ListServicePrincipalAssignedTo(_ context.Context, id string) ([]ServicePrincipalAppRoleAssignment, error) {
	return c.assignmentsBySP[id], nil
}
func (c fullSyncTestClient) ListDirectoryAudits(context.Context, *time.Time) ([]DirectoryAuditEvent, error) {
	return c.directoryAudits, c.directoryAuditsErr
}
func (c fullSyncTestClient) ListDirectoryRoles(context.Context) ([]DirectoryRole, error) {
	return c.directoryRoles, nil
}
func (c fullSyncTestClient) ListDirectoryRoleAssignments(context.Context) ([]DirectoryRoleAssignment, error) {
	return c.directoryRoleAssignments, nil
}
func (c fullSyncTestClient) ListGroupUserMembers(_ context.Context, id string) ([]User, error) {
	return c.groupMembersByID[id], nil
}
func (c fullSyncTestClient) ListGroupTransitiveUserMembers(_ context.Context, id string) ([]User, error) {
	return c.groupMembersByID[id], nil
}
func (c fullSyncTestClient) ListApplicationOwners(_ context.Context, id string) ([]DirectoryOwner, error) {
	return c.applicationOwnersByID[id], nil
}
func (c fullSyncTestClient) ListServicePrincipalOwners(_ context.Context, id string) ([]DirectoryOwner, error) {
	return c.servicePrincipalOwnersByID[id], nil
}
func (c fullSyncTestClient) ListSignIns(context.Context, *time.Time) ([]SignInEvent, error) {
	return c.signIns, nil
}
func (c fullSyncTestClient) ListOAuth2PermissionGrants(context.Context) ([]OAuth2PermissionGrant, error) {
	return c.grants, nil
}

func (c fullSyncTestClient) DeltaUsers(ctx context.Context, deltaLink string) (DeltaResult[User], error) {
	if c.deltaUsersFunc != nil {
		return c.deltaUsersFunc(ctx, deltaLink)
	}
	if c.deltaUsers != nil {
		return *c.deltaUsers, nil
	}
	return DeltaResult[User]{Items: c.users, DeltaLink: "delta://users"}, nil
}

func (c fullSyncTestClient) DeltaGroups(ctx context.Context, deltaLink string) (DeltaResult[Group], error) {
	if c.deltaGroupsFunc != nil {
		return c.deltaGroupsFunc(ctx, deltaLink)
	}
	if c.deltaGroups != nil {
		return *c.deltaGroups, nil
	}
	return DeltaResult[Group]{Items: c.groups, DeltaLink: "delta://groups"}, nil
}

func (c fullSyncTestClient) DeltaApplications(ctx context.Context, deltaLink string) (DeltaResult[Application], error) {
	if c.deltaApplicationsFunc != nil {
		return c.deltaApplicationsFunc(ctx, deltaLink)
	}
	if c.deltaApplications != nil {
		return *c.deltaApplications, nil
	}
	return DeltaResult[Application]{Items: c.applications, DeltaLink: "delta://applications"}, nil
}

func (c fullSyncTestClient) DeltaServicePrincipals(ctx context.Context, deltaLink string) (DeltaResult[ServicePrincipal], error) {
	if c.deltaServicePrincipalsFunc != nil {
		return c.deltaServicePrincipalsFunc(ctx, deltaLink)
	}
	if c.deltaServicePrincipals != nil {
		return *c.deltaServicePrincipals, nil
	}
	return DeltaResult[ServicePrincipal]{Items: c.servicePrincipals, DeltaLink: "delta://service-principals"}, nil
}

func (c fullSyncTestClient) LookupUsersByIDs(_ context.Context, ids []string) ([]User, error) {
	users := make([]User, 0, len(ids))
	for _, id := range ids {
		if user, ok := c.lookupUsersByID[strings.TrimSpace(id)]; ok {
			users = append(users, user)
		}
	}
	return users, nil
}

const (
	fullSyncTenantID              = "tenant-1"
	fullSyncApplicationID         = "app-1"
	fullSyncApplicationClientID   = "client-app-1"
	fullSyncServicePrincipalID    = "11111111-1111-1111-1111-111111111111"
	fullSyncUserAliceID           = "22222222-2222-2222-2222-222222222222"
	fullSyncUserBobID             = "33333333-3333-3333-3333-333333333333"
	fullSyncUserCarolID           = "44444444-4444-4444-4444-444444444444"
	fullSyncGroupEngineeringID    = "55555555-5555-5555-5555-555555555555"
	fullSyncAppRoleID             = "77777777-7777-7777-7777-777777777777"
	fullSyncAppSecretID           = "88888888-8888-8888-8888-888888888888"
	fullSyncAppCertificateID      = "99999999-9999-9999-9999-999999999999"
	fullSyncSPSecretID            = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
	fullSyncSPCertificateID       = "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb"
	fullSyncAuditActorUserID      = "owner-user-1"
	fullSyncAuditCredentialUserID = "owner@example.com"
	discoveryGrantSPID            = "sp-discovery-2"
	discoveryGrantAppID           = "client-app-2"
	discoveryGrantActorID         = "discovery-user-1"
)

func fullSyncFixtureClient(t *testing.T) fullSyncTestClient {
	t.Helper()

	return fullSyncTestClient{
		applications: []Application{
			mustParseApplication(t, `{"id":"`+fullSyncApplicationID+`","appId":"`+fullSyncApplicationClientID+`","displayName":"Zendesk App","publisherDomain":"zendesk.com","verifiedPublisher":{"displayName":"Zendesk"},"passwordCredentials":[{"keyId":"`+fullSyncAppSecretID+`","displayName":"Primary App Secret","startDateTime":"2025-01-01T00:00:00Z","endDateTime":"2099-01-01T00:00:00Z","hint":"abc"}],"keyCredentials":[{"keyId":"`+fullSyncAppCertificateID+`","displayName":"Primary App Certificate","type":"AsymmetricX509Cert","usage":"Verify","startDateTime":"2025-01-01T00:00:00Z","endDateTime":"2099-01-01T00:00:00Z","customKeyIdentifier":"AQIDBA=="}]}`),
		},
		servicePrincipals: []ServicePrincipal{
			mustParseServicePrincipal(t, `{"id":"`+fullSyncServicePrincipalID+`","appId":"`+fullSyncApplicationClientID+`","displayName":"Zendesk","accountEnabled":true,"verifiedPublisher":{"displayName":"Zendesk"},"createdDateTime":"2025-01-02T00:00:00Z","appRoles":[{"id":"`+fullSyncAppRoleID+`","displayName":"Agent","value":"agent"}],"passwordCredentials":[{"keyId":"`+fullSyncSPSecretID+`","displayName":"SP Secret","startDateTime":"2025-01-01T00:00:00Z","endDateTime":"2099-01-01T00:00:00Z","hint":"xyz"}],"keyCredentials":[{"keyId":"`+fullSyncSPCertificateID+`","displayName":"SP Certificate","type":"AsymmetricX509Cert","usage":"Verify","startDateTime":"2025-01-01T00:00:00Z","endDateTime":"2099-01-01T00:00:00Z","customKeyIdentifier":"BQYHCA=="}]}`),
		},
		assignmentsBySP: map[string][]ServicePrincipalAppRoleAssignment{
			fullSyncServicePrincipalID: {
				mustParseAppRoleAssignment(t, `{"id":"assign-1","principalId":"`+fullSyncUserAliceID+`","principalType":"User","resourceId":"`+fullSyncServicePrincipalID+`","resourceDisplayName":"Zendesk","appRoleId":"`+fullSyncAppRoleID+`"}`),
				mustParseAppRoleAssignment(t, `{"id":"assign-2","principalId":"`+fullSyncGroupEngineeringID+`","principalType":"Group","principalDisplayName":"Engineering","resourceId":"`+fullSyncServicePrincipalID+`","resourceDisplayName":"Zendesk","appRoleId":"`+fullSyncAppRoleID+`"}`),
			},
		},
		directoryRoles: []DirectoryRole{
			mustParseDirectoryRole(t, `{"id":"role-def-1","displayName":"Global Administrator","templateId":"tmpl-1"}`),
			mustParseDirectoryRole(t, `{"id":"role-def-2","displayName":"Scoped Custom Role"}`),
		},
		directoryRoleAssignments: []DirectoryRoleAssignment{
			mustParseDirectoryRoleAssignment(t, `{"id":"assign-1","principalId":"`+fullSyncUserAliceID+`","roleDefinitionId":"role-def-1","directoryScopeId":"/","principal":{"id":"`+fullSyncUserAliceID+`","@odata.type":"#microsoft.graph.user"}}`),
			mustParseDirectoryRoleAssignment(t, `{"id":"assign-2","principalId":"`+fullSyncGroupEngineeringID+`","roleDefinitionId":"role-def-2","directoryScopeId":"/administrativeUnits/au-1","principal":{"id":"`+fullSyncGroupEngineeringID+`","displayName":"Engineering","@odata.type":"#microsoft.graph.group"}}`),
			mustParseDirectoryRoleAssignment(t, `{"id":"assign-3","principalId":"`+fullSyncUserBobID+`","roleDefinitionId":"role-def-missing","directoryScopeId":"/","principal":{"id":"`+fullSyncUserBobID+`","@odata.type":"#microsoft.graph.user"}}`),
			mustParseDirectoryRoleAssignment(t, `{"id":"assign-4","principalId":"`+fullSyncUserCarolID+`","roleDefinitionId":"role-def-1","directoryScopeId":"/"}`),
		},
		users: []User{
			mustParseUser(t, `{"id":"`+fullSyncUserAliceID+`","displayName":"Alice","mail":"alice@example.com","userPrincipalName":"alice@example.com","accountEnabled":true}`),
			mustParseUser(t, `{"id":"`+fullSyncUserBobID+`","displayName":"Bob","mail":"bob@example.com","userPrincipalName":"bob@example.com","accountEnabled":true}`),
			mustParseUser(t, `{"id":"`+fullSyncUserCarolID+`","displayName":"Carol","mail":"carol@example.com","userPrincipalName":"carol@example.com","accountEnabled":true}`),
		},
		groups: []Group{
			mustParseGroup(t, `{"id":"`+fullSyncGroupEngineeringID+`","displayName":"Engineering","mail":"engineering@example.com"}`),
		},
		groupMembersByID: map[string][]User{
			fullSyncGroupEngineeringID: {
				mustParseUser(t, `{"id":"`+fullSyncUserAliceID+`","displayName":"Alice","userPrincipalName":"alice@example.com"}`),
				mustParseUser(t, `{"id":"`+fullSyncUserCarolID+`","displayName":"Carol","userPrincipalName":"carol@example.com"}`),
			},
		},
		applicationOwnersByID: map[string][]DirectoryOwner{
			fullSyncApplicationID: {
				mustParseDirectoryOwner(t, `{"id":"owner-user-1","@odata.type":"#microsoft.graph.user","displayName":"Owner User","mail":"owner@example.com","userPrincipalName":"owner@example.com"}`),
				mustParseDirectoryOwner(t, `{"id":"owner-sp-1","@odata.type":"#microsoft.graph.servicePrincipal","displayName":"Owner Service Principal","appId":"owner-client-app"}`),
			},
		},
		servicePrincipalOwnersByID: map[string][]DirectoryOwner{
			fullSyncServicePrincipalID: {
				mustParseDirectoryOwner(t, `{"id":"owner-user-2","@odata.type":"#microsoft.graph.user","displayName":"SP Owner","mail":"sp-owner@example.com","userPrincipalName":"sp-owner@example.com"}`),
			},
		},
		directoryAudits: []DirectoryAuditEvent{
			mustParseDirectoryAudit(t, `{"id":"audit-1","category":"ApplicationManagement","result":"success","activityDisplayName":"Add application password credential","activityDateTime":"2026-02-07T23:00:00Z","initiatedBy":{"user":{"id":"`+fullSyncAuditActorUserID+`","displayName":"Owner User","userPrincipalName":"`+fullSyncAuditCredentialUserID+`"}},"targetResources":[{"id":"`+fullSyncApplicationID+`","displayName":"Zendesk App","type":"Application","modifiedProperties":[{"displayName":"PasswordCredentials","newValue":"{\"keyId\":\"`+fullSyncAppSecretID+`\"}"}]}]}`),
		},
	}
}

func discoveryFixtureClient(t *testing.T) fullSyncTestClient {
	t.Helper()
	signedInAt := time.Now().UTC().Add(-time.Hour).Format(time.RFC3339)

	return fullSyncTestClient{
		applications: []Application{
			mustParseApplication(t, `{"id":"app-discovery-1","appId":"`+fullSyncApplicationClientID+`","displayName":"Zendesk App","publisherDomain":"zendesk.com","verifiedPublisher":{"displayName":"Zendesk"}}`),
		},
		servicePrincipals: []ServicePrincipal{
			mustParseServicePrincipal(t, `{"id":"`+discoveryGrantSPID+`","appId":"`+discoveryGrantAppID+`","displayName":"Confluence","verifiedPublisher":{"displayName":"Atlassian"}}`),
		},
		signIns: []SignInEvent{
			mustParseSignIn(t, `{"id":"signin-1","createdDateTime":"`+signedInAt+`","appId":"`+fullSyncApplicationClientID+`","appDisplayName":"Zendesk App","userId":"signin-user-1","userDisplayName":"Alice","userPrincipalName":"alice@example.com"}`),
		},
		grants: []OAuth2PermissionGrant{
			mustParseGrant(t, `{"id":"grant-1","clientId":"`+discoveryGrantSPID+`","consentType":"Principal","principalId":"`+discoveryGrantActorID+`","scope":"User.Read Mail.Read"}`),
		},
		lookupUsersByID: map[string]User{
			discoveryGrantActorID: mustParseUser(t, `{"id":"`+discoveryGrantActorID+`","displayName":"Grace Hopper","mail":"grace@example.com","userPrincipalName":"grace@example.com"}`),
		},
	}
}

func TestEntraRunFullPersistsEffectiveEntitlements(t *testing.T) {
	t.Parallel()

	withEntraTestDB(t, func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries) {
		runBootstrapFullSync(t, ctx, pool, q)

		assertAccountRow := func(category, query, wantExternalID, wantStatus string) gen.ListSourceAccountsPageBySourceAndQueryWithEntitlementCountsRow {
			t.Helper()
			rows, err := q.ListSourceAccountsPageBySourceAndQueryWithEntitlementCounts(ctx, gen.ListSourceAccountsPageBySourceAndQueryWithEntitlementCountsParams{
				SourceKind:            "entra",
				SourceName:            fullSyncTenantID,
				EntityCategory:        category,
				Query:                 query,
				PageLimit:             20,
				DistinctResourceKind1: "entra_directory_role",
				DistinctResourceKind2: "entra_app_role",
			})
			if err != nil {
				t.Fatalf("ListSourceAccounts(%s/%s): %v", category, query, err)
			}
			if len(rows) != 1 || rows[0].ExternalID != wantExternalID {
				t.Fatalf("rows(%s/%s) = %+v, want single external_id=%q", category, query, rows, wantExternalID)
			}
			raw := mustJSONObject(t, rows[0].RawJson)
			if raw["status"] != wantStatus || raw["entity_category"] != category {
				t.Fatalf("raw(%s/%s) status=%v category=%v, want %q/%q", category, query, raw["status"], raw["entity_category"], wantStatus, category)
			}
			return rows[0]
		}

		alice := assertAccountRow(registry.EntityCategoryUser, "alice@example.com", fullSyncUserAliceID, "Active")
		if alice.DistinctResourceCount1 != 2 || alice.DistinctResourceCount2 != 1 {
			t.Fatalf("alice summary counts=(%d,%d) want (2,1)", alice.DistinctResourceCount1, alice.DistinctResourceCount2)
		}
		carol := assertAccountRow(registry.EntityCategoryUser, "carol@example.com", fullSyncUserCarolID, "Active")
		if carol.DistinctResourceCount1 != 1 || carol.DistinctResourceCount2 != 1 {
			t.Fatalf("carol summary counts=(%d,%d) want (1,1)", carol.DistinctResourceCount1, carol.DistinctResourceCount2)
		}
		assertAccountRow(registry.EntityCategoryGroup, "Engineering", entraGroupExternalID(fullSyncGroupEngineeringID), "")
		assertAccountRow(registry.EntityCategoryServicePrincipal, fullSyncServicePrincipalID, entraServicePrincipalExternalID(fullSyncServicePrincipalID), "Active")

		applicationAsset, err := q.GetAppAssetBySourceAndKindAndExternalID(ctx, gen.GetAppAssetBySourceAndKindAndExternalIDParams{
			SourceKind: "entra", SourceName: fullSyncTenantID, AssetKind: "entra_application", ExternalID: fullSyncApplicationID,
		})
		if err != nil {
			t.Fatalf("GetAppAsset(application): %v", err)
		}
		if applicationAsset.DisplayName != "Zendesk App" || applicationAsset.Status != "" || len(applicationAsset.RawJson) == 0 {
			t.Fatalf("unexpected application asset: %+v", applicationAsset)
		}

		servicePrincipalAsset, err := q.GetAppAssetBySourceAndKindAndExternalID(ctx, gen.GetAppAssetBySourceAndKindAndExternalIDParams{
			SourceKind: "entra", SourceName: fullSyncTenantID, AssetKind: "entra_service_principal", ExternalID: fullSyncServicePrincipalID,
		})
		if err != nil {
			t.Fatalf("GetAppAsset(service principal): %v", err)
		}
		wantCreated := time.Date(2025, time.January, 2, 0, 0, 0, 0, time.UTC)
		if servicePrincipalAsset.ParentExternalID != fullSyncApplicationClientID || servicePrincipalAsset.Status != "Active" ||
			!servicePrincipalAsset.CreatedAtSource.Valid || !servicePrincipalAsset.CreatedAtSource.Time.Equal(wantCreated) || len(servicePrincipalAsset.RawJson) == 0 {
			t.Fatalf("unexpected service principal asset: %+v", servicePrincipalAsset)
		}

		applicationOwners, err := q.ListAppAssetOwnersByAssetID(ctx, applicationAsset.ID)
		if err != nil {
			t.Fatalf("ListAppAssetOwnersByAssetID(application): %v", err)
		}
		if len(applicationOwners) != 2 {
			t.Fatalf("len(applicationOwners)=%d want 2", len(applicationOwners))
		}
		ownersByID := make(map[string]gen.AppAssetOwner, len(applicationOwners))
		for _, o := range applicationOwners {
			ownersByID[o.OwnerExternalID] = o
		}
		if o, ok := ownersByID["owner-user-1"]; !ok || o.OwnerKind != "entra_user" || o.OwnerEmail != "owner@example.com" {
			t.Fatalf("unexpected application user owner: %+v", o)
		}
		if o, ok := ownersByID[entraServicePrincipalExternalID("owner-sp-1")]; !ok || o.OwnerKind != "entra_service_principal" {
			t.Fatalf("unexpected application service principal owner: %+v", o)
		}

		spOwners, err := q.ListAppAssetOwnersByAssetID(ctx, servicePrincipalAsset.ID)
		if err != nil {
			t.Fatalf("ListAppAssetOwnersByAssetID(service principal): %v", err)
		}
		if len(spOwners) != 1 || spOwners[0].OwnerExternalID != "owner-user-2" || spOwners[0].OwnerKind != "entra_user" {
			t.Fatalf("unexpected service principal owners: %+v", spOwners)
		}

		assertCredentials := func(assetKind, externalID, secretID, certID string) {
			t.Helper()
			creds, err := q.ListCredentialArtifactsForAssetRef(ctx, gen.ListCredentialArtifactsForAssetRefParams{
				SourceKind:         "entra",
				SourceName:         fullSyncTenantID,
				AssetRefKind:       "app_asset",
				AssetRefExternalID: registry.AppAssetRefExternalID(assetKind, externalID),
			})
			if err != nil {
				t.Fatalf("ListCredentialArtifactsForAssetRef(%s): %v", assetKind, err)
			}
			if len(creds) != 2 {
				t.Fatalf("len(creds %s)=%d want 2", assetKind, len(creds))
			}
			byID := make(map[string]gen.ListCredentialArtifactsForAssetRefRow, len(creds))
			for _, c := range creds {
				byID[c.ExternalID] = c
			}
			if c, ok := byID[secretID]; !ok || c.CredentialKind != "entra_client_secret" || c.Status != "active" {
				t.Fatalf("unexpected %s secret credential: %+v", assetKind, c)
			}
			if c, ok := byID[certID]; !ok || c.CredentialKind != "entra_certificate" || c.Status != "active" {
				t.Fatalf("unexpected %s cert credential: %+v", assetKind, c)
			}
		}
		assertCredentials("entra_application", fullSyncApplicationID, fullSyncAppSecretID, fullSyncAppCertificateID)
		assertCredentials("entra_service_principal", fullSyncServicePrincipalID, fullSyncSPSecretID, fullSyncSPCertificateID)

		auditEvents, err := q.ListCredentialAuditEventsForCredential(ctx, gen.ListCredentialAuditEventsForCredentialParams{
			SourceKind: "entra", SourceName: fullSyncTenantID, CredentialKind: "entra_client_secret", CredentialExternalID: fullSyncAppSecretID, LimitRows: 20,
		})
		if err != nil {
			t.Fatalf("ListCredentialAuditEventsForCredential(): %v", err)
		}
		if len(auditEvents) != 1 || auditEvents[0].TargetExternalID != fullSyncApplicationID ||
			auditEvents[0].ActorExternalID != fullSyncAuditActorUserID || auditEvents[0].CredentialKind != "entra_client_secret" {
			t.Fatalf("unexpected audit events: %+v", auditEvents)
		}

		var entitlementCount int
		if err := pool.QueryRow(ctx, `
			SELECT count(*)
			FROM entitlements e
			JOIN accounts a ON a.id = e.app_user_id
			WHERE a.source_kind = 'entra' AND a.source_name = $1
			  AND e.expired_at IS NULL AND e.last_observed_run_id IS NOT NULL
		`, fullSyncTenantID).Scan(&entitlementCount); err != nil {
			t.Fatalf("count entitlements: %v", err)
		}
		if entitlementCount != 6 {
			t.Fatalf("entitlementCount=%d want 6", entitlementCount)
		}

		var appRoleRawJSON []byte
		if err := pool.QueryRow(ctx, `
			SELECT e.raw_json
			FROM entitlements e
			JOIN accounts a ON a.id = e.app_user_id
			WHERE a.source_kind = 'entra' AND a.source_name = $1 AND a.external_id = $2
			  AND e.kind = 'entra_app_role' AND e.resource = $3
		`, fullSyncTenantID, fullSyncUserAliceID, entraServicePrincipalResourceRef(fullSyncServicePrincipalID)).Scan(&appRoleRawJSON); err != nil {
			t.Fatalf("query app role entitlement raw_json: %v", err)
		}
		if got := mustJSONObject(t, appRoleRawJSON)["role_name"]; got != "Agent" {
			t.Fatalf("app role entitlement role_name=%v want %q", got, "Agent")
		}
	})
}

func TestEntraRunFullDeltaIncrementalKeepsUnchangedAccounts(t *testing.T) {
	t.Parallel()

	withEntraTestDB(t, func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries) {
		runBootstrapFullSync(t, ctx, pool, q)

		seenLinks := map[string]string{}
		incremental := fullSyncFixtureClient(t)
		incremental.deltaUsersFunc = func(_ context.Context, deltaLink string) (DeltaResult[User], error) {
			seenLinks[entraDeltaResourceUsers] = deltaLink
			return DeltaResult[User]{
				Items:      []User{mustParseUser(t, `{"id":"`+fullSyncUserAliceID+`","displayName":"Alice Updated","mail":"alice@example.com","userPrincipalName":"alice@example.com","accountEnabled":true}`)},
				RemovedIDs: []string{fullSyncUserBobID},
				DeltaLink:  "delta://users-2",
			}, nil
		}
		incremental.deltaGroupsFunc = func(_ context.Context, deltaLink string) (DeltaResult[Group], error) {
			seenLinks[entraDeltaResourceGroups] = deltaLink
			return DeltaResult[Group]{DeltaLink: "delta://groups-2"}, nil
		}
		incremental.deltaApplicationsFunc = func(_ context.Context, deltaLink string) (DeltaResult[Application], error) {
			seenLinks[entraDeltaResourceApplications] = deltaLink
			return DeltaResult[Application]{DeltaLink: "delta://applications-2"}, nil
		}
		incremental.deltaServicePrincipalsFunc = func(_ context.Context, deltaLink string) (DeltaResult[ServicePrincipal], error) {
			seenLinks[entraDeltaResourceServicePrincipals] = deltaLink
			return DeltaResult[ServicePrincipal]{DeltaLink: "delta://service-principals-2"}, nil
		}

		integration := &EntraIntegration{client: incremental, tenantID: fullSyncTenantID}
		if err := integration.runFull(ctx, q, pool, func(registry.Event) {}); err != nil {
			t.Fatalf("incremental runFull() error = %v", err)
		}

		for resource, wantLink := range map[string]string{
			entraDeltaResourceUsers:             "delta://users",
			entraDeltaResourceGroups:            "delta://groups",
			entraDeltaResourceApplications:      "delta://applications",
			entraDeltaResourceServicePrincipals: "delta://service-principals",
		} {
			if seenLinks[resource] != wantLink {
				t.Fatalf("seen delta link for %s=%q want %q", resource, seenLinks[resource], wantLink)
			}
		}

		var aliceDisplayName string
		if err := pool.QueryRow(ctx, `
			SELECT display_name FROM accounts
			WHERE source_kind = 'entra' AND source_name = $1 AND external_id = $2
			  AND expired_at IS NULL AND last_observed_run_id IS NOT NULL
		`, fullSyncTenantID, fullSyncUserAliceID).Scan(&aliceDisplayName); err != nil {
			t.Fatalf("query alice display name: %v", err)
		}
		if aliceDisplayName != "Alice Updated" {
			t.Fatalf("alice display_name=%q want %q", aliceDisplayName, "Alice Updated")
		}
		assertAccountState(t, ctx, pool, fullSyncUserBobID, true)
		assertAccountState(t, ctx, pool, fullSyncUserCarolID, false)

		links := entraDeltaCursorLinks(t, ctx, q)
		if links[entraDeltaResourceUsers] != "delta://users-2" {
			t.Fatalf("users delta link=%q want delta://users-2", links[entraDeltaResourceUsers])
		}
	})
}

func TestEntraRunFullDeltaExpiredCursorKeepsOldCursorsWhenRetryFails(t *testing.T) {
	t.Parallel()

	withEntraTestDB(t, func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries) {
		runBootstrapFullSync(t, ctx, pool, q)

		failing := fullSyncFixtureClient(t)
		userDeltaCalls := 0
		failing.deltaUsersFunc = func(_ context.Context, deltaLink string) (DeltaResult[User], error) {
			userDeltaCalls++
			switch userDeltaCalls {
			case 1:
				if deltaLink != "delta://users" {
					t.Fatalf("first users delta link=%q want delta://users", deltaLink)
				}
				return DeltaResult[User]{}, ErrDeltaCursorExpired
			case 2:
				if deltaLink != "" {
					t.Fatalf("retry users delta link=%q want empty bootstrap cursor", deltaLink)
				}
				return DeltaResult[User]{Items: failing.users, DeltaLink: "delta://users-reset"}, nil
			default:
				t.Fatalf("DeltaUsers called %d times, want 2", userDeltaCalls)
				return DeltaResult[User]{}, nil
			}
		}
		failing.deltaGroups = &DeltaResult[Group]{Items: failing.groups, DeltaLink: "delta://groups-reset"}
		failing.deltaApplications = &DeltaResult[Application]{Items: failing.applications, DeltaLink: "delta://applications-reset"}
		failing.deltaServicePrincipals = &DeltaResult[ServicePrincipal]{Items: failing.servicePrincipals, DeltaLink: "delta://service-principals-reset"}
		failing.directoryAuditsErr = errors.New("audit retry failed")

		integration := &EntraIntegration{client: failing, tenantID: fullSyncTenantID}
		if err := integration.runFull(ctx, q, pool, func(registry.Event) {}); err == nil {
			t.Fatalf("retry runFull() error = nil, want error")
		}
		if userDeltaCalls != 2 {
			t.Fatalf("DeltaUsers calls=%d want 2", userDeltaCalls)
		}

		links := entraDeltaCursorLinks(t, ctx, q)
		for resource, wantLink := range map[string]string{
			entraDeltaResourceUsers:             "delta://users",
			entraDeltaResourceGroups:            "delta://groups",
			entraDeltaResourceApplications:      "delta://applications",
			entraDeltaResourceServicePrincipals: "delta://service-principals",
		} {
			if links[resource] != wantLink {
				t.Fatalf("delta link for %s=%q want %q", resource, links[resource], wantLink)
			}
		}
	})
}

func TestEntraRunFullDeltaDeleteExpiresApplicationAndServicePrincipalAssets(t *testing.T) {
	t.Parallel()

	withEntraTestDB(t, func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries) {
		runBootstrapFullSync(t, ctx, pool, q)

		incremental := fullSyncFixtureClient(t)
		setNoopDeltas(&incremental, "assets-delete")
		incremental.deltaApplications.RemovedIDs = []string{fullSyncApplicationID}
		incremental.deltaServicePrincipals.RemovedIDs = []string{fullSyncServicePrincipalID}

		integration := &EntraIntegration{client: incremental, tenantID: fullSyncTenantID}
		if err := integration.runFull(ctx, q, pool, func(registry.Event) {}); err != nil {
			t.Fatalf("incremental runFull() error = %v", err)
		}

		for _, asset := range []struct{ kind, id string }{
			{"entra_application", fullSyncApplicationID},
			{"entra_service_principal", fullSyncServicePrincipalID},
		} {
			var expired int
			if err := pool.QueryRow(ctx, `
				SELECT count(*) FROM app_assets
				WHERE source_kind = 'entra' AND source_name = $1 AND asset_kind = $2 AND external_id = $3 AND expired_at IS NOT NULL
			`, fullSyncTenantID, asset.kind, asset.id).Scan(&expired); err != nil {
				t.Fatalf("count expired app asset %s/%s: %v", asset.kind, asset.id, err)
			}
			if expired != 1 {
				t.Fatalf("expired app asset %s/%s count=%d want 1", asset.kind, asset.id, expired)
			}

			var activeCredentials int
			if err := pool.QueryRow(ctx, `
				SELECT count(*) FROM credential_artifacts
				WHERE source_kind = 'entra' AND source_name = $1
				  AND asset_ref_kind = 'app_asset' AND asset_ref_external_id = $2
				  AND expired_at IS NULL AND last_observed_run_id IS NOT NULL
			`, fullSyncTenantID, registry.AppAssetRefExternalID(asset.kind, asset.id)).Scan(&activeCredentials); err != nil {
				t.Fatalf("count active credentials for %s: %v", asset.kind, err)
			}
			if activeCredentials != 0 {
				t.Fatalf("active credentials for %s=%d want 0", asset.kind, activeCredentials)
			}
		}

		assertAccountState(t, ctx, pool, entraServicePrincipalExternalID(fullSyncServicePrincipalID), true)
	})
}

func TestEntraRunFullDeltaRefreshesUnchangedCredentialLifecycleStatus(t *testing.T) {
	t.Parallel()

	withEntraTestDB(t, func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries) {
		runBootstrapFullSync(t, ctx, pool, q)

		if _, err := pool.Exec(ctx, `
			UPDATE credential_artifacts
			SET status = 'active', expires_at_source = now() - interval '1 hour'
			WHERE source_kind = 'entra' AND source_name = $1 AND external_id = $2
		`, fullSyncTenantID, fullSyncAppSecretID); err != nil {
			t.Fatalf("make credential stale: %v", err)
		}

		incremental := fullSyncFixtureClient(t)
		setNoopDeltas(&incremental, "noop-credential-status")
		integration := &EntraIntegration{client: incremental, tenantID: fullSyncTenantID}
		if err := integration.runFull(ctx, q, pool, func(registry.Event) {}); err != nil {
			t.Fatalf("incremental runFull() error = %v", err)
		}

		var status string
		if err := pool.QueryRow(ctx, `
			SELECT status FROM credential_artifacts
			WHERE source_kind = 'entra' AND source_name = $1 AND external_id = $2
			  AND expired_at IS NULL AND last_observed_run_id IS NOT NULL
		`, fullSyncTenantID, fullSyncAppSecretID).Scan(&status); err != nil {
			t.Fatalf("query credential status: %v", err)
		}
		if status != "expired" {
			t.Fatalf("credential status=%q want expired", status)
		}
	})
}

func TestEntraRunFullDeltaDoesNotAdvanceCursorOnFailure(t *testing.T) {
	t.Parallel()

	withEntraTestDB(t, func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries) {
		runBootstrapFullSync(t, ctx, pool, q)

		failing := fullSyncFixtureClient(t)
		setNoopDeltas(&failing, "failed")
		failing.deltaUsers.Items = []User{
			mustParseUser(t, `{"id":"`+fullSyncUserAliceID+`","displayName":"Alice Failed","mail":"alice@example.com","userPrincipalName":"alice@example.com","accountEnabled":true}`),
		}
		failing.directoryAuditsErr = errors.New("audit api unavailable")

		integration := &EntraIntegration{client: failing, tenantID: fullSyncTenantID}
		if err := integration.runFull(ctx, q, pool, func(registry.Event) {}); err == nil {
			t.Fatalf("incremental runFull() error = nil, want error")
		}

		links := entraDeltaCursorLinks(t, ctx, q)
		if links[entraDeltaResourceUsers] != "delta://users" {
			t.Fatalf("users delta link=%q want original delta://users", links[entraDeltaResourceUsers])
		}
	})
}

func TestEntraRunDiscoveryPersistsSourcesAndEvents(t *testing.T) {
	t.Parallel()

	withEntraTestDB(t, func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries) {
		if err := q.UpsertConnectorSourceState(ctx, gen.UpsertConnectorSourceStateParams{
			SourceKind: "entra", SourceName: fullSyncTenantID, Enabled: true, Configured: true, DiscoveryEnabled: true,
		}); err != nil {
			t.Fatalf("UpsertConnectorSourceState(): %v", err)
		}

		integration := &EntraIntegration{
			client:           discoveryFixtureClient(t),
			tenantID:         fullSyncTenantID,
			discoveryEnabled: true,
		}
		if err := integration.Run(ctx, q, pool, func(registry.Event) {}, registry.RunModeDiscovery); err != nil {
			t.Fatalf("Run(discovery) error = %v", err)
		}

		apps, err := q.ListSaaSAppsPageByFilters(ctx, gen.ListSaaSAppsPageByFiltersParams{
			SourceKind: "entra", SourceName: fullSyncTenantID, PageLimit: 20,
		})
		if err != nil {
			t.Fatalf("ListSaaSAppsPageByFilters(): %v", err)
		}
		if len(apps) != 2 {
			t.Fatalf("len(apps)=%d want 2", len(apps))
		}
		appsByName := make(map[string]gen.ListSaaSAppsPageByFiltersRow, len(apps))
		for _, app := range apps {
			appsByName[app.DisplayName] = app
		}

		zendesk := appsByName["Zendesk App"]
		if zendesk.VendorName != "Zendesk" {
			t.Fatalf("zendesk vendor_name=%q want %q", zendesk.VendorName, "Zendesk")
		}
		zendeskSources, err := q.ListSaaSAppSourcesBySaaSAppID(ctx, zendesk.ID)
		if err != nil || len(zendeskSources) != 1 || zendeskSources[0].SourceAppID != fullSyncApplicationClientID {
			t.Fatalf("unexpected zendesk sources (%v): %+v", err, zendeskSources)
		}
		zendeskEvents, err := q.ListSaaSAppEventsBySaaSAppID(ctx, gen.ListSaaSAppEventsBySaaSAppIDParams{SaasAppID: zendesk.ID, LimitRows: 20})
		if err != nil || len(zendeskEvents) != 1 || zendeskEvents[0].SignalKind != discovery.SignalKindIDPSSO || zendeskEvents[0].ActorEmail != "alice@example.com" {
			t.Fatalf("unexpected zendesk events (%v): %+v", err, zendeskEvents)
		}

		confluence := appsByName["Confluence"]
		if confluence.VendorName != "Atlassian" {
			t.Fatalf("confluence vendor_name=%q want %q", confluence.VendorName, "Atlassian")
		}
		confluenceSources, err := q.ListSaaSAppSourcesBySaaSAppID(ctx, confluence.ID)
		if err != nil || len(confluenceSources) != 1 || confluenceSources[0].SourceAppID != discoveryGrantAppID {
			t.Fatalf("unexpected confluence sources (%v): %+v", err, confluenceSources)
		}
		confluenceEvents, err := q.ListSaaSAppEventsBySaaSAppID(ctx, gen.ListSaaSAppEventsBySaaSAppIDParams{SaasAppID: confluence.ID, LimitRows: 20})
		if err != nil || len(confluenceEvents) != 1 || confluenceEvents[0].SignalKind != discovery.SignalKindOAuth ||
			confluenceEvents[0].ActorEmail != "grace@example.com" || confluenceEvents[0].ActorDisplayName != "Grace Hopper" {
			t.Fatalf("unexpected confluence events (%v): %+v", err, confluenceEvents)
		}
		if got := mustJSONStringSlice(t, confluenceEvents[0].ScopesJson); len(got) != 2 || got[0] != "user.read" || got[1] != "mail.read" {
			t.Fatalf("unexpected oauth scopes: %v", got)
		}
	})
}

func runBootstrapFullSync(t *testing.T, ctx context.Context, pool *pgxpool.Pool, q *gen.Queries) {
	t.Helper()
	integration := &EntraIntegration{client: fullSyncFixtureClient(t), tenantID: fullSyncTenantID}
	if err := integration.runFull(ctx, q, pool, func(registry.Event) {}); err != nil {
		t.Fatalf("bootstrap runFull() error = %v", err)
	}
}

func setNoopDeltas(c *fullSyncTestClient, suffix string) {
	c.deltaUsers = &DeltaResult[User]{DeltaLink: "delta://users-" + suffix}
	c.deltaGroups = &DeltaResult[Group]{DeltaLink: "delta://groups-" + suffix}
	c.deltaApplications = &DeltaResult[Application]{DeltaLink: "delta://applications-" + suffix}
	c.deltaServicePrincipals = &DeltaResult[ServicePrincipal]{DeltaLink: "delta://service-principals-" + suffix}
}

func assertAccountState(t *testing.T, ctx context.Context, pool *pgxpool.Pool, externalID string, wantExpired bool) {
	t.Helper()
	query := `SELECT count(*) FROM accounts WHERE source_kind = 'entra' AND source_name = $1 AND external_id = $2 AND expired_at IS NULL AND last_observed_run_id IS NOT NULL`
	if wantExpired {
		query = `SELECT count(*) FROM accounts WHERE source_kind = 'entra' AND source_name = $1 AND external_id = $2 AND expired_at IS NOT NULL`
	}
	var count int
	if err := pool.QueryRow(ctx, query, fullSyncTenantID, externalID).Scan(&count); err != nil {
		t.Fatalf("query account %s (wantExpired=%v): %v", externalID, wantExpired, err)
	}
	if count != 1 {
		t.Fatalf("account %s (wantExpired=%v) count=%d want 1", externalID, wantExpired, count)
	}
}

func entraDeltaCursorLinks(t *testing.T, ctx context.Context, q *gen.Queries) map[string]string {
	t.Helper()

	states, err := q.ListConnectorCursorStatesBySourceAndKind(ctx, gen.ListConnectorCursorStatesBySourceAndKindParams{
		SourceKind: "entra",
		SourceName: fullSyncTenantID,
		CursorKind: registry.ConnectorCursorKindGraphDelta,
	})
	if err != nil {
		t.Fatalf("ListConnectorCursorStatesBySourceAndKind(): %v", err)
	}
	links := make(map[string]string, len(states))
	for _, state := range states {
		deltaLink, err := registry.ConnectorGraphDeltaLinkFromCursorState(state)
		if err != nil {
			t.Fatalf("ConnectorGraphDeltaLinkFromCursorState(): %v", err)
		}
		links[state.Resource] = deltaLink
	}
	return links
}

func mustJSONObject(t *testing.T, raw []byte) map[string]any {
	t.Helper()
	var payload map[string]any
	if err := json.Unmarshal(raw, &payload); err != nil {
		t.Fatalf("json.Unmarshal(): %v", err)
	}
	return payload
}

func mustJSONStringSlice(t *testing.T, raw []byte) []string {
	t.Helper()
	var values []string
	if err := json.Unmarshal(raw, &values); err != nil {
		t.Fatalf("json.Unmarshal([]string): %v", err)
	}
	return values
}

func withEntraTestDB(t *testing.T, fn func(context.Context, *pgxpool.Pool, *gen.Queries)) {
	t.Helper()

	testdb.WithDatabase(t, testdb.Options{NamePrefix: "opensspm_entra"}, func(ctx context.Context, pool *pgxpool.Pool, migrator *migrate.Migrate) {
		testdb.MigrateUp(t, migrator)
		fn(ctx, pool, gen.New(pool))
	})
}
