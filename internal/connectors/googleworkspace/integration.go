package googleworkspace

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"log/slog"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-sspm/open-sspm/internal/connectors/configstore"
	"github.com/open-sspm/open-sspm/internal/connectors/registry"
	"github.com/open-sspm/open-sspm/internal/db/gen"
	"github.com/open-sspm/open-sspm/internal/discovery"
	"github.com/open-sspm/open-sspm/internal/identity"
	"github.com/open-sspm/open-sspm/internal/metrics"
)

const (
	googleWorkspaceAccountBatchSize       = 1000
	googleWorkspaceEntitlementBatchSize   = 2000
	googleWorkspaceAssetBatchSize         = 1000
	googleWorkspaceOwnerBatchSize         = 2000
	googleWorkspaceCredentialBatchSize    = 2000
	googleWorkspaceAuditEventBatchSize    = 2000
	googleWorkspaceDiscoveryWatermarkSkew = 15 * time.Minute
)

type GoogleWorkspaceIntegration struct {
	client           *Client
	customerID       string
	discoveryEnabled bool

	// reportsActivityLister is a test hook for the Reports API tail. Production
	// runs use client.ListLoginActivities and client.ListTokenActivities.
	reportsActivityLister func(context.Context, time.Time) ([]WorkspaceActivity, error)
}

func NewGoogleWorkspaceIntegration(client *Client, customerID string, discoveryEnabled bool) *GoogleWorkspaceIntegration {
	return &GoogleWorkspaceIntegration{
		client:           client,
		customerID:       strings.TrimSpace(customerID),
		discoveryEnabled: discoveryEnabled,
	}
}

func (i *GoogleWorkspaceIntegration) Kind() string { return configstore.KindGoogleWorkspace }

func (i *GoogleWorkspaceIntegration) Name() string { return i.customerID }

func (i *GoogleWorkspaceIntegration) Role() registry.IntegrationRole { return registry.RoleApp }

func (i *GoogleWorkspaceIntegration) SupportsRunMode(mode registry.RunMode) bool {
	if i == nil {
		return false
	}
	switch mode.Normalize() {
	case registry.RunModeDiscovery:
		return i.client != nil && i.discoveryEnabled
	case registry.RunModeTail:
		return i.client != nil || i.reportsActivityLister != nil
	default:
		return i.client != nil
	}
}

func (i *GoogleWorkspaceIntegration) InitEvents() []registry.Event {
	return []registry.Event{
		{Source: configstore.KindGoogleWorkspace, Stage: "list-users", Current: 0, Total: 1, Message: "listing Google Workspace users"},
		{Source: configstore.KindGoogleWorkspace, Stage: "list-groups", Current: 0, Total: 1, Message: "listing Google Workspace groups"},
		{Source: configstore.KindGoogleWorkspace, Stage: "write-users", Current: 0, Total: registry.UnknownTotal, Message: "writing Google Workspace users and groups"},
		{Source: configstore.KindGoogleWorkspace, Stage: "list-group-members", Current: 0, Total: registry.UnknownTotal, Message: "listing Google Workspace group members"},
		{Source: configstore.KindGoogleWorkspace, Stage: "list-admin-roles", Current: 0, Total: 1, Message: "listing Google Workspace admin roles"},
		{Source: configstore.KindGoogleWorkspace, Stage: "write-entitlements", Current: 0, Total: registry.UnknownTotal, Message: "writing Google Workspace entitlements"},
		{Source: configstore.KindGoogleWorkspace, Stage: "list-oauth-grants", Current: 0, Total: 1, Message: "listing Google Workspace OAuth grants"},
		{Source: configstore.KindGoogleWorkspace, Stage: "write-app-assets", Current: 0, Total: registry.UnknownTotal, Message: "writing Google OAuth app assets"},
		{Source: configstore.KindGoogleWorkspace, Stage: "write-owners", Current: 0, Total: registry.UnknownTotal, Message: "writing Google OAuth app owners"},
		{Source: configstore.KindGoogleWorkspace, Stage: "write-credentials", Current: 0, Total: registry.UnknownTotal, Message: "writing Google OAuth credential artifacts"},
		{Source: configstore.KindGoogleWorkspace, Stage: "list-token-audit", Current: 0, Total: 1, Message: "listing Google token audit activities"},
		{Source: configstore.KindGoogleWorkspace, Stage: "write-audit-events", Current: 0, Total: registry.UnknownTotal, Message: "writing Google credential audit events"},
		{Source: configstore.KindGoogleWorkspace, Stage: "list-discovery-events", Current: 0, Total: 1, Message: "listing Google discovery activities"},
		{Source: configstore.KindGoogleWorkspace, Stage: "normalize-discovery", Current: 0, Total: 1, Message: "normalizing discovery evidence"},
		{Source: configstore.KindGoogleWorkspace, Stage: "write-discovery", Current: 0, Total: registry.UnknownTotal, Message: "writing discovery data"},
	}
}

func (i *GoogleWorkspaceIntegration) Run(ctx context.Context, q *gen.Queries, pool *pgxpool.Pool, report func(registry.Event), mode registry.RunMode) error {
	if i == nil {
		return fmt.Errorf("google workspace integration is not configured")
	}
	switch mode.Normalize() {
	case registry.RunModeDiscovery:
		if !i.SupportsRunMode(registry.RunModeDiscovery) {
			return nil
		}
		return i.runDiscovery(ctx, q, pool, report)
	case registry.RunModeTail:
		if !i.SupportsRunMode(registry.RunModeTail) {
			return nil
		}
		return i.runReportsTail(ctx, q, pool, report)
	default:
		if i.client == nil {
			return fmt.Errorf("google workspace API client is required for full sync")
		}
		return i.runFull(ctx, q, pool, report)
	}
}

func (i *GoogleWorkspaceIntegration) runFull(ctx context.Context, q *gen.Queries, pool *pgxpool.Pool, report func(registry.Event)) error {
	started := time.Now()
	runID, err := registry.StartSyncRun(ctx, q, configstore.KindGoogleWorkspace, i.customerID)
	if err != nil {
		return err
	}

	report(registry.Event{Source: configstore.KindGoogleWorkspace, Stage: "list-users", Current: 0, Total: 1, Message: "listing users"})
	users, err := i.client.ListUsers(ctx, i.customerID)
	if err != nil {
		report(registry.Event{Source: configstore.KindGoogleWorkspace, Stage: "list-users", Message: err.Error(), Err: err})
		return registry.FailSyncRun(ctx, q, runID, err, registry.SyncErrorKindAPI)
	}
	report(registry.Event{Source: configstore.KindGoogleWorkspace, Stage: "list-users", Current: 1, Total: 1, Message: fmt.Sprintf("found %d users", len(users))})

	report(registry.Event{Source: configstore.KindGoogleWorkspace, Stage: "list-groups", Current: 0, Total: 1, Message: "listing groups"})
	groups, err := i.client.ListGroups(ctx, i.customerID)
	if err != nil {
		report(registry.Event{Source: configstore.KindGoogleWorkspace, Stage: "list-groups", Message: err.Error(), Err: err})
		return registry.FailSyncRun(ctx, q, runID, err, registry.SyncErrorKindAPI)
	}
	report(registry.Event{Source: configstore.KindGoogleWorkspace, Stage: "list-groups", Current: 1, Total: 1, Message: fmt.Sprintf("found %d groups", len(groups))})

	accounts := buildGoogleWorkspaceAccountRows(users, groups)
	report(registry.Event{
		Source:  configstore.KindGoogleWorkspace,
		Stage:   "write-users",
		Current: 0,
		Total:   int64(len(accounts)),
		Message: fmt.Sprintf("writing %d users and groups", len(accounts)),
	})
	if _, err := registry.WriteSourceAccountRows(ctx, q, registry.WriteSourceAccountRowsParams{
		SourceKind: configstore.KindGoogleWorkspace,
		SourceName: i.customerID,
		RunID:      runID,
		BatchSize:  googleWorkspaceAccountBatchSize,
		Rows:       accounts,
		OnBatch:    registry.BatchProgressCallback(report, configstore.KindGoogleWorkspace, "write-users", "accounts"),
	}); err != nil {
		err = fmt.Errorf("upsert google workspace accounts: %w", err)
		report(registry.Event{Source: configstore.KindGoogleWorkspace, Stage: "write-users", Message: err.Error(), Err: err})
		return registry.FailSyncRun(ctx, q, runID, err, registry.SyncErrorKindDB)
	}

	groupEntitlements, err := i.collectGroupMemberEntitlements(ctx, report, groups)
	if err != nil {
		report(registry.Event{Source: configstore.KindGoogleWorkspace, Stage: "list-group-members", Message: err.Error(), Err: err})
		return registry.FailSyncRun(ctx, q, runID, err, registry.SyncErrorKindAPI)
	}

	report(registry.Event{Source: configstore.KindGoogleWorkspace, Stage: "list-admin-roles", Current: 0, Total: 1, Message: "listing admin role assignments"})
	roles, err := i.client.ListAdminRoles(ctx, i.customerID)
	if err != nil {
		report(registry.Event{Source: configstore.KindGoogleWorkspace, Stage: "list-admin-roles", Message: err.Error(), Err: err})
		return registry.FailSyncRun(ctx, q, runID, err, registry.SyncErrorKindAPI)
	}
	assignments, err := i.client.ListAdminRoleAssignments(ctx, i.customerID)
	if err != nil {
		report(registry.Event{Source: configstore.KindGoogleWorkspace, Stage: "list-admin-roles", Message: err.Error(), Err: err})
		return registry.FailSyncRun(ctx, q, runID, err, registry.SyncErrorKindAPI)
	}
	report(registry.Event{Source: configstore.KindGoogleWorkspace, Stage: "list-admin-roles", Current: 1, Total: 1, Message: fmt.Sprintf("found %d roles and %d assignments", len(roles), len(assignments))})

	adminEntitlements := buildGoogleWorkspaceAdminRoleEntitlements(roles, assignments)
	allEntitlements := make([]registry.EntitlementRow, 0, len(groupEntitlements)+len(adminEntitlements))
	allEntitlements = append(allEntitlements, groupEntitlements...)
	allEntitlements = append(allEntitlements, adminEntitlements...)
	report(registry.Event{Source: configstore.KindGoogleWorkspace, Stage: "write-entitlements", Current: 0, Total: int64(len(allEntitlements)), Message: fmt.Sprintf("writing %d entitlements", len(allEntitlements))})
	if _, err := registry.WriteEntitlementRows(ctx, q, registry.WriteEntitlementRowsParams{
		SourceKind: configstore.KindGoogleWorkspace,
		SourceName: i.customerID,
		RunID:      runID,
		BatchSize:  googleWorkspaceEntitlementBatchSize,
		Rows:       allEntitlements,
		OnBatch:    registry.BatchProgressCallback(report, configstore.KindGoogleWorkspace, "write-entitlements", "entitlements"),
	}); err != nil {
		err = fmt.Errorf("upsert google workspace entitlements: %w", err)
		report(registry.Event{Source: configstore.KindGoogleWorkspace, Stage: "write-entitlements", Message: err.Error(), Err: err})
		return registry.FailSyncRun(ctx, q, runID, err, registry.SyncErrorKindDB)
	}

	report(registry.Event{Source: configstore.KindGoogleWorkspace, Stage: "list-oauth-grants", Current: 0, Total: 1, Message: "listing OAuth grants"})
	grants, err := i.client.ListOAuthTokenGrants(ctx)
	if err != nil {
		report(registry.Event{Source: configstore.KindGoogleWorkspace, Stage: "list-oauth-grants", Message: err.Error(), Err: err})
		return registry.FailSyncRun(ctx, q, runID, err, registry.SyncErrorKindAPI)
	}
	report(registry.Event{Source: configstore.KindGoogleWorkspace, Stage: "list-oauth-grants", Current: 1, Total: 1, Message: fmt.Sprintf("found %d OAuth grants", len(grants))})

	assets, owners, credentials := i.buildOAuthInventoryRows(grants, users)
	report(registry.Event{Source: configstore.KindGoogleWorkspace, Stage: "write-app-assets", Current: 0, Total: int64(len(assets)), Message: fmt.Sprintf("writing %d app assets", len(assets))})
	if _, err := registry.WriteAppAssetRows(ctx, q, registry.WriteAppAssetRowsParams{
		SourceKind: configstore.KindGoogleWorkspace,
		SourceName: i.customerID,
		RunID:      runID,
		BatchSize:  googleWorkspaceAssetBatchSize,
		Rows:       assets,
		OnBatch:    registry.BatchProgressCallback(report, configstore.KindGoogleWorkspace, "write-app-assets", "app assets"),
	}); err != nil {
		err = fmt.Errorf("upsert google app assets: %w", err)
		report(registry.Event{Source: configstore.KindGoogleWorkspace, Stage: "write-app-assets", Message: err.Error(), Err: err})
		return registry.FailSyncRun(ctx, q, runID, err, registry.SyncErrorKindDB)
	}
	report(registry.Event{Source: configstore.KindGoogleWorkspace, Stage: "write-owners", Current: 0, Total: int64(len(owners)), Message: fmt.Sprintf("writing %d owners", len(owners))})
	if _, err := registry.WriteAppAssetOwnerRows(ctx, q, registry.WriteAppAssetOwnerRowsParams{
		SourceKind: configstore.KindGoogleWorkspace,
		SourceName: i.customerID,
		RunID:      runID,
		BatchSize:  googleWorkspaceOwnerBatchSize,
		Rows:       owners,
		OnBatch:    registry.BatchProgressCallback(report, configstore.KindGoogleWorkspace, "write-owners", "owners"),
	}); err != nil {
		err = fmt.Errorf("upsert google app owners: %w", err)
		report(registry.Event{Source: configstore.KindGoogleWorkspace, Stage: "write-owners", Message: err.Error(), Err: err})
		return registry.FailSyncRun(ctx, q, runID, err, registry.SyncErrorKindDB)
	}
	report(registry.Event{Source: configstore.KindGoogleWorkspace, Stage: "write-credentials", Current: 0, Total: int64(len(credentials)), Message: fmt.Sprintf("writing %d credentials", len(credentials))})
	if _, err := registry.WriteCredentialArtifactRows(ctx, q, registry.WriteCredentialArtifactRowsParams{
		SourceKind: configstore.KindGoogleWorkspace,
		SourceName: i.customerID,
		RunID:      runID,
		BatchSize:  googleWorkspaceCredentialBatchSize,
		Rows:       credentials,
		OnBatch:    registry.BatchProgressCallback(report, configstore.KindGoogleWorkspace, "write-credentials", "credentials"),
	}); err != nil {
		err = fmt.Errorf("upsert google credentials: %w", err)
		report(registry.Event{Source: configstore.KindGoogleWorkspace, Stage: "write-credentials", Message: err.Error(), Err: err})
		return registry.FailSyncRun(ctx, q, runID, err, registry.SyncErrorKindDB)
	}

	report(registry.Event{Source: configstore.KindGoogleWorkspace, Stage: "list-token-audit", Current: 0, Total: 1, Message: "listing token audit activities"})
	tokenActivities, err := i.client.ListTokenActivities(ctx, nil)
	if err != nil {
		report(registry.Event{Source: configstore.KindGoogleWorkspace, Stage: "list-token-audit", Message: err.Error(), Err: err})
		return registry.FailSyncRun(ctx, q, runID, err, registry.SyncErrorKindAPI)
	}
	report(registry.Event{Source: configstore.KindGoogleWorkspace, Stage: "list-token-audit", Current: 1, Total: 1, Message: fmt.Sprintf("found %d token audit activities", len(tokenActivities))})

	auditRows := buildGoogleWorkspaceAuditEventRows(tokenActivities)
	report(registry.Event{Source: configstore.KindGoogleWorkspace, Stage: "write-audit-events", Current: 0, Total: int64(len(auditRows)), Message: fmt.Sprintf("writing %d audit events", len(auditRows))})
	if _, err := registry.WriteCredentialAuditEventRows(ctx, q, registry.WriteCredentialAuditEventRowsParams{
		SourceKind: configstore.KindGoogleWorkspace,
		SourceName: i.customerID,
		BatchSize:  googleWorkspaceAuditEventBatchSize,
		Rows:       auditRows,
		OnBatch:    registry.BatchProgressCallback(report, configstore.KindGoogleWorkspace, "write-audit-events", "audit events"),
	}); err != nil {
		err = fmt.Errorf("upsert google audit events: %w", err)
		report(registry.Event{Source: configstore.KindGoogleWorkspace, Stage: "write-audit-events", Message: err.Error(), Err: err})
		return registry.FailSyncRun(ctx, q, runID, err, registry.SyncErrorKindDB)
	}

	if err := registry.FinalizeAppRun(ctx, q, pool, runID, configstore.KindGoogleWorkspace, i.customerID, time.Since(started)); err != nil {
		return registry.FailSyncRun(ctx, q, runID, err, registry.SyncErrorKindDB)
	}

	slog.Info("google workspace sync complete",
		"customer_id", i.customerID,
		"users", len(users),
		"groups", len(groups),
		"entitlements", len(allEntitlements),
		"oauth_assets", len(assets),
		"oauth_grants", len(credentials),
		"token_audit_events", len(auditRows),
	)
	return nil
}

func (i *GoogleWorkspaceIntegration) runDiscovery(ctx context.Context, q *gen.Queries, pool *pgxpool.Pool, report func(registry.Event)) error {
	started := time.Now()
	runID, err := registry.StartSyncRunWithMode(ctx, q, configstore.KindGoogleWorkspace, i.customerID, registry.RunModeDiscovery)
	if err != nil {
		return err
	}

	if err := i.syncDiscovery(ctx, q, report, runID); err != nil {
		report(registry.Event{Source: configstore.KindGoogleWorkspace, Stage: "write-discovery", Message: err.Error(), Err: err})
		return registry.FailSyncRun(ctx, q, runID, err, registry.SyncErrorKindUnknown)
	}
	if err := registry.FinalizeDiscoveryRunWithHooks(ctx, q, pool, runID, configstore.KindGoogleWorkspace, i.customerID, time.Since(started), nil, func(ctx context.Context, qtx *gen.Queries) error {
		return i.seedGoogleWorkspaceAutoBindings(ctx, qtx, runID)
	}); err != nil {
		return registry.FailSyncRun(ctx, q, runID, err, registry.SyncErrorKindDB)
	}
	slog.Info("google workspace discovery sync complete", "customer_id", i.customerID)
	return nil
}

func buildGoogleWorkspaceAccountRows(users []WorkspaceUser, groups []WorkspaceGroup) []registry.SourceAccountRow {
	rows := make([]registry.SourceAccountRow, 0, len(users)+len(groups))
	for _, user := range users {
		externalID := strings.TrimSpace(user.ID)
		if externalID == "" {
			continue
		}
		email := identity.NormalizeEmail(strings.TrimSpace(user.PrimaryEmail))
		displayName := strings.TrimSpace(user.Name.FullName)
		if displayName == "" {
			displayName = email
		}
		if displayName == "" {
			displayName = externalID
		}
		status := "active"
		if user.Suspended {
			status = "suspended"
		}

		raw := registry.WithEntityCategory(registry.MarshalJSON(map[string]any{
			"id":            externalID,
			"primary_email": strings.TrimSpace(user.PrimaryEmail),
			"full_name":     strings.TrimSpace(user.Name.FullName),
			"suspended":     user.Suspended,
			"status":        status,
		}), registry.EntityCategoryUser)

		rows = append(rows, registry.SourceAccountRow{
			ExternalID:     externalID,
			Email:          email,
			DisplayName:    displayName,
			AccountKind:    googleWorkspaceUserAccountKind(user),
			EntityCategory: registry.EntityCategoryUser,
			RawJSON:        raw,
		})
	}

	for _, group := range groups {
		externalID := strings.TrimSpace(group.ID)
		if externalID == "" {
			continue
		}
		email := identity.NormalizeEmail(strings.TrimSpace(group.Email))
		displayName := strings.TrimSpace(group.Name)
		if displayName == "" {
			displayName = email
		}
		if displayName == "" {
			displayName = externalID
		}

		raw := registry.WithEntityCategory(registry.MarshalJSON(map[string]any{
			"id":     externalID,
			"email":  strings.TrimSpace(group.Email),
			"name":   strings.TrimSpace(group.Name),
			"status": "active",
		}), registry.EntityCategoryGroup)

		rows = append(rows, registry.SourceAccountRow{
			ExternalID:     externalID,
			Email:          email,
			DisplayName:    displayName,
			AccountKind:    registry.AccountKindUnknown,
			EntityCategory: registry.EntityCategoryGroup,
			RawJSON:        raw,
		})
	}
	return rows
}

func googleWorkspaceUserAccountKind(user WorkspaceUser) string {
	signal := registry.ClassifyKindFromSignals(user.Name.FullName, user.PrimaryEmail, user.ID)
	if signal != registry.AccountKindUnknown {
		return signal
	}
	email := identity.NormalizeEmail(user.PrimaryEmail)
	if strings.HasSuffix(email, ".gserviceaccount.com") {
		return registry.AccountKindService
	}
	if email != "" {
		return registry.AccountKindHuman
	}
	return registry.AccountKindUnknown
}

func (i *GoogleWorkspaceIntegration) collectGroupMemberEntitlements(ctx context.Context, report func(registry.Event), groups []WorkspaceGroup) ([]registry.EntitlementRow, error) {
	if len(groups) == 0 {
		return nil, nil
	}
	rows := make([]registry.EntitlementRow, 0)
	report(registry.Event{Source: configstore.KindGoogleWorkspace, Stage: "list-group-members", Current: 0, Total: int64(len(groups)), Message: fmt.Sprintf("listing members for %d groups", len(groups))})

	for idx, group := range groups {
		groupID := strings.TrimSpace(group.ID)
		if groupID == "" {
			continue
		}
		members, err := i.client.ListGroupMembers(ctx, groupID)
		if err != nil {
			return nil, fmt.Errorf("list group members for %s: %w", groupID, err)
		}
		for _, member := range members {
			memberID := strings.TrimSpace(member.ID)
			if memberID == "" {
				continue
			}
			permission := strings.ToLower(strings.TrimSpace(member.Role))
			if permission == "" {
				permission = "member"
			}
			rows = append(rows, registry.EntitlementRow{
				AccountExternalID: memberID,
				Kind:              "google_group_member",
				Resource:          "google_group:" + groupID,
				Permission:        permission,
				RawJSON: registry.MarshalJSON(map[string]any{
					"group_id":      groupID,
					"group_email":   strings.TrimSpace(group.Email),
					"group_name":    strings.TrimSpace(group.Name),
					"member_id":     memberID,
					"member_email":  strings.TrimSpace(member.Email),
					"member_type":   strings.TrimSpace(member.Type),
					"member_status": strings.TrimSpace(member.Status),
					"member_role":   permission,
				}),
			})
		}
		report(registry.Event{
			Source:  configstore.KindGoogleWorkspace,
			Stage:   "list-group-members",
			Current: int64(idx + 1),
			Total:   int64(len(groups)),
			Message: fmt.Sprintf("groups %d/%d", idx+1, len(groups)),
		})
	}
	return rows, nil
}

func buildGoogleWorkspaceAdminRoleEntitlements(roles []WorkspaceAdminRole, assignments []WorkspaceAdminRoleAssignment) []registry.EntitlementRow {
	roleByID := make(map[string]WorkspaceAdminRole, len(roles))
	for _, role := range roles {
		roleID := strings.TrimSpace(role.RoleID)
		if roleID == "" {
			continue
		}
		roleByID[roleID] = role
	}

	rows := make([]registry.EntitlementRow, 0, len(assignments))
	for _, assignment := range assignments {
		roleID := strings.TrimSpace(assignment.RoleID)
		assignedTo := strings.TrimSpace(assignment.AssignedTo)
		if roleID == "" || assignedTo == "" {
			continue
		}
		permission := strings.ToLower(strings.TrimSpace(assignment.ScopeType))
		if permission == "" {
			permission = "global"
		}
		roleName := ""
		if role, ok := roleByID[roleID]; ok {
			roleName = strings.TrimSpace(role.RoleName)
		}
		rows = append(rows, registry.EntitlementRow{
			AccountExternalID: assignedTo,
			Kind:              "google_admin_role",
			Resource:          "google_admin_role:" + roleID,
			Permission:        permission,
			RawJSON: registry.MarshalJSON(map[string]any{
				"role_id":       roleID,
				"role_name":     roleName,
				"assigned_to":   assignedTo,
				"assignee_type": strings.TrimSpace(assignment.AssigneeType),
				"scope_type":    strings.TrimSpace(assignment.ScopeType),
				"org_unit_id":   strings.TrimSpace(assignment.OrgUnitID),
			}),
		})
	}
	return rows
}

func (i *GoogleWorkspaceIntegration) buildOAuthInventoryRows(grants []WorkspaceOAuthTokenGrant, users []WorkspaceUser) ([]registry.AppAssetRow, []registry.AppAssetOwnerRow, []registry.CredentialArtifactRow) {
	userByID := make(map[string]WorkspaceUser, len(users))
	for _, user := range users {
		userByID[strings.TrimSpace(user.ID)] = user
	}

	assetByExternalID := map[string]registry.AppAssetRow{}
	ownerRows := make([]registry.AppAssetOwnerRow, 0, len(grants))
	credentialRows := make([]registry.CredentialArtifactRow, 0, len(grants))

	for _, grant := range grants {
		clientExternalID := googleWorkspaceClientExternalID(grant)
		displayName := strings.TrimSpace(grant.DisplayText)
		if displayName == "" {
			displayName = clientExternalID
		}

		assetRow := registry.AppAssetRow{
			AssetKind:        "google_oauth_client",
			ExternalID:       clientExternalID,
			ParentExternalID: "",
			DisplayName:      displayName,
			Status:           "active",
			CreatedAtSource:  pgtype.Timestamptz{},
			UpdatedAtSource:  pgtype.Timestamptz{},
			RawJSON: registry.MarshalJSON(map[string]any{
				"client_id":    strings.TrimSpace(grant.ClientID),
				"display_text": strings.TrimSpace(grant.DisplayText),
				"native_app":   grant.NativeApp,
				"anonymous":    grant.Anonymous,
			}),
		}
		if _, exists := assetByExternalID[clientExternalID]; !exists {
			assetByExternalID[clientExternalID] = assetRow
		}

		ownerExternalID := strings.TrimSpace(grant.UserKey)
		ownerEmail := ""
		ownerDisplayName := ownerExternalID
		if user, ok := userByID[ownerExternalID]; ok {
			ownerEmail = identity.NormalizeEmail(strings.TrimSpace(user.PrimaryEmail))
			ownerDisplayName = strings.TrimSpace(user.Name.FullName)
			if ownerDisplayName == "" {
				ownerDisplayName = ownerEmail
			}
		}
		if ownerDisplayName == "" {
			ownerDisplayName = ownerExternalID
		}
		if ownerEmail == "" {
			ownerEmail = identity.NormalizeEmail(ownerExternalID)
		}

		if ownerExternalID != "" {
			ownerRows = append(ownerRows, registry.AppAssetOwnerRow{
				AssetKind:        "google_oauth_client",
				AssetExternalID:  clientExternalID,
				OwnerKind:        "google_user",
				OwnerExternalID:  ownerExternalID,
				OwnerDisplayName: ownerDisplayName,
				OwnerEmail:       ownerEmail,
				RawJSON: registry.MarshalJSON(map[string]any{
					"user_key": ownerExternalID,
					"email":    ownerEmail,
				}),
			})
		}

		credentialRows = append(credentialRows, registry.CredentialArtifactRow{
			AssetRefKind:          "google_oauth_client",
			AssetRefExternalID:    registry.AppAssetRefExternalID("google_oauth_client", clientExternalID),
			CredentialKind:        "google_oauth_grant",
			ExternalID:            googleWorkspaceGrantExternalID(clientExternalID, ownerExternalID),
			DisplayName:           displayName,
			Fingerprint:           "",
			ScopeJSON:             discovery.ScopesJSON(grant.Scopes),
			Status:                "active",
			CreatedAtSource:       pgtype.Timestamptz{},
			ExpiresAtSource:       pgtype.Timestamptz{},
			LastUsedAtSource:      pgtype.Timestamptz{},
			CreatedByKind:         "google_user",
			CreatedByExternalID:   ownerExternalID,
			CreatedByDisplayName:  ownerDisplayName,
			ApprovedByKind:        "",
			ApprovedByExternalID:  "",
			ApprovedByDisplayName: "",
			RawJSON: registry.MarshalJSON(map[string]any{
				"user_key":     ownerExternalID,
				"client_id":    strings.TrimSpace(grant.ClientID),
				"display_text": strings.TrimSpace(grant.DisplayText),
				"scopes":       discovery.NormalizeScopes(grant.Scopes),
				"native_app":   grant.NativeApp,
				"anonymous":    grant.Anonymous,
			}),
		})
	}

	assets := make([]registry.AppAssetRow, 0, len(assetByExternalID))
	for _, row := range assetByExternalID {
		assets = append(assets, row)
	}
	return assets, ownerRows, credentialRows
}

func googleWorkspaceClientExternalID(grant WorkspaceOAuthTokenGrant) string {
	clientID := strings.TrimSpace(grant.ClientID)
	if clientID != "" {
		return clientID
	}
	h := fnv.New64a()
	_, _ = h.Write([]byte(strings.TrimSpace(grant.UserKey)))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(strings.TrimSpace(grant.DisplayText)))
	for _, scope := range discovery.NormalizeScopes(grant.Scopes) {
		_, _ = h.Write([]byte{0})
		_, _ = h.Write([]byte(scope))
	}
	return fmt.Sprintf("google_oauth_client:%x", h.Sum64())
}

func googleWorkspaceGrantExternalID(clientExternalID, userKey string) string {
	clientExternalID = strings.TrimSpace(clientExternalID)
	userKey = strings.TrimSpace(userKey)
	h := fnv.New64a()
	_, _ = h.Write([]byte(clientExternalID))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(userKey))
	return fmt.Sprintf("grant:%s:%x", clientExternalID, h.Sum64())
}

func buildGoogleWorkspaceAuditEventRows(activities []WorkspaceActivity) []registry.CredentialAuditEventRow {
	now := time.Now().UTC()
	rows := make([]registry.CredentialAuditEventRow, 0, len(activities))
	for _, activity := range activities {
		observedAt := parseGoogleTime(activity.ID.Time)
		if observedAt.IsZero() {
			observedAt = now
		}
		actorExternalID := strings.TrimSpace(activity.Actor.ProfileID)
		actorEmail := identity.NormalizeEmail(strings.TrimSpace(activity.Actor.Email))
		if actorExternalID == "" {
			actorExternalID = actorEmail
		}

		for idx, event := range activity.Events {
			clientID, clientName, _ := discoverySourceFromActivityEvent(event)
			if clientID == "" {
				continue
			}
			eventType := strings.TrimSpace(event.Name)
			if eventType == "" {
				eventType = strings.TrimSpace(event.Type)
			}
			if eventType == "" {
				eventType = "token.activity"
			}
			rows = append(rows, registry.CredentialAuditEventRow{
				EventExternalID:      activityEventExternalID("token", activity, idx),
				EventType:            eventType,
				EventTime:            registry.PgTimestamptzPtr(&observedAt),
				ActorKind:            "google_user",
				ActorExternalID:      actorExternalID,
				ActorDisplayName:     actorEmail,
				TargetKind:           "google_oauth_client",
				TargetExternalID:     clientID,
				TargetDisplayName:    clientName,
				CredentialKind:       "google_oauth_grant",
				CredentialExternalID: googleWorkspaceGrantExternalID(clientID, actorExternalID),
				RawJSON:              registry.NormalizeJSON(activity.RawJSON),
			})
		}
	}
	return rows
}

func (i *GoogleWorkspaceIntegration) syncDiscovery(ctx context.Context, q *gen.Queries, report func(registry.Event), runID int64) error {
	now := time.Now().UTC()
	report(registry.Event{Source: configstore.KindGoogleWorkspace, Stage: "list-discovery-events", Current: 0, Total: 1, Message: "listing login and token activities"})

	defaultSince := now.Add(-7 * 24 * time.Hour)
	loginSince := defaultSince
	latestLoginAt, err := q.GetLatestSaaSDiscoveryObservedAtBySourceAndSignalKind(ctx, gen.GetLatestSaaSDiscoveryObservedAtBySourceAndSignalKindParams{
		SourceKind: configstore.KindGoogleWorkspace,
		SourceName: i.customerID,
		SignalKind: discovery.SignalKindIDPSSO,
	})
	if err != nil {
		metrics.DiscoveryIngestFailuresTotal.WithLabelValues(configstore.KindGoogleWorkspace, discovery.SignalKindIDPSSO, "watermark_query_error").Inc()
		return fmt.Errorf("query latest login discovery watermark: %w", err)
	}
	if latestLoginAt.Valid {
		candidate := latestLoginAt.Time.UTC().Add(-googleWorkspaceDiscoveryWatermarkSkew)
		if candidate.After(loginSince) {
			loginSince = candidate
		}
	}

	tokenSince := defaultSince
	latestTokenAt, err := q.GetLatestSaaSDiscoveryObservedAtBySourceAndSignalKind(ctx, gen.GetLatestSaaSDiscoveryObservedAtBySourceAndSignalKindParams{
		SourceKind: configstore.KindGoogleWorkspace,
		SourceName: i.customerID,
		SignalKind: discovery.SignalKindOAuth,
	})
	if err != nil {
		metrics.DiscoveryIngestFailuresTotal.WithLabelValues(configstore.KindGoogleWorkspace, discovery.SignalKindOAuth, "watermark_query_error").Inc()
		return fmt.Errorf("query latest token discovery watermark: %w", err)
	}
	if latestTokenAt.Valid {
		candidate := latestTokenAt.Time.UTC().Add(-googleWorkspaceDiscoveryWatermarkSkew)
		if candidate.After(tokenSince) {
			tokenSince = candidate
		}
	}

	loginActivities, err := i.client.ListLoginActivities(ctx, &loginSince)
	if err != nil {
		metrics.DiscoveryIngestFailuresTotal.WithLabelValues(configstore.KindGoogleWorkspace, discovery.SignalKindIDPSSO, "api_error").Inc()
		return fmt.Errorf("list google login activities: %w", err)
	}
	tokenActivities, err := i.client.ListTokenActivities(ctx, &tokenSince)
	if err != nil {
		metrics.DiscoveryIngestFailuresTotal.WithLabelValues(configstore.KindGoogleWorkspace, discovery.SignalKindOAuth, "api_error").Inc()
		return fmt.Errorf("list google token activities: %w", err)
	}
	tokenGrants, err := i.client.ListOAuthTokenGrants(ctx)
	if err != nil {
		metrics.DiscoveryIngestFailuresTotal.WithLabelValues(configstore.KindGoogleWorkspace, discovery.SignalKindOAuth, "api_error").Inc()
		return fmt.Errorf("list google oauth token grants: %w", err)
	}
	report(registry.Event{Source: configstore.KindGoogleWorkspace, Stage: "list-discovery-events", Current: 1, Total: 1, Message: fmt.Sprintf("found %d login events, %d token activities, and %d grants", len(loginActivities), len(tokenActivities), len(tokenGrants))})

	report(registry.Event{Source: configstore.KindGoogleWorkspace, Stage: "normalize-discovery", Current: 0, Total: 1, Message: "normalizing discovery evidence"})
	sources, events := i.normalizeDiscovery(loginActivities, tokenActivities, tokenGrants, now)
	report(registry.Event{Source: configstore.KindGoogleWorkspace, Stage: "normalize-discovery", Current: 1, Total: 1, Message: fmt.Sprintf("normalized %d source rows and %d events", len(sources), len(events))})

	if err := discovery.WriteRows(ctx, q, discovery.WriteRowsParams{
		SourceKind: configstore.KindGoogleWorkspace,
		SourceName: i.customerID,
		RunID:      runID,
		Sources:    sources,
		Events:     events,
		Report:     registry.DiscoveryProgressReporter(report),
	}); err != nil {
		metrics.DiscoveryIngestFailuresTotal.WithLabelValues(configstore.KindGoogleWorkspace, discovery.SignalKindIDPSSO, "db_error").Inc()
		return err
	}
	return nil
}

func (i *GoogleWorkspaceIntegration) normalizeDiscovery(loginActivities, tokenActivities []WorkspaceActivity, tokenGrants []WorkspaceOAuthTokenGrant, now time.Time) ([]discovery.SourceRow, []discovery.EventRow) {
	sourceByID := map[string]discovery.SourceRow{}
	events := make([]discovery.EventRow, 0, len(loginActivities)+len(tokenActivities)+len(tokenGrants))

	upsertSource := func(sourceAppID, sourceAppName, sourceDomain, sourceVendor string, seenAt time.Time) (discovery.AppMetadata, bool) {
		sourceAppID = strings.TrimSpace(sourceAppID)
		if sourceAppID == "" {
			return discovery.AppMetadata{}, false
		}
		sourceAppName = strings.TrimSpace(sourceAppName)
		if sourceAppName == "" {
			sourceAppName = sourceAppID
		}
		if seenAt.IsZero() {
			seenAt = now
		}
		metadata := discovery.BuildMetadata(discovery.CanonicalInput{
			SourceKind:       configstore.KindGoogleWorkspace,
			SourceName:       i.customerID,
			SourceAppID:      sourceAppID,
			SourceAppName:    sourceAppName,
			SourceDomain:     sourceDomain,
			SourceVendorName: sourceVendor,
		})
		current := sourceByID[sourceAppID]
		if current.SourceAppID == "" || seenAt.After(current.SeenAt) {
			sourceByID[sourceAppID] = discovery.SourceRow{
				CanonicalKey:     metadata.CanonicalKey,
				SourceAppID:      sourceAppID,
				SourceAppName:    sourceAppName,
				SourceAppDomain:  metadata.Domain,
				SourceVendorName: metadata.VendorName,
				SourceCategory:   metadata.Category,
				SeenAt:           seenAt,
			}
		}
		return metadata, true
	}

	appendActivityEvents := func(activities []WorkspaceActivity, signalKind, eventPrefix string, withScopes bool) {
		for _, activity := range activities {
			observedAt := parseGoogleTime(activity.ID.Time)
			if observedAt.IsZero() {
				observedAt = now
			}
			actorExternalID := strings.TrimSpace(activity.Actor.ProfileID)
			actorEmail := identity.NormalizeEmail(strings.TrimSpace(activity.Actor.Email))
			if actorExternalID == "" {
				actorExternalID = actorEmail
			}
			for idx, event := range activity.Events {
				sourceAppID, sourceAppName, sourceDomain := discoverySourceFromActivityEvent(event)
				metadata, ok := upsertSource(sourceAppID, sourceAppName, sourceDomain, sourceAppName, observedAt)
				if !ok {
					continue
				}
				var scopes []string
				if withScopes {
					scopes = discovery.NormalizeScopes(append(event.ParameterValues("scope"), event.ParameterValues("scopes")...))
				}
				events = append(events, discovery.EventRow{
					CanonicalKey:     metadata.CanonicalKey,
					SignalKind:       signalKind,
					EventExternalID:  activityEventExternalID(eventPrefix, activity, idx),
					SourceAppID:      sourceAppID,
					SourceAppName:    sourceAppName,
					SourceAppDomain:  metadata.Domain,
					SourceVendorName: metadata.VendorName,
					SourceCategory:   metadata.Category,
					ActorExternalID:  actorExternalID,
					ActorEmail:       actorEmail,
					ActorDisplayName: actorEmail,
					ObservedAt:       observedAt,
					Scopes:           scopes,
					RawJSON:          registry.NormalizeJSON(activity.RawJSON),
				})
			}
		}
	}

	appendActivityEvents(loginActivities, discovery.SignalKindIDPSSO, "login", false)
	appendActivityEvents(tokenActivities, discovery.SignalKindOAuth, "token", true)

	for _, grant := range tokenGrants {
		sourceAppID := googleWorkspaceClientExternalID(grant)
		sourceAppName := strings.TrimSpace(grant.DisplayText)
		metadata, ok := upsertSource(sourceAppID, sourceAppName, "", sourceAppName, now)
		if !ok {
			continue
		}
		userKey := strings.TrimSpace(grant.UserKey)
		actorEmail := identity.NormalizeEmail(userKey)
		events = append(events, discovery.EventRow{
			CanonicalKey:     metadata.CanonicalKey,
			SignalKind:       discovery.SignalKindOAuth,
			EventExternalID:  "inventory:" + googleWorkspaceGrantExternalID(sourceAppID, userKey),
			SourceAppID:      sourceAppID,
			SourceAppName:    sourceAppName,
			SourceAppDomain:  metadata.Domain,
			SourceVendorName: metadata.VendorName,
			SourceCategory:   metadata.Category,
			ActorExternalID:  userKey,
			ActorEmail:       actorEmail,
			ActorDisplayName: actorEmail,
			ObservedAt:       now,
			Scopes:           discovery.NormalizeScopes(grant.Scopes),
			RawJSON:          registry.NormalizeJSON(grant.RawJSON),
		})
	}

	sources := make([]discovery.SourceRow, 0, len(sourceByID))
	for _, row := range sourceByID {
		sources = append(sources, row)
	}
	return sources, events
}

func discoverySourceFromActivity(activity WorkspaceActivity) (string, string, string) {
	return discoverySourceFromParamLookup(activity.ParameterValues)
}

func discoverySourceFromActivityEvent(event WorkspaceActivityEvent) (string, string, string) {
	return discoverySourceFromParamLookup(event.ParameterValues)
}

func discoverySourceFromParamLookup(lookup func(string) []string) (string, string, string) {
	firstParam := func(names ...string) string {
		for _, name := range names {
			for _, value := range lookup(name) {
				if trimmed := strings.TrimSpace(value); trimmed != "" {
					return trimmed
				}
			}
		}
		return ""
	}
	sourceAppID := firstParam(
		"client_id",
		"clientId",
		"oauth_client_id",
		"app_id",
		"application_id",
		"applicationName",
	)
	sourceAppName := firstParam(
		"display_name",
		"application_name",
		"app_name",
		"client_name",
		"target_app_name",
	)
	sourceDomain := firstParam(
		"app_domain",
		"domain",
		"host",
		"url",
	)
	if sourceAppID == "" {
		sourceAppID = sourceAppName
	}
	if sourceAppName == "" {
		sourceAppName = sourceAppID
	}
	return strings.TrimSpace(sourceAppID), strings.TrimSpace(sourceAppName), strings.TrimSpace(sourceDomain)
}

func activityEventExternalID(prefix string, activity WorkspaceActivity, idx int) string {
	prefix = strings.TrimSpace(prefix)
	if prefix == "" {
		prefix = "event"
	}
	unique := strings.TrimSpace(activity.ID.UniqueQualifier)
	if unique != "" {
		return fmt.Sprintf("%s:%s:%d", prefix, unique, idx)
	}
	h := fnv.New64a()
	_, _ = h.Write([]byte(strings.TrimSpace(activity.ID.Time)))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(strings.TrimSpace(activity.Actor.ProfileID)))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(strings.TrimSpace(activity.Actor.Email)))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(strings.TrimSpace(activity.EventName())))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(fmt.Sprintf("%d", idx)))
	return fmt.Sprintf("%s:%x", prefix, h.Sum64())
}

func (i *GoogleWorkspaceIntegration) seedGoogleWorkspaceAutoBindings(ctx context.Context, q *gen.Queries, runID int64) error {
	appIDs, err := q.ListSaaSAppIDsFromSourcesSeenInRunBySource(ctx, gen.ListSaaSAppIDsFromSourcesSeenInRunBySourceParams{
		SourceKind:  configstore.KindGoogleWorkspace,
		SourceName:  i.customerID,
		SeenInRunID: runID,
	})
	if err != nil {
		return fmt.Errorf("list google discovery auto-bind candidates: %w", err)
	}
	if len(appIDs) == 0 {
		return nil
	}

	bindings := make([]gen.UpsertSaaSAppBindingParams, 0, len(appIDs))
	for _, appID := range appIDs {
		sources, err := q.ListSaaSAppSourcesBySaaSAppID(ctx, appID)
		if err != nil {
			return fmt.Errorf("list source rows for saas app %d: %w", appID, err)
		}
		shouldBind := false
		for _, source := range sources {
			if strings.TrimSpace(source.SourceKind) != configstore.KindGoogleWorkspace || strings.TrimSpace(source.SourceName) != i.customerID {
				continue
			}
			sourceAppID := strings.TrimSpace(source.SourceAppID)
			if sourceAppID == "" {
				continue
			}
			_, err := q.GetAppAssetBySourceAndKindAndExternalID(ctx, gen.GetAppAssetBySourceAndKindAndExternalIDParams{
				SourceKind: configstore.KindGoogleWorkspace,
				SourceName: i.customerID,
				AssetKind:  "google_oauth_client",
				ExternalID: sourceAppID,
			})
			if err == nil {
				shouldBind = true
				break
			}
			if !errors.Is(err, pgx.ErrNoRows) {
				return fmt.Errorf("lookup google managed app asset for saas app %d: %w", appID, err)
			}
		}
		if !shouldBind {
			continue
		}

		bindings = append(bindings, gen.UpsertSaaSAppBindingParams{
			SaasAppID:           appID,
			ConnectorKind:       configstore.KindGoogleWorkspace,
			ConnectorSourceName: i.customerID,
			BindingSource:       "auto",
			Confidence:          0.8,
			IsPrimary:           false,
			CreatedByAuthUserID: pgtype.Int8{},
		})
	}

	return registry.UpsertAndRecomputeSaaSAppBindings(ctx, q, bindings)
}
