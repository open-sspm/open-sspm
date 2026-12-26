package vault

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-sspm/open-sspm/internal/connectors/registry"
	"github.com/open-sspm/open-sspm/internal/db/gen"
)

const (
	vaultUserBatchSize        = 1000
	vaultEntitlementBatchSize = 5000
	vaultAssetBatchSize       = 1000
)

type VaultIntegration struct {
	client        *Client
	sourceName    string
	scanAuthRoles bool
}

func NewVaultIntegration(client *Client, sourceName string, scanAuthRoles bool) *VaultIntegration {
	name := strings.TrimSpace(sourceName)
	if name == "" {
		name = "vault"
	}
	return &VaultIntegration{
		client:        client,
		sourceName:    name,
		scanAuthRoles: scanAuthRoles,
	}
}

func (i *VaultIntegration) Kind() string { return "vault" }
func (i *VaultIntegration) Name() string { return i.sourceName }
func (i *VaultIntegration) Role() registry.IntegrationRole {
	return registry.RoleApp
}

func (i *VaultIntegration) InitEvents() []registry.Event {
	return []registry.Event{
		{Source: "vault", Stage: "list-entities", Current: 0, Total: 1, Message: "listing Vault identity entities"},
		{Source: "vault", Stage: "list-groups", Current: 0, Total: 1, Message: "listing Vault identity groups"},
		{Source: "vault", Stage: "list-mounts", Current: 0, Total: 1, Message: "listing Vault auth and secrets mounts"},
		{Source: "vault", Stage: "list-auth-roles", Current: 0, Total: 1, Message: "listing Vault auth roles"},
		{Source: "vault", Stage: "write-users", Current: 0, Total: registry.UnknownTotal, Message: "writing Vault principals"},
		{Source: "vault", Stage: "write-entitlements", Current: 0, Total: registry.UnknownTotal, Message: "writing Vault policy and membership entitlements"},
		{Source: "vault", Stage: "write-assets", Current: 0, Total: registry.UnknownTotal, Message: "writing Vault mounts and auth role assets"},
	}
}

func (i *VaultIntegration) Run(ctx context.Context, q *gen.Queries, pool *pgxpool.Pool, report func(registry.Event), _ registry.RunMode) error {
	started := time.Now()
	slog.Info("syncing Vault", "source", i.sourceName)

	runID, err := registry.StartSyncRun(ctx, q, "vault", i.sourceName)
	if err != nil {
		return err
	}

	entities, err := i.client.ListEntities(ctx)
	if err != nil {
		report(registry.Event{Source: "vault", Stage: "list-entities", Message: err.Error(), Err: err})
		return registry.FailSyncRun(ctx, q, runID, err, registry.SyncErrorKindAPI)
	}
	report(registry.Event{
		Source:  "vault",
		Stage:   "list-entities",
		Current: 1,
		Total:   1,
		Message: fmt.Sprintf("found %d entities", len(entities)),
	})

	groups, err := i.client.ListGroups(ctx)
	if err != nil {
		report(registry.Event{Source: "vault", Stage: "list-groups", Message: err.Error(), Err: err})
		return registry.FailSyncRun(ctx, q, runID, err, registry.SyncErrorKindAPI)
	}
	report(registry.Event{
		Source:  "vault",
		Stage:   "list-groups",
		Current: 1,
		Total:   1,
		Message: fmt.Sprintf("found %d groups", len(groups)),
	})

	authMounts, err := i.client.ListAuthMounts(ctx)
	if err != nil {
		report(registry.Event{Source: "vault", Stage: "list-mounts", Message: err.Error(), Err: err})
		return registry.FailSyncRun(ctx, q, runID, err, registry.SyncErrorKindAPI)
	}
	secretsMounts, err := i.client.ListSecretsMounts(ctx)
	if err != nil {
		report(registry.Event{Source: "vault", Stage: "list-mounts", Message: err.Error(), Err: err})
		return registry.FailSyncRun(ctx, q, runID, err, registry.SyncErrorKindAPI)
	}
	report(registry.Event{
		Source:  "vault",
		Stage:   "list-mounts",
		Current: 1,
		Total:   1,
		Message: fmt.Sprintf("found %d auth mounts and %d secrets mounts", len(authMounts), len(secretsMounts)),
	})

	authRoles := make([]AuthRole, 0)
	if i.scanAuthRoles {
		authRoles, err = i.client.ListAuthRoles(ctx, authMounts)
		if err != nil {
			report(registry.Event{Source: "vault", Stage: "list-auth-roles", Message: err.Error(), Err: err})
			return registry.FailSyncRun(ctx, q, runID, err, registry.SyncErrorKindAPI)
		}
	}
	report(registry.Event{
		Source:  "vault",
		Stage:   "list-auth-roles",
		Current: 1,
		Total:   1,
		Message: fmt.Sprintf("found %d auth roles", len(authRoles)),
	})

	accountRows := buildVaultAccountRows(entities, groups, authRoles)
	report(registry.Event{Source: "vault", Stage: "write-users", Current: 0, Total: int64(len(accountRows)), Message: fmt.Sprintf("writing %d principals", len(accountRows))})
	if _, err := registry.WriteSourceAccountRows(ctx, q, registry.WriteSourceAccountRowsParams{
		SourceKind: "vault",
		SourceName: i.sourceName,
		RunID:      runID,
		BatchSize:  vaultUserBatchSize,
		Rows:       accountRows,
		OnBatch:    registry.BatchProgressCallback(report, "vault", "write-users", "principals"),
	}); err != nil {
		report(registry.Event{Source: "vault", Stage: "write-users", Message: err.Error(), Err: err})
		return registry.FailSyncRun(ctx, q, runID, err, registry.SyncErrorKindDB)
	}

	entitlementRows := buildVaultEntitlementRows(entities, groups, authRoles)
	report(registry.Event{Source: "vault", Stage: "write-entitlements", Current: 0, Total: int64(len(entitlementRows)), Message: fmt.Sprintf("writing %d entitlements", len(entitlementRows))})
	if _, err := registry.WriteEntitlementRows(ctx, q, registry.WriteEntitlementRowsParams{
		SourceKind: "vault",
		SourceName: i.sourceName,
		RunID:      runID,
		BatchSize:  vaultEntitlementBatchSize,
		Rows:       entitlementRows,
		OnBatch:    registry.BatchProgressCallback(report, "vault", "write-entitlements", "entitlements"),
	}); err != nil {
		report(registry.Event{Source: "vault", Stage: "write-entitlements", Message: err.Error(), Err: err})
		return registry.FailSyncRun(ctx, q, runID, err, registry.SyncErrorKindDB)
	}

	assetRows := buildVaultAssetRows(authMounts, secretsMounts, authRoles)
	report(registry.Event{Source: "vault", Stage: "write-assets", Current: 0, Total: int64(len(assetRows)), Message: fmt.Sprintf("writing %d app assets", len(assetRows))})
	if _, err := registry.WriteAppAssetRows(ctx, q, registry.WriteAppAssetRowsParams{
		SourceKind: "vault",
		SourceName: i.sourceName,
		RunID:      runID,
		BatchSize:  vaultAssetBatchSize,
		Rows:       assetRows,
		OnBatch:    registry.BatchProgressCallback(report, "vault", "write-assets", "assets"),
	}); err != nil {
		report(registry.Event{Source: "vault", Stage: "write-assets", Message: err.Error(), Err: err})
		return registry.FailSyncRun(ctx, q, runID, err, registry.SyncErrorKindDB)
	}

	if err := registry.FinalizeAppRun(ctx, q, pool, runID, "vault", i.sourceName, time.Since(started)); err != nil {
		return registry.FailSyncRun(ctx, q, runID, err, registry.SyncErrorKindDB)
	}

	slog.Info(
		"vault sync complete",
		"source", i.sourceName,
		"entities", len(entities),
		"groups", len(groups),
		"auth_mounts", len(authMounts),
		"secrets_mounts", len(secretsMounts),
		"auth_roles", len(authRoles),
		"accounts", len(accountRows),
		"entitlements", len(entitlementRows),
		"assets", len(assetRows),
	)
	return nil
}

func buildVaultAccountRows(entities []Entity, groups []Group, authRoles []AuthRole) []registry.SourceAccountRow {
	byExternalID := make(map[string]registry.SourceAccountRow, len(entities)+len(groups)+len(authRoles))

	for _, entity := range entities {
		entityID := strings.TrimSpace(entity.ID)
		if entityID == "" {
			continue
		}
		status := "active"
		if entity.Disabled {
			status = "disabled"
		}
		displayName := registry.FirstNonEmptyTrimmed(entity.Name, entityID)
		row := registry.SourceAccountRow{
			ExternalID:     "entity:" + entityID,
			Email:          strings.ToLower(strings.TrimSpace(bestEntityEmail(entity))),
			DisplayName:    displayName,
			AccountKind:    registry.NormalizeAccountKind(vaultEntityAccountKind(entity)),
			EntityCategory: registry.NormalizeEntityCategory(registry.EntityCategoryEntity),
			RawJSON:        registry.NormalizeJSON(registry.WithEntityCategory(withAccountStatus(entity.RawJSON, status), registry.EntityCategoryEntity)),
		}
		byExternalID[row.ExternalID] = row
	}

	for _, group := range groups {
		groupID := strings.TrimSpace(group.ID)
		groupExternalID := vaultGroupExternalID(groupID)
		if groupExternalID != "" {
			displayName := registry.FirstNonEmptyTrimmed(group.Name, groupID, groupExternalID)
			byExternalID[groupExternalID] = registry.SourceAccountRow{
				ExternalID:     groupExternalID,
				DisplayName:    displayName,
				AccountKind:    registry.NormalizeAccountKind(registry.AccountKindService),
				EntityCategory: registry.NormalizeEntityCategory(registry.EntityCategoryGroup),
				RawJSON:        registry.NormalizeJSON(registry.WithEntityCategory(withAccountStatus(group.RawJSON, "active"), registry.EntityCategoryGroup)),
			}
		}

		for _, memberID := range group.MemberEntityIDs {
			memberID = strings.TrimSpace(memberID)
			if memberID == "" {
				continue
			}
			externalID := "entity:" + memberID
			if _, exists := byExternalID[externalID]; exists {
				continue
			}
			byExternalID[externalID] = registry.SourceAccountRow{
				ExternalID:     externalID,
				DisplayName:    memberID,
				AccountKind:    registry.NormalizeAccountKind(registry.AccountKindUnknown),
				EntityCategory: registry.NormalizeEntityCategory(registry.EntityCategoryEntity),
				RawJSON: registry.WithEntityCategory(registry.MarshalJSON(map[string]any{
					"id":     memberID,
					"status": "active",
					"source": "vault_group_membership",
				}), registry.EntityCategoryEntity),
			}
		}
	}

	for _, role := range authRoles {
		externalID := vaultRoleExternalID(role.AuthType, role.MountPath, role.Name)
		if externalID == "" {
			continue
		}
		row := registry.SourceAccountRow{
			ExternalID:     externalID,
			DisplayName:    registry.FirstNonEmptyTrimmed(role.Name, externalID),
			AccountKind:    registry.NormalizeAccountKind(registry.AccountKindService),
			EntityCategory: registry.NormalizeEntityCategory(registry.EntityCategoryAuthRole),
			RawJSON:        registry.NormalizeJSON(registry.WithEntityCategory(withAccountStatus(role.RawJSON, "active"), registry.EntityCategoryAuthRole)),
		}
		byExternalID[row.ExternalID] = row
	}

	rows := make([]registry.SourceAccountRow, 0, len(byExternalID))
	for _, row := range byExternalID {
		rows = append(rows, row)
	}
	return rows
}

func buildVaultEntitlementRows(entities []Entity, groups []Group, authRoles []AuthRole) []registry.EntitlementRow {
	seen := make(map[string]struct{})
	rows := make([]registry.EntitlementRow, 0)

	add := func(row registry.EntitlementRow) {
		row.AccountExternalID = strings.TrimSpace(row.AccountExternalID)
		row.Kind = strings.TrimSpace(row.Kind)
		row.Resource = strings.TrimSpace(row.Resource)
		row.Permission = strings.TrimSpace(row.Permission)
		if row.AccountExternalID == "" || row.Kind == "" || row.Resource == "" || row.Permission == "" {
			return
		}
		key := row.AccountExternalID + "::" + row.Kind + "::" + row.Resource + "::" + row.Permission
		if _, ok := seen[key]; ok {
			return
		}
		seen[key] = struct{}{}
		rows = append(rows, row)
	}

	for _, entity := range entities {
		entityID := strings.TrimSpace(entity.ID)
		if entityID == "" {
			continue
		}
		for _, policy := range entity.Policies {
			policy = strings.TrimSpace(policy)
			if policy == "" {
				continue
			}
			add(registry.EntitlementRow{
				AccountExternalID: "entity:" + entityID,
				Kind:              "vault_entity_policy",
				Resource:          "vault_policy:" + policy,
				Permission:        "attached",
				RawJSON: registry.MarshalJSON(map[string]any{
					"entity_id": entityID,
					"policy":    policy,
				}),
			})
		}
	}

	for _, group := range groups {
		groupID := strings.TrimSpace(group.ID)
		groupRef := registry.FirstNonEmptyTrimmed(group.Name, groupID)
		if groupRef == "" {
			continue
		}
		groupResource := "vault_group:" + groupRef
		memberEntityIDs := registry.DistinctNonEmptyStrings(group.MemberEntityIDs)
		for _, memberID := range memberEntityIDs {
			add(registry.EntitlementRow{
				AccountExternalID: "entity:" + memberID,
				Kind:              "vault_group_member",
				Resource:          groupResource,
				Permission:        "member",
				RawJSON: registry.MarshalJSON(map[string]any{
					"group_id":   groupID,
					"group_name": group.Name,
					"member_id":  memberID,
				}),
			})
			for _, policy := range registry.DistinctNonEmptyStrings(group.Policies) {
				add(registry.EntitlementRow{
					AccountExternalID: "entity:" + memberID,
					Kind:              "vault_group_policy",
					Resource:          "vault_policy:" + policy,
					Permission:        "attached",
					RawJSON: registry.MarshalJSON(map[string]any{
						"group_id":   groupID,
						"group_name": group.Name,
						"member_id":  memberID,
						"policy":     policy,
					}),
				})
			}
		}
	}

	for _, role := range authRoles {
		externalID := vaultRoleExternalID(role.AuthType, role.MountPath, role.Name)
		if externalID == "" {
			continue
		}
		for _, policy := range registry.DistinctNonEmptyStrings(role.Policies) {
			add(registry.EntitlementRow{
				AccountExternalID: externalID,
				Kind:              "vault_auth_role_policy",
				Resource:          "vault_policy:" + policy,
				Permission:        "attached",
				RawJSON: registry.MarshalJSON(map[string]any{
					"auth_type": role.AuthType,
					"mount":     role.MountPath,
					"role":      role.Name,
					"policy":    policy,
				}),
			})
		}
	}

	return rows
}

func buildVaultAssetRows(authMounts []AuthMount, secretsMounts []SecretsMount, authRoles []AuthRole) []registry.AppAssetRow {
	seen := make(map[string]struct{})
	rows := make([]registry.AppAssetRow, 0, len(authMounts)+len(secretsMounts)+len(authRoles))

	add := func(row registry.AppAssetRow) {
		row.AssetKind = strings.TrimSpace(row.AssetKind)
		row.ExternalID = strings.TrimSpace(row.ExternalID)
		row.ParentExternalID = strings.TrimSpace(row.ParentExternalID)
		row.DisplayName = strings.TrimSpace(row.DisplayName)
		row.Status = strings.TrimSpace(row.Status)
		if row.AssetKind == "" || row.ExternalID == "" {
			return
		}
		if row.DisplayName == "" {
			row.DisplayName = row.ExternalID
		}
		if row.Status == "" {
			row.Status = "active"
		}
		key := row.AssetKind + "::" + row.ExternalID
		if _, ok := seen[key]; ok {
			return
		}
		seen[key] = struct{}{}
		rows = append(rows, row)
	}

	for _, mount := range authMounts {
		add(registry.AppAssetRow{
			AssetKind:   "vault_auth_mount",
			ExternalID:  mount.Path,
			DisplayName: registry.FirstNonEmptyTrimmed(mount.Description, mount.Path),
			Status:      registry.FirstNonEmptyTrimmed(mount.Type, "active"),
			RawJSON:     mount.RawJSON,
		})
	}

	for _, mount := range secretsMounts {
		add(registry.AppAssetRow{
			AssetKind:   "vault_secrets_mount",
			ExternalID:  mount.Path,
			DisplayName: registry.FirstNonEmptyTrimmed(mount.Description, mount.Path),
			Status:      registry.FirstNonEmptyTrimmed(mount.Type, "active"),
			RawJSON:     mount.RawJSON,
		})
	}

	for _, role := range authRoles {
		externalID := vaultRoleExternalID(role.AuthType, role.MountPath, role.Name)
		if externalID == "" {
			continue
		}
		add(registry.AppAssetRow{
			AssetKind:        "vault_auth_role",
			ExternalID:       externalID,
			ParentExternalID: strings.TrimSpace(role.MountPath),
			DisplayName:      registry.FirstNonEmptyTrimmed(role.Name, externalID),
			Status:           registry.FirstNonEmptyTrimmed(role.AuthType, "active"),
			RawJSON:          role.RawJSON,
		})
	}

	return rows
}

func bestEntityEmail(entity Entity) string {
	metadataCandidates := []string{
		entity.Metadata["email"],
		entity.Metadata["mail"],
		entity.Metadata["user_email"],
		entity.Metadata["upn"],
		entity.Metadata["user_principal_name"],
	}
	for _, candidate := range metadataCandidates {
		if email := normalizeEmail(candidate); email != "" {
			return email
		}
	}

	for _, alias := range entity.Aliases {
		aliasCandidates := []string{
			alias.Metadata["email"],
			alias.Metadata["mail"],
			alias.Metadata["upn"],
			alias.Name,
		}
		for _, candidate := range aliasCandidates {
			if email := normalizeEmail(candidate); email != "" {
				return email
			}
		}
	}
	return ""
}

func normalizeEmail(raw string) string {
	email := strings.ToLower(strings.TrimSpace(raw))
	if strings.Count(email, "@") != 1 {
		return ""
	}
	parts := strings.Split(email, "@")
	if strings.TrimSpace(parts[0]) == "" || strings.TrimSpace(parts[1]) == "" {
		return ""
	}
	return email
}

func withAccountStatus(raw []byte, status string) []byte {
	status = strings.TrimSpace(status)
	if status == "" {
		status = "active"
	}
	payload := map[string]any{}
	if len(raw) > 0 {
		_ = json.Unmarshal(raw, &payload)
	}
	payload["status"] = status
	return registry.MarshalJSON(payload)
}

func vaultRoleExternalID(authType, mountPath, roleName string) string {
	authType = strings.TrimSpace(authType)
	mountPath = strings.Trim(strings.TrimSpace(mountPath), "/")
	roleName = strings.TrimSpace(roleName)
	if authType == "" || mountPath == "" || roleName == "" {
		return ""
	}
	return "role:" + authType + ":" + mountPath + ":" + roleName
}
