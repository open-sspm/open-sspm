# Microsoft Entra ID

Start with a tenant, an application registration and admin consent for Microsoft Graph. Collect directory users, groups, roles, enterprise app access, app registrations and service principals.

## Graph permissions

For directory sync, grant these application permissions and confirm admin consent.

- `User.Read.All`
- `Group.Read.All`
- `Application.Read.All`
- `AppRoleAssignment.Read.All`
- `RoleManagement.Read.Directory`

For discovery, also grant:

- `AuditLog.Read.All`
- `Directory.Read.All`
- `DelegatedPermissionGrant.Read.All`

## Setup Instructions

### 1. Register an Application

Create an Entra application registration for Open-SSPM and note:

- **Application (client) ID**
- **Directory (tenant) ID**

### 2. Create a Client Secret

Create a client secret and save the value immediately.

### 3. Grant Graph Permissions

Add the application permissions listed above and grant admin consent.

### 4. Configure in Open-SSPM

1. Go to **Settings → Connectors**
2. Open the Microsoft Entra ID connector
3. Enter:
   - **Tenant ID**
   - **Client ID**
   - **Client secret**
   - **SaaS discovery** if needed
4. Save the configuration
5. Enable sync and choose **Trigger sync** in **Connector health**.

## Sync behavior

The first sync bootstraps Microsoft Graph delta cursors for users, groups, app registrations, and service principals. Later syncs use those cursors to pull only changes and explicit deletes. Owners and app-role entitlements are reconciled from the current delta-backed inventory. Microsoft Graph does not expose the same delta shape for those relationships, so incremental runs still make per-asset owner and assignment calls. Credential audit events are pulled incrementally from the latest stored event time.

Graph changes run within full sync. The connector has no separate push receiver or tail worker.

## Sync Tuning

```bash
SYNC_ENTRA_INTERVAL=15m
```

## Troubleshooting

### Invalid Client Secret

- Confirm the secret has not expired
- Recreate it if necessary

### Insufficient Privileges

- Verify the Graph application permissions were granted
- Re-run admin consent if needed

### Discovery Data Missing

- Enable discovery on the connector
- Confirm the extra discovery permissions were granted
- Make sure the discovery worker is running
