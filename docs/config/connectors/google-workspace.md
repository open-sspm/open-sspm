# Google Workspace

Both modes require a Google Cloud project with the Admin SDK enabled, a service account with domain-wide delegation, your Workspace customer ID and a delegated admin email.

| Authentication mode | Choose it when | Supply |
| --- | --- | --- |
| Service account JSON | You manage a downloaded key | The service account JSON file contents |
| ADC / Workload Identity | The worker can use Application Default Credentials | The service account email |

Saving ADC removes the stored JSON. Switching back to JSON clears the ADC email.

## Required scopes

Authorize these scopes for the service account’s numeric client ID in **Google Admin Console → Security → API controls → Domain-wide delegation**.

```
https://www.googleapis.com/auth/admin.directory.user.readonly
https://www.googleapis.com/auth/admin.directory.group.readonly
https://www.googleapis.com/auth/admin.directory.group.member.readonly
https://www.googleapis.com/auth/admin.directory.rolemanagement.readonly
https://www.googleapis.com/auth/admin.directory.user.security
https://www.googleapis.com/auth/admin.reports.audit.readonly
```

## Required Setup

### Step 1: Create a Google Cloud Project

1. Go to [Google Cloud Console](https://console.cloud.google.com/)
2. Create a new project or select existing
3. Enable the APIs:
   - Admin SDK API
   - Reports API for token audit activity and discovery

### Step 2: Create a Service Account

1. Go to IAM & Admin → Service Accounts
2. Click "Create Service Account"
3. Name: `open-sspm`
4. Grant roles: none needed (use domain-wide delegation instead)
5. Enable "Domain-wide delegation"
6. Note the Client ID (numeric ID)

### Step 3: Choose credentials

For [ADC](#alternative-adc-authentication), skip key creation. For JSON credentials, download a key.

1. Select your service account
2. Go to Keys → Add Key → Create new key
3. Choose JSON format
4. Download and save the JSON key file

### Step 4: Authorize API Scopes

1. Go to [Google Admin Console](https://admin.google.com/)
2. Security → Access and data control → API controls
3. Click "Manage Domain Wide Delegation"
4. Click "Add new"
5. Enter the Client ID from Step 2
6. Add the [required scopes](#required-scopes) and click **Authorize**.

### Step 5: Get Your Customer ID

1. In Google Admin Console, go to Account → Account settings
2. Find your "Customer ID" (starts with `C`)
3. Also note your primary domain

### Step 6: Configure in Open-SSPM

1. In **Settings → Connectors**, choose **Configure** beside Google Workspace.
2. Enter the customer ID, optional primary domain and delegated admin email.
3. Select an authentication mode and provide the JSON or service account email.
4. Enable **SaaS discovery** if needed, save and enable sync.
5. In **Connector health**, choose **Trigger sync**.

## Alternative: ADC Authentication

Instead of uploading a JSON key, you can use Application Default Credentials (ADC):

1. Set up ADC on your Open-SSPM server:
   - Use workload identity (GKE)
   - Or use `gcloud auth application-default login`
2. In connector settings:
   - Select Auth Type: ADC
   - Enter the service account email

## Connector Settings

| Setting | Required | Description |
|---------|----------|-------------|
| Customer ID | Yes | Google customer ID (starts with C) |
| Primary Domain | No | Your domain (for display) |
| Delegated Admin Email | Yes | Super admin email for API access |
| Auth Type | Yes | Service Account JSON or ADC |
| Service Account JSON | Conditional | JSON key file contents |
| Service Account Email | Conditional | For ADC auth |
| SaaS discovery | No | Use login and token activity to discover apps |

## Sync behavior

Full sync collects users, group memberships, admin roles, OAuth grants and token audit activity even when SaaS discovery is off. Token and login audit events describe activity separately from current grants. The optional `just worker tail` process reads overlapping windows of Reports activity to catch delayed events. Keep full sync running to repair inventory.

## Environment Variables

Override the sync interval:

```bash
SYNC_GOOGLE_WORKSPACE_INTERVAL=15m
SYNC_TAIL_INTERVAL=5m
```

## Troubleshooting

### "Not authorized" error

- Verify domain-wide delegation is enabled
- Check all 6 OAuth scopes are authorized in Admin Console
- Ensure the delegated admin email is a super admin

### "Customer not found" error

- Verify the customer ID is correct
- Customer ID starts with uppercase C (e.g., `C12345678`)

### Missing OAuth data

- Discovery must be enabled to sync OAuth grants
- Reports API must be enabled in Google Cloud
- Token activity may have a 24-48 hour delay
- Make sure `open-sspm worker --lane tail` is running for incremental Reports activity catch-up

### Service account issues

- Don't delete the service account - it will invalidate the connector
- If you regenerate keys, update the connector configuration

## Data Retention

- User and group data updates with each sync
- OAuth grants show current authorizations
- Token audit events may be retained based on Google Workspace settings

## Security Best Practices

1. **Dedicated service account** - Don't reuse for other purposes
2. **Minimal scopes** - Only authorize the 6 scopes listed
3. **Monitor delegation** - Review authorized apps in Google Admin Console
4. **Secure key file** - Don't commit the JSON key to version control
5. **Rotate keys** - Generate new keys periodically

## Google Workspace Editions

Required edition for full features:

| Feature | Required Edition |
|---------|-----------------|
| User/Group sync | Any Workspace edition |
| OAuth grants | Business Plus or higher |
| Token activity | Enterprise or Education |

## Next Steps

After configuring Google Workspace:

1. Run initial sync
2. Review users and groups in Identities
3. Check OAuth grants for third-party apps
4. Link any accounts needing an authoritative identity anchor
