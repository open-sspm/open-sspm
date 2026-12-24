# AWS Identity Center Connector

To sync users, groups, permission sets and account assignments, choose **Credentials** for the worker running the sync.

| Mode | Use when | What to provide |
| --- | --- | --- |
| Runtime credentials | The worker already has an AWS role or environment credentials | The AWS SDK uses its default credential chain. Saving this mode clears stored keys and the session token. |
| Access keys | The worker needs credentials saved for this source | Access key ID, secret access key and an optional session token. Leave saved values blank to retain them. |

## Required IAM Permissions

Open-SSPM calls the AWS SDK operations below. A working policy therefore needs these actions:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": [
        "ssoadmin:ListInstances",
        "ssoadmin:ListPermissionSets",
        "ssoadmin:DescribePermissionSet",
        "ssoadmin:ListAccountsForProvisionedPermissionSet",
        "ssoadmin:ListAccountAssignments",
        "identitystore:ListUsers",
        "identitystore:ListGroups",
        "identitystore:ListGroupMemberships"
      ],
      "Resource": "*"
    }
  ]
}
```

## Setup Instructions

### 1. Identify the AWS Region

Use the region where AWS Identity Center is configured.

### 2. Gather Instance Metadata

If you have a single Identity Center instance in that region, Open-SSPM can discover it automatically via `ListInstances`.

If you have multiple instances, or you want to pin the configuration explicitly, provide:

- **Instance ARN**
- **Identity Store ID**

### 3. Configure in Open-SSPM

1. Go to **Settings → Connectors**
2. Open the AWS Identity Center connector
3. Enter:
   - **Region**
   - **Display name** (optional)
   - **Credentials**: runtime credentials or access keys
   - **Instance ARN** (recommended in multi-instance environments)
   - **Identity store ID** (recommended in multi-instance environments)
4. Save the configuration
5. Enable sync and choose **Trigger sync** in **Connector health**.

## Settings

| Setting | Required | Description |
|---------|----------|-------------|
| Region | Yes | AWS region for Identity Center |
| Display name | No | Friendly label for the source |
| Credentials | Yes | `default_chain` or `access_key` |
| Access key ID | Conditional | Required for `access_key` |
| Secret access key | Conditional | Required for `access_key` |
| Session token | No | Optional for temporary credentials |
| Instance ARN | Recommended | Required when multiple instances exist |
| Identity store ID | Recommended | Required when multiple instances exist |

## Optional CloudTrail events

With `cloudtrail:LookupEvents` access, `just worker tail` reads overlapping windows of IAM Identity Center, Identity Store and SSO Admin activity. Keep full sync running for current inventory. The connector does not consume customer EventBridge or Lambda relays.

## Sync Tuning

```bash
SYNC_AWS_INTERVAL=15m
SYNC_TAIL_INTERVAL=5m
```

## Troubleshooting

### Access Denied

- Check the IAM policy includes the listed `ssoadmin` and `identitystore` actions
- Verify the runtime role or access keys are the ones Open-SSPM is actually using

### Instance Not Found

- Confirm the region is correct
- Set both Instance ARN and Identity Store ID explicitly when more than one instance exists

### Empty Results

- Verify users and assignments actually exist in Identity Center
- Trigger a fresh sync from **Settings → Connector health**

### CloudTrail Tail Is Not Running

- Confirm `open-sspm worker --lane tail` is running.
- Add `cloudtrail:LookupEvents` permission if you want audit-event tailing.
- Use the Region where the relevant Identity Center CloudTrail events are available.
