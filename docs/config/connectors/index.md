# Connectors

Choose a provider to see the required credentials, permissions and setup steps. Every connector supports scheduled inventory sync.

| Setup | Inventory and evidence | Additional collection |
| --- | --- | --- |
| [Okta](/config/connectors/okta) | Users, groups, apps and assignments | SaaS discovery, System Log tail, Event Hook and EventBridge |
| [Google Workspace](/config/connectors/google-workspace) | Users, groups, admin roles and OAuth grants | SaaS discovery and Reports activity tail |
| [Microsoft Entra ID](/config/connectors/entra) | Directory roles, users, groups, app registrations and service principals | SaaS discovery and Graph changes during full sync |
| [GitHub](/config/connectors/github) | Members, teams and repository access | Optional SCIM email lookup |
| [Datadog](/config/connectors/datadog) | Users, roles and role assignments | Audit Logs tail |
| [AWS Identity Center](/config/connectors/aws) | Users, groups, permission sets and account assignments | CloudTrail tail with access |
| [Vault](/config/connectors/vault) | Entities, groups, policies and mounts | Optional auth role inventory |

## Connect a provider

1. Open **Settings → Connectors** as an admin. Choose **Configure** beside the provider.
2. Enter credentials and select any optional collection modes. **Save** preserves the current sync state.
3. Turn on **Enabled** to start syncing. For Okta or Entra, review **Use as identity source** before changing how accounts are linked.
4. Choose **Trigger sync** in the connector’s **Connector health** menu. Check the last successful run for each enabled lane.

**Resync now** in Settings requests a global sync. See [running workers](/run/) for queue and inline modes.

## SaaS discovery

Enable **SaaS discovery** on Okta, Google Workspace or Entra, set `SYNC_DISCOVERY_ENABLED=1` and run `just worker discovery` for scheduled discovery. Check **Discovered apps** and **Hotspots** after the first successful run.

[Real-time synchronization](/run/real-time-synchronization) covers push, tail and evaluation workers. Keep the full worker running to reconcile inventory.

## Account linking

Open-SSPM uses [identity evidence](/architecture/identity-graph) to link accounts. If a link is missing, open the provider’s accounts needing an anchor. An admin can search for an identity with an authoritative account, confirm the match and save the link. Manual links persist across syncs.

## Security Notes

- Connector secrets are encrypted at rest with `CONNECTOR_SECRET_KEY`
- Prefer read-only credentials where the source system supports them
- Rotate connector credentials periodically

## Troubleshooting

### Sync Failures

Check:

1. The connector credentials are still valid
2. The source-side permissions are sufficient
3. Background workers are running
4. The connector health page shows the latest error details

### Missing Data

Check:

1. The connector is configured and enabled
2. A sync has completed successfully
3. The relevant lane is running (full, discovery, event-inbox, tail, or evaluator)
