# Vault

Use a **Token** or **AppRole** to sync identity entities, groups, ACL policies, authentication mounts and secrets engine mounts. Vault uses scheduled full syncs. The connector reads mount metadata and access relationships. Stored secret values stay in Vault.

## Before you connect

- Identify the Vault address reachable from the worker and the namespace, if any.
- Give the connector access to list and read identity entities and groups, list ACL policies, and inspect authentication and secrets engine mounts.
- For optional role inventory, allow listing and reading roles on the relevant AppRole, Kubernetes, JWT or OIDC mounts.

## Choose authentication

| Mode | Required fields | Effect of saving |
| --- | --- | --- |
| Token | Vault token | Clears any stored AppRole role ID and secret ID. |
| AppRole | Mount path, role ID and secret ID | Uses `approle` as the default path. Clears any stored token. |

When updating the same mode, leave saved credential fields blank to retain them.

## Configure and verify

1. Open **Settings → Connectors** and choose **Configure** for Vault.
2. Enter the **Vault address** and, if needed, a source display name and namespace. Leave the namespace blank for the root namespace.
3. Choose the authentication mode and fill in the fields above.
4. Open **Auth role inventory and TLS** to include roles or supply a custom CA certificate in PEM format. Keep TLS verification on.
5. Save, enable sync, then choose **Trigger sync** for Vault in **Connector health**.

Check the full sync time and any reported errors. For missing entities, confirm the namespace and access to `identity/entity/id`. For missing roles, check **Auth role inventory** and access to `auth/<mount>/role`.

See [worker coverage](/run/real-time-synchronization) for how scheduled sync differs from event collection.
