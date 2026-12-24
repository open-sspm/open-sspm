# Architecture

The API serves the UI and accepts administrative changes. Workers collect provider data and update the Postgres records behind each page. An available API can still show stale data if a worker stops.

## From provider to page

| Stage | What happens | Where to check |
| --- | --- | --- |
| Configure | The API saves source settings and encrypted credentials. Enabling sync is a separate action. | **Settings → Connectors** |
| Collect | Full sync reconciles provider inventory. Discovery, push and tail workers collect additional evidence where supported. | **Settings → Connector health** |
| Link | The [identity graph](/architecture/identity-graph) connects accounts to people or non-human identities while preserving provider access records. | **Identities** and **Identity resolution** |
| Evaluate | Evaluation turns supported checks and event evidence into findings for review. | **Posture** and **Findings** |

## Trace a missing result

Check the configured source and last successful run first. If the account exists, check its identity link. For a missing event, check the provider’s [collection modes](/run/real-time-synchronization) and the [workers](/run/) running for that installation.
