# Real-time synchronization

Keep the full worker running for current inventory. Push receivers accept events as they arrive. A tail worker polls recent changes between full runs. Neither replaces full reconciliation.

## Provider coverage

| Provider | Push | Tail | Full sync |
| --- | --- | --- | --- |
| Okta | Event Hook or EventBridge | System Log | Users, groups, apps and assignments |
| Google Workspace | — | Reports activity | Users, groups, roles and OAuth grants |
| Microsoft Entra ID | — | — | Microsoft Graph inventory and delta changes |
| GitHub | — | — | Members, teams and repository access |
| Datadog | — | Audit Logs | Users and roles |
| AWS Identity Center | — | CloudTrail when authorized | Identity Store and SSO Admin inventory |
| Vault | — | — | Entities, policies, groups, mounts and optional auth roles |

A dash means the connector has no built-in collector for that mode. See [connector setup](/config/connectors/) for prerequisites and discovery options.

## Worker Lanes

| Command | Role |
|---------|------|
| `open-sspm worker` | Full reconciliation and drift repair |
| `open-sspm worker --lane event-inbox` | Event inbox processing |
| `open-sspm worker --lane tail` | Cursor-based incremental tail jobs |
| `open-sspm worker --lane evaluator` | Event policy evaluation and canonical finding projection |

## Event policy evaluation

Run `just worker evaluator` to evaluate stored events. Review the results and their evidence in **Findings**.

## Operational Checks

- `opensspm_worker_lane_up{lane="tail"}` should be `1` when the tail worker is running.
- `opensspm_worker_lane_up{lane="evaluator"}` should be `1` when the event evaluator worker is running.
- `opensspm_event_partition_maintenance_runs_total{status="success"}` should increase on worker startup and then every maintenance interval.
- `opensspm_event_partition_ensured_until_timestamp_seconds` should stay ahead of the current date.
- Tail cursor failures are visible in `connector_cursor_state.last_error` and sync run failures where `sync_runs.run_mode = 'tail'`.

## Data Model

- `event_inbox` stores raw push deliveries for retry, dead-letter triage, and delivery-level dedupe.
- `events` stores canonical provider evidence. It is partitioned by `received_at`.
- `event_targets` stores every normalized target for multi-target provider events. The singular `events.target_*` fields are only primary-target denormalization for common queries.
- `event_dedupe_keys` is the global idempotency ledger. It prevents duplicate canonical events across partition boundaries.
- `connector_cursor_state` stores tail cursors, watermarks, error state, and full-resync flags per source/resource.

Worker processes also maintain daily `events` and `event_targets` partitions. They create partitions ahead of time and drop expired daily partitions according to `EVENT_RETENTION_DAYS`.
