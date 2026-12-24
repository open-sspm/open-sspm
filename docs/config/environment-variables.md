# Environment Variables Reference

Use the Go defaults below unless your deployment overrides them. Select a variable for an example.

| Variable | When to set it | Default |
| --- | --- | --- |
| [`DATABASE_URL`](#database-url) | Every process | None |
| [`CONNECTOR_SECRET_KEY`](#connector-secret-key) | Stored credentials, unless using a file | None |
| [`CONNECTOR_SECRET_KEY_FILE`](#connector-secret-key-file) | File instead of inline key | None |
| [`HTTP_ADDR`](#http-addr) | Change the API listener | `:8080` |
| [`METRICS_ADDR`](#metrics-addr) | Expose metrics | Disabled |
| [`STATIC_DIR`](#static-dir) | Override asset lookup | Automatic |
| [`STARTUP_READ_MODEL_REBUILD_MODE`](#startup-read-model-rebuild-mode) | Force a rebuild | `auto` |
| [`LOG_FORMAT`](#log-format) | Change log output | `json` |
| [`LOG_LEVEL`](#log-level) | Change verbosity | `info` |
| [`AUTH_COOKIE_SECURE`](#auth-cookie-secure) | Use `1` for HTTPS | `0` |
| [`TRUSTED_PROXY_CIDRS`](#trusted-proxy-cidrs) | Additional trusted proxies | Private, link-local, loopback |
| [`DEV_SEED_ADMIN`](#dev-seed-admin) | Local test account only | `0` |
| [`SYNC_FULL_ENABLED`](#sync-full-enabled) | Control inventory sync | `1` |
| [`SYNC_INTERVAL`](#sync-interval) | Full sync cadence | `15m` |
| [`SYNC_DISCOVERY_INTERVAL`](#sync-discovery-interval) | Discovery cadence | `15m` |
| [`SYNC_TAIL_INTERVAL`](#sync-tail-interval) | Incremental collection | `5m` |
| [`SYNC_DISCOVERY_ENABLED`](#sync-discovery-enabled) | Control discovery | `1` |
| [`EVENT_INBOX_ENABLED`](#event-inbox-enabled) | Control push processing | `1` |
| [`RESYNC_ENABLED`](#resync-enabled) | Allow manual resync | `1` |
| [`RESYNC_MODE`](#resync-mode) | Choose queue or inline | `signal` |
| [`GLOBAL_EVAL_MODE`](#global-eval-mode) | Evaluation behavior | `best_effort` |
| [`SYNC_LOCK_MODE`](#sync-lock-mode) | Lock strategy | `lease` |
| [`SYNC_LOCK_TTL`](#sync-lock-ttl) | Lease duration | `60s` |
| [`SYNC_LOCK_HEARTBEAT_INTERVAL`](#sync-lock-heartbeat-interval) | Lease renewal cadence | `15s` |
| [`SYNC_LOCK_HEARTBEAT_TIMEOUT`](#sync-lock-heartbeat-timeout) | Lease renewal timeout | `15s` |
| [`SYNC_LOCK_INSTANCE_ID`](#sync-lock-instance-id) | Label the worker | Hostname |
| [`SYNC_FAILURE_BACKOFF_MAX`](#sync-failure-backoff-max) | Cap retries | 10 × lane interval |
| [`SYNC_OKTA_WORKERS`](#sync-okta-workers) | Okta concurrency | `3` |
| [`SYNC_GITHUB_WORKERS`](#sync-github-workers) | GitHub concurrency | `6` |
| [`SYNC_DATADOG_WORKERS`](#sync-datadog-workers) | Datadog concurrency | `3` |

See also [provider intervals](#per-connector-intervals), [inbox processing](#event-inbox), [event evaluation](#event-evaluator-worker) and [event retention](#event-storage-maintenance).

## Database and connector credentials

### DATABASE_URL

PostgreSQL connection URL for migrations, the API and every worker.

```bash
DATABASE_URL=postgres://user:password@host:port/database?sslmode=require
```

Examples:

- Local development: `postgres://postgres:postgres@localhost:5432/opensspm?sslmode=disable`
- Production with SSL: `postgres://user:pass@db.example.com:5432/opensspm?sslmode=require`

### CONNECTOR_SECRET_KEY

The API and every worker use the same key to read stored connector credentials.

Generate a new key:

```bash
openssl rand -base64 32
```

::: warning
Store this key securely. Losing it means stored connector credentials must be entered again.
:::

### CONNECTOR_SECRET_KEY_FILE

Alternative to `CONNECTOR_SECRET_KEY`. Path to a file containing the base64-encoded key.

```bash
CONNECTOR_SECRET_KEY_FILE=/etc/open-sspm/connector-secret-key
```

## Server Configuration

### HTTP_ADDR

Address and port for the HTTP server.

- **Default:** `:8080`

```bash
HTTP_ADDR=:8080
```

### METRICS_ADDR

Address for the metrics endpoint.

- **Default in the Go binary:** disabled (`""`)
- **Disable explicitly with:** `off`, `disabled`, or `false`
- **Common deployment value:** `127.0.0.1:9090`

```bash
METRICS_ADDR=127.0.0.1:9090
```

### STATIC_DIR

Absolute path to static assets. If unset, Open-SSPM searches common `web/static` locations relative to the working directory and executable path.

```bash
STATIC_DIR=/opt/open-sspm/web/static
```

### STARTUP_READ_MODEL_REBUILD_MODE

`auto` rebuilds missing projections at startup. Set `always` to rebuild on each restart.

## Logging

### LOG_FORMAT

- **Values:** `json`, `text`
- **Default:** `json`

```bash
LOG_FORMAT=json
```

### LOG_LEVEL

- **Values:** `debug`, `info`, `warn`, `error`
- **Default:** `info`

```bash
LOG_LEVEL=info
```

## Authentication

### AUTH_COOKIE_SECURE

- **Values:** `0`, `1`
- **Default:** `0`

```bash
AUTH_COOKIE_SECURE=1
```

Set this to `1` when users access Open-SSPM over HTTPS.

### TRUSTED_PROXY_CIDRS

Comma-separated CIDRs to trust when deriving client IPs from `X-Forwarded-For`.

```bash
TRUSTED_PROXY_CIDRS=35.191.0.0/16,130.211.0.0/22
```

By default, private, link-local, and loopback ranges are trusted.

### DEV_SEED_ADMIN

Development-only helper that creates `admin@admin.com` / `admin` if no auth users exist.

- **Values:** `0`, `1`
- **Default:** `0`

```bash
DEV_SEED_ADMIN=1
```

## Sync

### SYNC_FULL_ENABLED

- **Values:** `0`, `1`
- **Default:** `1`

Controls the full-sync lane everywhere it can be triggered. When disabled, the
full worker should not run and API-triggered resyncs will not enqueue full-sync
jobs.

```bash
SYNC_FULL_ENABLED=1
```

### SYNC_INTERVAL

- **Default:** `15m`

```bash
SYNC_INTERVAL=15m
```

### SYNC_DISCOVERY_INTERVAL

- **Default:** `15m`

```bash
SYNC_DISCOVERY_INTERVAL=15m
```

### SYNC_TAIL_INTERVAL

Cadence for the incremental tail worker. Tail jobs are also woken by the event inbox when a provider event should trigger a scoped catch-up.

- **Default:** `5m`

```bash
SYNC_TAIL_INTERVAL=5m
```

### SYNC_DISCOVERY_ENABLED

- **Values:** `0`, `1`
- **Default:** `1`

```bash
SYNC_DISCOVERY_ENABLED=1
```

### EVENT_INBOX_ENABLED

Controls event inbox receivers and the worker lane that drains `event_inbox`.

- **Values:** `0`, `1`
- **Default:** `1`

```bash
EVENT_INBOX_ENABLED=1
```

### RESYNC_ENABLED

- **Values:** `0`, `1`
- **Default:** `1`

```bash
RESYNC_ENABLED=1
```

### RESYNC_MODE

- **Values:** `signal`, `inline`
- **Default:** `signal`

```bash
RESYNC_MODE=signal
```

### GLOBAL_EVAL_MODE

- **Values:** `best_effort`, `strict`
- **Default:** `best_effort`

```bash
GLOBAL_EVAL_MODE=best_effort
```

## Sync Locking

### SYNC_LOCK_MODE

Locking mechanism for sync coordination.

- **Values:** `lease`, `advisory`
- **Default:** `lease`

```bash
SYNC_LOCK_MODE=lease
```

### SYNC_LOCK_TTL

- **Default:** `60s`

```bash
SYNC_LOCK_TTL=60s
```

### SYNC_LOCK_HEARTBEAT_INTERVAL

- **Default:** `15s`

```bash
SYNC_LOCK_HEARTBEAT_INTERVAL=15s
```

### SYNC_LOCK_HEARTBEAT_TIMEOUT

- **Default:** `15s`

```bash
SYNC_LOCK_HEARTBEAT_TIMEOUT=15s
```

### SYNC_LOCK_INSTANCE_ID

Optional instance identifier for lock observability. If unset, Open-SSPM falls back to `HOSTNAME` or the OS hostname.

```bash
SYNC_LOCK_INSTANCE_ID=worker-01
```

## Per-Connector Intervals

Leave these unset to inherit `SYNC_INTERVAL`:

```bash
SYNC_OKTA_INTERVAL=15m
SYNC_ENTRA_INTERVAL=15m
SYNC_GOOGLE_WORKSPACE_INTERVAL=15m
SYNC_GITHUB_INTERVAL=15m
SYNC_DATADOG_INTERVAL=15m
SYNC_AWS_INTERVAL=15m
```

### SYNC_FAILURE_BACKOFF_MAX

Maximum delay after repeated sync failures.

If unset, the workers derive it from the active lane interval:

- Full sync worker: `SYNC_INTERVAL * 10`
- Discovery worker: `SYNC_DISCOVERY_INTERVAL * 10`

```bash
SYNC_FAILURE_BACKOFF_MAX=2h
```

## Event Inbox

These settings tune the `open-sspm worker --lane event-inbox` event inbox processor.

```bash
EVENT_INBOX_BATCH_SIZE=500
EVENT_INBOX_POLL_INTERVAL=5s
EVENT_INBOX_CLEANUP_INTERVAL=1h
EVENT_INBOX_RETRY_DELAY=30s
EVENT_INBOX_RETRY_MAX_DELAY=15m
EVENT_INBOX_STALE_PROCESSING_TIMEOUT=5m
EVENT_INBOX_MAX_ATTEMPTS=10
EVENT_INBOX_PROCESSED_RETENTION_DAYS=30
EVENT_INBOX_DEAD_LETTER_RETENTION_DAYS=90
```

## Event Evaluator Worker

These settings tune `open-sspm worker --lane evaluator`, which evaluates canonical provider events and projects canonical findings.

```bash
EVENT_EVALUATOR_WORKER_POLL_INTERVAL=5s
EVENT_EVALUATOR_WORKER_BATCH_SIZE=100
EVENT_EVALUATOR_WORKER_MAX_ATTEMPTS=10
```

## Event Storage Maintenance

Worker processes maintain daily partitions for canonical `events` and `event_targets`. They create partitions ahead of time and drop expired days at UTC day boundaries. When a day expires, Open-SSPM removes its events, targets and associated evaluation jobs, including pending jobs. Findings and their history remain available without links to the expired events.

```bash
EVENT_PARTITION_MAINTENANCE_INTERVAL=12h
EVENT_PARTITION_FUTURE_DAYS=7
EVENT_RETENTION_DAYS=90
```

## Worker Concurrency

### SYNC_OKTA_WORKERS

- **Default:** `3`

```bash
SYNC_OKTA_WORKERS=3
```

### SYNC_GITHUB_WORKERS

- **Default:** `6`

```bash
SYNC_GITHUB_WORKERS=6
```

### SYNC_DATADOG_WORKERS

- **Default:** `3`

```bash
SYNC_DATADOG_WORKERS=3
```

## Example

```bash
DATABASE_URL=postgres://postgres:postgres@localhost:5432/opensspm?sslmode=disable
CONNECTOR_SECRET_KEY_FILE=/path/to/connector-key

HTTP_ADDR=:8080
LOG_FORMAT=json
LOG_LEVEL=info
AUTH_COOKIE_SECURE=0

SYNC_INTERVAL=15m
SYNC_DISCOVERY_INTERVAL=15m
SYNC_TAIL_INTERVAL=5m
SYNC_DISCOVERY_ENABLED=1
RESYNC_MODE=signal

EVENT_RETENTION_DAYS=90
EVENT_EVALUATOR_WORKER_BATCH_SIZE=100
EVENT_EVALUATOR_WORKER_MAX_ATTEMPTS=10

SYNC_OKTA_WORKERS=3
SYNC_GITHUB_WORKERS=6
SYNC_DATADOG_WORKERS=3
```
