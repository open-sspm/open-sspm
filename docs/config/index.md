# Configuration

The API and every worker need the same [PostgreSQL database](/config/database). Add a stable key before saving any connector credentials.

| Setting | When to set it |
| --- | --- |
| `DATABASE_URL` | Every process, including migrations. |
| `CONNECTOR_SECRET_KEY` or `CONNECTOR_SECRET_KEY_FILE` | [Generate a key once](/install/#generate-a-connector-secret-key) and share it across the API and workers. |
| `AUTH_COOKIE_SECURE` | Use `1` for HTTPS and `0` for local HTTP. See [authentication](/config/authentication). |

## Supply the settings

Use a local file, Kubernetes Secrets or variables injected by your runtime. Keep database and connector secrets out of version control.

### Local `.env`

```bash
# Database
DATABASE_URL=postgres://postgres:postgres@localhost:5432/opensspm?sslmode=disable

# Security
CONNECTOR_SECRET_KEY_FILE=/path/to/connector-key

# Server
HTTP_ADDR=:8080
AUTH_COOKIE_SECURE=0

# Logging
LOG_FORMAT=json
LOG_LEVEL=info

# Sync
SYNC_INTERVAL=15m
SYNC_DISCOVERY_INTERVAL=15m
SYNC_DISCOVERY_ENABLED=1
RESYNC_MODE=signal
```

### Helm Values

```yaml
config:
  syncInterval: 15m
  syncDiscoveryInterval: 15m
  syncDiscoveryEnabled: true
  logFormat: json
  logLevel: info
  authCookieSecure: true

database:
  existingSecret:
    name: open-sspm-db
    key: DATABASE_URL

connectorSecret:
  existingSecret:
    name: open-sspm-app
    key: CONNECTOR_SECRET_KEY
```

## First-Time Setup Checklist

1. Verify the database connection.
2. Run migrations.
3. Bootstrap the first admin user.
4. Start `api` and the worker processes.
5. Configure connectors in the UI.
6. Run an initial sync.

## Next Steps

- Review the [Environment Variables Reference](/config/environment-variables)
- Configure [Connectors](/config/connectors/)
- See the [Running Guide](/run/) for day-to-day operations
