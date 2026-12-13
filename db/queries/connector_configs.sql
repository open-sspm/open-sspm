-- name: ListConnectorConfigs :many
SELECT kind, enabled, config, created_at, updated_at
FROM connector_configs
ORDER BY kind;

-- name: ListConnectorConfigsForUpdate :many
SELECT kind, enabled, config, created_at, updated_at
FROM connector_configs
ORDER BY kind
FOR UPDATE;

-- name: GetConnectorConfig :one
SELECT kind, enabled, config, created_at, updated_at
FROM connector_configs
WHERE kind = $1;

-- name: UpdateConnectorConfigEnabled :one
UPDATE connector_configs
SET enabled = $2, updated_at = now()
WHERE kind = $1
RETURNING kind, enabled, config, created_at, updated_at;

-- name: UpdateConnectorConfig :one
UPDATE connector_configs
SET config = $2, updated_at = now()
WHERE kind = $1
RETURNING kind, enabled, config, created_at, updated_at;

-- name: ListConnectorConfigsWithSecrets :many
SELECT
  c.kind,
  c.enabled,
  c.config,
  c.created_at,
  c.updated_at,
  COALESCE(s.secret_name, '')::text AS secret_name,
  s.ciphertext,
  s.nonce,
  COALESCE(s.version, 0)::smallint AS secret_version,
  s.created_at AS secret_created_at,
  s.updated_at AS secret_updated_at
FROM connector_configs c
LEFT JOIN connector_secrets s ON lower(s.kind) = lower(c.kind)
ORDER BY c.kind, s.secret_name;
