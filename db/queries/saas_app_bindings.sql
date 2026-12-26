-- name: UpsertSaaSAppBinding :exec
INSERT INTO saas_app_bindings (
  saas_app_id,
  connector_kind,
  connector_source_name,
  binding_source,
  confidence,
  is_primary,
  created_by_auth_user_id,
  updated_at
)
VALUES (
  sqlc.arg(saas_app_id)::bigint,
  sqlc.arg(connector_kind)::text,
  sqlc.arg(connector_source_name)::text,
  sqlc.arg(binding_source)::text,
  sqlc.arg(confidence)::real,
  sqlc.arg(is_primary)::boolean,
  sqlc.narg(created_by_auth_user_id)::bigint,
  now()
)
ON CONFLICT (saas_app_id, connector_kind, connector_source_name) DO UPDATE SET
  binding_source = EXCLUDED.binding_source,
  confidence = EXCLUDED.confidence,
  is_primary = EXCLUDED.is_primary,
  created_by_auth_user_id = COALESCE(EXCLUDED.created_by_auth_user_id, saas_app_bindings.created_by_auth_user_id),
  updated_at = now()
WHERE NOT (
  saas_app_bindings.binding_source = 'manual'
  AND EXCLUDED.binding_source = 'auto'
);

-- name: UpsertAutoSaaSAppBindings :exec
INSERT INTO saas_app_bindings (
  saas_app_id,
  connector_kind,
  connector_source_name,
  binding_source,
  confidence,
  is_primary,
  created_by_auth_user_id,
  updated_at
)
SELECT b.app_id, b.kind, b.source_name, 'auto', b.confidence, false, NULL, now()
FROM ROWS FROM (
  unnest(sqlc.arg(saas_app_ids)::bigint[]),
  unnest(sqlc.arg(connector_kinds)::text[]),
  unnest(sqlc.arg(connector_source_names)::text[]),
  unnest(sqlc.arg(confidences)::real[])
) WITH ORDINALITY AS b(app_id, kind, source_name, confidence, ord)
-- The election breaks confidence ties by ID, so preserve the caller's sorted order.
ORDER BY b.ord
ON CONFLICT (saas_app_id, connector_kind, connector_source_name) DO UPDATE SET
  binding_source = EXCLUDED.binding_source,
  confidence = EXCLUDED.confidence,
  is_primary = EXCLUDED.is_primary,
  created_by_auth_user_id = COALESCE(EXCLUDED.created_by_auth_user_id, saas_app_bindings.created_by_auth_user_id),
  updated_at = now()
WHERE NOT (
  saas_app_bindings.binding_source = 'manual'
  AND EXCLUDED.binding_source = 'auto'
);

-- name: LockSaaSAppsForBindingElection :many
SELECT id
FROM saas_apps
WHERE id = ANY(sqlc.arg(saas_app_ids)::bigint[])
ORDER BY id ASC
FOR NO KEY UPDATE;

-- name: DemoteNonPrimarySaaSAppBindingsByAppIDs :execrows
WITH ranked AS (
  SELECT
    id,
    row_number() OVER (
      PARTITION BY saas_app_id
      ORDER BY
        CASE WHEN binding_source = 'manual' THEN 0 ELSE 1 END,
        confidence DESC,
        id ASC
    ) AS rn
  FROM saas_app_bindings
  WHERE saas_app_id = ANY(sqlc.arg(saas_app_ids)::bigint[])
)
UPDATE saas_app_bindings b
SET
  is_primary = false,
  updated_at = now()
FROM ranked r
WHERE b.id = r.id
  AND r.rn > 1
  AND b.is_primary = true;

-- name: PromotePrimarySaaSAppBindingsByAppIDs :execrows
WITH ranked AS (
  SELECT
    id,
    row_number() OVER (
      PARTITION BY saas_app_id
      ORDER BY
        CASE WHEN binding_source = 'manual' THEN 0 ELSE 1 END,
        confidence DESC,
        id ASC
    ) AS rn
  FROM saas_app_bindings
  WHERE saas_app_id = ANY(sqlc.arg(saas_app_ids)::bigint[])
)
UPDATE saas_app_bindings b
SET
  is_primary = true,
  updated_at = now()
FROM ranked r
WHERE b.id = r.id
  AND r.rn = 1
  AND b.is_primary = false;
