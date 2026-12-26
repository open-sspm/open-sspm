-- name: ListNormalizedIdentities :many
WITH configured_accounts AS (
  SELECT
    ia.identity_id,
    a.id AS account_id,
    a.source_kind,
    a.source_name,
    a.external_id
  FROM identity_accounts ia
  JOIN accounts a ON a.id = ia.account_id
  JOIN connector_source_state css
    ON css.source_kind = a.source_kind
   AND lower(trim(css.source_name)) = lower(trim(a.source_name))
   AND css.configured = true
  WHERE a.expired_at IS NULL
    AND a.last_observed_run_id IS NOT NULL
),
authoritative_accounts AS (
  SELECT DISTINCT ON (ca.identity_id)
    ca.identity_id,
    ca.source_kind,
    ca.source_name,
    ca.external_id
  FROM configured_accounts ca
  JOIN identity_source_settings iss
    ON iss.source_kind = ca.source_kind
   AND iss.source_name = ca.source_name
   AND iss.is_authoritative
  ORDER BY ca.identity_id, ca.account_id ASC
)
SELECT
  i.id AS identity_id,
  i.kind AS identity_kind,
  i.primary_email AS identity_email,
  i.display_name AS identity_display_name,
  (auth_account.identity_id IS NOT NULL)::boolean AS identity_managed,
  CASE
    WHEN i.kind IN ('service', 'bot') THEN 'non_human'
    WHEN auth_account.identity_id IS NOT NULL THEN 'managed'
    ELSE 'unmanaged'
  END AS identity_posture,
  CASE
    WHEN i.kind IN ('service', 'bot') THEN 'not_applicable'
    WHEN auth_account.identity_id IS NOT NULL THEN 'anchored'
    ELSE 'missing_anchor'
  END AS identity_anchor_state,
  COALESCE(auth_account.source_kind, '') AS authoritative_source_kind,
  COALESCE(auth_account.source_name, '') AS authoritative_source_name,
  COALESCE(auth_account.external_id, '') AS authoritative_external_id
FROM identities i
LEFT JOIN authoritative_accounts auth_account ON auth_account.identity_id = i.id
WHERE i.resolution_state NOT IN ('merged', 'disabled')
  AND EXISTS (
    SELECT 1
    FROM configured_accounts ca
    WHERE ca.identity_id = i.id
  )
ORDER BY i.id;

-- name: ListNormalizedEntitlementAssignments :many
WITH authoritative_accounts AS (
  SELECT DISTINCT ON (ia.identity_id)
    ia.identity_id,
    a.source_kind,
    a.source_name,
    a.external_id
  FROM identity_accounts ia
  JOIN accounts a ON a.id = ia.account_id
  JOIN connector_source_state css
    ON css.source_kind = a.source_kind
   AND lower(trim(css.source_name)) = lower(trim(a.source_name))
   AND css.configured = true
  JOIN identity_source_settings iss
    ON iss.source_kind = a.source_kind
   AND iss.source_name = a.source_name
   AND iss.is_authoritative
  WHERE a.expired_at IS NULL
    AND a.last_observed_run_id IS NOT NULL
  ORDER BY ia.identity_id, a.id ASC
)
SELECT
  e.id AS entitlement_id,
  i.id AS identity_id,
  i.kind AS identity_kind,
  i.primary_email AS identity_email,
  i.display_name AS identity_display_name,
  (auth_account.identity_id IS NOT NULL)::boolean AS identity_managed,
  CASE
    WHEN i.kind IN ('service', 'bot') THEN 'non_human'
    WHEN auth_account.identity_id IS NOT NULL THEN 'managed'
    ELSE 'unmanaged'
  END AS identity_posture,
  CASE
    WHEN i.kind IN ('service', 'bot') THEN 'not_applicable'
    WHEN auth_account.identity_id IS NOT NULL THEN 'anchored'
    ELSE 'missing_anchor'
  END AS identity_anchor_state,
  COALESCE(auth_account.source_kind, '') AS authoritative_source_kind,
  COALESCE(auth_account.source_name, '') AS authoritative_source_name,
  COALESCE(auth_account.external_id, '') AS authoritative_external_id,
  au.source_kind AS account_source_kind,
  au.source_name AS account_source_name,
  au.external_id AS account_external_id,
  e.kind AS entitlement_kind,
  e.resource AS entitlement_resource,
  e.permission AS entitlement_permission
FROM entitlements e
JOIN accounts au ON au.id = e.app_user_id
JOIN connector_source_state css_au
  ON css_au.source_kind = au.source_kind
 AND lower(trim(css_au.source_name)) = lower(trim(au.source_name))
 AND css_au.configured = true
JOIN identity_accounts ia ON ia.account_id = au.id
JOIN identities i ON i.id = ia.identity_id
LEFT JOIN authoritative_accounts auth_account ON auth_account.identity_id = i.id
WHERE
  e.expired_at IS NULL
  AND e.last_observed_run_id IS NOT NULL
  AND au.expired_at IS NULL
  AND au.last_observed_run_id IS NOT NULL
  AND i.resolution_state NOT IN ('merged', 'disabled')
ORDER BY i.id, au.id, e.id;
