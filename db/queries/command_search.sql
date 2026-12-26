-- name: SearchIdentitiesForCommand :many
WITH configured_sources AS (
  SELECT
    k.kind AS source_kind,
    n.name AS source_name
  FROM unnest(sqlc.arg(configured_source_kinds)::text[]) WITH ORDINALITY AS k(kind, ord)
  JOIN unnest(sqlc.arg(configured_source_names)::text[]) WITH ORDINALITY AS n(name, ord) USING (ord)
),
matched_identity_ids AS (
  SELECT i.id AS identity_id
  FROM identities i
  WHERE i.primary_email ILIKE ('%' || sqlc.arg(query)::text || '%')
     OR i.display_name ILIKE ('%' || sqlc.arg(query)::text || '%')
  UNION
  SELECT ia.identity_id
  FROM accounts a
  JOIN configured_sources cs
    ON cs.source_kind = a.source_kind
   AND cs.source_name = a.source_name
  JOIN identity_accounts ia ON ia.account_id = a.id
  WHERE a.expired_at IS NULL
    AND a.last_observed_run_id IS NOT NULL
    AND a.external_id ILIKE ('%' || sqlc.arg(query)::text || '%')
),
matching_accounts AS MATERIALIZED (
  SELECT
    ia.identity_id,
    a.id AS account_id,
    a.source_kind,
    a.source_name,
    a.external_id,
    lower(trim(COALESCE(NULLIF(a.status, ''), NULLIF(a.raw_json->>'status', ''), 'unknown'))) AS normalized_status,
    CASE
      WHEN lower(trim(COALESCE(NULLIF(i.display_name, ''), ''))) = lower(trim(sqlc.arg(query)::text))
        OR lower(trim(COALESCE(NULLIF(i.primary_email, ''), ''))) = lower(trim(sqlc.arg(query)::text))
        OR lower(trim(a.external_id)) = lower(trim(sqlc.arg(query)::text))
      THEN 0
      WHEN lower(COALESCE(NULLIF(trim(i.display_name), ''), NULLIF(trim(i.primary_email), ''), '')) LIKE lower(trim(sqlc.arg(query)::text)) || '%'
        OR lower(trim(a.external_id)) LIKE lower(trim(sqlc.arg(query)::text)) || '%'
      THEN 1
      ELSE 2
    END AS match_rank
  FROM matched_identity_ids mid
  JOIN identities i ON i.id = mid.identity_id
  JOIN identity_accounts ia ON ia.identity_id = i.id
  JOIN accounts a ON a.id = ia.account_id
  JOIN configured_sources cs
    ON cs.source_kind = a.source_kind
   AND cs.source_name = a.source_name
  WHERE a.expired_at IS NULL
    AND a.last_observed_run_id IS NOT NULL
    AND (
      i.primary_email ILIKE ('%' || sqlc.arg(query)::text || '%')
      OR i.display_name ILIKE ('%' || sqlc.arg(query)::text || '%')
      OR a.external_id ILIKE ('%' || sqlc.arg(query)::text || '%')
    )
),
aggregates AS (
  SELECT
    ma.identity_id,
    MIN(ma.match_rank)::bigint AS match_rank,
    BOOL_OR(ma.normalized_status IN ('active', 'enabled')) AS has_active,
    BOOL_OR(ma.normalized_status IN ('suspended', 'disabled', 'inactive', 'locked')) AS has_suspended
  FROM matching_accounts ma
  GROUP BY ma.identity_id
),
primary_source AS (
  SELECT DISTINCT ON (ma.identity_id)
    ma.identity_id,
    ma.source_kind,
    ma.source_name
  FROM matching_accounts ma
  LEFT JOIN identity_source_settings iss
    ON iss.source_kind = ma.source_kind
   AND iss.source_name = ma.source_name
   AND iss.is_authoritative
  ORDER BY
    ma.identity_id,
    (iss.is_authoritative IS NOT TRUE),
    ma.match_rank,
    ma.account_id
)
SELECT
  i.id,
  COALESCE(i.display_name, '') AS display_name,
  COALESCE(i.primary_email, '') AS primary_email,
  COALESCE(i.kind, '') AS identity_type,
  COALESCE(ps.source_kind, '') AS source_kind,
  COALESCE(ps.source_name, '') AS source_name,
  CASE
    WHEN ag.has_active THEN 'active'
    WHEN ag.has_suspended THEN 'suspended'
    ELSE 'unknown'
  END AS status
FROM aggregates ag
JOIN identities i ON i.id = ag.identity_id
LEFT JOIN primary_source ps ON ps.identity_id = ag.identity_id
ORDER BY
  ag.match_rank ASC,
  ag.has_active DESC,
  lower(COALESCE(NULLIF(trim(i.display_name), ''), NULLIF(trim(i.primary_email), ''), 'identity ' || i.id::text)) ASC,
  i.id ASC
LIMIT sqlc.arg(limit_rows)::int;

-- name: SearchAppAssetsForCommand :many
WITH configured_sources AS (
  SELECT
    k.kind AS source_kind,
    n.name AS source_name
  FROM unnest(sqlc.arg(configured_source_kinds)::text[]) WITH ORDINALITY AS k(kind, ord)
  JOIN unnest(sqlc.arg(configured_source_names)::text[]) WITH ORDINALITY AS n(name, ord) USING (ord)
)
SELECT
  aa.id,
  aa.source_kind,
  aa.source_name,
  aa.asset_kind,
  COALESCE(NULLIF(trim(aa.display_name), ''), aa.external_id)::text AS display_name,
  aa.external_id,
  COALESCE(aa.status, '')::text AS status
FROM app_assets aa
JOIN configured_sources cs
  ON cs.source_kind = aa.source_kind
 AND cs.source_name = aa.source_name
WHERE aa.expired_at IS NULL
  AND aa.last_observed_run_id IS NOT NULL
  AND (
    aa.display_name ILIKE ('%' || sqlc.arg(query)::text || '%')
    OR aa.external_id ILIKE ('%' || sqlc.arg(query)::text || '%')
    OR aa.parent_external_id ILIKE ('%' || sqlc.arg(query)::text || '%')
  )
  AND NOT (
    sqlc.arg(exclude_google_workspace_oauth_client)::bool
    AND aa.source_kind = 'google_workspace'
    AND aa.asset_kind = 'google_oauth_client'
  )
ORDER BY
  CASE
    WHEN lower(COALESCE(NULLIF(trim(aa.display_name), ''), aa.external_id)) = lower(trim(sqlc.arg(query)::text))
      OR lower(aa.external_id) = lower(trim(sqlc.arg(query)::text))
      OR lower(COALESCE(aa.parent_external_id, '')) = lower(trim(sqlc.arg(query)::text))
    THEN 0
    WHEN lower(COALESCE(NULLIF(trim(aa.display_name), ''), aa.external_id)) LIKE lower(trim(sqlc.arg(query)::text)) || '%'
      OR lower(aa.external_id) LIKE lower(trim(sqlc.arg(query)::text)) || '%'
      OR lower(COALESCE(aa.parent_external_id, '')) LIKE lower(trim(sqlc.arg(query)::text)) || '%'
    THEN 1
    ELSE 2
  END ASC,
  lower(COALESCE(NULLIF(trim(aa.display_name), ''), aa.external_id)) ASC,
  aa.id ASC
LIMIT sqlc.arg(limit_rows)::int;

-- name: SearchDiscoveryAppsForCommand :many
SELECT
  sa.id::bigint AS id,
  COALESCE(NULLIF(trim(sa.display_name), ''), sa.canonical_key)::text AS display_name,
  COALESCE(sa.primary_domain, '')::text AS primary_domain,
  COALESCE(sa.vendor_name, '')::text AS vendor_name,
  CASE
    WHEN COALESCE(lower(trim(pb.connector_kind)), '') = '' OR COALESCE(trim(pb.connector_source_name), '') = '' THEN 'unmanaged'
    WHEN NOT COALESCE(css.configured, false) THEN 'unmanaged'
    WHEN NOT COALESCE(css.enabled, false) THEN 'unmanaged'
    WHEN css.last_success_at IS NULL THEN 'unmanaged'
    WHEN css.fresh_until_at IS NULL THEN 'unmanaged'
    WHEN css.fresh_until_at < now() THEN 'unmanaged'
    ELSE 'managed'
  END::text AS managed_state,
  COALESCE(risk.risk_level, 'low')::text AS risk_level,
  COALESCE(risk.risk_score, 0)::int AS risk_score,
  sa.last_seen_at::timestamptz AS last_seen_at
FROM saas_apps sa
LEFT JOIN saas_app_risk_read_models risk ON risk.saas_app_id = sa.id
LEFT JOIN saas_app_bindings pb
  ON pb.saas_app_id = sa.id
 AND pb.is_primary
LEFT JOIN connector_source_state css
  ON css.source_kind = CASE COALESCE(lower(trim(pb.connector_kind)), '')
      WHEN 'aws_identity_center' THEN 'aws'
      ELSE COALESCE(lower(trim(pb.connector_kind)), '')
    END
 AND lower(trim(css.source_name)) = lower(COALESCE(trim(pb.connector_source_name), ''))
WHERE EXISTS (
    SELECT 1
    FROM saas_app_sources sas
    JOIN connector_source_state css_src
      ON lower(trim(css_src.source_kind)) = lower(trim(sas.source_kind))
     AND lower(trim(css_src.source_name)) = lower(trim(sas.source_name))
    WHERE sas.saas_app_id = sa.id
      AND sas.expired_at IS NULL
      AND sas.last_observed_run_id IS NOT NULL
      AND css_src.configured
      AND css_src.discovery_enabled
  )
  AND (
    sa.display_name ILIKE ('%' || sqlc.arg(query)::text || '%')
    OR sa.primary_domain ILIKE ('%' || sqlc.arg(query)::text || '%')
    OR sa.vendor_name ILIKE ('%' || sqlc.arg(query)::text || '%')
    OR sa.canonical_key ILIKE ('%' || sqlc.arg(query)::text || '%')
  )
ORDER BY
  CASE
    WHEN lower(COALESCE(NULLIF(trim(sa.display_name), ''), sa.canonical_key)) = lower(trim(sqlc.arg(query)::text))
      OR lower(COALESCE(sa.primary_domain, '')) = lower(trim(sqlc.arg(query)::text))
      OR lower(COALESCE(sa.vendor_name, '')) = lower(trim(sqlc.arg(query)::text))
      OR lower(sa.canonical_key) = lower(trim(sqlc.arg(query)::text))
    THEN 0
    WHEN lower(COALESCE(NULLIF(trim(sa.display_name), ''), sa.canonical_key)) LIKE lower(trim(sqlc.arg(query)::text)) || '%'
      OR lower(COALESCE(sa.primary_domain, '')) LIKE lower(trim(sqlc.arg(query)::text)) || '%'
      OR lower(COALESCE(sa.vendor_name, '')) LIKE lower(trim(sqlc.arg(query)::text)) || '%'
      OR lower(sa.canonical_key) LIKE lower(trim(sqlc.arg(query)::text)) || '%'
    THEN 1
    ELSE 2
  END ASC,
  COALESCE(risk.risk_score, 0) DESC,
  sa.last_seen_at DESC,
  lower(COALESCE(NULLIF(trim(sa.display_name), ''), sa.canonical_key)) ASC,
  sa.id ASC
LIMIT sqlc.arg(limit_rows)::int;

-- name: SearchOktaAppsForCommand :many
SELECT
  oa.source_name,
  oa.external_id,
  COALESCE(NULLIF(trim(oa.label), ''), oa.external_id)::text AS label,
  COALESCE(oa.name, '')::text AS name,
  COALESCE(oa.status, '')::text AS status,
  COALESCE(m.integration_kind, '')::text AS integration_kind
FROM okta_apps oa
LEFT JOIN integration_okta_app_map m
  ON m.okta_source_kind = oa.source_kind
 AND m.okta_source_name = oa.source_name
 AND m.okta_app_external_id = oa.external_id
WHERE oa.source_kind = 'okta'
  AND oa.source_name = sqlc.arg(source_name)::text
  AND oa.expired_at IS NULL
  AND oa.last_observed_run_id IS NOT NULL
  AND (
    oa.label ILIKE ('%' || sqlc.arg(query)::text || '%')
    OR oa.name ILIKE ('%' || sqlc.arg(query)::text || '%')
    OR oa.external_id ILIKE ('%' || sqlc.arg(query)::text || '%')
  )
ORDER BY
  CASE
    WHEN lower(COALESCE(NULLIF(trim(oa.label), ''), oa.external_id)) = lower(trim(sqlc.arg(query)::text))
      OR lower(COALESCE(oa.name, '')) = lower(trim(sqlc.arg(query)::text))
      OR lower(oa.external_id) = lower(trim(sqlc.arg(query)::text))
    THEN 0
    WHEN lower(COALESCE(NULLIF(trim(oa.label), ''), oa.external_id)) LIKE lower(trim(sqlc.arg(query)::text)) || '%'
      OR lower(COALESCE(oa.name, '')) LIKE lower(trim(sqlc.arg(query)::text)) || '%'
      OR lower(oa.external_id) LIKE lower(trim(sqlc.arg(query)::text)) || '%'
    THEN 1
    ELSE 2
  END ASC,
  (NULLIF(trim(m.integration_kind), '') IS NULL) ASC,
  lower(COALESCE(NULLIF(trim(oa.label), ''), NULLIF(trim(oa.name), ''), oa.external_id)) ASC,
  lower(COALESCE(NULLIF(trim(oa.name), ''), oa.external_id)) ASC,
  oa.source_name ASC,
  oa.external_id ASC
LIMIT sqlc.arg(limit_rows)::int;
