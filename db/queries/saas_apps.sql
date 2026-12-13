-- name: UpsertSaaSAppsBulk :execrows
WITH input AS (
  SELECT
    i,
    (sqlc.arg(canonical_keys)::text[])[i] AS canonical_key,
    (sqlc.arg(display_names)::text[])[i] AS display_name,
    (sqlc.arg(primary_domains)::text[])[i] AS primary_domain,
    (sqlc.arg(vendor_names)::text[])[i] AS vendor_name,
    (sqlc.arg(categories)::text[])[i] AS category,
    (sqlc.arg(first_seen_ats)::timestamptz[])[i] AS first_seen_at,
    (sqlc.arg(last_seen_ats)::timestamptz[])[i] AS last_seen_at
  FROM generate_subscripts(sqlc.arg(canonical_keys)::text[], 1) AS s(i)
),
dedup AS (
  SELECT DISTINCT ON (canonical_key)
    canonical_key,
    display_name,
    primary_domain,
    vendor_name,
    category,
    first_seen_at,
    last_seen_at
  FROM input
  ORDER BY canonical_key, i DESC
)
INSERT INTO saas_apps (
  canonical_key,
  display_name,
  primary_domain,
  vendor_name,
  category,
  first_seen_at,
  last_seen_at,
  updated_at
)
SELECT
  d.canonical_key,
  d.display_name,
  d.primary_domain,
  d.vendor_name,
  COALESCE(lower(NULLIF(trim(d.category), '')), ''),
  COALESCE(d.first_seen_at, now()),
  COALESCE(d.last_seen_at, now()),
  now()
FROM dedup d
ON CONFLICT (canonical_key) DO UPDATE SET
  display_name = CASE
    WHEN trim(EXCLUDED.display_name) <> '' THEN EXCLUDED.display_name
    ELSE saas_apps.display_name
  END,
  primary_domain = CASE
    WHEN trim(EXCLUDED.primary_domain) <> '' THEN EXCLUDED.primary_domain
    ELSE saas_apps.primary_domain
  END,
  vendor_name = CASE
    WHEN trim(EXCLUDED.vendor_name) <> '' THEN EXCLUDED.vendor_name
    ELSE saas_apps.vendor_name
  END,
  category = CASE
    WHEN trim(EXCLUDED.category) <> '' THEN lower(trim(EXCLUDED.category))
    ELSE saas_apps.category
  END,
  first_seen_at = LEAST(saas_apps.first_seen_at, COALESCE(EXCLUDED.first_seen_at, saas_apps.first_seen_at)),
  last_seen_at = GREATEST(saas_apps.last_seen_at, COALESCE(EXCLUDED.last_seen_at, saas_apps.last_seen_at)),
  updated_at = now();

-- name: CountSaaSAppsByFilters :one
SELECT count(*)
FROM discovery_app_read_models_v pr
WHERE EXISTS (
    SELECT 1
    FROM saas_app_sources sas
    JOIN connector_source_state css
      ON lower(trim(css.source_kind)) = lower(trim(sas.source_kind))
     AND lower(trim(css.source_name)) = lower(trim(sas.source_name))
    WHERE sas.saas_app_id = pr.id
      AND sas.expired_at IS NULL
      AND sas.last_observed_run_id IS NOT NULL
      AND css.configured
      AND css.discovery_enabled
      AND (
        sqlc.arg(source_kind)::text = ''
        OR lower(trim(sas.source_kind)) = lower(trim(sqlc.arg(source_kind)::text))
      )
      AND (
        sqlc.arg(source_name)::text = ''
        OR lower(trim(sas.source_name)) = lower(trim(sqlc.arg(source_name)::text))
      )
  )
  AND (
    sqlc.arg(query)::text = ''
    OR pr.display_name ILIKE ('%' || sqlc.arg(query)::text || '%')
    OR pr.primary_domain ILIKE ('%' || sqlc.arg(query)::text || '%')
    OR pr.vendor_name ILIKE ('%' || sqlc.arg(query)::text || '%')
    OR pr.canonical_key ILIKE ('%' || sqlc.arg(query)::text || '%')
  )
  AND (
    sqlc.arg(managed_state)::text = ''
    OR pr.managed_state = sqlc.arg(managed_state)::text
  )
  AND (
    sqlc.arg(risk_level)::text = ''
    OR pr.risk_level = sqlc.arg(risk_level)::text
  )
  AND (
    sqlc.arg(review_disposition)::text = ''
    OR pr.review_disposition = sqlc.arg(review_disposition)::text
  );

-- name: ListSaaSAppsPageByFilters :many
SELECT
  pr.id::bigint AS id,
  pr.canonical_key::text AS canonical_key,
  pr.display_name::text AS display_name,
  pr.primary_domain::text AS primary_domain,
  pr.vendor_name::text AS vendor_name,
  pr.managed_state::text AS managed_state,
  pr.managed_reason::text AS managed_reason,
  pr.bound_connector_kind::text AS bound_connector_kind,
  pr.bound_connector_source_name::text AS bound_connector_source_name,
  pr.risk_score::int AS risk_score,
  pr.risk_level::text AS risk_level,
  pr.suggested_business_criticality::text AS suggested_business_criticality,
  pr.suggested_data_classification::text AS suggested_data_classification,
  pr.first_seen_at::timestamptz AS first_seen_at,
  pr.last_seen_at::timestamptz AS last_seen_at,
  pr.created_at::timestamptz AS created_at,
  pr.updated_at::timestamptz AS updated_at,
  pr.owner_display_name::text AS owner_display_name,
  pr.owner_primary_email::text AS owner_primary_email,
  pr.review_owner_display_name::text AS review_owner_display_name,
  pr.review_owner_primary_email::text AS review_owner_primary_email,
  pr.review_disposition::text AS review_disposition,
  pr.follow_up_due_date::date AS follow_up_due_date,
  pr.is_follow_up_overdue::boolean AS is_follow_up_overdue,
  pr.replacement_saas_app_id::bigint AS replacement_saas_app_id,
  pr.replacement_display_name::text AS replacement_display_name,
  pr.ticket_ref::text AS ticket_ref,
  pr.actors_30d::bigint AS actors_30d
FROM discovery_app_read_models_v pr
WHERE EXISTS (
    SELECT 1
    FROM saas_app_sources sas
    JOIN connector_source_state css
      ON lower(trim(css.source_kind)) = lower(trim(sas.source_kind))
     AND lower(trim(css.source_name)) = lower(trim(sas.source_name))
    WHERE sas.saas_app_id = pr.id
      AND sas.expired_at IS NULL
      AND sas.last_observed_run_id IS NOT NULL
      AND css.configured
      AND css.discovery_enabled
      AND (
        sqlc.arg(source_kind)::text = ''
        OR lower(trim(sas.source_kind)) = lower(trim(sqlc.arg(source_kind)::text))
      )
      AND (
        sqlc.arg(source_name)::text = ''
        OR lower(trim(sas.source_name)) = lower(trim(sqlc.arg(source_name)::text))
      )
  )
  AND (
    sqlc.arg(query)::text = ''
    OR pr.display_name ILIKE ('%' || sqlc.arg(query)::text || '%')
    OR pr.primary_domain ILIKE ('%' || sqlc.arg(query)::text || '%')
    OR pr.vendor_name ILIKE ('%' || sqlc.arg(query)::text || '%')
    OR pr.canonical_key ILIKE ('%' || sqlc.arg(query)::text || '%')
  )
  AND (
    sqlc.arg(managed_state)::text = ''
    OR pr.managed_state = sqlc.arg(managed_state)::text
  )
  AND (
    sqlc.arg(risk_level)::text = ''
    OR pr.risk_level = sqlc.arg(risk_level)::text
  )
  AND (
    sqlc.arg(review_disposition)::text = ''
    OR pr.review_disposition = sqlc.arg(review_disposition)::text
  )
ORDER BY
  pr.risk_score DESC,
  pr.last_seen_at DESC,
  lower(COALESCE(NULLIF(trim(pr.display_name), ''), pr.canonical_key)) ASC,
  pr.id ASC
LIMIT sqlc.arg(page_limit)::int
OFFSET sqlc.arg(page_offset)::int;

-- name: GetSaaSAppByID :one
SELECT
  pr.id::bigint AS id,
  pr.canonical_key::text AS canonical_key,
  pr.display_name::text AS display_name,
  pr.primary_domain::text AS primary_domain,
  pr.vendor_name::text AS vendor_name,
  pr.managed_state::text AS managed_state,
  pr.managed_reason::text AS managed_reason,
  pr.bound_connector_kind::text AS bound_connector_kind,
  pr.bound_connector_source_name::text AS bound_connector_source_name,
  pr.risk_score::int AS risk_score,
  pr.risk_level::text AS risk_level,
  COALESCE(risk.risk_signals_json, '[]'::jsonb)::jsonb AS risk_signals_json,
  pr.suggested_business_criticality::text AS suggested_business_criticality,
  pr.suggested_data_classification::text AS suggested_data_classification,
  pr.first_seen_at::timestamptz AS first_seen_at,
  pr.last_seen_at::timestamptz AS last_seen_at,
  pr.created_at::timestamptz AS created_at,
  pr.updated_at::timestamptz AS updated_at,
  pr.owner_identity_id::bigint AS owner_identity_id,
  pr.owner_display_name::text AS owner_display_name,
  pr.owner_primary_email::text AS owner_primary_email,
  pr.review_owner_identity_id::bigint AS review_owner_identity_id,
  pr.review_owner_display_name::text AS review_owner_display_name,
  pr.review_owner_primary_email::text AS review_owner_primary_email,
  pr.review_disposition::text AS review_disposition,
  pr.ticket_ref::text AS ticket_ref,
  pr.notes::text AS notes,
  pr.follow_up_due_date::date AS follow_up_due_date,
  pr.is_follow_up_overdue::boolean AS is_follow_up_overdue,
  pr.replacement_saas_app_id::bigint AS replacement_saas_app_id,
  pr.replacement_display_name::text AS replacement_display_name,
  pr.replacement_primary_domain::text AS replacement_primary_domain
FROM discovery_app_read_models_v pr
LEFT JOIN saas_app_risk_read_models risk ON risk.saas_app_id = pr.id
WHERE pr.id = sqlc.arg(id)::bigint;

-- name: ListSaaSAppHotspots :many
SELECT
  pr.id::bigint AS id,
  pr.canonical_key::text AS canonical_key,
  pr.display_name::text AS display_name,
  pr.primary_domain::text AS primary_domain,
  pr.vendor_name::text AS vendor_name,
  pr.managed_state::text AS managed_state,
  pr.managed_reason::text AS managed_reason,
  pr.bound_connector_kind::text AS bound_connector_kind,
  pr.bound_connector_source_name::text AS bound_connector_source_name,
  pr.risk_score::int AS risk_score,
  pr.risk_level::text AS risk_level,
  pr.suggested_business_criticality::text AS suggested_business_criticality,
  pr.suggested_data_classification::text AS suggested_data_classification,
  pr.first_seen_at::timestamptz AS first_seen_at,
  pr.last_seen_at::timestamptz AS last_seen_at,
  pr.created_at::timestamptz AS created_at,
  pr.updated_at::timestamptz AS updated_at,
  pr.owner_display_name::text AS owner_display_name,
  pr.owner_primary_email::text AS owner_primary_email,
  pr.review_owner_display_name::text AS review_owner_display_name,
  pr.review_owner_primary_email::text AS review_owner_primary_email,
  pr.review_disposition::text AS review_disposition,
  pr.follow_up_due_date::date AS follow_up_due_date,
  pr.is_follow_up_overdue::boolean AS is_follow_up_overdue,
  pr.replacement_saas_app_id::bigint AS replacement_saas_app_id,
  pr.replacement_display_name::text AS replacement_display_name,
  pr.ticket_ref::text AS ticket_ref,
  pr.actors_30d::bigint AS actors_30d
FROM discovery_app_read_models_v pr
WHERE pr.risk_level IN ('high', 'critical')
  AND EXISTS (
    SELECT 1
    FROM saas_app_sources sas
    JOIN connector_source_state css
      ON lower(trim(css.source_kind)) = lower(trim(sas.source_kind))
     AND lower(trim(css.source_name)) = lower(trim(sas.source_name))
    WHERE sas.saas_app_id = pr.id
      AND sas.expired_at IS NULL
      AND sas.last_observed_run_id IS NOT NULL
      AND css.configured
      AND css.discovery_enabled
      AND (
        sqlc.arg(source_kind)::text = ''
        OR lower(trim(sas.source_kind)) = lower(trim(sqlc.arg(source_kind)::text))
      )
      AND (
        sqlc.arg(source_name)::text = ''
        OR lower(trim(sas.source_name)) = lower(trim(sqlc.arg(source_name)::text))
      )
  )
ORDER BY pr.risk_score DESC, pr.last_seen_at DESC, pr.id ASC
LIMIT sqlc.arg(limit_rows)::int;

-- name: CountSaaSAppsGroupedByManagedState :many
SELECT pr.managed_state::text AS managed_state, count(*) AS app_count
FROM discovery_app_read_models_v pr
WHERE EXISTS (
    SELECT 1
    FROM saas_app_sources sas
    JOIN connector_source_state css
      ON lower(trim(css.source_kind)) = lower(trim(sas.source_kind))
     AND lower(trim(css.source_name)) = lower(trim(sas.source_name))
    WHERE sas.saas_app_id = pr.id
      AND sas.expired_at IS NULL
      AND sas.last_observed_run_id IS NOT NULL
      AND css.configured
      AND css.discovery_enabled
  )
GROUP BY 1
ORDER BY 1;

-- name: CountSaaSAppsGroupedByRiskLevel :many
SELECT pr.risk_level::text AS risk_level, count(*) AS app_count
FROM discovery_app_read_models_v pr
WHERE EXISTS (
    SELECT 1
    FROM saas_app_sources sas
    JOIN connector_source_state css
      ON lower(trim(css.source_kind)) = lower(trim(sas.source_kind))
     AND lower(trim(css.source_name)) = lower(trim(sas.source_name))
    WHERE sas.saas_app_id = pr.id
      AND sas.expired_at IS NULL
      AND sas.last_observed_run_id IS NOT NULL
      AND css.configured
      AND css.discovery_enabled
  )
GROUP BY 1
ORDER BY 1;

-- name: SummarizeDiscoveryAppsForDashboard :one
SELECT
  count(*)::bigint AS total_count,
  count(*) FILTER (WHERE pr.review_disposition = 'unreviewed')::bigint AS unreviewed_count
FROM discovery_app_read_models_v pr
WHERE EXISTS (
    SELECT 1
    FROM saas_app_sources sas
    JOIN connector_source_state css
      ON lower(trim(css.source_kind)) = lower(trim(sas.source_kind))
     AND lower(trim(css.source_name)) = lower(trim(sas.source_name))
    WHERE sas.saas_app_id = pr.id
      AND sas.expired_at IS NULL
      AND sas.last_observed_run_id IS NOT NULL
      AND css.configured
      AND css.discovery_enabled
  );
