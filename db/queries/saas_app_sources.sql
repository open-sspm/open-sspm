-- name: UpsertSaaSAppSourcesBulkBySource :execrows
WITH input AS (
  SELECT
    i,
    sqlc.arg(source_kind)::text AS source_kind,
    sqlc.arg(source_name)::text AS source_name,
    (sqlc.arg(canonical_keys)::text[])[i] AS canonical_key,
    (sqlc.arg(source_app_ids)::text[])[i] AS source_app_id,
    (sqlc.arg(source_app_names)::text[])[i] AS source_app_name,
    (sqlc.arg(source_app_domains)::text[])[i] AS source_app_domain,
    (sqlc.arg(seen_ats)::timestamptz[])[i] AS seen_at
  FROM generate_subscripts(sqlc.arg(source_app_ids)::text[], 1) AS s(i)
),
dedup AS (
  SELECT DISTINCT ON (source_kind, source_name, source_app_id)
    source_kind,
    source_name,
    canonical_key,
    source_app_id,
    source_app_name,
    source_app_domain,
    seen_at
  FROM input
  WHERE trim(source_app_id) <> ''
  ORDER BY source_kind, source_name, source_app_id, i DESC
)
INSERT INTO saas_app_sources (
  saas_app_id,
  source_kind,
  source_name,
  source_app_id,
  source_app_name,
  source_app_domain,
  seen_in_run_id,
  seen_at,
  updated_at
)
SELECT
  sa.id,
  d.source_kind,
  d.source_name,
  d.source_app_id,
  d.source_app_name,
  d.source_app_domain,
  sqlc.arg(seen_in_run_id)::bigint,
  COALESCE(d.seen_at, now()),
  now()
FROM dedup d
JOIN saas_apps sa ON sa.canonical_key = d.canonical_key
ON CONFLICT (source_kind, source_name, source_app_id) DO UPDATE SET
  saas_app_id = EXCLUDED.saas_app_id,
  source_app_name = EXCLUDED.source_app_name,
  source_app_domain = EXCLUDED.source_app_domain,
  seen_in_run_id = EXCLUDED.seen_in_run_id,
  seen_at = EXCLUDED.seen_at,
  updated_at = now();

-- name: PromoteSaaSAppSourcesSeenInRunBySource :execrows
UPDATE saas_app_sources
SET
  last_observed_run_id = sqlc.arg(last_observed_run_id)::bigint,
  last_observed_at = now(),
  expired_at = NULL,
  expired_run_id = NULL
WHERE source_kind = sqlc.arg(source_kind)::text
  AND source_name = sqlc.arg(source_name)::text
  AND seen_in_run_id = sqlc.arg(last_observed_run_id)::bigint;

-- name: ExpireSaaSAppSourcesNotSeenInRunBySource :execrows
UPDATE saas_app_sources
SET
  expired_at = now(),
  expired_run_id = sqlc.arg(expired_run_id)::bigint
WHERE source_kind = sqlc.arg(source_kind)::text
  AND source_name = sqlc.arg(source_name)::text
  AND expired_at IS NULL
  AND last_observed_run_id IS NOT NULL
  AND COALESCE(last_observed_at, seen_at, created_at) < now() - interval '30 days';

-- name: ListSaaSAppSourcesBySaaSAppID :many
SELECT *
FROM saas_app_sources
WHERE saas_app_id = $1
  AND expired_at IS NULL
  AND last_observed_run_id IS NOT NULL
ORDER BY source_kind ASC, source_name ASC, lower(COALESCE(NULLIF(trim(source_app_name), ''), source_app_id)) ASC, id ASC;

-- name: ListGoogleWorkspaceAutoBindingAppIDs :many
-- Only the candidate must be seen in this run. An older source on the same
-- app can identify the managed client. Match Go strings.TrimSpace on src only.
WITH whitespace AS (
  SELECT E'\u0009\u000a\u000b\u000c\u000d\u0020\u0085\u00a0\u1680' ||
         E'\u2000\u2001\u2002\u2003\u2004\u2005\u2006\u2007\u2008\u2009\u200a' ||
         E'\u2028\u2029\u202f\u205f\u3000' AS chars
)
SELECT DISTINCT candidate.saas_app_id
FROM saas_app_sources candidate
WHERE candidate.source_kind = 'google_workspace'
  AND candidate.source_name = sqlc.arg(source_name)::text
  AND candidate.seen_in_run_id = sqlc.arg(seen_in_run_id)::bigint
  AND EXISTS (
    SELECT 1
    FROM saas_app_sources src
    CROSS JOIN whitespace
    JOIN app_assets asset
      ON asset.source_kind = candidate.source_kind
     AND asset.source_name = candidate.source_name
     AND asset.asset_kind = 'google_oauth_client'
     AND asset.external_id = btrim(src.source_app_id, whitespace.chars)
     AND asset.expired_at IS NULL
     AND asset.last_observed_run_id IS NOT NULL
    WHERE src.saas_app_id = candidate.saas_app_id
      AND src.expired_at IS NULL
      AND src.last_observed_run_id IS NOT NULL
      AND btrim(src.source_kind, whitespace.chars) = candidate.source_kind
      AND btrim(src.source_name, whitespace.chars) = candidate.source_name
      AND btrim(src.source_app_id, whitespace.chars) <> ''
  )
ORDER BY candidate.saas_app_id ASC;

-- name: ListMappedOktaDiscoveryAppsBySource :many
SELECT DISTINCT
  sas.saas_app_id,
  m.integration_kind
FROM saas_app_sources sas
JOIN integration_okta_app_map m
  ON m.okta_source_kind = sas.source_kind
 AND m.okta_source_name = sas.source_name
 AND m.okta_app_external_id = sas.source_app_id
WHERE sas.source_kind = 'okta'
  AND sas.source_name = sqlc.arg(source_name)::text
  AND sas.expired_at IS NULL
  AND sas.last_observed_run_id IS NOT NULL
ORDER BY sas.saas_app_id ASC, m.integration_kind ASC;

-- name: ListEntraDiscoveryAppIDsWithManagedAssetsBySource :many
SELECT DISTINCT sas.saas_app_id
FROM saas_app_sources sas
JOIN app_assets aa
  ON aa.source_kind = 'entra'
 AND aa.source_name = sas.source_name
 AND aa.expired_at IS NULL
 AND aa.last_observed_run_id IS NOT NULL
 AND aa.asset_kind IN ('entra_application', 'entra_service_principal')
 AND (
   aa.external_id = sas.source_app_id
   OR aa.parent_external_id = sas.source_app_id
   OR lower(aa.display_name) = lower(sas.source_app_name)
 )
WHERE sas.source_kind = 'entra'
  AND sas.source_name = sqlc.arg(source_name)::text
  AND sas.expired_at IS NULL
  AND sas.last_observed_run_id IS NOT NULL
ORDER BY sas.saas_app_id ASC;
