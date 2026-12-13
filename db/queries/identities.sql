-- name: CreateIdentity :one
INSERT INTO identities (kind, display_name, primary_email, resolution_state, identity_kind)
VALUES (
  COALESCE(NULLIF(trim(sqlc.arg(kind)::text), ''), 'unknown'),
  COALESCE(sqlc.arg(display_name)::text, ''),
  lower(trim(COALESCE(sqlc.arg(primary_email)::text, ''))),
  COALESCE(NULLIF(trim(sqlc.arg(resolution_state)::text), ''), 'confirmed'),
  COALESCE(NULLIF(trim(sqlc.arg(identity_kind)::text), ''), COALESCE(NULLIF(trim(sqlc.arg(kind)::text), ''), 'unknown'))
)
RETURNING *;

-- name: FindUnambiguousIdentityByPrimaryEmail :one
-- Returns the single confirmed identity matching the email iff exactly one
-- identity claims the email at all. This strict lookup is used by owner write
-- paths and read-only navigation helpers; it intentionally rejects duplicate
-- email claims even when one claimant has authoritative source evidence.
-- Resolver write paths that can safely produce candidates/provisional links use
-- ResolveIdentityByPrimaryEmail instead.
WITH email_claims AS MATERIALIZED (
  SELECT DISTINCT ie.identity_id
  FROM identity_emails ie
  JOIN identities owner ON owner.id = ie.identity_id
  WHERE ie.normalized_email = lower(trim(sqlc.arg(primary_email)::text))
    AND ie.lifecycle_state = 'active'
    AND owner.resolution_state NOT IN ('merged', 'disabled')
)
SELECT i.*
FROM identities i
JOIN email_claims ec ON ec.identity_id = i.id
WHERE (SELECT count(*) FROM email_claims) = 1
  AND i.resolution_state = 'confirmed'
  AND COALESCE(cardinality(sqlc.arg(configured_source_kinds)::text[]), 0) >= 0
  AND COALESCE(cardinality(sqlc.arg(configured_source_names)::text[]), 0) >= 0;

-- name: ResolveIdentityByPrimaryEmail :one
-- Returns an existing identity only when the email has one strict top-tier
-- winner. Ambiguous email matches intentionally return no row so the resolver
-- can create a safe provisional identity and queue/review candidates instead
-- of attaching the account to a deterministic low-id identity.
WITH email_claims AS MATERIALIZED (
  SELECT DISTINCT ie.identity_id
  FROM identity_emails ie
  JOIN identities owner ON owner.id = ie.identity_id
  WHERE ie.normalized_email = lower(trim(sqlc.arg(primary_email)::text))
    AND ie.lifecycle_state = 'active'
    AND owner.resolution_state NOT IN ('merged', 'disabled')
),
configured_sources AS (
  SELECT
    k.kind AS source_kind,
    n.name AS source_name
  FROM unnest(sqlc.arg(configured_source_kinds)::text[]) WITH ORDINALITY AS k(kind, ord)
  JOIN unnest(sqlc.arg(configured_source_names)::text[]) WITH ORDINALITY AS n(name, ord) USING (ord)
),
authoritative_identities AS (
  SELECT DISTINCT ia.identity_id
  FROM email_claims ec
  JOIN identity_accounts ia ON ia.identity_id = ec.identity_id
  JOIN accounts a ON a.id = ia.account_id
  JOIN configured_sources cs
    ON cs.source_kind = a.source_kind
   AND cs.source_name = a.source_name
  JOIN identity_source_settings iss
    ON iss.source_kind = a.source_kind
   AND iss.source_name = a.source_name
   AND iss.is_authoritative
  WHERE a.expired_at IS NULL
    AND a.last_observed_run_id IS NOT NULL
),
candidates AS (
  SELECT
    i.id,
    (ai.identity_id IS NOT NULL) AS is_authoritative
  FROM identities i
  JOIN email_claims ec ON ec.identity_id = i.id
  LEFT JOIN authoritative_identities ai ON ai.identity_id = i.id
  WHERE i.resolution_state = 'confirmed'
),
top_tier AS (
  SELECT
    id,
    count(*) OVER () AS top_tier_count
  FROM candidates
  WHERE is_authoritative = (SELECT bool_or(is_authoritative) FROM candidates)
)
SELECT
  id AS identity_id,
  'auto_email'::text AS link_reason
FROM top_tier
WHERE top_tier_count = 1
ORDER BY id ASC
LIMIT 1;

-- name: ListIdentityCandidatesByPrimaryEmail :many
-- Returns existing identities that share an email so ambiguous resolver runs can
-- persist review candidates without attaching the account to one of them.
WITH email_claims AS MATERIALIZED (
  SELECT DISTINCT ie.identity_id
  FROM identity_emails ie
  JOIN identities owner ON owner.id = ie.identity_id
  WHERE ie.normalized_email = lower(trim(sqlc.arg(primary_email)::text))
    AND ie.lifecycle_state = 'active'
    AND owner.resolution_state NOT IN ('merged', 'disabled')
),
configured_sources AS (
  SELECT
    k.kind AS source_kind,
    n.name AS source_name
  FROM unnest(sqlc.arg(configured_source_kinds)::text[]) WITH ORDINALITY AS k(kind, ord)
  JOIN unnest(sqlc.arg(configured_source_names)::text[]) WITH ORDINALITY AS n(name, ord) USING (ord)
),
authoritative_identities AS (
  SELECT DISTINCT ia.identity_id
  FROM email_claims ec
  JOIN identity_accounts ia ON ia.identity_id = ec.identity_id
  JOIN accounts a ON a.id = ia.account_id
  JOIN configured_sources cs
    ON cs.source_kind = a.source_kind
   AND cs.source_name = a.source_name
  JOIN identity_source_settings iss
    ON iss.source_kind = a.source_kind
   AND iss.source_name = a.source_name
   AND iss.is_authoritative
  WHERE a.expired_at IS NULL
    AND a.last_observed_run_id IS NOT NULL
)
SELECT
  i.id AS identity_id,
  (ai.identity_id IS NOT NULL)::boolean AS is_authoritative,
  i.primary_email
FROM identities i
JOIN email_claims ec ON ec.identity_id = i.id
LEFT JOIN authoritative_identities ai ON ai.identity_id = i.id
ORDER BY (ai.identity_id IS NOT NULL) DESC, i.id ASC;

-- name: CountIdentitiesByPrimaryEmail :one
WITH email_claims AS (
  SELECT DISTINCT ie.identity_id
  FROM identity_emails ie
  JOIN identities owner ON owner.id = ie.identity_id
  WHERE ie.normalized_email = lower(trim(sqlc.arg(primary_email)::text))
    AND ie.lifecycle_state = 'active'
    AND owner.resolution_state NOT IN ('merged', 'disabled')
)
SELECT count(*)
FROM email_claims;

-- name: SummarizeIdentityClaimantsByPrimaryEmail :one
-- Returns counts grouped by resolution_state for identities that claim the
-- normalized email through an active identity_emails row. Owner write paths use
-- this to distinguish "no identity owns this email" from "the only claimant is
-- provisional and needs to be reviewed first" from "multiple identities claim
-- this email".
WITH email_claims AS (
  SELECT DISTINCT ie.identity_id, owner.resolution_state
  FROM identity_emails ie
  JOIN identities owner ON owner.id = ie.identity_id
  WHERE ie.normalized_email = lower(trim(sqlc.arg(primary_email)::text))
    AND ie.lifecycle_state = 'active'
    AND owner.resolution_state NOT IN ('merged', 'disabled')
)
SELECT
  count(*)::bigint                                                  AS total_count,
  count(*) FILTER (WHERE resolution_state = 'confirmed')::bigint    AS confirmed_count,
  count(*) FILTER (WHERE resolution_state = 'provisional')::bigint  AS provisional_count,
  count(*) FILTER (WHERE resolution_state = 'needs_review')::bigint AS needs_review_count
FROM email_claims;

-- name: UpdateIdentityAttributes :exec
UPDATE identities
SET
  display_name = COALESCE(NULLIF(trim(sqlc.arg(display_name)::text), ''), identities.display_name),
  primary_email = lower(trim(COALESCE(NULLIF(trim(sqlc.arg(primary_email)::text), ''), identities.primary_email))),
  kind = COALESCE(NULLIF(trim(sqlc.arg(kind)::text), ''), identities.kind),
  updated_at = now()
WHERE id = sqlc.arg(id)::bigint
  AND (
    identities.display_name IS DISTINCT FROM COALESCE(NULLIF(trim(sqlc.arg(display_name)::text), ''), identities.display_name)
    OR identities.primary_email IS DISTINCT FROM lower(trim(COALESCE(NULLIF(trim(sqlc.arg(primary_email)::text), ''), identities.primary_email)))
    OR identities.kind IS DISTINCT FROM COALESCE(NULLIF(trim(sqlc.arg(kind)::text), ''), identities.kind)
  );

-- name: UpdateIdentityAttributesBulk :execrows
WITH input AS (
  SELECT
    (sqlc.arg(ids)::bigint[])[i] AS id,
    (sqlc.arg(display_names)::text[])[i] AS display_name,
    (sqlc.arg(primary_emails)::text[])[i] AS primary_email,
    (sqlc.arg(kinds)::text[])[i] AS kind
  FROM generate_subscripts(sqlc.arg(ids)::bigint[], 1) AS s(i)
)
UPDATE identities i
SET
  display_name = COALESCE(NULLIF(trim(inp.display_name), ''), i.display_name),
  primary_email = lower(trim(COALESCE(NULLIF(trim(inp.primary_email), ''), i.primary_email))),
  kind = COALESCE(NULLIF(trim(inp.kind), ''), i.kind),
  updated_at = now()
FROM input inp
WHERE i.id = inp.id
  AND (
    i.display_name IS DISTINCT FROM COALESCE(NULLIF(trim(inp.display_name), ''), i.display_name)
    OR i.primary_email IS DISTINCT FROM lower(trim(COALESCE(NULLIF(trim(inp.primary_email), ''), i.primary_email)))
    OR i.kind IS DISTINCT FROM COALESCE(NULLIF(trim(inp.kind), ''), i.kind)
  );

-- name: FindUnambiguousIdentitiesByPrimaryEmails :many
WITH requested_emails AS (
  SELECT DISTINCT lower(trim(e)) AS normalized_email
  FROM unnest(sqlc.arg(primary_emails)::text[]) AS e
  WHERE trim(e) <> ''
),
email_claims AS (
  SELECT DISTINCT ie.normalized_email, ie.identity_id
  FROM identity_emails ie
  JOIN requested_emails re ON re.normalized_email = ie.normalized_email
  JOIN identities owner ON owner.id = ie.identity_id
  WHERE ie.lifecycle_state = 'active'
    AND owner.resolution_state NOT IN ('merged', 'disabled')
),
single_claimants AS (
  SELECT
    normalized_email,
    min(identity_id)::bigint AS identity_id
  FROM email_claims
  GROUP BY normalized_email
  HAVING count(*) = 1
)
SELECT
  sc.normalized_email::text AS normalized_email,
  i.id::bigint AS identity_id
FROM single_claimants sc
JOIN identities i ON i.id = sc.identity_id
WHERE i.resolution_state = 'confirmed';

-- name: CountIdentitiesInventoryByFilters :one
WITH configured_sources AS (
  SELECT
    k.kind AS source_kind,
    n.name AS source_name
  FROM unnest(sqlc.arg(configured_source_kinds)::text[]) WITH ORDINALITY AS k(kind, ord)
  JOIN unnest(sqlc.arg(configured_source_names)::text[]) WITH ORDINALITY AS n(name, ord) USING (ord)
),
account_rollups AS (
  SELECT
    ia.identity_id,
    MAX(a.last_observed_at) AS last_seen_at,
    COUNT(*)::bigint AS account_count,
    BOOL_OR(lower(trim(COALESCE(NULLIF(a.status, ''), NULLIF(a.raw_json->>'status', ''), 'unknown'))) IN ('active', 'enabled')) AS has_active,
    BOOL_OR(lower(trim(COALESCE(NULLIF(a.status, ''), NULLIF(a.raw_json->>'status', ''), 'unknown'))) IN ('suspended', 'disabled', 'inactive', 'locked')) AS has_suspended,
    BOOL_AND(lower(trim(COALESCE(NULLIF(a.status, ''), NULLIF(a.raw_json->>'status', ''), 'unknown'))) IN ('deleted', 'deprovisioned', 'terminated')) AS all_deleted,
    BOOL_OR(COALESCE(iss.is_authoritative, FALSE)) AS has_authoritative_anchor,
    BOOL_OR(
      (sqlc.arg(source_kind)::text = '' OR a.source_kind = sqlc.arg(source_kind)::text)
      AND (sqlc.arg(source_name)::text = '' OR a.source_name = sqlc.arg(source_name)::text)
    ) AS matches_source_filter,
    BOOL_OR(
      sqlc.arg(query)::text <> ''
      AND a.external_id ILIKE ('%' || sqlc.arg(query)::text || '%')
    ) AS matches_external_id_query
  FROM identity_accounts ia
  JOIN accounts a ON a.id = ia.account_id
  JOIN configured_sources cs
    ON cs.source_kind = a.source_kind
   AND cs.source_name = a.source_name
  LEFT JOIN identity_source_settings iss
    ON iss.source_kind = a.source_kind
   AND iss.source_name = a.source_name
   AND iss.is_authoritative
  WHERE a.expired_at IS NULL
    AND a.last_observed_run_id IS NOT NULL
  GROUP BY ia.identity_id
),
privileged_counts AS (
  SELECT
    ia.identity_id,
    COUNT(DISTINCT e.id)::bigint AS privileged_roles
  FROM entitlements e
  JOIN accounts a ON a.id = e.app_user_id
  JOIN configured_sources cs
    ON cs.source_kind = a.source_kind
   AND cs.source_name = a.source_name
  JOIN identity_accounts ia ON ia.account_id = a.id
  WHERE (sqlc.arg(privileged_only)::bool OR sqlc.arg(row_state)::text <> '')
    AND e.expired_at IS NULL
    AND e.last_observed_run_id IS NOT NULL
    AND a.expired_at IS NULL
    AND a.last_observed_run_id IS NOT NULL
    AND e.kind IN ('github_team_repo_permission', 'datadog_role', 'aws_permission_set')
    AND (
      (
        e.kind = 'github_team_repo_permission'
        AND lower(trim(e.permission)) IN ('admin', 'maintain')
      )
      OR (
        e.kind = 'datadog_role'
        AND (
          lower(trim(COALESCE(NULLIF(e.raw_json->>'role_name', ''), NULLIF(split_part(e.resource, ':', 2), '')))) LIKE '%admin%'
          OR lower(trim(COALESCE(NULLIF(e.raw_json->>'role_name', ''), NULLIF(split_part(e.resource, ':', 2), '')))) LIKE '%administrator%'
          OR lower(trim(COALESCE(NULLIF(e.raw_json->>'role_name', ''), NULLIF(split_part(e.resource, ':', 2), '')))) LIKE '%owner%'
        )
      )
      OR (
        e.kind = 'aws_permission_set'
        AND (
          lower(trim(e.permission)) LIKE '%admin%'
          OR lower(trim(e.permission)) LIKE '%administrator%'
          OR lower(trim(e.permission)) LIKE '%poweruser%'
          OR lower(trim(e.permission)) LIKE '%owner%'
          OR lower(trim(e.permission)) LIKE '%root%'
        )
      )
    )
  GROUP BY ia.identity_id
),
base_metrics AS (
  SELECT
    i.id,
    COALESCE(NULLIF(trim(i.kind), ''), 'unknown') AS identity_type,
    COALESCE(ar.has_authoritative_anchor, FALSE)::boolean AS has_authoritative_anchor,
    COALESCE(pc.privileged_roles, 0)::bigint AS privileged_roles,
    ar.last_seen_at::timestamptz AS last_seen_at,
    CASE
      WHEN COALESCE(ar.account_count, 0) = 0 THEN 'orphaned'
      WHEN COALESCE(ar.has_active, FALSE) THEN 'active'
      WHEN COALESCE(ar.all_deleted, FALSE) THEN 'deleted'
      WHEN COALESCE(ar.has_suspended, FALSE) THEN 'suspended'
      ELSE 'unknown'
    END AS status,
    CASE
      WHEN ar.last_seen_at IS NULL THEN 'never_seen'
      WHEN ar.last_seen_at >= now() - interval '30 days' THEN 'recent'
      WHEN ar.last_seen_at >= now() - interval '90 days' THEN 'aging'
      ELSE 'stale'
    END AS activity_state
  FROM identities i
  JOIN account_rollups ar
    ON ar.identity_id = i.id
   AND ar.matches_source_filter
  LEFT JOIN privileged_counts pc ON pc.identity_id = i.id
  WHERE
    (
      sqlc.arg(query)::text = ''
      OR i.primary_email ILIKE ('%' || sqlc.arg(query)::text || '%')
      OR i.display_name ILIKE ('%' || sqlc.arg(query)::text || '%')
      OR ar.matches_external_id_query
    )
    AND (
      sqlc.arg(identity_type)::text = ''
      OR i.kind = sqlc.arg(identity_type)::text
      OR (sqlc.arg(identity_type)::text = 'human' AND i.kind = 'unknown')
    )
),
base AS (
  SELECT
    bm.*,
    CASE
      WHEN bm.identity_type IN ('service', 'bot') THEN 'not_applicable'
      WHEN bm.has_authoritative_anchor THEN 'anchored'
      ELSE 'missing_anchor'
    END AS anchor_state,
    CASE
      WHEN bm.identity_type NOT IN ('service', 'bot')
           AND NOT bm.has_authoritative_anchor
           AND bm.privileged_roles > 0 THEN 'action_required'
      WHEN bm.privileged_roles > 0 AND bm.activity_state IN ('stale', 'never_seen') THEN 'action_required'
      WHEN bm.identity_type NOT IN ('service', 'bot')
           AND NOT bm.has_authoritative_anchor THEN 'review'
      WHEN bm.activity_state IN ('aging', 'stale', 'never_seen') THEN 'review'
      ELSE 'healthy'
    END AS row_state
  FROM base_metrics bm
)
SELECT COUNT(*)
FROM base b
WHERE
  (
    sqlc.arg(anchor_state)::text = ''
    OR b.anchor_state = sqlc.arg(anchor_state)::text
  )
  AND (
    sqlc.arg(privileged_only)::bool = FALSE
    OR b.privileged_roles > 0
  )
  AND (
    sqlc.arg(status)::text = ''
    OR b.status = sqlc.arg(status)::text
  )
  AND (
    sqlc.arg(activity_state)::text = ''
    OR b.activity_state = sqlc.arg(activity_state)::text
  )
  AND (
    sqlc.arg(row_state)::text = ''
    OR b.row_state = sqlc.arg(row_state)::text
  );

-- name: ListIdentitiesInventoryPageByFilters :many
WITH configured_sources AS (
  SELECT
    k.kind AS source_kind,
    n.name AS source_name
  FROM unnest(sqlc.arg(configured_source_kinds)::text[]) WITH ORDINALITY AS k(kind, ord)
  JOIN unnest(sqlc.arg(configured_source_names)::text[]) WITH ORDINALITY AS n(name, ord) USING (ord)
),
account_rollups AS (
  SELECT
    ia.identity_id,
    COUNT(DISTINCT (a.source_kind, a.source_name))::bigint AS integration_count,
    MAX(a.last_observed_at) AS last_seen_at,
    MIN(a.created_at) AS first_seen_at,
    COUNT(*)::bigint AS account_count,
    BOOL_OR(lower(trim(COALESCE(NULLIF(a.status, ''), NULLIF(a.raw_json->>'status', ''), 'unknown'))) IN ('active', 'enabled')) AS has_active,
    BOOL_OR(lower(trim(COALESCE(NULLIF(a.status, ''), NULLIF(a.raw_json->>'status', ''), 'unknown'))) IN ('suspended', 'disabled', 'inactive', 'locked')) AS has_suspended,
    BOOL_AND(lower(trim(COALESCE(NULLIF(a.status, ''), NULLIF(a.raw_json->>'status', ''), 'unknown'))) IN ('deleted', 'deprovisioned', 'terminated')) AS all_deleted,
    BOOL_OR(COALESCE(iss.is_authoritative, FALSE)) AS has_authoritative_anchor,
    BOOL_OR(
      (sqlc.arg(source_kind)::text = '' OR a.source_kind = sqlc.arg(source_kind)::text)
      AND (sqlc.arg(source_name)::text = '' OR a.source_name = sqlc.arg(source_name)::text)
    ) AS matches_source_filter,
    BOOL_OR(
      sqlc.arg(query)::text <> ''
      AND a.external_id ILIKE ('%' || sqlc.arg(query)::text || '%')
    ) AS matches_external_id_query,
    (ARRAY_AGG(a.source_kind ORDER BY (iss.is_authoritative IS NOT TRUE), a.id) FILTER (
      WHERE (sqlc.arg(source_kind)::text = '' OR a.source_kind = sqlc.arg(source_kind)::text)
        AND (sqlc.arg(source_name)::text = '' OR a.source_name = sqlc.arg(source_name)::text)
    ))[1] AS primary_source_kind,
    (ARRAY_AGG(a.source_name ORDER BY (iss.is_authoritative IS NOT TRUE), a.id) FILTER (
      WHERE (sqlc.arg(source_kind)::text = '' OR a.source_kind = sqlc.arg(source_kind)::text)
        AND (sqlc.arg(source_name)::text = '' OR a.source_name = sqlc.arg(source_name)::text)
    ))[1] AS primary_source_name
  FROM identity_accounts ia
  JOIN accounts a ON a.id = ia.account_id
  JOIN configured_sources cs
    ON cs.source_kind = a.source_kind
   AND cs.source_name = a.source_name
  LEFT JOIN identity_source_settings iss
    ON iss.source_kind = a.source_kind
   AND iss.source_name = a.source_name
   AND iss.is_authoritative
  WHERE a.expired_at IS NULL
    AND a.last_observed_run_id IS NOT NULL
  GROUP BY ia.identity_id
),
privileged_counts AS (
  SELECT
    ia.identity_id,
    COUNT(DISTINCT e.id)::bigint AS privileged_roles
  FROM entitlements e
  JOIN accounts a ON a.id = e.app_user_id
  JOIN configured_sources cs
    ON cs.source_kind = a.source_kind
   AND cs.source_name = a.source_name
  JOIN identity_accounts ia ON ia.account_id = a.id
  WHERE e.expired_at IS NULL
    AND e.last_observed_run_id IS NOT NULL
    AND a.expired_at IS NULL
    AND a.last_observed_run_id IS NOT NULL
    AND e.kind IN ('github_team_repo_permission', 'datadog_role', 'aws_permission_set')
    AND (
      (
        e.kind = 'github_team_repo_permission'
        AND lower(trim(e.permission)) IN ('admin', 'maintain')
      )
      OR (
        e.kind = 'datadog_role'
        AND (
          lower(trim(COALESCE(NULLIF(e.raw_json->>'role_name', ''), NULLIF(split_part(e.resource, ':', 2), '')))) LIKE '%admin%'
          OR lower(trim(COALESCE(NULLIF(e.raw_json->>'role_name', ''), NULLIF(split_part(e.resource, ':', 2), '')))) LIKE '%administrator%'
          OR lower(trim(COALESCE(NULLIF(e.raw_json->>'role_name', ''), NULLIF(split_part(e.resource, ':', 2), '')))) LIKE '%owner%'
        )
      )
      OR (
        e.kind = 'aws_permission_set'
        AND (
          lower(trim(e.permission)) LIKE '%admin%'
          OR lower(trim(e.permission)) LIKE '%administrator%'
          OR lower(trim(e.permission)) LIKE '%poweruser%'
          OR lower(trim(e.permission)) LIKE '%owner%'
          OR lower(trim(e.permission)) LIKE '%root%'
        )
      )
    )
  GROUP BY ia.identity_id
),
base_metrics AS (
  SELECT
    i.id,
    i.display_name,
    i.primary_email,
    i.kind AS identity_type,
    COALESCE(ar.has_authoritative_anchor, FALSE)::boolean AS has_authoritative_anchor,
    COALESCE(ar.primary_source_kind, '')::text AS source_kind,
    COALESCE(ar.primary_source_name, '')::text AS source_name,
    COALESCE(ar.integration_count, 0)::bigint AS integration_count,
    COALESCE(pc.privileged_roles, 0)::bigint AS privileged_roles,
    ar.last_seen_at::timestamptz AS last_seen_at,
    COALESCE(ar.first_seen_at, i.created_at)::timestamptz AS first_seen_at,
    CASE
      WHEN COALESCE(ar.account_count, 0) = 0 THEN 'orphaned'
      WHEN COALESCE(ar.has_active, FALSE) THEN 'active'
      WHEN COALESCE(ar.all_deleted, FALSE) THEN 'deleted'
      WHEN COALESCE(ar.has_suspended, FALSE) THEN 'suspended'
      ELSE 'unknown'
    END AS status,
    CASE
      WHEN ar.last_seen_at IS NULL THEN 'never_seen'
      WHEN ar.last_seen_at >= now() - interval '30 days' THEN 'recent'
      WHEN ar.last_seen_at >= now() - interval '90 days' THEN 'aging'
      ELSE 'stale'
    END AS activity_state
  FROM identities i
  JOIN account_rollups ar
    ON ar.identity_id = i.id
   AND ar.matches_source_filter
  LEFT JOIN privileged_counts pc ON pc.identity_id = i.id
  WHERE
    (
      sqlc.arg(query)::text = ''
      OR i.primary_email ILIKE ('%' || sqlc.arg(query)::text || '%')
      OR i.display_name ILIKE ('%' || sqlc.arg(query)::text || '%')
      OR ar.matches_external_id_query
    )
    AND (
      sqlc.arg(identity_type)::text = ''
      OR i.kind = sqlc.arg(identity_type)::text
      OR (sqlc.arg(identity_type)::text = 'human' AND i.kind = 'unknown')
    )
),
base AS (
  SELECT
    bm.*,
    CASE
      WHEN bm.identity_type IN ('service', 'bot') THEN 'not_applicable'
      WHEN bm.has_authoritative_anchor THEN 'anchored'
      ELSE 'missing_anchor'
    END AS anchor_state,
    CASE
      WHEN bm.identity_type NOT IN ('service', 'bot')
           AND NOT bm.has_authoritative_anchor
           AND bm.privileged_roles > 0 THEN 'action_required'
      WHEN bm.privileged_roles > 0 AND bm.activity_state IN ('stale', 'never_seen') THEN 'action_required'
      WHEN bm.identity_type NOT IN ('service', 'bot')
           AND NOT bm.has_authoritative_anchor THEN 'review'
      WHEN bm.activity_state IN ('aging', 'stale', 'never_seen') THEN 'review'
      ELSE 'healthy'
    END AS row_state
  FROM base_metrics bm
)
SELECT
  b.id,
  b.display_name,
  b.primary_email,
  b.identity_type,
  b.anchor_state,
  b.source_kind,
  b.source_name,
  b.integration_count,
  b.privileged_roles,
  b.last_seen_at,
  b.first_seen_at,
  b.status,
  b.activity_state,
  b.row_state,
  COUNT(*) OVER()::bigint AS total_count
FROM base b
WHERE
  (
    sqlc.arg(anchor_state)::text = ''
    OR b.anchor_state = sqlc.arg(anchor_state)::text
  )
  AND (
    sqlc.arg(privileged_only)::bool = FALSE
    OR b.privileged_roles > 0
  )
  AND (
    sqlc.arg(status)::text = ''
    OR b.status = sqlc.arg(status)::text
  )
  AND (
    sqlc.arg(activity_state)::text = ''
    OR b.activity_state = sqlc.arg(activity_state)::text
  )
  AND (
    sqlc.arg(row_state)::text = ''
    OR b.row_state = sqlc.arg(row_state)::text
  )
ORDER BY
  CASE
    WHEN sqlc.arg(sort_by)::text = '' THEN
      CASE b.row_state
        WHEN 'action_required' THEN 0
        WHEN 'review' THEN 1
        ELSE 2
      END
  END ASC,
  CASE WHEN sqlc.arg(sort_by)::text = '' THEN b.privileged_roles END DESC,
  CASE WHEN sqlc.arg(sort_by)::text = '' THEN b.last_seen_at END ASC NULLS FIRST,
  CASE WHEN sqlc.arg(sort_by)::text = '' THEN b.id END DESC,

  CASE
    WHEN sqlc.arg(sort_by)::text = 'identity'
      AND sqlc.arg(sort_dir)::text = 'asc'
    THEN lower(COALESCE(NULLIF(trim(b.display_name), ''), NULLIF(trim(b.primary_email), ''), 'identity ' || b.id::text))
  END ASC,
  CASE
    WHEN sqlc.arg(sort_by)::text = 'identity'
      AND sqlc.arg(sort_dir)::text = 'desc'
    THEN lower(COALESCE(NULLIF(trim(b.display_name), ''), NULLIF(trim(b.primary_email), ''), 'identity ' || b.id::text))
  END DESC,

  CASE
    WHEN sqlc.arg(sort_by)::text = 'identity_type'
      AND sqlc.arg(sort_dir)::text = 'asc'
    THEN lower(b.identity_type)
  END ASC,
  CASE
    WHEN sqlc.arg(sort_by)::text = 'identity_type'
      AND sqlc.arg(sort_dir)::text = 'desc'
    THEN lower(b.identity_type)
  END DESC,

  CASE
    WHEN sqlc.arg(sort_by)::text = 'anchor'
      AND sqlc.arg(sort_dir)::text = 'asc'
    THEN CASE b.anchor_state WHEN 'anchored' THEN 0 WHEN 'missing_anchor' THEN 1 ELSE 2 END
  END ASC,
  CASE
    WHEN sqlc.arg(sort_by)::text = 'anchor'
      AND sqlc.arg(sort_dir)::text = 'desc'
    THEN CASE b.anchor_state WHEN 'missing_anchor' THEN 2 WHEN 'anchored' THEN 1 ELSE 0 END
  END DESC,

  CASE
    WHEN sqlc.arg(sort_by)::text = 'source_type'
      AND sqlc.arg(sort_dir)::text = 'asc'
    THEN NULLIF(lower(trim(b.source_kind)), '')
  END ASC NULLS LAST,
  CASE
    WHEN sqlc.arg(sort_by)::text = 'source_type'
      AND sqlc.arg(sort_dir)::text = 'desc'
    THEN NULLIF(lower(trim(b.source_kind)), '')
  END DESC NULLS LAST,

  CASE
    WHEN sqlc.arg(sort_by)::text = 'linked_sources'
      AND sqlc.arg(sort_dir)::text = 'asc'
    THEN b.integration_count
  END ASC,
  CASE
    WHEN sqlc.arg(sort_by)::text = 'linked_sources'
      AND sqlc.arg(sort_dir)::text = 'desc'
    THEN b.integration_count
  END DESC,

  CASE
    WHEN sqlc.arg(sort_by)::text = 'privileged_roles'
      AND sqlc.arg(sort_dir)::text = 'asc'
    THEN b.privileged_roles
  END ASC,
  CASE
    WHEN sqlc.arg(sort_by)::text = 'privileged_roles'
      AND sqlc.arg(sort_dir)::text = 'desc'
    THEN b.privileged_roles
  END DESC,

  CASE
    WHEN sqlc.arg(sort_by)::text = 'status'
      AND sqlc.arg(sort_dir)::text = 'asc'
    THEN
      CASE b.status
        WHEN 'active' THEN 0
        WHEN 'suspended' THEN 1
        WHEN 'deleted' THEN 2
        WHEN 'orphaned' THEN 3
        ELSE 4
      END
  END ASC,
  CASE
    WHEN sqlc.arg(sort_by)::text = 'status'
      AND sqlc.arg(sort_dir)::text = 'desc'
    THEN
      CASE b.status
        WHEN 'active' THEN 0
        WHEN 'suspended' THEN 1
        WHEN 'deleted' THEN 2
        WHEN 'orphaned' THEN 3
        ELSE 4
      END
  END DESC,

  CASE
    WHEN sqlc.arg(sort_by)::text = 'last_seen'
      AND sqlc.arg(sort_dir)::text = 'asc'
    THEN b.last_seen_at
  END ASC NULLS FIRST,
  CASE
    WHEN sqlc.arg(sort_by)::text = 'last_seen'
      AND sqlc.arg(sort_dir)::text = 'desc'
    THEN b.last_seen_at
  END DESC NULLS LAST,
  b.id DESC
LIMIT sqlc.arg(page_limit)::int
OFFSET sqlc.arg(page_offset)::int;

-- name: SummarizeIdentitiesInventoryByFilters :one
-- Returns bucketed counts for the identity inventory, scoped to the
-- user-applied source, search, and identity_type filters but ignoring
-- segment-like filters (anchor, privileged, status, activity_state).
-- The result is used to drive the operator stat strip and segment chips on
-- the identities list: it tells the user the shape of the population they
-- are currently looking at, independent of any segment they have already
-- applied. Buckets are counts, not exclusive categories (an identity can be
-- both privileged and missing an authoritative anchor).
WITH configured_sources AS (
  SELECT
    k.kind AS source_kind,
    n.name AS source_name
  FROM unnest(sqlc.arg(configured_source_kinds)::text[]) WITH ORDINALITY AS k(kind, ord)
  JOIN unnest(sqlc.arg(configured_source_names)::text[]) WITH ORDINALITY AS n(name, ord) USING (ord)
),
account_rollups AS (
  SELECT
    ia.identity_id,
    MAX(a.last_observed_at) AS last_seen_at,
    COUNT(*)::bigint AS account_count,
    BOOL_OR(lower(trim(COALESCE(NULLIF(a.status, ''), NULLIF(a.raw_json->>'status', ''), 'unknown'))) IN ('active', 'enabled')) AS has_active,
    BOOL_OR(lower(trim(COALESCE(NULLIF(a.status, ''), NULLIF(a.raw_json->>'status', ''), 'unknown'))) IN ('suspended', 'disabled', 'inactive', 'locked')) AS has_suspended,
    BOOL_AND(lower(trim(COALESCE(NULLIF(a.status, ''), NULLIF(a.raw_json->>'status', ''), 'unknown'))) IN ('deleted', 'deprovisioned', 'terminated')) AS all_deleted,
    BOOL_OR(COALESCE(iss.is_authoritative, FALSE)) AS has_authoritative_anchor,
    BOOL_OR(
      (sqlc.arg(source_kind)::text = '' OR a.source_kind = sqlc.arg(source_kind)::text)
      AND (sqlc.arg(source_name)::text = '' OR a.source_name = sqlc.arg(source_name)::text)
    ) AS matches_source_filter,
    BOOL_OR(
      sqlc.arg(query)::text <> ''
      AND a.external_id ILIKE ('%' || sqlc.arg(query)::text || '%')
    ) AS matches_external_id_query
  FROM identity_accounts ia
  JOIN accounts a ON a.id = ia.account_id
  JOIN configured_sources cs
    ON cs.source_kind = a.source_kind
   AND cs.source_name = a.source_name
  LEFT JOIN identity_source_settings iss
    ON iss.source_kind = a.source_kind
   AND iss.source_name = a.source_name
   AND iss.is_authoritative
  WHERE a.expired_at IS NULL
    AND a.last_observed_run_id IS NOT NULL
  GROUP BY ia.identity_id
),
privileged_counts AS (
  SELECT
    ia.identity_id,
    COUNT(DISTINCT e.id)::bigint AS privileged_roles
  FROM entitlements e
  JOIN accounts a ON a.id = e.app_user_id
  JOIN configured_sources cs
    ON cs.source_kind = a.source_kind
   AND cs.source_name = a.source_name
  JOIN identity_accounts ia ON ia.account_id = a.id
  WHERE e.expired_at IS NULL
    AND e.last_observed_run_id IS NOT NULL
    AND a.expired_at IS NULL
    AND a.last_observed_run_id IS NOT NULL
    AND e.kind IN ('github_team_repo_permission', 'datadog_role', 'aws_permission_set')
    AND (
      (
        e.kind = 'github_team_repo_permission'
        AND lower(trim(e.permission)) IN ('admin', 'maintain')
      )
      OR (
        e.kind = 'datadog_role'
        AND (
          lower(trim(COALESCE(NULLIF(e.raw_json->>'role_name', ''), NULLIF(split_part(e.resource, ':', 2), '')))) LIKE '%admin%'
          OR lower(trim(COALESCE(NULLIF(e.raw_json->>'role_name', ''), NULLIF(split_part(e.resource, ':', 2), '')))) LIKE '%administrator%'
          OR lower(trim(COALESCE(NULLIF(e.raw_json->>'role_name', ''), NULLIF(split_part(e.resource, ':', 2), '')))) LIKE '%owner%'
        )
      )
      OR (
        e.kind = 'aws_permission_set'
        AND (
          lower(trim(e.permission)) LIKE '%admin%'
          OR lower(trim(e.permission)) LIKE '%administrator%'
          OR lower(trim(e.permission)) LIKE '%poweruser%'
          OR lower(trim(e.permission)) LIKE '%owner%'
          OR lower(trim(e.permission)) LIKE '%root%'
        )
      )
    )
  GROUP BY ia.identity_id
),
base_metrics AS (
  SELECT
    i.id,
    i.kind AS identity_type,
    COALESCE(ar.has_authoritative_anchor, FALSE)::boolean AS has_authoritative_anchor,
    COALESCE(pc.privileged_roles, 0)::bigint AS privileged_roles,
    CASE
      WHEN COALESCE(ar.account_count, 0) = 0 THEN 'orphaned'
      WHEN COALESCE(ar.has_active, FALSE) THEN 'active'
      WHEN COALESCE(ar.all_deleted, FALSE) THEN 'deleted'
      WHEN COALESCE(ar.has_suspended, FALSE) THEN 'suspended'
      ELSE 'unknown'
    END AS status,
    CASE
      WHEN ar.last_seen_at IS NULL THEN 'never_seen'
      WHEN ar.last_seen_at >= now() - interval '30 days' THEN 'recent'
      WHEN ar.last_seen_at >= now() - interval '90 days' THEN 'aging'
      ELSE 'stale'
    END AS activity_state
  FROM identities i
  JOIN account_rollups ar
    ON ar.identity_id = i.id
   AND ar.matches_source_filter
  LEFT JOIN privileged_counts pc ON pc.identity_id = i.id
  WHERE
    (
      sqlc.arg(query)::text = ''
      OR i.primary_email ILIKE ('%' || sqlc.arg(query)::text || '%')
      OR i.display_name ILIKE ('%' || sqlc.arg(query)::text || '%')
      OR ar.matches_external_id_query
    )
    AND (
      sqlc.arg(identity_type)::text = ''
      OR i.kind = sqlc.arg(identity_type)::text
      OR (sqlc.arg(identity_type)::text = 'human' AND i.kind = 'unknown')
    )
),
base AS (
  SELECT
    bm.*,
    CASE
      WHEN bm.identity_type IN ('service', 'bot') THEN 'not_applicable'
      WHEN bm.has_authoritative_anchor THEN 'anchored'
      ELSE 'missing_anchor'
    END AS anchor_state,
    CASE
      WHEN bm.identity_type NOT IN ('service', 'bot')
           AND NOT bm.has_authoritative_anchor
           AND bm.privileged_roles > 0 THEN 'action_required'
      WHEN bm.privileged_roles > 0 AND bm.activity_state IN ('stale', 'never_seen') THEN 'action_required'
      WHEN bm.identity_type NOT IN ('service', 'bot')
           AND NOT bm.has_authoritative_anchor THEN 'review'
      WHEN bm.activity_state IN ('aging', 'stale', 'never_seen') THEN 'review'
      ELSE 'healthy'
    END AS row_state
  FROM base_metrics bm
)
SELECT
  COUNT(*)::bigint                                                          AS total_count,
  COUNT(*) FILTER (WHERE row_state = 'action_required')::bigint             AS action_required_count,
  COUNT(*) FILTER (WHERE row_state = 'review')::bigint                      AS review_count,
  COUNT(*) FILTER (WHERE privileged_roles > 0)::bigint                      AS privileged_count,
  COUNT(*) FILTER (
    WHERE privileged_roles > 0
      AND activity_state = 'stale'
  )::bigint                                                                 AS stale_privileged_count,
  COUNT(*) FILTER (WHERE anchor_state = 'missing_anchor')::bigint            AS missing_anchor_count,
  COUNT(*) FILTER (WHERE status = 'suspended')::bigint                      AS suspended_count,
  COUNT(*) FILTER (WHERE activity_state = 'stale')::bigint                   AS stale_count
FROM base;

-- name: GetIdentitySummaryByID :one
WITH configured_sources AS (
  SELECT
    k.kind AS source_kind,
    n.name AS source_name
  FROM unnest(sqlc.arg(configured_source_kinds)::text[]) WITH ORDINALITY AS k(kind, ord)
  JOIN unnest(sqlc.arg(configured_source_names)::text[]) WITH ORDINALITY AS n(name, ord) USING (ord)
),
authoritative_identities AS (
  SELECT DISTINCT ia.identity_id
  FROM identity_accounts ia
  JOIN accounts anchor ON anchor.id = ia.account_id
  JOIN configured_sources cs
    ON cs.source_kind = anchor.source_kind
   AND cs.source_name = anchor.source_name
  JOIN identity_source_settings iss
    ON iss.source_kind = anchor.source_kind
   AND iss.source_name = anchor.source_name
   AND iss.is_authoritative
  WHERE ia.identity_id = $1
    AND anchor.expired_at IS NULL
    AND anchor.last_observed_run_id IS NOT NULL
)
SELECT
  i.*,
  CASE
    WHEN i.kind IN ('service', 'bot') THEN 'not_applicable'
    WHEN ai.identity_id IS NOT NULL THEN 'anchored'
    ELSE 'missing_anchor'
  END AS anchor_state,
  COUNT(ia.account_id) AS linked_accounts
FROM identities i
LEFT JOIN identity_accounts ia ON ia.identity_id = i.id
LEFT JOIN authoritative_identities ai ON ai.identity_id = i.id
WHERE i.id = $1
GROUP BY i.id, ai.identity_id;

-- name: SummarizeIdentitiesForDashboard :one
WITH configured_sources AS (
  SELECT
    k.kind AS source_kind,
    n.name AS source_name
  FROM unnest(sqlc.arg(configured_source_kinds)::text[]) WITH ORDINALITY AS k(kind, ord)
  JOIN unnest(sqlc.arg(configured_source_names)::text[]) WITH ORDINALITY AS n(name, ord) USING (ord)
),
account_rollups AS (
  SELECT
    ia.identity_id,
    BOOL_OR(lower(trim(COALESCE(NULLIF(a.status, ''), NULLIF(a.raw_json->>'status', ''), 'unknown'))) IN ('active', 'enabled')) AS has_active,
    BOOL_OR(lower(trim(COALESCE(NULLIF(a.status, ''), NULLIF(a.raw_json->>'status', ''), 'unknown'))) IN ('suspended', 'disabled', 'inactive', 'locked')) AS has_suspended,
    BOOL_AND(lower(trim(COALESCE(NULLIF(a.status, ''), NULLIF(a.raw_json->>'status', ''), 'unknown'))) IN ('deleted', 'deprovisioned', 'terminated')) AS all_deleted
  FROM identity_accounts ia
  JOIN accounts a ON a.id = ia.account_id
  JOIN configured_sources cs
    ON cs.source_kind = a.source_kind
   AND cs.source_name = a.source_name
  WHERE a.expired_at IS NULL
    AND a.last_observed_run_id IS NOT NULL
  GROUP BY ia.identity_id
)
SELECT
  COUNT(*)::bigint AS total_count,
  COUNT(*) FILTER (
    WHERE i.kind IN ('human', 'unknown')
      AND NOT ar.has_active
      AND NOT ar.all_deleted
      AND ar.has_suspended
  )::bigint AS suspended_human_count
FROM identities i
JOIN account_rollups ar ON ar.identity_id = i.id;
