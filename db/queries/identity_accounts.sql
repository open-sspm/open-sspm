-- name: UpsertIdentityAccountLink :one
INSERT INTO identity_accounts (identity_id, account_id, link_reason, confidence, link_state, updated_at)
VALUES (
  sqlc.arg(identity_id)::bigint,
  sqlc.arg(account_id)::bigint,
  sqlc.arg(link_reason)::text,
  sqlc.arg(confidence)::real,
  CASE
    WHEN lower(trim(sqlc.arg(link_reason)::text)) IN ('manual', 'manual_merge', 'manual_service', 'manual_shared') THEN 'manual_confirmed'
    WHEN lower(trim(sqlc.arg(link_reason)::text)) IN ('auto_provisional_ambiguous_email', 'auto_provisional_conflicting_anchor') THEN 'needs_review'
    WHEN lower(trim(sqlc.arg(link_reason)::text)) IN ('auto_provisional_identity', 'seed_orphan') THEN 'provisional'
    ELSE 'accepted'
  END,
  now()
)
ON CONFLICT (account_id) DO UPDATE SET
  identity_id = EXCLUDED.identity_id,
  link_reason = EXCLUDED.link_reason,
  confidence = EXCLUDED.confidence,
  link_state = EXCLUDED.link_state,
  updated_at = EXCLUDED.updated_at
RETURNING *;

-- name: GetIdentityAccountLinkByAccountID :one
SELECT *
FROM identity_accounts
WHERE account_id = $1;

-- name: GetIdentityAccountLinkByAccountIDForUpdate :one
SELECT *
FROM identity_accounts
WHERE account_id = $1
FOR UPDATE;

-- name: GetIdentityBacklinkForAccount :one
SELECT ia.identity_id AS linked_identity_id, i.id AS identity_id, i.display_name, i.primary_email
FROM identity_accounts ia
LEFT JOIN identities i ON i.id = ia.identity_id
WHERE ia.account_id = $1;

-- name: GetIdentityBySourceAndExternalID :one
SELECT i.*
FROM identities i
JOIN identity_accounts ia ON ia.identity_id = i.id
JOIN accounts a ON a.id = ia.account_id
WHERE lower(trim(a.source_kind)) = lower(trim(sqlc.arg(source_kind)::text))
  AND lower(trim(a.source_name)) = lower(trim(sqlc.arg(source_name)::text))
  AND lower(trim(a.external_id)) = lower(trim(sqlc.arg(external_id)::text))
  AND a.expired_at IS NULL
  AND a.last_observed_run_id IS NOT NULL
ORDER BY i.id ASC
LIMIT 1;

-- name: ListLinkedAccountsForIdentity :many
SELECT a.*
FROM accounts a
JOIN identity_accounts ia ON ia.account_id = a.id
WHERE ia.identity_id = $1
  AND a.expired_at IS NULL
  AND a.last_observed_run_id IS NOT NULL
ORDER BY a.source_kind, a.source_name, a.external_id;

-- name: ListLinkedAccountsWithGrantCountsForIdentity :many
SELECT
  sqlc.embed(a),
  (
    SELECT count(*)
    FROM entitlements e
    WHERE e.app_user_id = a.id
      AND e.expired_at IS NULL
      AND e.last_observed_run_id IS NOT NULL
  )::bigint AS grant_count
FROM accounts a
JOIN identity_accounts ia ON ia.account_id = a.id
WHERE ia.identity_id = $1
  AND a.expired_at IS NULL
  AND a.last_observed_run_id IS NOT NULL
ORDER BY a.source_kind, a.source_name, a.external_id;

-- name: ListAccountsMissingIdentityLinkPageByConfiguredSources :many
-- Cursor-paginated. Pass 0 for the first page; subsequent calls pass the max
-- a.id from the previous page so the loop makes forward progress even if a
-- fetched account does not end up linked.
WITH configured_sources AS (
  SELECT
    k.kind AS source_kind,
    n.name AS source_name
  FROM unnest(sqlc.arg(configured_source_kinds)::text[]) WITH ORDINALITY AS k(kind, ord)
  JOIN unnest(sqlc.arg(configured_source_names)::text[]) WITH ORDINALITY AS n(name, ord) USING (ord)
)
SELECT a.*
FROM accounts a
JOIN configured_sources cs
  ON cs.source_kind = a.source_kind
 AND cs.source_name = a.source_name
LEFT JOIN identity_accounts ia ON ia.account_id = a.id
WHERE ia.id IS NULL
  AND a.expired_at IS NULL
  AND a.last_observed_run_id IS NOT NULL
  AND a.id > sqlc.arg(cursor_account_id)::bigint
ORDER BY a.id ASC
LIMIT sqlc.arg(page_limit)::int;

-- name: ListProvisionalIdentityLinkAccountsPageByConfiguredSources :many
-- Cursor-paginated; see ListAccountsMissingIdentityLinkPageByConfiguredSources.
WITH configured_sources AS (
  SELECT
    k.kind AS source_kind,
    n.name AS source_name
  FROM unnest(sqlc.arg(configured_source_kinds)::text[]) WITH ORDINALITY AS k(kind, ord)
  JOIN unnest(sqlc.arg(configured_source_names)::text[]) WITH ORDINALITY AS n(name, ord) USING (ord)
)
SELECT a.*
FROM accounts a
JOIN configured_sources cs
  ON cs.source_kind = a.source_kind
 AND cs.source_name = a.source_name
JOIN identity_accounts ia ON ia.account_id = a.id
WHERE ia.link_state IN ('provisional', 'needs_review')
  AND lower(trim(ia.link_reason)) IN (
    'auto_provisional_identity',
    'auto_provisional_ambiguous_email',
    'auto_provisional_conflicting_anchor',
    'seed_orphan'
  )
  AND a.expired_at IS NULL
  AND a.last_observed_run_id IS NOT NULL
  AND a.id > sqlc.arg(cursor_account_id)::bigint
ORDER BY a.id ASC
LIMIT sqlc.arg(page_limit)::int;

-- name: CountAccountsMissingIdentityLinkByConfiguredSources :one
WITH configured_sources AS (
  SELECT
    k.kind AS source_kind,
    n.name AS source_name
  FROM unnest(sqlc.arg(configured_source_kinds)::text[]) WITH ORDINALITY AS k(kind, ord)
  JOIN unnest(sqlc.arg(configured_source_names)::text[]) WITH ORDINALITY AS n(name, ord) USING (ord)
)
SELECT count(*)
FROM accounts a
JOIN configured_sources cs
  ON cs.source_kind = a.source_kind
 AND cs.source_name = a.source_name
LEFT JOIN identity_accounts ia ON ia.account_id = a.id
WHERE ia.id IS NULL
  AND a.expired_at IS NULL
  AND a.last_observed_run_id IS NOT NULL;

-- name: ListIdentityAccountAttributesByConfiguredSources :many
WITH configured_sources AS (
  SELECT
    k.kind AS source_kind,
    n.name AS source_name
  FROM unnest(sqlc.arg(configured_source_kinds)::text[]) WITH ORDINALITY AS k(kind, ord)
  JOIN unnest(sqlc.arg(configured_source_names)::text[]) WITH ORDINALITY AS n(name, ord) USING (ord)
)
SELECT
  ia.identity_id,
  ia.link_state,
  ia.link_reason,
  i.kind AS identity_kind,
  a.id AS account_id,
  a.source_kind,
  a.source_name,
  a.external_id,
  a.account_kind,
  a.entity_category,
  a.email,
  a.display_name,
  a.raw_json
FROM identity_accounts ia
JOIN identities i ON i.id = ia.identity_id
JOIN accounts a ON a.id = ia.account_id
JOIN configured_sources cs
  ON cs.source_kind = a.source_kind
 AND cs.source_name = a.source_name
WHERE a.expired_at IS NULL
  AND a.last_observed_run_id IS NOT NULL
ORDER BY ia.identity_id, a.id;

-- name: ListIdentityAccountAttributesLightByConfiguredSources :many
WITH configured_sources AS (
  SELECT
    k.kind AS source_kind,
    n.name AS source_name
  FROM unnest(sqlc.arg(configured_source_kinds)::text[]) WITH ORDINALITY AS k(kind, ord)
  JOIN unnest(sqlc.arg(configured_source_names)::text[]) WITH ORDINALITY AS n(name, ord) USING (ord)
)
SELECT
  ia.identity_id,
  ia.link_state,
  ia.link_reason,
  i.kind AS identity_kind,
  i.display_name AS current_identity_display_name,
  i.primary_email AS current_identity_primary_email,
  a.id AS account_id,
  a.source_kind,
  a.source_name,
  a.external_id,
  a.account_kind,
  a.entity_category,
  a.email,
  a.display_name
FROM identity_accounts ia
JOIN identities i ON i.id = ia.identity_id
JOIN accounts a ON a.id = ia.account_id
JOIN configured_sources cs
  ON cs.source_kind = a.source_kind
 AND cs.source_name = a.source_name
WHERE a.expired_at IS NULL
  AND a.last_observed_run_id IS NOT NULL
ORDER BY ia.identity_id, a.id;

-- name: FindIdentitiesBySourceAndExternalIDs :many
WITH requested AS (
  SELECT DISTINCT
    lower(trim((sqlc.arg(source_kinds)::text[])[i])) AS source_kind,
    lower(trim((sqlc.arg(source_names)::text[])[i])) AS source_name,
    lower(trim((sqlc.arg(external_ids)::text[])[i])) AS external_id
  FROM generate_subscripts(sqlc.arg(external_ids)::text[], 1) AS s(i)
  WHERE trim((sqlc.arg(source_kinds)::text[])[i]) <> ''
    AND trim((sqlc.arg(source_names)::text[])[i]) <> ''
    AND trim((sqlc.arg(external_ids)::text[])[i]) <> ''
)
SELECT DISTINCT ON (r.source_kind, r.source_name, r.external_id)
  r.source_kind::text AS source_kind,
  r.source_name::text AS source_name,
  r.external_id::text AS external_id,
  i.id::bigint AS identity_id
FROM requested r
JOIN accounts a
  ON lower(trim(a.source_kind)) = r.source_kind
 AND lower(trim(a.source_name)) = r.source_name
 AND lower(trim(a.external_id)) = r.external_id
 AND a.expired_at IS NULL
 AND a.last_observed_run_id IS NOT NULL
JOIN identity_accounts ia ON ia.account_id = a.id
JOIN identities i ON i.id = ia.identity_id
ORDER BY r.source_kind, r.source_name, r.external_id, i.id ASC;

-- name: GetManualLinkAccount :one
-- This is the same unanchored, observed user population as the provider queues.
WITH configured_sources AS (
  SELECT k.kind AS source_kind, n.name AS source_name
  FROM unnest(sqlc.arg(configured_source_kinds)::text[]) WITH ORDINALITY AS k(kind, ord)
  JOIN unnest(sqlc.arg(configured_source_names)::text[]) WITH ORDINALITY AS n(name, ord) USING (ord)
)
SELECT a.id, a.source_kind, a.source_name, a.display_name, a.email, a.external_id,
       COALESCE(ia.identity_id, 0)::bigint AS current_identity_id,
       COALESCE(NULLIF(trim(current_person.display_name), ''), current_person.primary_email, '')::text AS current_identity_label
FROM accounts a
LEFT JOIN identity_accounts ia ON ia.account_id = a.id
LEFT JOIN identities current_person ON current_person.id = ia.identity_id
WHERE a.id = sqlc.arg(account_id)::bigint
  AND a.source_kind IN ('github', 'entra', 'google_workspace', 'aws', 'datadog')
  AND a.expired_at IS NULL AND a.last_observed_run_id IS NOT NULL
  AND a.entity_category IN ('user', 'unknown')
  AND NOT EXISTS (
    SELECT 1
    FROM identity_accounts other
    JOIN accounts anchor ON anchor.id = other.account_id
    JOIN configured_sources cs
      ON cs.source_kind = anchor.source_kind AND cs.source_name = anchor.source_name
    JOIN identity_source_settings iss
      ON iss.source_kind = anchor.source_kind AND iss.source_name = anchor.source_name
    WHERE other.identity_id = ia.identity_id AND iss.is_authoritative
      AND anchor.expired_at IS NULL AND anchor.last_observed_run_id IS NOT NULL
  );

-- name: ListManualLinkTargets :many
-- Only a person with a current authoritative account can resolve this queue.
-- Pick one matching account per identity for disambiguation.
WITH sources AS (
  SELECT k.kind, n.name
  FROM unnest(sqlc.arg(configured_source_kinds)::text[]) WITH ORDINALITY AS k(kind, ord)
  JOIN unnest(sqlc.arg(configured_source_names)::text[]) WITH ORDINALITY AS n(name, ord) USING (ord)
),
candidates AS (
  SELECT DISTINCT ON (i.id)
    i.id, i.display_name, i.primary_email, i.kind, a.source_kind, a.source_name, a.external_id
  FROM sources s
  JOIN identity_source_settings iss
    ON iss.source_kind = s.kind AND iss.source_name = s.name AND iss.is_authoritative
  JOIN accounts a ON a.source_kind = s.kind AND a.source_name = s.name
  JOIN identity_accounts ia ON ia.account_id = a.id
  JOIN identities i ON i.id = ia.identity_id
  WHERE a.expired_at IS NULL AND a.last_observed_run_id IS NOT NULL
    AND i.resolution_state NOT IN ('merged', 'disabled')
    AND (
      (sqlc.arg(identity_id)::bigint > 0 AND i.id = sqlc.arg(identity_id)::bigint)
      OR (
        sqlc.arg(identity_id)::bigint = 0 AND sqlc.arg(query)::text <> ''
        AND (
          i.display_name ILIKE ('%' || sqlc.arg(query)::text || '%')
          OR i.primary_email ILIKE ('%' || sqlc.arg(query)::text || '%')
          OR i.id::text = sqlc.arg(query)::text
          OR a.external_id ILIKE ('%' || sqlc.arg(query)::text || '%')
        )
      )
    )
  ORDER BY i.id, a.id
)
SELECT * FROM candidates
ORDER BY lower(primary_email) = lower(sqlc.arg(query)::text) DESC, lower(display_name), id
LIMIT 11;

-- name: ConfirmManualAccountLink :execrows
-- An intervening assignment must not be overwritten by a stale picker.
INSERT INTO identity_accounts (identity_id, account_id, link_reason, confidence, link_state, updated_at)
VALUES (sqlc.arg(identity_id)::bigint, sqlc.arg(account_id)::bigint, 'manual', 1, 'manual_confirmed', now())
ON CONFLICT (account_id) DO UPDATE SET
  identity_id = EXCLUDED.identity_id,
  link_reason = EXCLUDED.link_reason,
  confidence = EXCLUDED.confidence,
  link_state = EXCLUDED.link_state,
  updated_at = EXCLUDED.updated_at
WHERE identity_accounts.identity_id = sqlc.arg(previous_identity_id)::bigint;
