-- name: CountGoogleWorkspaceGroupsBySourceAndQuery :one
SELECT count(*)
FROM accounts au
WHERE
  au.source_kind = sqlc.arg(source_kind)::text
  AND au.source_name = sqlc.arg(source_name)::text
  AND au.expired_at IS NULL
  AND au.last_observed_run_id IS NOT NULL
  AND au.entity_category = 'group'
  AND (
    sqlc.arg(query)::text = ''
    OR au.external_id ILIKE ('%' || sqlc.arg(query)::text || '%')
    OR au.email ILIKE ('%' || sqlc.arg(query)::text || '%')
    OR au.display_name ILIKE ('%' || sqlc.arg(query)::text || '%')
  );

-- name: ListGoogleWorkspaceGroupsPageBySourceAndQuery :many
WITH group_page AS (
  SELECT
    au.id, au.external_id, au.email, au.display_name,
    lower(COALESCE(NULLIF(trim(au.display_name), ''), au.external_id)) AS sort_name
  FROM accounts au
  WHERE
    au.source_kind = sqlc.arg(source_kind)::text
    AND au.source_name = sqlc.arg(source_name)::text
    AND au.expired_at IS NULL
    AND au.last_observed_run_id IS NOT NULL
    AND au.entity_category = 'group'
    AND (
      sqlc.arg(query)::text = ''
      OR au.external_id ILIKE ('%' || sqlc.arg(query)::text || '%')
      OR au.email ILIKE ('%' || sqlc.arg(query)::text || '%')
      OR au.display_name ILIKE ('%' || sqlc.arg(query)::text || '%')
    )
  ORDER BY sort_name, au.id
  LIMIT sqlc.arg(page_limit)::int
  OFFSET sqlc.arg(page_offset)::int
), keyed_page AS (
  SELECT
    g.*,
    -- Match strings.TrimSpace on group IDs, including legacy rows with Unicode whitespace.
    NULLIF(btrim(g.external_id,
      E' \t\n\r\f\013\u0085\u00A0\u1680\u2000\u2001\u2002\u2003\u2004' ||
      E'\u2005\u2006\u2007\u2008\u2009\u200A\u2028\u2029\u202F\u205F\u3000'
    ), '') AS group_external_id
  FROM group_page g
), requested AS (
  SELECT DISTINCT group_external_id
  FROM keyed_page
  WHERE group_external_id IS NOT NULL
), counts AS (
  SELECT
    requested.group_external_id,
    count(DISTINCT a.id)::bigint AS member_count,
    count(DISTINCT a.id) FILTER (WHERE lower(trim(e.permission)) = 'owner')::bigint AS owner_count,
    count(DISTINCT a.id) FILTER (WHERE lower(trim(e.permission)) = 'manager')::bigint AS manager_count
  FROM requested
  LEFT JOIN entitlements e
    ON e.kind = 'google_group_member'
   AND e.resource = ('google_group:' || requested.group_external_id)
   AND e.expired_at IS NULL
   AND e.last_observed_run_id IS NOT NULL
  LEFT JOIN accounts a
    ON a.id = e.app_user_id
   AND a.source_kind = 'google_workspace'
   AND a.source_name = sqlc.arg(source_name)::text
   AND a.expired_at IS NULL
   AND a.last_observed_run_id IS NOT NULL
  GROUP BY requested.group_external_id
)
SELECT
  p.external_id, p.email, p.display_name,
  COALESCE(c.member_count, 0)::bigint AS member_count,
  COALESCE(c.owner_count, 0)::bigint AS owner_count,
  COALESCE(c.manager_count, 0)::bigint AS manager_count
FROM keyed_page p
LEFT JOIN counts c ON c.group_external_id = p.group_external_id
ORDER BY p.sort_name, p.id;

-- name: GetGoogleWorkspaceGroupLabel :one
SELECT COALESCE(NULLIF(trim(a.display_name), ''), NULLIF(trim(a.email), ''), a.external_id)::text AS group_label
FROM accounts a
WHERE a.source_kind = 'google_workspace'
  AND a.source_name = sqlc.arg(source_name)::text
  AND a.entity_category = 'group'
  AND a.external_id = sqlc.arg(external_id)::text
  AND a.expired_at IS NULL AND a.last_observed_run_id IS NOT NULL;
