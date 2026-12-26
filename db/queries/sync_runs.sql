-- name: CreateSyncRun :one
INSERT INTO sync_runs (source_kind, source_name, run_mode, status, started_at)
VALUES ($1, $2, $3, 'running', now())
RETURNING id;

-- name: ReclaimRunningSyncRunsBySource :execrows
UPDATE sync_runs
SET
  status = 'canceled',
  finished_at = started_at,
  message = sqlc.arg(message)::text,
  error_kind = sqlc.arg(error_kind)::text
WHERE source_kind = ANY(sqlc.arg(source_kinds)::text[])
  AND source_name = sqlc.arg(source_name)::text
  AND status = 'running';

-- name: ListRecentFinishedSyncRunsBySource :many
SELECT id, status, finished_at, error_kind
FROM sync_runs
WHERE source_kind = $1
  AND source_name = $2
  AND run_mode = $3
  AND finished_at IS NOT NULL
ORDER BY finished_at DESC
LIMIT $4;

-- name: ListRecentNonSuccessSyncRunsForLanes :many
SELECT r.source_kind, r.run_mode, r.id, r.status, r.finished_at, r.error_kind, r.message
FROM unnest(sqlc.arg(source_kinds)::text[]) WITH ORDINALITY AS k(kind, ord)
JOIN unnest(sqlc.arg(run_modes)::text[]) WITH ORDINALITY AS m(mode, ord) USING (ord)
CROSS JOIN LATERAL (
  SELECT source_kind, run_mode, id, status, finished_at, error_kind, message
  FROM sync_runs
  WHERE source_kind = k.kind
    AND source_name = sqlc.arg(source_name)::text
    AND run_mode = m.mode
    AND finished_at IS NOT NULL
    AND status <> 'success'
  ORDER BY finished_at DESC, id DESC
  LIMIT sqlc.arg(limit_rows)::int
) AS r
ORDER BY r.finished_at DESC, k.ord, r.id DESC
LIMIT sqlc.arg(limit_rows)::int;

-- name: ListRecentFinishedSyncRunsForSources :many
WITH requested AS (
  SELECT k.kind AS source_kind, n.name AS source_name, m.mode AS run_mode
  FROM unnest(sqlc.arg(source_kinds)::text[]) WITH ORDINALITY AS k(kind, ord)
  JOIN unnest(sqlc.arg(source_names)::text[]) WITH ORDINALITY AS n(name, ord) USING (ord)
  JOIN unnest(sqlc.arg(run_modes)::text[]) WITH ORDINALITY AS m(mode, ord) USING (ord)
),
ranked AS (
  SELECT
    r.source_kind,
    r.source_name,
    r.run_mode,
    r.id,
    r.status,
    r.finished_at,
    r.error_kind,
    row_number() OVER (PARTITION BY r.source_kind, r.source_name, r.run_mode ORDER BY r.finished_at DESC) AS rn
  FROM sync_runs r
  JOIN requested q
    ON r.source_kind = q.source_kind
   AND r.source_name = q.source_name
   AND r.run_mode = q.run_mode
  WHERE r.finished_at IS NOT NULL
)
SELECT source_kind, source_name, run_mode, id, status, finished_at, error_kind
FROM ranked
WHERE rn <= sqlc.arg(limit_rows)::int
ORDER BY source_kind, source_name, run_mode, finished_at DESC;

-- name: GetSyncRunRollupsForSources :many
WITH requested AS (
  SELECT k.kind AS source_kind, n.name AS source_name, m.mode AS run_mode
  FROM unnest(sqlc.arg(source_kinds)::text[]) WITH ORDINALITY AS k(kind, ord)
  JOIN unnest(sqlc.arg(source_names)::text[]) WITH ORDINALITY AS n(name, ord) USING (ord)
  JOIN unnest(sqlc.arg(run_modes)::text[]) WITH ORDINALITY AS m(mode, ord) USING (ord)
),
last_run AS (
  SELECT DISTINCT ON (r.source_kind, r.source_name, r.run_mode)
    r.source_kind,
    r.source_name,
    r.run_mode,
    r.id AS last_run_id,
    r.status AS last_run_status,
    r.started_at AS last_run_started_at,
    r.finished_at AS last_run_finished_at,
    r.error_kind AS last_run_error_kind
  FROM sync_runs r
  JOIN requested q
    ON r.source_kind = q.source_kind
   AND r.source_name = q.source_name
   AND r.run_mode = q.run_mode
  WHERE r.finished_at IS NOT NULL
  ORDER BY r.source_kind, r.source_name, r.run_mode, r.finished_at DESC
),
last_success AS (
  SELECT
    r.source_kind,
    r.source_name,
    r.run_mode,
    max(r.finished_at) AS last_success_at
  FROM sync_runs r
  JOIN requested q
    ON r.source_kind = q.source_kind
   AND r.source_name = q.source_name
   AND r.run_mode = q.run_mode
  WHERE r.finished_at IS NOT NULL
    AND r.status = 'success'
  GROUP BY r.source_kind, r.source_name, r.run_mode
),
running_stats AS (
  SELECT
    r.source_kind,
    r.source_name,
    r.run_mode,
    count(*) AS running_count,
    min(r.started_at) AS oldest_running_started_at
  FROM sync_runs r
  JOIN requested q
    ON r.source_kind = q.source_kind
   AND r.source_name = q.source_name
   AND r.run_mode = q.run_mode
  WHERE r.status = 'running'
  GROUP BY r.source_kind, r.source_name, r.run_mode
),
stats_7d AS (
  SELECT
    r.source_kind,
    r.source_name,
    r.run_mode,
    count(*) AS finished_count_7d,
    count(*) FILTER (WHERE r.status = 'success') AS success_count_7d,
    avg(EXTRACT(EPOCH FROM (r.finished_at - r.started_at)) * 1000.0)
      FILTER (WHERE r.status = 'success') AS avg_success_duration_ms_7d
  FROM sync_runs r
  JOIN requested q
    ON r.source_kind = q.source_kind
   AND r.source_name = q.source_name
   AND r.run_mode = q.run_mode
  WHERE r.finished_at IS NOT NULL
    AND r.finished_at >= now() - interval '7 days'
  GROUP BY r.source_kind, r.source_name, r.run_mode
)
SELECT
  q.source_kind::text AS source_kind,
  q.source_name::text AS source_name,
  q.run_mode::text AS run_mode,
  lr.last_run_id,
  lr.last_run_status,
  lr.last_run_started_at,
  lr.last_run_finished_at,
  lr.last_run_error_kind,
  ls.last_success_at::timestamptz AS last_success_at,
  COALESCE(rs.running_count, 0)::bigint AS running_count,
  rs.oldest_running_started_at::timestamptz AS oldest_running_started_at,
  COALESCE(s.finished_count_7d, 0) AS finished_count_7d,
  COALESCE(s.success_count_7d, 0) AS success_count_7d,
  s.avg_success_duration_ms_7d
FROM requested q
LEFT JOIN last_run lr
  ON lr.source_kind = q.source_kind
 AND lr.source_name = q.source_name
 AND lr.run_mode = q.run_mode
LEFT JOIN last_success ls
  ON ls.source_kind = q.source_kind
 AND ls.source_name = q.source_name
 AND ls.run_mode = q.run_mode
LEFT JOIN running_stats rs
  ON rs.source_kind = q.source_kind
 AND rs.source_name = q.source_name
 AND rs.run_mode = q.run_mode
LEFT JOIN stats_7d s
  ON s.source_kind = q.source_kind
 AND s.source_name = q.source_name
 AND s.run_mode = q.run_mode
ORDER BY q.source_kind, q.source_name, q.run_mode;

-- name: FailSyncRun :exec
UPDATE sync_runs
SET status = $2, finished_at = now(), message = $3, error_kind = $4
WHERE id = $1
  AND status = 'running';

-- name: LockSyncRunForFinalization :one
SELECT status
FROM sync_runs
WHERE id = $1 AND source_kind = $2 AND source_name = $3 AND run_mode = $4
FOR UPDATE;

-- name: MarkSyncRunSuccess :exec
UPDATE sync_runs
SET status = 'success', finished_at = now(), message = '', stats = $2, error_kind = ''
WHERE id = $1
  AND status = 'running';

-- name: AcquireAdvisoryLock :exec
SELECT pg_advisory_lock($1::bigint);

-- name: TryAcquireAdvisoryLock :one
SELECT pg_try_advisory_lock($1::bigint);

-- name: ReleaseAdvisoryLock :exec
SELECT pg_advisory_unlock($1::bigint);
