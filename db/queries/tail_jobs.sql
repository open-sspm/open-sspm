-- name: CreateTailSyncJob :execrows
INSERT INTO sync_jobs (
  id,
  lane,
  connector_kind,
  source_name,
  resource,
  trigger_kind,
  status,
  attempt_count,
  available_at,
  payload,
  priority,
  created_reason,
  rerun_requested
) VALUES (
  sqlc.arg(id),
  'tail',
  sqlc.arg(connector_kind)::text,
  sqlc.arg(source_name)::text,
  sqlc.arg(resource)::text,
  'scheduled',
  'pending',
  0,
  sqlc.arg(available_at)::timestamptz,
  sqlc.arg(payload)::jsonb,
  sqlc.arg(priority)::int,
  sqlc.arg(created_reason)::text,
  false
)
ON CONFLICT (lane, COALESCE(connector_kind, ''), COALESCE(source_name, ''), COALESCE(resource, ''))
  WHERE status IN ('pending', 'claimed', 'running')
DO NOTHING;

-- name: NotifyTailSyncJobs :exec
SELECT pg_notify('open_sspm_sync_jobs_tail', '');

