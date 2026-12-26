-- name: InsertEventDedupeKey :one
INSERT INTO event_dedupe_keys (
  source_kind,
  source_id,
  source_name,
  dedupe_hash,
  dedupe_key,
  event_received_at,
  event_id
)
VALUES (
  sqlc.arg(source_kind)::text,
  sqlc.narg(source_id)::bigint,
  sqlc.arg(source_name)::text,
  sqlc.arg(dedupe_hash)::bytea,
  sqlc.arg(dedupe_key)::text,
  sqlc.arg(event_received_at)::timestamptz,
  sqlc.arg(event_id)::uuid
)
ON CONFLICT (source_kind, source_name, dedupe_hash) DO UPDATE SET
  last_seen_at = now(),
  duplicate_count = event_dedupe_keys.duplicate_count + 1
RETURNING event_id = sqlc.arg(event_id)::uuid AS inserted, event_id, event_received_at;

-- name: InsertEventAndEnqueueEvaluation :exec
WITH inserted AS (
  INSERT INTO events (
    id,
    received_at,
    occurred_at,
    observed_at,
    ingest_id,
    source_kind,
    source_id,
    source_name,
    channel,
    provider_event_id,
    dedupe_key,
    dedupe_hash,
    event_type,
    category,
    action,
    severity,
    actor_kind,
    actor_id,
    actor_email,
    actor_display_name,
    target_kind,
    target_id,
    target_name,
    target_ref,
    outcome,
    ip,
    user_agent,
    identity_id,
    saas_app_id,
    envelope,
    raw,
    trace_id
  )
  VALUES (
    sqlc.arg(id)::uuid,
    sqlc.arg(received_at)::timestamptz,
    sqlc.arg(occurred_at)::timestamptz,
    sqlc.narg(observed_at)::timestamptz,
    sqlc.narg(ingest_id)::bigint,
    sqlc.arg(source_kind)::text,
    sqlc.narg(source_id)::bigint,
    sqlc.arg(source_name)::text,
    sqlc.arg(channel)::text,
    sqlc.arg(provider_event_id)::text,
    sqlc.arg(dedupe_key)::text,
    sqlc.arg(dedupe_hash)::bytea,
    sqlc.arg(event_type)::text,
    sqlc.arg(category)::text,
    sqlc.arg(action)::text,
    sqlc.arg(severity)::smallint,
    sqlc.arg(actor_kind)::text,
    sqlc.arg(actor_id)::text,
    sqlc.arg(actor_email)::text,
    sqlc.arg(actor_display_name)::text,
    sqlc.arg(target_kind)::text,
    sqlc.arg(target_id)::text,
    sqlc.arg(target_name)::text,
    sqlc.arg(target_ref)::jsonb,
    sqlc.arg(outcome)::text,
    sqlc.narg(ip)::inet,
    sqlc.arg(user_agent)::text,
    sqlc.narg(identity_id)::bigint,
    sqlc.narg(saas_app_id)::bigint,
    sqlc.arg(envelope)::jsonb,
    sqlc.arg(raw)::jsonb,
    sqlc.arg(trace_id)::text
  )
  RETURNING received_at, id
), queued AS (
  INSERT INTO event_evaluation_queue (event_received_at, event_id, status, available_at, updated_at)
  SELECT received_at, id, 'queued', now(), now()
  FROM inserted
  ON CONFLICT (event_received_at, event_id) DO NOTHING
)
-- Keep both writes in ordered CTEs so cached plans lock events first,
-- matching partition maintenance. Both execute even with an empty result.
SELECT 1 WHERE false;

-- name: InsertEventTarget :exec
INSERT INTO event_targets (
  event_received_at,
  event_id,
  ordinal,
  role,
  target_kind,
  target_id,
  target_name,
  target_email,
  identity_id,
  saas_app_id,
  envelope
)
VALUES (
  sqlc.arg(event_received_at)::timestamptz,
  sqlc.arg(event_id)::uuid,
  sqlc.arg(ordinal)::int,
  sqlc.arg(role)::text,
  sqlc.arg(target_kind)::text,
  sqlc.arg(target_id)::text,
  sqlc.arg(target_name)::text,
  sqlc.arg(target_email)::text,
  sqlc.narg(identity_id)::bigint,
  sqlc.narg(saas_app_id)::bigint,
  sqlc.arg(envelope)::jsonb
);

-- name: ClearEventPartitionReferences :exec
-- DETACH PARTITION checks foreign keys without firing ON DELETE actions.
-- Apply the queue's CASCADE and the two SET NULL actions for this UTC day.
WITH expired_jobs AS (
  DELETE FROM event_evaluation_queue
  WHERE event_received_at >= sqlc.arg(day_start)::timestamptz
    AND event_received_at < sqlc.arg(day_end)::timestamptz
),
unlinked_findings AS (
  UPDATE findings
  SET event_received_at = NULL, event_id = NULL
  WHERE event_received_at >= sqlc.arg(day_start)::timestamptz
    AND event_received_at < sqlc.arg(day_end)::timestamptz
    AND event_id IS NOT NULL
)
UPDATE finding_events
SET source_event_received_at = NULL, source_event_id = NULL
WHERE source_event_received_at >= sqlc.arg(day_start)::timestamptz
  AND source_event_received_at < sqlc.arg(day_end)::timestamptz
  AND source_event_id IS NOT NULL;

-- name: DeleteEventDedupeKeysBefore :execrows
DELETE FROM event_dedupe_keys
WHERE event_received_at < sqlc.arg(cutoff)::timestamptz;

-- name: InsertEventDedupeKeysBulk :many
WITH input AS (
  SELECT
    i::bigint AS ord,
    (sqlc.arg(source_kinds)::text[])[i] AS source_kind,
    NULLIF((sqlc.arg(source_ids)::bigint[])[i], 0) AS source_id,
    (sqlc.arg(source_names)::text[])[i] AS source_name,
    (sqlc.arg(dedupe_hashes)::bytea[])[i] AS dedupe_hash,
    (sqlc.arg(dedupe_keys)::text[])[i] AS dedupe_key,
    (sqlc.arg(event_received_ats)::timestamptz[])[i] AS event_received_at,
    (sqlc.arg(event_ids)::uuid[])[i] AS event_id
  FROM generate_subscripts(sqlc.arg(event_ids)::uuid[], 1) AS s(i)
),
deduped AS (
  SELECT
    d.source_kind,
    d.source_id,
    d.source_name,
    d.dedupe_hash,
    d.dedupe_key,
    d.event_received_at,
    d.event_id,
    c.batch_count
  FROM (
    SELECT DISTINCT ON (source_kind, source_name, dedupe_hash)
      source_kind,
      source_id,
      source_name,
      dedupe_hash,
      dedupe_key,
      event_received_at,
      event_id
    FROM input
    ORDER BY source_kind, source_name, dedupe_hash, ord ASC
  ) d
  JOIN (
    SELECT source_kind, source_name, dedupe_hash, count(*)::bigint AS batch_count
    FROM input
    GROUP BY source_kind, source_name, dedupe_hash
  ) c
    ON c.source_kind = d.source_kind
   AND c.source_name = d.source_name
   AND c.dedupe_hash = d.dedupe_hash
),
upserted AS (
  INSERT INTO event_dedupe_keys (
    source_kind,
    source_id,
    source_name,
    dedupe_hash,
    dedupe_key,
    event_received_at,
    event_id,
    duplicate_count
  )
  SELECT
    d.source_kind,
    d.source_id,
    d.source_name,
    d.dedupe_hash,
    d.dedupe_key,
    d.event_received_at,
    d.event_id,
    d.batch_count - 1
  FROM deduped d
  ON CONFLICT (source_kind, source_name, dedupe_hash) DO UPDATE SET
    last_seen_at = now(),
    duplicate_count = event_dedupe_keys.duplicate_count + (EXCLUDED.duplicate_count + 1)
  RETURNING source_kind, source_name, dedupe_hash, event_id, event_received_at
)
SELECT
  i.ord::bigint AS ord,
  (u.event_id = i.event_id)::boolean AS inserted,
  u.event_id,
  u.event_received_at
FROM input i
JOIN upserted u
  ON u.source_kind = i.source_kind
 AND u.source_name = i.source_name
 AND u.dedupe_hash = i.dedupe_hash
ORDER BY i.ord ASC;

-- name: InsertEventsAndEnqueueEvaluationsBulk :exec
WITH inserted AS (
  INSERT INTO events (
    id,
    received_at,
    occurred_at,
    observed_at,
    ingest_id,
    source_kind,
    source_id,
    source_name,
    channel,
    provider_event_id,
    dedupe_key,
    dedupe_hash,
    event_type,
    category,
    action,
    severity,
    actor_kind,
    actor_id,
    actor_email,
    actor_display_name,
    target_kind,
    target_id,
    target_name,
    target_ref,
    outcome,
    ip,
    user_agent,
    identity_id,
    saas_app_id,
    envelope,
    raw,
    trace_id
  )
  SELECT
    (sqlc.arg(ids)::uuid[])[i],
    (sqlc.arg(received_ats)::timestamptz[])[i],
    (sqlc.arg(occurred_ats)::timestamptz[])[i],
    (sqlc.arg(observed_ats)::timestamptz[])[i],
    NULLIF((sqlc.arg(ingest_ids)::bigint[])[i], 0),
    (sqlc.arg(source_kinds)::text[])[i],
    NULLIF((sqlc.arg(source_ids)::bigint[])[i], 0),
    (sqlc.arg(source_names)::text[])[i],
    (sqlc.arg(channels)::text[])[i],
    (sqlc.arg(provider_event_ids)::text[])[i],
    (sqlc.arg(dedupe_keys)::text[])[i],
    (sqlc.arg(dedupe_hashes)::bytea[])[i],
    (sqlc.arg(event_types)::text[])[i],
    (sqlc.arg(categories)::text[])[i],
    (sqlc.arg(actions)::text[])[i],
    (sqlc.arg(severities)::smallint[])[i],
    (sqlc.arg(actor_kinds)::text[])[i],
    (sqlc.arg(actor_ids)::text[])[i],
    (sqlc.arg(actor_emails)::text[])[i],
    (sqlc.arg(actor_display_names)::text[])[i],
    (sqlc.arg(target_kinds)::text[])[i],
    (sqlc.arg(target_ids)::text[])[i],
    (sqlc.arg(target_names)::text[])[i],
    (sqlc.arg(target_refs)::jsonb[])[i],
    (sqlc.arg(outcomes)::text[])[i],
    NULLIF((sqlc.arg(ip_texts)::text[])[i], '')::inet,
    (sqlc.arg(user_agents)::text[])[i],
    NULLIF((sqlc.arg(identity_ids)::bigint[])[i], 0),
    NULLIF((sqlc.arg(saas_app_ids)::bigint[])[i], 0),
    (sqlc.arg(envelopes)::jsonb[])[i],
    (sqlc.arg(raws)::jsonb[])[i],
    (sqlc.arg(trace_ids)::text[])[i]
  FROM generate_subscripts(sqlc.arg(ids)::uuid[], 1) AS s(i)
  RETURNING received_at, id
), queued AS (
  INSERT INTO event_evaluation_queue (event_received_at, event_id, status, available_at, updated_at)
  SELECT received_at, id, 'queued', now(), now()
  FROM inserted
  ON CONFLICT (event_received_at, event_id) DO NOTHING
)
-- Keep both writes in ordered CTEs so cached plans lock events first,
-- matching partition maintenance. Both execute even with an empty result.
SELECT 1 WHERE false;

-- name: InsertEventTargetsBulk :exec
INSERT INTO event_targets (
  event_received_at,
  event_id,
  ordinal,
  role,
  target_kind,
  target_id,
  target_name,
  target_email,
  identity_id,
  saas_app_id,
  envelope
)
SELECT
  (sqlc.arg(event_received_ats)::timestamptz[])[i],
  (sqlc.arg(event_ids)::uuid[])[i],
  (sqlc.arg(ordinals)::int[])[i],
  (sqlc.arg(roles)::text[])[i],
  (sqlc.arg(target_kinds)::text[])[i],
  (sqlc.arg(target_ids)::text[])[i],
  (sqlc.arg(target_names)::text[])[i],
  (sqlc.arg(target_emails)::text[])[i],
  NULLIF((sqlc.arg(identity_ids)::bigint[])[i], 0),
  NULLIF((sqlc.arg(saas_app_ids)::bigint[])[i], 0),
  (sqlc.arg(envelopes)::jsonb[])[i]
FROM generate_subscripts(sqlc.arg(event_ids)::uuid[], 1) AS s(i);
