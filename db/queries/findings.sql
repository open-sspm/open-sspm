-- name: UpsertFinding :one
WITH previous AS (
  SELECT
    status,
    effective_severity
  FROM findings
  WHERE finding_key = sqlc.arg(finding_key)::text
),
upserted AS (
INSERT INTO findings (
  finding_key,
  status,
  base_severity,
  effective_severity,
  severity_source,
  title,
  summary,
  evidence,
  remediation,
  source_kind,
  source_name,
  scope_kind,
  scope_source_kind,
  scope_source_name,
  entity_kind,
  entity_id,
  entity_name,
  resource_kind,
  resource_id,
  resource_name,
  policy_bundle_id,
  policy_bundle_version,
  policy_id,
  policy_title,
  rule_id,
  ruleset_id,
  event_received_at,
  event_id,
  first_seen_at,
  last_seen_at,
  resolved_at,
  suppressed_until,
  suppression_reason,
  suppressed_by,
  suppressed_at,
  output
)
VALUES (
  sqlc.arg(finding_key)::text,
  sqlc.arg(status)::text,
  sqlc.arg(base_severity)::text,
  sqlc.arg(effective_severity)::text,
  sqlc.arg(severity_source)::text,
  sqlc.arg(title)::text,
  sqlc.arg(summary)::text,
  sqlc.arg(evidence)::text,
  sqlc.arg(remediation)::text,
  sqlc.arg(source_kind)::text,
  sqlc.arg(source_name)::text,
  sqlc.arg(scope_kind)::text,
  sqlc.arg(scope_source_kind)::text,
  sqlc.arg(scope_source_name)::text,
  sqlc.arg(entity_kind)::text,
  sqlc.arg(entity_id)::text,
  sqlc.arg(entity_name)::text,
  sqlc.arg(resource_kind)::text,
  sqlc.arg(resource_id)::text,
  sqlc.arg(resource_name)::text,
  sqlc.arg(policy_bundle_id)::text,
  sqlc.arg(policy_bundle_version)::text,
  sqlc.arg(policy_id)::text,
  sqlc.arg(policy_title)::text,
  sqlc.narg(rule_id)::text,
  sqlc.narg(ruleset_id)::text,
  sqlc.narg(event_received_at)::timestamptz,
  sqlc.narg(event_id)::uuid,
  COALESCE(sqlc.narg(first_seen_at)::timestamptz, now()),
  COALESCE(sqlc.narg(last_seen_at)::timestamptz, now()),
  sqlc.narg(resolved_at)::timestamptz,
  sqlc.narg(suppressed_until)::timestamptz,
  sqlc.arg(suppression_reason)::text,
  sqlc.arg(suppressed_by)::text,
  sqlc.narg(suppressed_at)::timestamptz,
  sqlc.arg(output)::jsonb
)
ON CONFLICT (finding_key) DO UPDATE SET
  status = CASE
    WHEN findings.status IN ('suppressed', 'accepted_risk')
      AND (
        findings.suppressed_until IS NULL
        OR findings.suppressed_until > now()
      )
      THEN findings.status
    ELSE EXCLUDED.status
  END,
  base_severity = EXCLUDED.base_severity,
  effective_severity = EXCLUDED.effective_severity,
  severity_source = EXCLUDED.severity_source,
  title = EXCLUDED.title,
  summary = EXCLUDED.summary,
  evidence = EXCLUDED.evidence,
  remediation = EXCLUDED.remediation,
  source_kind = EXCLUDED.source_kind,
  source_name = EXCLUDED.source_name,
  scope_kind = EXCLUDED.scope_kind,
  scope_source_kind = EXCLUDED.scope_source_kind,
  scope_source_name = EXCLUDED.scope_source_name,
  entity_kind = EXCLUDED.entity_kind,
  entity_id = EXCLUDED.entity_id,
  entity_name = EXCLUDED.entity_name,
  resource_kind = EXCLUDED.resource_kind,
  resource_id = EXCLUDED.resource_id,
  resource_name = EXCLUDED.resource_name,
  policy_bundle_id = EXCLUDED.policy_bundle_id,
  policy_bundle_version = EXCLUDED.policy_bundle_version,
  policy_id = EXCLUDED.policy_id,
  policy_title = EXCLUDED.policy_title,
  rule_id = EXCLUDED.rule_id,
  ruleset_id = EXCLUDED.ruleset_id,
  event_received_at = EXCLUDED.event_received_at,
  event_id = EXCLUDED.event_id,
  last_seen_at = EXCLUDED.last_seen_at,
  resolved_at = CASE
    WHEN findings.status IN ('suppressed', 'accepted_risk')
      AND (
        findings.suppressed_until IS NULL
        OR findings.suppressed_until > now()
      )
      THEN findings.resolved_at
    WHEN EXCLUDED.status = 'resolved' THEN COALESCE(findings.resolved_at, EXCLUDED.resolved_at, now())
    ELSE NULL
  END,
  suppressed_until = CASE
    WHEN findings.status IN ('suppressed', 'accepted_risk')
      AND (
        findings.suppressed_until IS NULL
        OR findings.suppressed_until > now()
      )
      THEN findings.suppressed_until
    ELSE EXCLUDED.suppressed_until
  END,
  suppression_reason = CASE
    WHEN findings.status IN ('suppressed', 'accepted_risk')
      AND (
        findings.suppressed_until IS NULL
        OR findings.suppressed_until > now()
      )
      THEN findings.suppression_reason
    ELSE EXCLUDED.suppression_reason
  END,
  suppressed_by = CASE
    WHEN findings.status IN ('suppressed', 'accepted_risk')
      AND (
        findings.suppressed_until IS NULL
        OR findings.suppressed_until > now()
      )
      THEN findings.suppressed_by
    ELSE EXCLUDED.suppressed_by
  END,
  suppressed_at = CASE
    WHEN findings.status IN ('suppressed', 'accepted_risk')
      AND (
        findings.suppressed_until IS NULL
        OR findings.suppressed_until > now()
      )
      THEN findings.suppressed_at
    ELSE EXCLUDED.suppressed_at
  END,
  output = EXCLUDED.output,
  updated_at = now()
RETURNING *
)
SELECT
  upserted.*,
  COALESCE((SELECT status FROM previous), '')::text AS previous_status,
  COALESCE((SELECT effective_severity FROM previous), '')::text AS previous_effective_severity
FROM upserted;

-- name: InsertFindingEvent :exec
INSERT INTO finding_events (
  finding_key,
  event_key,
  event_type,
  occurred_at,
  actor_kind,
  actor_id,
  message,
  old_status,
  new_status,
  old_severity,
  new_severity,
  source_event_received_at,
  source_event_id,
  evaluation_run_id,
  sync_run_id,
  policy_control_id,
  payload
)
VALUES (
  sqlc.arg(finding_key)::text,
  sqlc.arg(event_key)::text,
  sqlc.arg(event_type)::text,
  sqlc.arg(occurred_at)::timestamptz,
  sqlc.arg(actor_kind)::text,
  sqlc.arg(actor_id)::text,
  sqlc.arg(message)::text,
  sqlc.arg(old_status)::text,
  sqlc.arg(new_status)::text,
  sqlc.arg(old_severity)::text,
  sqlc.arg(new_severity)::text,
  sqlc.narg(source_event_received_at)::timestamptz,
  sqlc.narg(source_event_id)::uuid,
  sqlc.narg(evaluation_run_id)::bigint,
  sqlc.narg(sync_run_id)::bigint,
  sqlc.narg(policy_control_id)::bigint,
  sqlc.arg(payload)::jsonb
)
ON CONFLICT (finding_key, event_key) DO NOTHING;

-- name: UpsertFindingsWithEventsBulk :exec
WITH input AS (
  SELECT
    i,
    (sqlc.arg(finding_keys)::text[])[i] AS finding_key,
    (sqlc.arg(statuses)::text[])[i] AS status,
    (sqlc.arg(base_severities)::text[])[i] AS base_severity,
    (sqlc.arg(effective_severities)::text[])[i] AS effective_severity,
    (sqlc.arg(severity_sources)::text[])[i] AS severity_source,
    (sqlc.arg(titles)::text[])[i] AS title,
    (sqlc.arg(summaries)::text[])[i] AS summary,
    (sqlc.arg(evidences)::text[])[i] AS evidence,
    (sqlc.arg(remediations)::text[])[i] AS remediation,
    (sqlc.arg(source_kinds)::text[])[i] AS source_kind,
    (sqlc.arg(source_names)::text[])[i] AS source_name,
    (sqlc.arg(scope_kinds)::text[])[i] AS scope_kind,
    (sqlc.arg(scope_source_kinds)::text[])[i] AS scope_source_kind,
    (sqlc.arg(scope_source_names)::text[])[i] AS scope_source_name,
    (sqlc.arg(entity_kinds)::text[])[i] AS entity_kind,
    (sqlc.arg(entity_ids)::text[])[i] AS entity_id,
    (sqlc.arg(entity_names)::text[])[i] AS entity_name,
    (sqlc.arg(resource_kinds)::text[])[i] AS resource_kind,
    (sqlc.arg(resource_ids)::text[])[i] AS resource_id,
    (sqlc.arg(resource_names)::text[])[i] AS resource_name,
    (sqlc.arg(policy_bundle_ids)::text[])[i] AS policy_bundle_id,
    (sqlc.arg(policy_bundle_versions)::text[])[i] AS policy_bundle_version,
    (sqlc.arg(policy_ids)::text[])[i] AS policy_id,
    (sqlc.arg(policy_titles)::text[])[i] AS policy_title,
    NULLIF((sqlc.arg(rule_ids)::text[])[i], '') AS rule_id,
    NULLIF((sqlc.arg(ruleset_ids)::text[])[i], '') AS ruleset_id,
    (sqlc.arg(event_received_ats)::timestamptz[])[i] AS event_received_at,
    (sqlc.arg(event_ids)::uuid[])[i] AS event_id,
    COALESCE((sqlc.arg(first_seen_ats)::timestamptz[])[i], now()) AS first_seen_at,
    COALESCE((sqlc.arg(last_seen_ats)::timestamptz[])[i], now()) AS last_seen_at,
    (sqlc.arg(resolved_ats)::timestamptz[])[i] AS resolved_at,
    (sqlc.arg(evaluated_at_keys)::text[])[i] AS evaluated_at_key,
    NULLIF((sqlc.arg(sync_run_ids)::bigint[])[i], 0) AS sync_run_id,
    (sqlc.arg(outputs)::jsonb[])[i] AS output
  FROM generate_subscripts(sqlc.arg(finding_keys)::text[], 1) AS s(i)
),
dedup AS (
  SELECT DISTINCT ON (finding_key) *
  FROM input
  ORDER BY finding_key, i DESC
),
previous AS (
  SELECT
    f.finding_key,
    f.status,
    f.effective_severity
  FROM findings f
  JOIN dedup d ON d.finding_key = f.finding_key
),
upserted AS (
  INSERT INTO findings (
    finding_key,
    status,
    base_severity,
    effective_severity,
    severity_source,
    title,
    summary,
    evidence,
    remediation,
    source_kind,
    source_name,
    scope_kind,
    scope_source_kind,
    scope_source_name,
    entity_kind,
    entity_id,
    entity_name,
    resource_kind,
    resource_id,
    resource_name,
    policy_bundle_id,
    policy_bundle_version,
    policy_id,
    policy_title,
    rule_id,
    ruleset_id,
    event_received_at,
    event_id,
    first_seen_at,
    last_seen_at,
    resolved_at,
    suppressed_until,
    suppression_reason,
    suppressed_by,
    suppressed_at,
    output
  )
  SELECT
    d.finding_key,
    d.status,
    d.base_severity,
    d.effective_severity,
    d.severity_source,
    d.title,
    d.summary,
    d.evidence,
    d.remediation,
    d.source_kind,
    d.source_name,
    d.scope_kind,
    d.scope_source_kind,
    d.scope_source_name,
    d.entity_kind,
    d.entity_id,
    d.entity_name,
    d.resource_kind,
    d.resource_id,
    d.resource_name,
    d.policy_bundle_id,
    d.policy_bundle_version,
    d.policy_id,
    d.policy_title,
    d.rule_id,
    d.ruleset_id,
    d.event_received_at,
    d.event_id,
    d.first_seen_at,
    d.last_seen_at,
    d.resolved_at,
    NULL::timestamptz,
    '',
    '',
    NULL::timestamptz,
    d.output
  FROM dedup d
  ON CONFLICT (finding_key) DO UPDATE SET
    status = CASE
      WHEN findings.status IN ('suppressed', 'accepted_risk')
        AND (
          findings.suppressed_until IS NULL
          OR findings.suppressed_until > now()
        )
        THEN findings.status
      ELSE EXCLUDED.status
    END,
    base_severity = EXCLUDED.base_severity,
    effective_severity = EXCLUDED.effective_severity,
    severity_source = EXCLUDED.severity_source,
    title = EXCLUDED.title,
    summary = EXCLUDED.summary,
    evidence = EXCLUDED.evidence,
    remediation = EXCLUDED.remediation,
    source_kind = EXCLUDED.source_kind,
    source_name = EXCLUDED.source_name,
    scope_kind = EXCLUDED.scope_kind,
    scope_source_kind = EXCLUDED.scope_source_kind,
    scope_source_name = EXCLUDED.scope_source_name,
    entity_kind = EXCLUDED.entity_kind,
    entity_id = EXCLUDED.entity_id,
    entity_name = EXCLUDED.entity_name,
    resource_kind = EXCLUDED.resource_kind,
    resource_id = EXCLUDED.resource_id,
    resource_name = EXCLUDED.resource_name,
    policy_bundle_id = EXCLUDED.policy_bundle_id,
    policy_bundle_version = EXCLUDED.policy_bundle_version,
    policy_id = EXCLUDED.policy_id,
    policy_title = EXCLUDED.policy_title,
    rule_id = EXCLUDED.rule_id,
    ruleset_id = EXCLUDED.ruleset_id,
    event_received_at = EXCLUDED.event_received_at,
    event_id = EXCLUDED.event_id,
    last_seen_at = EXCLUDED.last_seen_at,
    resolved_at = CASE
      WHEN findings.status IN ('suppressed', 'accepted_risk')
        AND (
          findings.suppressed_until IS NULL
          OR findings.suppressed_until > now()
        )
        THEN findings.resolved_at
      WHEN EXCLUDED.status = 'resolved' THEN COALESCE(findings.resolved_at, EXCLUDED.resolved_at, now())
      ELSE NULL
    END,
    suppressed_until = CASE
      WHEN findings.status IN ('suppressed', 'accepted_risk')
        AND (
          findings.suppressed_until IS NULL
          OR findings.suppressed_until > now()
        )
        THEN findings.suppressed_until
      ELSE EXCLUDED.suppressed_until
    END,
    suppression_reason = CASE
      WHEN findings.status IN ('suppressed', 'accepted_risk')
        AND (
          findings.suppressed_until IS NULL
          OR findings.suppressed_until > now()
        )
        THEN findings.suppression_reason
      ELSE EXCLUDED.suppression_reason
    END,
    suppressed_by = CASE
      WHEN findings.status IN ('suppressed', 'accepted_risk')
        AND (
          findings.suppressed_until IS NULL
          OR findings.suppressed_until > now()
        )
        THEN findings.suppressed_by
      ELSE EXCLUDED.suppressed_by
    END,
    suppressed_at = CASE
      WHEN findings.status IN ('suppressed', 'accepted_risk')
        AND (
          findings.suppressed_until IS NULL
          OR findings.suppressed_until > now()
        )
        THEN findings.suppressed_at
      ELSE EXCLUDED.suppressed_at
    END,
    output = EXCLUDED.output,
    updated_at = now()
  RETURNING
    finding_key,
    status,
    effective_severity
)
INSERT INTO finding_events (
  finding_key,
  event_key,
  event_type,
  occurred_at,
  actor_kind,
  actor_id,
  message,
  old_status,
  new_status,
  old_severity,
  new_severity,
  source_event_received_at,
  source_event_id,
  evaluation_run_id,
  sync_run_id,
  policy_control_id,
  payload
)
SELECT
  u.finding_key,
  u.finding_key || ':' ||
    CASE btrim(u.status)
      WHEN 'resolved' THEN 'resolved'
      WHEN 'suppressed' THEN 'suppressed'
      ELSE 'opened'
    END || ':' || d.evaluated_at_key,
  CASE btrim(u.status)
    WHEN 'resolved' THEN 'resolved'
    WHEN 'suppressed' THEN 'suppressed'
    ELSE 'opened'
  END,
  d.last_seen_at,
  'evaluator',
  d.policy_bundle_id,
  d.summary,
  COALESCE(btrim(p.status), ''),
  u.status,
  COALESCE(btrim(p.effective_severity), ''),
  u.effective_severity,
  d.event_received_at,
  d.event_id,
  d.sync_run_id,
  d.sync_run_id,
  NULL::bigint,
  d.output
FROM upserted u
JOIN dedup d ON d.finding_key = u.finding_key
LEFT JOIN previous p ON p.finding_key = u.finding_key
WHERE COALESCE(btrim(p.status), '') <> btrim(u.status)
ON CONFLICT (finding_key, event_key) DO NOTHING;

-- name: GetFindingByKey :one
SELECT *
FROM findings
WHERE finding_key = sqlc.arg(finding_key)::text;

-- name: ListFindingRulesetCurrentByRulesetKey :many
WITH selected_sources AS (
  SELECT
    css.source_kind,
    css.source_name
  FROM connector_source_state css
  WHERE css.configured
    AND css.source_kind = sqlc.arg(source_kind)::text
    AND (
      sqlc.arg(source_name)::text = ''
      OR css.source_name = sqlc.arg(source_name)::text
    )
),
rule_current AS (
  SELECT
    r.id AS rule_id,
    count(ss.source_name)::bigint AS source_count,
    count(*) FILTER (WHERE COALESCE(NULLIF(f.output #>> '{rule_result,status}', ''), 'unknown') = 'fail')::bigint AS fail_count,
    count(*) FILTER (WHERE COALESCE(NULLIF(f.output #>> '{rule_result,status}', ''), 'unknown') = 'error')::bigint AS error_count,
    count(*) FILTER (WHERE COALESCE(NULLIF(f.output #>> '{rule_result,status}', ''), 'unknown') = 'unknown')::bigint AS unknown_count,
    count(*) FILTER (WHERE COALESCE(NULLIF(f.output #>> '{rule_result,status}', ''), 'unknown') = 'not_applicable')::bigint AS not_applicable_count,
    count(*) FILTER (WHERE COALESCE(NULLIF(f.output #>> '{rule_result,status}', ''), 'unknown') = 'pass')::bigint AS pass_count,
    max(f.last_seen_at) AS current_evaluated_at,
    max(COALESCE(NULLIF(f.output #>> '{rule_result,sync_run_id}', '')::bigint, 0))::bigint AS current_sync_run_id,
    (array_remove(array_agg(NULLIF(f.summary, '') ORDER BY
      CASE COALESCE(NULLIF(f.output #>> '{rule_result,status}', ''), 'unknown')
        WHEN 'fail' THEN 1
        WHEN 'error' THEN 2
        WHEN 'unknown' THEN 3
        WHEN 'not_applicable' THEN 4
        WHEN 'pass' THEN 5
        ELSE 6
      END,
      f.last_seen_at DESC NULLS LAST
    ), NULL))[1]::text AS first_evidence_summary,
    (array_remove(array_agg(NULLIF(f.output #>> '{rule_result,error_kind}', '') ORDER BY f.last_seen_at DESC NULLS LAST), NULL))[1]::text AS first_error_kind
  FROM rules r
  JOIN rulesets rs ON rs.id = r.ruleset_id
  LEFT JOIN selected_sources ss ON TRUE
  LEFT JOIN findings f
    ON f.ruleset_id = rs.key
    AND f.rule_id = r.key
    AND f.scope_kind = sqlc.arg(scope_kind)::text
    AND f.scope_source_kind = ss.source_kind
    AND f.scope_source_name = ss.source_name
  WHERE rs.key = sqlc.arg(key)::text
    AND r.is_active = true
  GROUP BY r.id
)
SELECT
  r.id,
  r.ruleset_id,
  r.key,
  r.title,
  r.summary,
  r.category,
  r.severity,
  r.monitoring_status,
  r.monitoring_reason,
  r.is_active,
  r.definition_json,
  r.created_at,
  r.updated_at,
  CASE
    WHEN sqlc.arg(scope_kind)::text = 'connector_instance' THEN
      CASE
        WHEN COALESCE(rc.source_count, 0) = 0 THEN 'unknown'
        WHEN COALESCE(rc.fail_count, 0) > 0 THEN 'fail'
        WHEN COALESCE(rc.error_count, 0) > 0 THEN 'error'
        WHEN COALESCE(rc.unknown_count, 0) > 0 THEN 'unknown'
        WHEN COALESCE(rc.not_applicable_count, 0) = rc.source_count THEN 'not_applicable'
        WHEN COALESCE(rc.pass_count, 0) = rc.source_count THEN 'pass'
        ELSE 'unknown'
      END
    ELSE COALESCE(NULLIF(f.output #>> '{rule_result,status}', ''), 'unknown')
  END::text AS current_status,
  CASE
    WHEN sqlc.arg(scope_kind)::text = 'connector_instance' THEN rc.current_evaluated_at
    ELSE f.last_seen_at
  END::timestamptz AS current_evaluated_at,
  CASE
    WHEN sqlc.arg(scope_kind)::text = 'connector_instance' THEN COALESCE(rc.current_sync_run_id, 0)
    ELSE COALESCE(NULLIF(f.output #>> '{rule_result,sync_run_id}', '')::bigint, 0)
  END::bigint AS current_sync_run_id,
  CASE
    WHEN sqlc.arg(scope_kind)::text = 'connector_instance' THEN
      CASE
        WHEN COALESCE(rc.source_count, 0) = 0 THEN ''
        WHEN rc.source_count = 1 THEN COALESCE(rc.first_evidence_summary, '')
        ELSE concat(
          rc.fail_count, ' fail, ',
          rc.error_count, ' error, ',
          rc.unknown_count, ' unknown, ',
          rc.not_applicable_count, ' not applicable, ',
          rc.pass_count, ' pass'
        )
      END
    ELSE COALESCE(f.summary, '')
  END::text AS current_evidence_summary,
  CASE
    WHEN sqlc.arg(scope_kind)::text = 'connector_instance' THEN COALESCE(rc.first_error_kind, '')
    ELSE COALESCE(f.output #>> '{rule_result,error_kind}', '')
  END::text AS current_error_kind
FROM rules r
JOIN rulesets rs ON rs.id = r.ruleset_id
LEFT JOIN rule_current rc ON rc.rule_id = r.id
LEFT JOIN findings f
  ON f.ruleset_id = rs.key
  AND f.rule_id = r.key
  AND f.scope_kind = sqlc.arg(scope_kind)::text
  AND f.scope_source_kind = sqlc.arg(source_kind)::text
  AND f.scope_source_name = sqlc.arg(source_name)::text
WHERE rs.key = sqlc.arg(key)::text
  AND r.is_active = true
ORDER BY r.key;

-- name: GetFindingRuleCurrentByRulesetKeyAndRuleKey :one
WITH selected_sources AS (
  SELECT
    css.source_kind,
    css.source_name
  FROM connector_source_state css
  WHERE css.configured
    AND css.source_kind = sqlc.arg(source_kind)::text
    AND (
      sqlc.arg(source_name)::text = ''
      OR css.source_name = sqlc.arg(source_name)::text
    )
),
rule_current AS (
  SELECT
    r.id AS rule_id,
    count(ss.source_name)::bigint AS source_count,
    count(*) FILTER (WHERE COALESCE(NULLIF(f.output #>> '{rule_result,status}', ''), 'unknown') = 'fail')::bigint AS fail_count,
    count(*) FILTER (WHERE COALESCE(NULLIF(f.output #>> '{rule_result,status}', ''), 'unknown') = 'error')::bigint AS error_count,
    count(*) FILTER (WHERE COALESCE(NULLIF(f.output #>> '{rule_result,status}', ''), 'unknown') = 'unknown')::bigint AS unknown_count,
    count(*) FILTER (WHERE COALESCE(NULLIF(f.output #>> '{rule_result,status}', ''), 'unknown') = 'not_applicable')::bigint AS not_applicable_count,
    count(*) FILTER (WHERE COALESCE(NULLIF(f.output #>> '{rule_result,status}', ''), 'unknown') = 'pass')::bigint AS pass_count,
    max(f.last_seen_at) AS current_evaluated_at,
    max(COALESCE(NULLIF(f.output #>> '{rule_result,sync_run_id}', '')::bigint, 0))::bigint AS current_sync_run_id,
    (array_remove(array_agg(NULLIF(f.summary, '') ORDER BY
      CASE COALESCE(NULLIF(f.output #>> '{rule_result,status}', ''), 'unknown')
        WHEN 'fail' THEN 1
        WHEN 'error' THEN 2
        WHEN 'unknown' THEN 3
        WHEN 'not_applicable' THEN 4
        WHEN 'pass' THEN 5
        ELSE 6
      END,
      f.last_seen_at DESC NULLS LAST
    ), NULL))[1]::text AS first_evidence_summary,
    (array_remove(array_agg(NULLIF(f.output #>> '{rule_result,error_kind}', '') ORDER BY f.last_seen_at DESC NULLS LAST), NULL))[1]::text AS first_error_kind,
    (jsonb_agg(f.output -> 'evidence' ORDER BY
      CASE COALESCE(NULLIF(f.output #>> '{rule_result,status}', ''), 'unknown')
        WHEN 'fail' THEN 1
        WHEN 'error' THEN 2
        WHEN 'unknown' THEN 3
        WHEN 'not_applicable' THEN 4
        WHEN 'pass' THEN 5
        ELSE 6
      END,
      f.last_seen_at DESC NULLS LAST
    ) FILTER (WHERE f.output ? 'evidence'))->0 AS first_evidence_json
  FROM rules r
  JOIN rulesets rs ON rs.id = r.ruleset_id
  LEFT JOIN selected_sources ss ON TRUE
  LEFT JOIN findings f
    ON f.ruleset_id = rs.key
    AND f.rule_id = r.key
    AND f.scope_kind = sqlc.arg(scope_kind)::text
    AND f.scope_source_kind = ss.source_kind
    AND f.scope_source_name = ss.source_name
  WHERE rs.key = sqlc.arg(ruleset_key)::text
    AND r.key = sqlc.arg(rule_key)::text
    AND r.is_active = true
  GROUP BY r.id
)
SELECT
  r.id,
  r.ruleset_id,
  r.key,
  r.title,
  r.summary,
  r.category,
  r.severity,
  r.monitoring_status,
  r.monitoring_reason,
  r.is_active,
  r.definition_json,
  r.created_at,
  r.updated_at,
  CASE
    WHEN sqlc.arg(scope_kind)::text = 'connector_instance' THEN
      CASE
        WHEN COALESCE(rc.source_count, 0) = 0 THEN 'unknown'
        WHEN COALESCE(rc.fail_count, 0) > 0 THEN 'fail'
        WHEN COALESCE(rc.error_count, 0) > 0 THEN 'error'
        WHEN COALESCE(rc.unknown_count, 0) > 0 THEN 'unknown'
        WHEN COALESCE(rc.not_applicable_count, 0) = rc.source_count THEN 'not_applicable'
        WHEN COALESCE(rc.pass_count, 0) = rc.source_count THEN 'pass'
        ELSE 'unknown'
      END
    ELSE COALESCE(NULLIF(f.output #>> '{rule_result,status}', ''), 'unknown')
  END::text AS current_status,
  CASE
    WHEN sqlc.arg(scope_kind)::text = 'connector_instance' THEN rc.current_evaluated_at
    ELSE f.last_seen_at
  END::timestamptz AS current_evaluated_at,
  CASE
    WHEN sqlc.arg(scope_kind)::text = 'connector_instance' THEN COALESCE(rc.current_sync_run_id, 0)
    ELSE COALESCE(NULLIF(f.output #>> '{rule_result,sync_run_id}', '')::bigint, 0)
  END::bigint AS current_sync_run_id,
  CASE
    WHEN sqlc.arg(scope_kind)::text = 'connector_instance' THEN
      CASE
        WHEN COALESCE(rc.source_count, 0) = 0 THEN ''
        WHEN rc.source_count = 1 THEN COALESCE(rc.first_evidence_summary, '')
        ELSE concat(
          rc.fail_count, ' fail, ',
          rc.error_count, ' error, ',
          rc.unknown_count, ' unknown, ',
          rc.not_applicable_count, ' not applicable, ',
          rc.pass_count, ' pass'
        )
      END
    ELSE COALESCE(f.summary, '')
  END::text AS current_evidence_summary,
  CASE
    WHEN sqlc.arg(scope_kind)::text = 'connector_instance' THEN
      CASE
        WHEN COALESCE(rc.source_count, 0) = 1 THEN COALESCE(rc.first_evidence_json, '{}'::jsonb)
        ELSE '{}'::jsonb
      END
    ELSE COALESCE(f.output -> 'evidence', '{}'::jsonb)
  END::jsonb AS current_evidence_json,
  CASE
    WHEN sqlc.arg(scope_kind)::text = 'connector_instance' THEN COALESCE(rc.first_error_kind, '')
    ELSE COALESCE(f.output #>> '{rule_result,error_kind}', '')
  END::text AS current_error_kind
FROM rules r
JOIN rulesets rs ON rs.id = r.ruleset_id
LEFT JOIN rule_current rc ON rc.rule_id = r.id
LEFT JOIN findings f
  ON f.ruleset_id = rs.key
  AND f.rule_id = r.key
  AND f.scope_kind = sqlc.arg(scope_kind)::text
  AND f.scope_source_kind = sqlc.arg(source_kind)::text
  AND f.scope_source_name = sqlc.arg(source_name)::text
WHERE rs.key = sqlc.arg(ruleset_key)::text
  AND r.key = sqlc.arg(rule_key)::text
  AND r.is_active = true;

-- name: ListFindingRulesetSummaries :many
-- Single-query posture and findings summary across all active rulesets, avoiding N+1
-- per-ruleset queries and avoiding transferring rules.definition_json blobs.
WITH active_rulesets AS (
  SELECT
    rs.id,
    rs.key,
    rs.name,
    rs.description,
    rs.source,
    rs.source_version,
    trim(rs.scope_kind)::text AS scope_kind,
    trim(COALESCE(rs.connector_kind, ''))::text AS connector_kind
  FROM rulesets rs
  WHERE trim(rs.status) = 'active'
    AND (
      trim(rs.scope_kind) = 'global'
      OR (
        trim(rs.scope_kind) = 'connector_instance'
        AND trim(COALESCE(rs.connector_kind, '')) <> ''
      )
    )
),
connector_rule_agg AS (
  SELECT
    r.id AS rule_id,
    r.ruleset_id,
    lower(trim(r.severity)) AS severity,
    count(css.source_name)::bigint AS source_count,
    count(*) FILTER (WHERE COALESCE(NULLIF(f.output #>> '{rule_result,status}', ''), 'unknown') = 'fail')::bigint AS fail_count,
    count(*) FILTER (WHERE COALESCE(NULLIF(f.output #>> '{rule_result,status}', ''), 'unknown') = 'error')::bigint AS error_count,
    count(*) FILTER (WHERE COALESCE(NULLIF(f.output #>> '{rule_result,status}', ''), 'unknown') = 'unknown')::bigint AS unknown_count,
    count(*) FILTER (WHERE COALESCE(NULLIF(f.output #>> '{rule_result,status}', ''), 'unknown') = 'not_applicable')::bigint AS not_applicable_count,
    count(*) FILTER (WHERE COALESCE(NULLIF(f.output #>> '{rule_result,status}', ''), 'unknown') = 'pass')::bigint AS pass_count,
    max(f.last_seen_at) AS current_evaluated_at
  FROM active_rulesets rs
  JOIN rules r ON r.ruleset_id = rs.id AND r.is_active = true
  LEFT JOIN connector_source_state css
    ON rs.scope_kind = 'connector_instance'
   AND css.configured
   AND css.source_kind = rs.connector_kind
  LEFT JOIN findings f
    ON f.ruleset_id = rs.key
   AND f.rule_id = r.key
   AND f.scope_kind = 'connector_instance'
   AND f.scope_source_kind = css.source_kind
   AND f.scope_source_name = css.source_name
  WHERE rs.scope_kind = 'connector_instance'
  GROUP BY r.id, r.ruleset_id, r.severity
),
rule_states AS (
  SELECT
    rs.key AS ruleset_key,
    rs.name AS ruleset_name,
    rs.scope_kind,
    rs.connector_kind,
    cra.severity,
    cra.current_evaluated_at AS evaluated_at,
    CASE
      WHEN COALESCE(cra.source_count, 0) = 0 THEN 'unknown'
      WHEN COALESCE(cra.fail_count, 0) > 0 THEN 'fail'
      WHEN COALESCE(cra.error_count, 0) > 0 THEN 'error'
      WHEN COALESCE(cra.unknown_count, 0) > 0 THEN 'unknown'
      WHEN COALESCE(cra.not_applicable_count, 0) = cra.source_count THEN 'not_applicable'
      WHEN COALESCE(cra.pass_count, 0) = cra.source_count THEN 'pass'
      ELSE 'unknown'
    END AS status
  FROM active_rulesets rs
  JOIN connector_rule_agg cra ON cra.ruleset_id = rs.id
  UNION ALL
  SELECT
    rs.key AS ruleset_key,
    rs.name AS ruleset_name,
    rs.scope_kind,
    rs.connector_kind,
    lower(trim(r.severity)) AS severity,
    f.last_seen_at AS evaluated_at,
    COALESCE(NULLIF(f.output #>> '{rule_result,status}', ''), 'unknown') AS status
  FROM active_rulesets rs
  JOIN rules r ON r.ruleset_id = rs.id AND r.is_active = true
  LEFT JOIN findings f
    ON f.ruleset_id = rs.key
   AND f.rule_id = r.key
   AND f.scope_kind = rs.scope_kind
   AND f.scope_source_kind = ''
   AND f.scope_source_name = ''
  WHERE rs.scope_kind <> 'connector_instance'
)
SELECT
  rs.key::text AS ruleset_key,
  rs.name::text AS ruleset_name,
  rs.scope_kind::text AS scope_kind,
  rs.connector_kind::text AS connector_kind,
  rs.description::text AS description,
  rs.source::text AS source,
  rs.source_version::text AS source_version,
  max(st.evaluated_at)::timestamptz AS last_evaluated_at,
  count(st.status)::bigint AS total_rules,
  count(st.status) FILTER (WHERE st.evaluated_at IS NOT NULL)::bigint AS evaluated_rules,
  count(st.status) FILTER (WHERE st.evaluated_at IS NOT NULL AND st.status = 'pass')::bigint AS passed_rules,
  count(st.status) FILTER (WHERE st.evaluated_at IS NOT NULL AND st.status = 'fail')::bigint AS open_fail,
  count(st.status) FILTER (WHERE st.evaluated_at IS NOT NULL AND st.status = 'fail' AND st.severity IN ('critical', 'cat i', 'cat 1'))::bigint AS critical_fail,
  count(st.status) FILTER (WHERE st.evaluated_at IS NOT NULL AND st.status = 'fail' AND st.severity IN ('high', 'cat ii', 'cat 2'))::bigint AS high_fail,
  count(st.status) FILTER (WHERE st.evaluated_at IS NOT NULL AND st.status = 'fail' AND st.severity IN ('medium', 'cat iii', 'cat 3'))::bigint AS medium_fail,
  count(st.status) FILTER (WHERE st.evaluated_at IS NOT NULL AND st.status = 'fail' AND st.severity = 'low')::bigint AS low_fail,
  count(st.status) FILTER (WHERE st.evaluated_at IS NOT NULL AND st.status = 'fail' AND st.severity NOT IN ('critical', 'cat i', 'cat 1', 'high', 'cat ii', 'cat 2', 'medium', 'cat iii', 'cat 3', 'low'))::bigint AS info_fail
FROM active_rulesets rs
LEFT JOIN rule_states st ON st.ruleset_key = rs.key
GROUP BY rs.key, rs.name, rs.scope_kind, rs.connector_kind, rs.description, rs.source, rs.source_version
ORDER BY rs.key;
