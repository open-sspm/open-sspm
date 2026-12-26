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
SELECT
  COALESCE(rc.id, 0)::bigint AS id,
  COALESCE(rc.ruleset_id, 0)::bigint AS ruleset_id,
  COALESCE(rc.key, '')::text AS key,
  COALESCE(rc.title, '')::text AS title,
  COALESCE(rc.summary, '')::text AS summary,
  COALESCE(rc.category, '')::text AS category,
  COALESCE(rc.severity, '')::text AS severity,
  COALESCE(rc.monitoring_status, '')::text AS monitoring_status,
  COALESCE(rc.monitoring_reason, '')::text AS monitoring_reason,
  COALESCE(rc.is_active, false)::boolean AS is_active,
  COALESCE(rc.definition_json, '{}'::jsonb)::jsonb AS definition_json,
  rc.created_at::timestamptz AS created_at,
  rc.updated_at::timestamptz AS updated_at,
  COALESCE(rc.current_status, 'unknown')::text AS current_status,
  rc.current_evaluated_at::timestamptz AS current_evaluated_at,
  COALESCE(rc.current_sync_run_id, 0)::bigint AS current_sync_run_id,
  COALESCE(rc.current_evidence_summary, '')::text AS current_evidence_summary,
  COALESCE(rc.current_error_kind, '')::text AS current_error_kind
FROM finding_ruleset_rule_current(
  sqlc.arg(scope_kind)::text,
  sqlc.arg(source_kind)::text,
  sqlc.arg(source_name)::text,
  sqlc.arg(key)::text,
  NULL::text,
  false
) rc
ORDER BY rc.key;

-- name: GetFindingRuleCurrentByRulesetKeyAndRuleKey :one
SELECT
  COALESCE(rc.id, 0)::bigint AS id,
  COALESCE(rc.ruleset_id, 0)::bigint AS ruleset_id,
  COALESCE(rc.key, '')::text AS key,
  COALESCE(rc.title, '')::text AS title,
  COALESCE(rc.summary, '')::text AS summary,
  COALESCE(rc.category, '')::text AS category,
  COALESCE(rc.severity, '')::text AS severity,
  COALESCE(rc.monitoring_status, '')::text AS monitoring_status,
  COALESCE(rc.monitoring_reason, '')::text AS monitoring_reason,
  COALESCE(rc.is_active, false)::boolean AS is_active,
  COALESCE(rc.definition_json, '{}'::jsonb)::jsonb AS definition_json,
  rc.created_at::timestamptz AS created_at,
  rc.updated_at::timestamptz AS updated_at,
  COALESCE(rc.current_status, 'unknown')::text AS current_status,
  rc.current_evaluated_at::timestamptz AS current_evaluated_at,
  COALESCE(rc.current_sync_run_id, 0)::bigint AS current_sync_run_id,
  COALESCE(rc.current_evidence_summary, '')::text AS current_evidence_summary,
  COALESCE(rc.current_evidence_json, '{}'::jsonb)::jsonb AS current_evidence_json,
  COALESCE(rc.current_error_kind, '')::text AS current_error_kind
FROM finding_ruleset_rule_current(
  sqlc.arg(scope_kind)::text,
  sqlc.arg(source_kind)::text,
  sqlc.arg(source_name)::text,
  sqlc.arg(ruleset_key)::text,
  sqlc.arg(rule_key)::text,
  true
) rc;

-- name: GetFindingRuleSettings :one
-- The scope always yields one row. Each setting can fall back independently.
SELECT
  COALESCE(rso.enabled, true) AS ruleset_enabled,
  COALESCE(ro.enabled, true) AS rule_enabled,
  ro.params AS rule_params,
  COALESCE(a.status, '') AS attestation_status,
  COALESCE(a.notes, '') AS attestation_notes,
  a.expires_at
FROM (
  SELECT sqlc.arg(scope_kind)::text AS scope_kind,
         sqlc.arg(source_kind)::text AS source_kind,
         sqlc.arg(source_name)::text AS source_name
) s
LEFT JOIN LATERAL (
  SELECT o.enabled
  FROM ruleset_overrides o
  WHERE o.ruleset_id = sqlc.arg(ruleset_id)::bigint
    AND o.scope_kind = s.scope_kind
    AND o.source_kind = s.source_kind
    AND o.source_name IN (s.source_name, '')
  ORDER BY (o.source_name = s.source_name) DESC
  LIMIT 1
) rso ON true
LEFT JOIN LATERAL (
  SELECT o.enabled, o.params
  FROM rule_overrides o
  WHERE o.rule_id = sqlc.arg(rule_id)::bigint
    AND o.scope_kind = s.scope_kind
    AND o.source_kind = s.source_kind
    AND o.source_name IN (s.source_name, '')
  ORDER BY (o.source_name = s.source_name) DESC
  LIMIT 1
) ro ON true
LEFT JOIN LATERAL (
  SELECT att.status, att.notes, att.expires_at
  FROM rule_attestations att
  WHERE att.rule_id = sqlc.arg(rule_id)::bigint
    AND att.scope_kind = s.scope_kind
    AND att.source_kind = s.source_kind
    AND att.source_name IN (s.source_name, '')
  ORDER BY (att.source_name = s.source_name) DESC
  LIMIT 1
) a ON true;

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
    rollup_connector_rule_status(
      cra.source_count,
      cra.fail_count,
      cra.error_count,
      cra.unknown_count,
      cra.not_applicable_count,
      cra.pass_count
    ) AS status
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
