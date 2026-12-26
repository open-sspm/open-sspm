CREATE OR REPLACE FUNCTION identities_inventory_rows(
  p_configured_source_kinds text[],
  p_configured_source_names text[],
  p_source_kind text,
  p_source_name text,
  p_query text,
  p_identity_type text
)
RETURNS TABLE (
  id bigint,
  display_name text,
  primary_email text,
  identity_type text,
  anchor_state text,
  source_kind text,
  source_name text,
  integration_count bigint,
  privileged_roles bigint,
  last_seen_at timestamptz,
  first_seen_at timestamptz,
  status text,
  activity_state text,
  row_state text
)
LANGUAGE sql
STABLE
PARALLEL SAFE
AS $$
WITH configured_sources AS (
  SELECT
    k.kind AS source_kind,
    n.name AS source_name
  FROM unnest(p_configured_source_kinds) WITH ORDINALITY AS k(kind, ord)
  JOIN unnest(p_configured_source_names) WITH ORDINALITY AS n(name, ord) USING (ord)
),
account_rollups AS (
  SELECT
    ia.identity_id,
    COUNT(DISTINCT (a.source_kind, a.source_name))::bigint AS integration_count,
    MAX(a.last_observed_at) AS last_seen_at,
    MIN(a.created_at) AS first_seen_at,
    BOOL_OR(lower(trim(COALESCE(NULLIF(a.status, ''), NULLIF(a.raw_json->>'status', ''), 'unknown'))) IN ('active', 'enabled')) AS has_active,
    BOOL_OR(lower(trim(COALESCE(NULLIF(a.status, ''), NULLIF(a.raw_json->>'status', ''), 'unknown'))) IN ('suspended', 'disabled', 'inactive', 'locked')) AS has_suspended,
    BOOL_AND(lower(trim(COALESCE(NULLIF(a.status, ''), NULLIF(a.raw_json->>'status', ''), 'unknown'))) IN ('deleted', 'deprovisioned', 'terminated')) AS all_deleted,
    BOOL_OR(COALESCE(iss.is_authoritative, FALSE)) AS has_authoritative_anchor,
    BOOL_OR(
      (p_source_kind = '' OR a.source_kind = p_source_kind)
      AND (p_source_name = '' OR a.source_name = p_source_name)
    ) AS matches_source_filter,
    BOOL_OR(
      p_query <> ''
      AND a.external_id ILIKE ('%' || p_query || '%')
    ) AS matches_external_id_query,
    (ARRAY_AGG(a.source_kind ORDER BY (iss.is_authoritative IS NOT TRUE), a.id) FILTER (
      WHERE (p_source_kind = '' OR a.source_kind = p_source_kind)
        AND (p_source_name = '' OR a.source_name = p_source_name)
    ))[1] AS primary_source_kind,
    (ARRAY_AGG(a.source_name ORDER BY (iss.is_authoritative IS NOT TRUE), a.id) FILTER (
      WHERE (p_source_kind = '' OR a.source_kind = p_source_kind)
        AND (p_source_name = '' OR a.source_name = p_source_name)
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
          OR lower(trim(COALESCE(NULLIF(e.raw_json->>'role_name', ''), NULLIF(split_part(e.resource, ':', 2), '')))) LIKE '%owner%'
        )
      )
      OR (
        e.kind = 'aws_permission_set'
        AND (
          lower(trim(e.permission)) LIKE '%admin%'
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
      p_query = ''
      OR i.primary_email ILIKE ('%' || p_query || '%')
      OR i.display_name ILIKE ('%' || p_query || '%')
      OR ar.matches_external_id_query
    )
    AND (
      p_identity_type = ''
      OR i.kind = p_identity_type
      OR (p_identity_type = 'human' AND i.kind = 'unknown')
    )
)
SELECT
  bm.id,
  bm.display_name,
  bm.primary_email,
  bm.identity_type,
  CASE
    WHEN bm.identity_type IN ('service', 'bot') THEN 'not_applicable'
    WHEN bm.has_authoritative_anchor THEN 'anchored'
    ELSE 'missing_anchor'
  END AS anchor_state,
  bm.source_kind,
  bm.source_name,
  bm.integration_count,
  bm.privileged_roles,
  bm.last_seen_at,
  bm.first_seen_at,
  bm.status,
  bm.activity_state,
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
FROM base_metrics bm;
$$;

CREATE OR REPLACE FUNCTION rollup_connector_rule_status(
  p_source_count bigint,
  p_fail_count bigint,
  p_error_count bigint,
  p_unknown_count bigint,
  p_not_applicable_count bigint,
  p_pass_count bigint
)
RETURNS text
LANGUAGE sql
IMMUTABLE
PARALLEL SAFE
AS $$
SELECT CASE
  WHEN COALESCE(p_source_count, 0) = 0 THEN 'unknown'
  WHEN COALESCE(p_fail_count, 0) > 0 THEN 'fail'
  WHEN COALESCE(p_error_count, 0) > 0 THEN 'error'
  WHEN COALESCE(p_unknown_count, 0) > 0 THEN 'unknown'
  WHEN COALESCE(p_not_applicable_count, 0) = p_source_count THEN 'not_applicable'
  WHEN COALESCE(p_pass_count, 0) = p_source_count THEN 'pass'
  ELSE 'unknown'
END;
$$;

CREATE OR REPLACE FUNCTION finding_ruleset_rule_current(
  p_scope_kind text,
  p_source_kind text,
  p_source_name text,
  p_ruleset_key text,
  p_rule_key text,
  p_include_evidence boolean
)
RETURNS TABLE (
  id bigint,
  ruleset_id bigint,
  key text,
  title text,
  summary text,
  category text,
  severity text,
  monitoring_status text,
  monitoring_reason text,
  is_active boolean,
  definition_json jsonb,
  created_at timestamptz,
  updated_at timestamptz,
  current_status text,
  current_evaluated_at timestamptz,
  current_sync_run_id bigint,
  current_evidence_summary text,
  current_evidence_json jsonb,
  current_error_kind text
)
LANGUAGE sql
STABLE
PARALLEL SAFE
AS $$
WITH selected_sources AS (
  SELECT
    css.source_kind,
    css.source_name
  FROM connector_source_state css
  WHERE css.configured
    AND css.source_kind = p_source_kind
    AND (
      p_source_name = ''
      OR css.source_name = p_source_name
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
    ) FILTER (WHERE p_include_evidence AND f.output ? 'evidence'))->0 AS first_evidence_json
  FROM rules r
  JOIN rulesets rs ON rs.id = r.ruleset_id
  LEFT JOIN selected_sources ss ON TRUE
  LEFT JOIN findings f
    ON f.ruleset_id = rs.key
    AND f.rule_id = r.key
    AND f.scope_kind = p_scope_kind
    AND f.scope_source_kind = ss.source_kind
    AND f.scope_source_name = ss.source_name
  WHERE rs.key = p_ruleset_key
    AND (p_rule_key IS NULL OR r.key = p_rule_key)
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
    WHEN p_scope_kind = 'connector_instance' THEN
      rollup_connector_rule_status(
        rc.source_count,
        rc.fail_count,
        rc.error_count,
        rc.unknown_count,
        rc.not_applicable_count,
        rc.pass_count
      )
    ELSE COALESCE(NULLIF(f.output #>> '{rule_result,status}', ''), 'unknown')
  END::text AS current_status,
  CASE
    WHEN p_scope_kind = 'connector_instance' THEN rc.current_evaluated_at
    ELSE f.last_seen_at
  END::timestamptz AS current_evaluated_at,
  CASE
    WHEN p_scope_kind = 'connector_instance' THEN COALESCE(rc.current_sync_run_id, 0)
    ELSE COALESCE(NULLIF(f.output #>> '{rule_result,sync_run_id}', '')::bigint, 0)
  END::bigint AS current_sync_run_id,
  CASE
    WHEN p_scope_kind = 'connector_instance' THEN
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
    WHEN NOT p_include_evidence THEN '{}'::jsonb
    WHEN p_scope_kind = 'connector_instance' THEN
      CASE
        WHEN COALESCE(rc.source_count, 0) = 1 THEN COALESCE(rc.first_evidence_json, '{}'::jsonb)
        ELSE '{}'::jsonb
      END
    ELSE COALESCE(f.output -> 'evidence', '{}'::jsonb)
  END::jsonb AS current_evidence_json,
  CASE
    WHEN p_scope_kind = 'connector_instance' THEN COALESCE(rc.first_error_kind, '')
    ELSE COALESCE(f.output #>> '{rule_result,error_kind}', '')
  END::text AS current_error_kind
FROM rules r
JOIN rulesets rs ON rs.id = r.ruleset_id
LEFT JOIN rule_current rc ON rc.rule_id = r.id
LEFT JOIN findings f
  ON f.ruleset_id = rs.key
  AND f.rule_id = r.key
  AND f.scope_kind = p_scope_kind
  AND f.scope_source_kind = p_source_kind
  AND f.scope_source_name = p_source_name
WHERE rs.key = p_ruleset_key
  AND (p_rule_key IS NULL OR r.key = p_rule_key)
  AND r.is_active = true;
$$;

CREATE OR REPLACE VIEW active_credential_artifacts_v AS
SELECT
  ca.id,
  ca.source_kind,
  ca.source_name,
  ca.asset_ref_kind,
  ca.asset_ref_external_id,
  ca.credential_kind,
  ca.external_id,
  ca.display_name,
  ca.fingerprint,
  ca.scope_json,
  ca.status,
  ca.created_at_source,
  ca.expires_at_source,
  ca.last_used_at_source,
  ca.created_by_kind,
  ca.created_by_external_id,
  ca.created_by_display_name,
  ca.approved_by_kind,
  ca.approved_by_external_id,
  ca.approved_by_display_name,
  ca.raw_json,
  ca.seen_in_run_id,
  ca.seen_at,
  ca.last_observed_run_id,
  ca.last_observed_at,
  ca.expired_at,
  ca.expired_run_id,
  ca.created_at,
  ca.updated_at,
  ca.lineage_key,
  COALESCE(risk.risk_level, 'low')::text AS risk_level,
  COALESCE(NULLIF(trim(aa.display_name), ''), '')::text AS asset_name
FROM credential_artifacts ca
LEFT JOIN credential_artifact_risk_read_models risk
  ON risk.credential_artifact_id = ca.id
LEFT JOIN app_assets aa
  ON aa.source_kind = ca.source_kind
 AND aa.source_name = ca.source_name
 AND aa.expired_at IS NULL
 AND aa.external_id = CASE
      WHEN strpos(ca.asset_ref_external_id, ':') > 0 THEN substr(ca.asset_ref_external_id, strpos(ca.asset_ref_external_id, ':') + 1)
      ELSE ca.asset_ref_external_id
    END
 AND (
      strpos(ca.asset_ref_external_id, ':') = 0
      OR aa.asset_kind = split_part(ca.asset_ref_external_id, ':', 1)
    )
WHERE ca.expired_at IS NULL
  AND ca.last_observed_run_id IS NOT NULL;
