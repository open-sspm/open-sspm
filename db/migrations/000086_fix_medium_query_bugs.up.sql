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
  WHEN COALESCE(p_pass_count, 0) > 0
   AND COALESCE(p_pass_count, 0) + COALESCE(p_not_applicable_count, 0) = p_source_count THEN 'pass'
  ELSE 'unknown'
END;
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
 AND aa.last_observed_run_id IS NOT NULL
 AND (
      (
        ca.asset_ref_kind = 'app_asset'
        AND strpos(ca.asset_ref_external_id, ':') > 0
        AND aa.asset_kind = split_part(ca.asset_ref_external_id, ':', 1)
        AND aa.external_id = substr(ca.asset_ref_external_id, strpos(ca.asset_ref_external_id, ':') + 1)
      )
      OR (
        ca.asset_ref_kind <> 'app_asset'
        AND ca.asset_ref_kind = aa.asset_kind
        AND aa.external_id = CASE
          WHEN strpos(ca.asset_ref_external_id, ':') > 0
               AND split_part(ca.asset_ref_external_id, ':', 1) = ca.asset_ref_kind
            THEN substr(ca.asset_ref_external_id, strpos(ca.asset_ref_external_id, ':') + 1)
          ELSE ca.asset_ref_external_id
        END
      )
    )
WHERE ca.expired_at IS NULL
  AND ca.last_observed_run_id IS NOT NULL;
