-- name: CountNonHumanPrincipalsByFilters :one
WITH configured_sources AS (
  SELECT
    k.kind AS source_kind,
    n.name AS source_name
  FROM unnest(sqlc.arg(configured_source_kinds)::text[]) WITH ORDINALITY AS k(kind, ord)
  JOIN unnest(sqlc.arg(configured_source_names)::text[]) WITH ORDINALITY AS n(name, ord) USING (ord)
),
available_sources AS (
  SELECT DISTINCT
    pr.source_kind,
    pr.source_name
  FROM non_human_principal_read_models_v pr
),
exact_configured_sources AS (
  SELECT
    cs.source_kind,
    cs.source_name
  FROM configured_sources cs
  JOIN available_sources av
    ON av.source_kind = cs.source_kind
   AND av.source_name = cs.source_name
),
effective_configured_sources AS (
  SELECT
    ecs.source_kind,
    ecs.source_name
  FROM exact_configured_sources ecs
  UNION
  SELECT
    cs.source_kind,
    av.source_name
  FROM configured_sources cs
  JOIN available_sources av
    ON av.source_kind = cs.source_kind
  WHERE NOT EXISTS (
    SELECT 1
    FROM exact_configured_sources ecs
    WHERE ecs.source_kind = cs.source_kind
      AND ecs.source_name = cs.source_name
  )
),
relationship_owner_candidates AS (
  SELECT
    'identity-' || ia.identity_id::text AS principal_ref,
    rel.identity_id::bigint AS owner_identity_id,
    COALESCE(NULLIF(trim(owner.display_name), ''), NULLIF(trim(owner.primary_email), ''), '')::text AS owner_display_name,
    COALESCE(NULLIF(trim(owner.primary_email), ''), '')::text AS owner_primary_email,
    row_number() OVER (
      PARTITION BY ia.identity_id
      ORDER BY
        CASE rel.relationship_type
          WHEN 'owner' THEN 0
          WHEN 'custodian' THEN 1
          WHEN 'approver' THEN 2
          WHEN 'attributed_user' THEN 3
          WHEN 'last_observed_user' THEN 4
          ELSE 5
        END,
        lower(COALESCE(NULLIF(trim(owner.display_name), ''), NULLIF(trim(owner.primary_email), ''), owner.id::text)),
        rel.id
    ) AS row_num
  FROM identity_accounts ia
  JOIN accounts a ON a.id = ia.account_id
  JOIN effective_configured_sources cs
    ON cs.source_kind = a.source_kind
   AND cs.source_name = a.source_name
  JOIN account_identity_relationships rel
    ON rel.account_id = ia.account_id
   AND rel.lifecycle_state = 'active'
  JOIN identities owner ON owner.id = rel.identity_id
  WHERE a.expired_at IS NULL
    AND a.last_observed_run_id IS NOT NULL
    AND owner.resolution_state NOT IN ('merged', 'disabled')
),
relationship_owner_choice AS (
  SELECT
    principal_ref,
    owner_identity_id,
    owner_display_name,
    owner_primary_email
  FROM relationship_owner_candidates
  WHERE row_num = 1
),
effective_principals AS (
  SELECT
    pr.principal_ref,
    pr.identity_id,
    pr.app_asset_id,
    pr.principal_type,
    pr.source_kind,
    pr.source_name,
    pr.display_name,
    pr.secondary_name,
    pr.linked_assets_count,
    pr.linked_credentials_count,
    pr.last_seen_at,
    pr.activity_state,
    pr.freshness_state,
    pr.governance_state,
    CASE
      WHEN pr.owner_presence = 'owned' THEN pr.accountable_owner_identity_id
      ELSE COALESCE(roc.owner_identity_id, 0)
    END::bigint AS accountable_owner_identity_id,
    CASE
      WHEN pr.owner_presence = 'owned' THEN pr.accountable_owner_display_name
      ELSE COALESCE(NULLIF(trim(roc.owner_display_name), ''), '')
    END::text AS accountable_owner_display_name,
    CASE
      WHEN pr.owner_presence = 'owned' THEN pr.accountable_owner_primary_email
      ELSE COALESCE(NULLIF(trim(roc.owner_primary_email), ''), '')
    END::text AS accountable_owner_primary_email,
    CASE
      WHEN pr.owner_presence = 'owned' OR roc.owner_identity_id IS NOT NULL THEN 'owned'
      ELSE pr.owner_presence
    END::text AS owner_presence,
    pr.has_critical_credential,
    pr.has_high_risk_credential,
    pr.has_expired_credential,
    pr.has_expiring_credential,
    pr.has_unused_credential,
    pr.has_stale_evidence,
    pr.risk_reason_count,
    pr.risk_level
  FROM non_human_principal_read_models_v pr
  LEFT JOIN relationship_owner_choice roc
    ON roc.principal_ref = pr.principal_ref
)
SELECT count(*)
FROM effective_principals pr
JOIN effective_configured_sources cs
  ON cs.source_kind = pr.source_kind
 AND cs.source_name = pr.source_name
WHERE (
    sqlc.arg(query)::text = ''
    OR pr.display_name ILIKE ('%' || sqlc.arg(query)::text || '%')
    OR pr.secondary_name ILIKE ('%' || sqlc.arg(query)::text || '%')
    OR pr.accountable_owner_display_name ILIKE ('%' || sqlc.arg(query)::text || '%')
    OR pr.accountable_owner_primary_email ILIKE ('%' || sqlc.arg(query)::text || '%')
  )
  AND (
    sqlc.arg(source_kind)::text = ''
    OR pr.source_kind = sqlc.arg(source_kind)::text
  )
  AND (
    sqlc.arg(source_name)::text = ''
    OR pr.source_name = sqlc.arg(source_name)::text
  )
  AND (
    sqlc.arg(principal_type)::text = ''
    OR pr.principal_type = sqlc.arg(principal_type)::text
  )
  AND (
    sqlc.arg(owner_presence)::text = ''
    OR pr.owner_presence = sqlc.arg(owner_presence)::text
  )
  AND (
    sqlc.arg(governance_state)::text = ''
    OR pr.governance_state = sqlc.arg(governance_state)::text
  )
  AND (
    sqlc.arg(risk_level)::text = ''
    OR pr.risk_level = sqlc.arg(risk_level)::text
  )
  AND (
    sqlc.arg(activity_state)::text = ''
    OR pr.activity_state = sqlc.arg(activity_state)::text
  )
  AND (
    sqlc.arg(freshness_state)::text = ''
    OR pr.freshness_state = sqlc.arg(freshness_state)::text
  );

-- name: ListNonHumanPrincipalsPageByFilters :many
WITH configured_sources AS (
  SELECT
    k.kind AS source_kind,
    n.name AS source_name
  FROM unnest(sqlc.arg(configured_source_kinds)::text[]) WITH ORDINALITY AS k(kind, ord)
  JOIN unnest(sqlc.arg(configured_source_names)::text[]) WITH ORDINALITY AS n(name, ord) USING (ord)
),
available_sources AS (
  SELECT DISTINCT
    pr.source_kind,
    pr.source_name
  FROM non_human_principal_read_models_v pr
),
exact_configured_sources AS (
  SELECT
    cs.source_kind,
    cs.source_name
  FROM configured_sources cs
  JOIN available_sources av
    ON av.source_kind = cs.source_kind
   AND av.source_name = cs.source_name
),
effective_configured_sources AS (
  SELECT
    ecs.source_kind,
    ecs.source_name
  FROM exact_configured_sources ecs
  UNION
  SELECT
    cs.source_kind,
    av.source_name
  FROM configured_sources cs
  JOIN available_sources av
    ON av.source_kind = cs.source_kind
  WHERE NOT EXISTS (
    SELECT 1
    FROM exact_configured_sources ecs
    WHERE ecs.source_kind = cs.source_kind
      AND ecs.source_name = cs.source_name
  )
),
relationship_owner_candidates AS (
  SELECT
    'identity-' || ia.identity_id::text AS principal_ref,
    rel.identity_id::bigint AS owner_identity_id,
    rel.relationship_type::text AS relationship_type,
    COALESCE(NULLIF(trim(owner.display_name), ''), NULLIF(trim(owner.primary_email), ''), '')::text AS owner_display_name,
    COALESCE(NULLIF(trim(owner.primary_email), ''), '')::text AS owner_primary_email,
    row_number() OVER (
      PARTITION BY ia.identity_id
      ORDER BY
        CASE rel.relationship_type
          WHEN 'owner' THEN 0
          WHEN 'custodian' THEN 1
          WHEN 'approver' THEN 2
          WHEN 'attributed_user' THEN 3
          WHEN 'last_observed_user' THEN 4
          ELSE 5
        END,
        lower(COALESCE(NULLIF(trim(owner.display_name), ''), NULLIF(trim(owner.primary_email), ''), owner.id::text)),
        rel.id
    ) AS row_num
  FROM identity_accounts ia
  JOIN accounts a ON a.id = ia.account_id
  JOIN effective_configured_sources cs
    ON cs.source_kind = a.source_kind
   AND cs.source_name = a.source_name
  JOIN account_identity_relationships rel
    ON rel.account_id = ia.account_id
   AND rel.lifecycle_state = 'active'
  JOIN identities owner ON owner.id = rel.identity_id
  WHERE a.expired_at IS NULL
    AND a.last_observed_run_id IS NOT NULL
    AND owner.resolution_state NOT IN ('merged', 'disabled')
),
relationship_owner_choice AS (
  SELECT
    principal_ref,
    owner_identity_id,
    relationship_type,
    owner_display_name,
    owner_primary_email
  FROM relationship_owner_candidates
  WHERE row_num = 1
),
effective_principals AS (
  SELECT
    pr.principal_ref,
    pr.identity_id,
    pr.app_asset_id,
    pr.principal_type,
    pr.source_kind,
    pr.source_name,
    pr.display_name,
    pr.secondary_name,
    pr.linked_assets_count,
    pr.linked_credentials_count,
    pr.last_seen_at,
    pr.activity_state,
    pr.freshness_state,
    pr.governance_state,
    CASE
      WHEN pr.owner_presence = 'owned' THEN ''
      ELSE COALESCE(roc.relationship_type, '')
    END::text AS relationship_role,
    CASE
      WHEN pr.owner_presence = 'owned' THEN pr.accountable_owner_identity_id
      ELSE COALESCE(roc.owner_identity_id, 0)
    END::bigint AS accountable_owner_identity_id,
    CASE
      WHEN pr.owner_presence = 'owned' THEN pr.accountable_owner_display_name
      ELSE COALESCE(NULLIF(trim(roc.owner_display_name), ''), '')
    END::text AS accountable_owner_display_name,
    CASE
      WHEN pr.owner_presence = 'owned' THEN pr.accountable_owner_primary_email
      ELSE COALESCE(NULLIF(trim(roc.owner_primary_email), ''), '')
    END::text AS accountable_owner_primary_email,
    CASE
      WHEN pr.owner_presence = 'owned' OR roc.owner_identity_id IS NOT NULL THEN 'owned'
      ELSE pr.owner_presence
    END::text AS owner_presence,
    pr.has_critical_credential,
    pr.has_high_risk_credential,
    pr.has_expired_credential,
    pr.has_expiring_credential,
    pr.has_unused_credential,
    pr.has_stale_evidence,
    pr.risk_reason_count,
    pr.risk_level
  FROM non_human_principal_read_models_v pr
  LEFT JOIN relationship_owner_choice roc
    ON roc.principal_ref = pr.principal_ref
),
base AS (
  SELECT pr.*
  FROM effective_principals pr
  JOIN effective_configured_sources cs
    ON cs.source_kind = pr.source_kind
   AND cs.source_name = pr.source_name
  WHERE (
      sqlc.arg(query)::text = ''
      OR pr.display_name ILIKE ('%' || sqlc.arg(query)::text || '%')
      OR pr.secondary_name ILIKE ('%' || sqlc.arg(query)::text || '%')
      OR pr.accountable_owner_display_name ILIKE ('%' || sqlc.arg(query)::text || '%')
      OR pr.accountable_owner_primary_email ILIKE ('%' || sqlc.arg(query)::text || '%')
    )
    AND (
      sqlc.arg(source_kind)::text = ''
      OR pr.source_kind = sqlc.arg(source_kind)::text
    )
    AND (
      sqlc.arg(source_name)::text = ''
      OR pr.source_name = sqlc.arg(source_name)::text
    )
    AND (
      sqlc.arg(principal_type)::text = ''
      OR pr.principal_type = sqlc.arg(principal_type)::text
    )
    AND (
      sqlc.arg(owner_presence)::text = ''
      OR pr.owner_presence = sqlc.arg(owner_presence)::text
    )
    AND (
      sqlc.arg(governance_state)::text = ''
      OR pr.governance_state = sqlc.arg(governance_state)::text
    )
    AND (
      sqlc.arg(risk_level)::text = ''
      OR pr.risk_level = sqlc.arg(risk_level)::text
    )
    AND (
      sqlc.arg(activity_state)::text = ''
      OR pr.activity_state = sqlc.arg(activity_state)::text
    )
    AND (
      sqlc.arg(freshness_state)::text = ''
      OR pr.freshness_state = sqlc.arg(freshness_state)::text
    )
)
SELECT
  b.principal_ref,
  b.identity_id,
  b.app_asset_id,
  b.principal_type,
  b.source_kind,
  b.source_name,
  b.display_name,
  b.secondary_name,
  b.linked_assets_count,
  b.linked_credentials_count,
  b.last_seen_at,
  b.activity_state,
  b.freshness_state,
  b.governance_state,
  b.relationship_role,
  b.accountable_owner_identity_id,
  b.accountable_owner_display_name,
  b.accountable_owner_primary_email,
  b.owner_presence,
  b.has_critical_credential,
  b.has_high_risk_credential,
  b.has_expired_credential,
  b.has_expiring_credential,
  b.has_unused_credential,
  b.has_stale_evidence,
  b.risk_reason_count,
  b.risk_level
FROM base b
ORDER BY
  CASE
    WHEN sqlc.arg(sort_by)::text = '' THEN
      CASE b.risk_level
        WHEN 'critical' THEN 0
        WHEN 'high' THEN 1
        WHEN 'medium' THEN 2
        ELSE 3
      END
  END ASC,
  CASE WHEN sqlc.arg(sort_by)::text = '' THEN CASE b.owner_presence WHEN 'unknown' THEN 0 ELSE 1 END END ASC,
  CASE
    WHEN sqlc.arg(sort_by)::text = '' THEN
      CASE b.governance_state
        WHEN 'action_required' THEN 0
        WHEN 'in_review' THEN 1
        WHEN 'unreviewed' THEN 2
        WHEN 'ticketed' THEN 3
        ELSE 4
      END
  END ASC,
  CASE WHEN sqlc.arg(sort_by)::text = '' THEN b.last_seen_at END ASC NULLS FIRST,
  CASE WHEN sqlc.arg(sort_by)::text = '' THEN lower(COALESCE(NULLIF(trim(b.display_name), ''), b.principal_ref)) END ASC,

  CASE
    WHEN sqlc.arg(sort_by)::text = 'principal'
      AND sqlc.arg(sort_dir)::text = 'asc'
    THEN lower(COALESCE(NULLIF(trim(b.display_name), ''), b.principal_ref))
  END ASC,
  CASE
    WHEN sqlc.arg(sort_by)::text = 'principal'
      AND sqlc.arg(sort_dir)::text = 'desc'
    THEN lower(COALESCE(NULLIF(trim(b.display_name), ''), b.principal_ref))
  END DESC,

  CASE
    WHEN sqlc.arg(sort_by)::text = 'principal_type'
      AND sqlc.arg(sort_dir)::text = 'asc'
    THEN lower(b.principal_type)
  END ASC,
  CASE
    WHEN sqlc.arg(sort_by)::text = 'principal_type'
      AND sqlc.arg(sort_dir)::text = 'desc'
    THEN lower(b.principal_type)
  END DESC,

  CASE
    WHEN sqlc.arg(sort_by)::text = 'source'
      AND sqlc.arg(sort_dir)::text = 'asc'
    THEN lower(b.source_kind)
  END ASC,
  CASE
    WHEN sqlc.arg(sort_by)::text = 'source'
      AND sqlc.arg(sort_dir)::text = 'desc'
    THEN lower(b.source_kind)
  END DESC,
  CASE
    WHEN sqlc.arg(sort_by)::text = 'source'
      AND sqlc.arg(sort_dir)::text = 'asc'
    THEN lower(b.source_name)
  END ASC,
  CASE
    WHEN sqlc.arg(sort_by)::text = 'source'
      AND sqlc.arg(sort_dir)::text = 'desc'
    THEN lower(b.source_name)
  END DESC,

  CASE
    WHEN sqlc.arg(sort_by)::text = 'owner'
      AND sqlc.arg(sort_dir)::text = 'asc'
    THEN CASE b.owner_presence WHEN 'unknown' THEN 0 ELSE 1 END
  END ASC,
  CASE
    WHEN sqlc.arg(sort_by)::text = 'owner'
      AND sqlc.arg(sort_dir)::text = 'desc'
    THEN CASE b.owner_presence WHEN 'unknown' THEN 0 ELSE 1 END
  END DESC,
  CASE
    WHEN sqlc.arg(sort_by)::text = 'owner'
      AND sqlc.arg(sort_dir)::text = 'asc'
    THEN lower(COALESCE(NULLIF(trim(b.accountable_owner_display_name), ''), NULLIF(trim(b.accountable_owner_primary_email), ''), 'unknown'))
  END ASC,
  CASE
    WHEN sqlc.arg(sort_by)::text = 'owner'
      AND sqlc.arg(sort_dir)::text = 'desc'
    THEN lower(COALESCE(NULLIF(trim(b.accountable_owner_display_name), ''), NULLIF(trim(b.accountable_owner_primary_email), ''), 'unknown'))
  END DESC,

  CASE
    WHEN sqlc.arg(sort_by)::text = 'governance'
      AND sqlc.arg(sort_dir)::text = 'asc'
    THEN CASE b.governance_state
      WHEN 'action_required' THEN 0
      WHEN 'in_review' THEN 1
      WHEN 'unreviewed' THEN 2
      WHEN 'ticketed' THEN 3
      ELSE 4
    END
  END ASC,
  CASE
    WHEN sqlc.arg(sort_by)::text = 'governance'
      AND sqlc.arg(sort_dir)::text = 'desc'
    THEN CASE b.governance_state
      WHEN 'action_required' THEN 0
      WHEN 'in_review' THEN 1
      WHEN 'unreviewed' THEN 2
      WHEN 'ticketed' THEN 3
      ELSE 4
    END
  END DESC,

  CASE
    WHEN sqlc.arg(sort_by)::text = 'risk'
      AND sqlc.arg(sort_dir)::text = 'asc'
    THEN CASE b.risk_level
      WHEN 'critical' THEN 3
      WHEN 'high' THEN 2
      WHEN 'medium' THEN 1
      ELSE 0
    END
  END ASC,
  CASE
    WHEN sqlc.arg(sort_by)::text = 'risk'
      AND sqlc.arg(sort_dir)::text = 'desc'
    THEN CASE b.risk_level
      WHEN 'critical' THEN 3
      WHEN 'high' THEN 2
      WHEN 'medium' THEN 1
      ELSE 0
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

  CASE
    WHEN sqlc.arg(sort_by)::text = 'freshness'
      AND sqlc.arg(sort_dir)::text = 'asc'
    THEN CASE b.freshness_state
      WHEN 'current' THEN 0
      WHEN 'unknown' THEN 1
      ELSE 2
    END
  END ASC,
  CASE
    WHEN sqlc.arg(sort_by)::text = 'freshness'
      AND sqlc.arg(sort_dir)::text = 'desc'
    THEN CASE b.freshness_state
      WHEN 'stale' THEN 2
      WHEN 'unknown' THEN 1
      ELSE 0
    END
  END DESC,

  lower(COALESCE(NULLIF(trim(b.display_name), ''), b.principal_ref)) ASC,
  b.principal_ref ASC
LIMIT sqlc.arg(page_limit)::int
OFFSET sqlc.arg(page_offset)::int;

-- name: GetNonHumanPrincipalByRef :one
SELECT
  pr.principal_ref,
  pr.identity_id,
  pr.app_asset_id,
  pr.principal_type,
  pr.source_kind,
  pr.source_name,
  pr.display_name,
  pr.secondary_name,
  pr.linked_assets_count,
  pr.linked_credentials_count,
  pr.last_seen_at,
  pr.activity_state,
  pr.freshness_state,
  pr.governance_state,
  pr.accountable_owner_identity_id,
  pr.accountable_owner_display_name,
  pr.accountable_owner_primary_email,
  pr.owner_presence,
  pr.has_critical_credential,
  pr.has_high_risk_credential,
  pr.has_expired_credential,
  pr.has_expiring_credential,
  pr.has_unused_credential,
  pr.has_stale_evidence,
  pr.risk_reason_count,
  pr.risk_level,
  pr.risk_signals_json,
  pr.policy_packs_json
FROM non_human_principal_read_models_v pr
WHERE pr.principal_ref = sqlc.arg(principal_ref)::text;

-- name: ListNonHumanPrincipalAssetsByRef :many
WITH target_assets AS (
  SELECT aa.id AS app_asset_id
  FROM app_assets aa
  WHERE aa.id = CASE
      WHEN sqlc.arg(principal_ref)::text ~ '^app-asset-[0-9]{1,19}$'
        THEN CASE
          WHEN substr(sqlc.arg(principal_ref)::text, 11)::numeric <= 9223372036854775807
            THEN substr(sqlc.arg(principal_ref)::text, 11)::bigint
          ELSE NULL
        END
      ELSE NULL
    END
    AND aa.expired_at IS NULL
    AND aa.last_observed_run_id IS NOT NULL
  UNION
  SELECT aa.id AS app_asset_id
  FROM identities i
  JOIN identity_accounts ia ON ia.identity_id = i.id
  JOIN accounts a ON a.id = ia.account_id
  JOIN app_assets aa
    ON aa.source_kind = a.source_kind
   AND aa.source_name = a.source_name
   AND lower(trim(aa.external_id)) = lower(trim(non_human_account_asset_external_id(a.source_kind, a.entity_category, a.external_id)))
  WHERE i.id = CASE
      WHEN sqlc.arg(principal_ref)::text ~ '^identity-[0-9]{1,19}$'
        THEN CASE
          WHEN substr(sqlc.arg(principal_ref)::text, 10)::numeric <= 9223372036854775807
            THEN substr(sqlc.arg(principal_ref)::text, 10)::bigint
          ELSE NULL
        END
      ELSE NULL
    END
    AND i.kind IN ('service', 'bot')
    AND a.expired_at IS NULL
    AND a.last_observed_run_id IS NOT NULL
    AND aa.expired_at IS NULL
    AND aa.last_observed_run_id IS NOT NULL
)
SELECT
  pr.id::bigint AS id,
  pr.source_kind::text AS source_kind,
  pr.source_name::text AS source_name,
  pr.asset_kind::text AS asset_kind,
  pr.external_id::text AS external_id,
  pr.parent_external_id::text AS parent_external_id,
  pr.display_name::text AS display_name,
  pr.status::text AS status,
  pr.governance_state::text AS governance_state,
  pr.governance_owner_identity_id::bigint AS governance_owner_identity_id,
  pr.governance_owner_display_name::text AS governance_owner_display_name,
  pr.governance_owner_primary_email::text AS governance_owner_primary_email,
  pr.grant_count::bigint AS grant_count,
  pr.evidence_last_seen_at::timestamptz AS evidence_last_seen_at,
  pr.evidence_freshness::text AS evidence_freshness,
  pr.evidence_confidence::text AS evidence_confidence,
  pr.evidence_confidence_reason::text AS evidence_confidence_reason
FROM target_assets ta
JOIN connected_app_read_models_v pr ON pr.id = ta.app_asset_id
ORDER BY
  CASE pr.governance_state
    WHEN 'action_required' THEN 0
    WHEN 'in_review' THEN 1
    WHEN 'unreviewed' THEN 2
    WHEN 'ticketed' THEN 3
    ELSE 4
  END ASC,
  lower(COALESCE(NULLIF(trim(pr.display_name), ''), pr.external_id)) ASC,
  pr.id ASC;

-- name: ListNonHumanPrincipalCredentialsByRef :many
WITH target_assets AS (
  SELECT aa.id AS app_asset_id, aa.source_kind, aa.source_name, aa.asset_kind, aa.external_id, aa.display_name
  FROM app_assets aa
  WHERE aa.id = CASE
      WHEN sqlc.arg(principal_ref)::text ~ '^app-asset-[0-9]{1,19}$'
        THEN CASE
          WHEN substr(sqlc.arg(principal_ref)::text, 11)::numeric <= 9223372036854775807
            THEN substr(sqlc.arg(principal_ref)::text, 11)::bigint
          ELSE NULL
        END
      ELSE NULL
    END
    AND aa.expired_at IS NULL
    AND aa.last_observed_run_id IS NOT NULL
  UNION
  SELECT aa.id AS app_asset_id, aa.source_kind, aa.source_name, aa.asset_kind, aa.external_id, aa.display_name
  FROM identities i
  JOIN identity_accounts ia ON ia.identity_id = i.id
  JOIN accounts a ON a.id = ia.account_id
  JOIN app_assets aa
    ON aa.source_kind = a.source_kind
   AND aa.source_name = a.source_name
   AND lower(trim(aa.external_id)) = lower(trim(non_human_account_asset_external_id(a.source_kind, a.entity_category, a.external_id)))
  WHERE i.id = CASE
      WHEN sqlc.arg(principal_ref)::text ~ '^identity-[0-9]{1,19}$'
        THEN CASE
          WHEN substr(sqlc.arg(principal_ref)::text, 10)::numeric <= 9223372036854775807
            THEN substr(sqlc.arg(principal_ref)::text, 10)::bigint
          ELSE NULL
        END
      ELSE NULL
    END
    AND i.kind IN ('service', 'bot')
    AND a.expired_at IS NULL
    AND a.last_observed_run_id IS NOT NULL
    AND aa.expired_at IS NULL
    AND aa.last_observed_run_id IS NOT NULL
),
target_cred_refs AS (
  SELECT DISTINCT
    ta.app_asset_id,
    ta.source_kind,
    ta.source_name,
    ta.asset_kind,
    ta.external_id,
    ta.display_name,
    ref.asset_ref_kind,
    ref.asset_ref_external_id
  FROM target_assets ta
  CROSS JOIN LATERAL (
    SELECT
      'app_asset'::text AS asset_ref_kind,
      CASE
        WHEN trim(COALESCE(ta.asset_kind, '')) = '' THEN trim(ta.external_id)
        ELSE trim(ta.asset_kind) || ':' || trim(ta.external_id)
      END AS asset_ref_external_id
    UNION ALL
    SELECT
      'app_asset'::text AS asset_ref_kind,
      trim(ta.external_id) AS asset_ref_external_id
    UNION ALL
    SELECT
      trim(ta.asset_kind) AS asset_ref_kind,
      CASE
        WHEN trim(COALESCE(ta.asset_kind, '')) = '' THEN trim(ta.external_id)
        ELSE trim(ta.asset_kind) || ':' || trim(ta.external_id)
      END AS asset_ref_external_id
    WHERE lower(trim(COALESCE(ta.source_kind, ''))) = 'google_workspace'
      AND trim(COALESCE(ta.asset_kind, '')) <> ''
  ) ref
  WHERE trim(COALESCE(ta.external_id, '')) <> ''
    AND trim(COALESCE(ref.asset_ref_kind, '')) <> ''
    AND trim(COALESCE(ref.asset_ref_external_id, '')) <> ''
),
credential_matches AS (
  SELECT DISTINCT ON (ca.id)
    ca.id::bigint AS id,
    ca.source_kind::text AS source_kind,
    ca.source_name::text AS source_name,
    ca.credential_kind::text AS credential_kind,
    ca.external_id::text AS external_id,
    COALESCE(NULLIF(trim(ca.display_name), ''), ca.external_id)::text AS display_name,
    ca.status::text AS status,
    COALESCE(risk.risk_level, 'low')::text AS risk_level,
    ca.expires_at_source::timestamptz AS expires_at_source,
    ca.last_used_at_source::timestamptz AS last_used_at_source,
    ca.created_by_display_name::text AS created_by_display_name,
    ca.created_by_external_id::text AS created_by_external_id,
    ca.approved_by_display_name::text AS approved_by_display_name,
    ca.approved_by_external_id::text AS approved_by_external_id,
    tcr.app_asset_id::bigint AS app_asset_id,
    COALESCE(NULLIF(trim(tcr.display_name), ''), tcr.external_id)::text AS app_asset_display_name
  FROM target_cred_refs tcr
  JOIN credential_artifacts ca
    ON ca.source_kind = tcr.source_kind
   AND ca.source_name = tcr.source_name
   AND ca.asset_ref_kind = tcr.asset_ref_kind
   AND ca.asset_ref_external_id = tcr.asset_ref_external_id
   AND ca.expired_at IS NULL
   AND ca.last_observed_run_id IS NOT NULL
  LEFT JOIN credential_artifact_risk_read_models risk
    ON risk.credential_artifact_id = ca.id
  ORDER BY
    ca.id,
    CASE tcr.asset_ref_kind
      WHEN tcr.asset_kind THEN 0
      ELSE 1
    END ASC,
    length(tcr.asset_ref_external_id) DESC
)
SELECT
  cm.id,
  cm.source_kind,
  cm.source_name,
  cm.credential_kind,
  cm.external_id,
  cm.display_name,
  cm.status,
  cm.risk_level,
  cm.expires_at_source,
  cm.last_used_at_source,
  cm.created_by_display_name,
  cm.created_by_external_id,
  cm.approved_by_display_name,
  cm.approved_by_external_id,
  cm.app_asset_id,
  cm.app_asset_display_name
FROM credential_matches cm
ORDER BY
  CASE cm.risk_level
    WHEN 'critical' THEN 0
    WHEN 'high' THEN 1
    WHEN 'medium' THEN 2
    ELSE 3
  END ASC,
  cm.expires_at_source ASC NULLS LAST,
  lower(COALESCE(NULLIF(trim(cm.display_name), ''), cm.external_id)) ASC,
  cm.id ASC;
