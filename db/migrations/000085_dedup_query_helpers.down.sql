DROP VIEW IF EXISTS active_credential_artifacts_v;

DROP FUNCTION IF EXISTS finding_ruleset_rule_current(
  text,
  text,
  text,
  text,
  text,
  boolean
);

DROP FUNCTION IF EXISTS rollup_connector_rule_status(
  bigint,
  bigint,
  bigint,
  bigint,
  bigint,
  bigint
);

DROP FUNCTION IF EXISTS identities_inventory_rows(
  text[],
  text[],
  text,
  text,
  text,
  text
);
