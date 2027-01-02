DROP TABLE harness_check_attempts;
DROP TABLE harness_check_history;
DROP TABLE harness_checks;

CREATE INDEX agent_harness_versions ON agents(harness, id DESC, json_extract(profile_snapshot,'$.cmd_version'))
WHERE origin='eliot' AND observe_only=0
  AND json_type(profile_snapshot,'$._harness_check') IS NULL
  AND json_extract(profile_snapshot,'$.cmd_version') IS NOT NULL;
