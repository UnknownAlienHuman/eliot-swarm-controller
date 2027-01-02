DROP TABLE assignment_legacy_floors;
DROP TABLE native_session_unclassified;
DROP TABLE broken_native_sessions;
DROP TABLE failed_generation_exits;
CREATE INDEX commands_session_failure ON commands(target,generation)
    WHERE json_extract(outcome,'$.native_session_failure') IS NOT NULL;

DROP TRIGGER git_committed_oids_source_closed;
DROP TRIGGER git_committed_oids_generation_replaced;
DROP TABLE git_committed_oids;
CREATE INDEX events_git_commits ON events(agent,generation,json_extract(data,'$.oid'))
    WHERE source='git' AND kind='git.committed';

DELETE FROM git_integration_custody WHERE cleaned=1;
DROP INDEX git_integration_cleanup;
ALTER TABLE git_integration_custody DROP COLUMN cleaned;
ALTER TABLE git_integration_custody DROP COLUMN ref_pending;
