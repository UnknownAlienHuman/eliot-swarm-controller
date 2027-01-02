-- A drained restart publisher is the same fact as a drained live reader.
INSERT OR IGNORE INTO owned_exits(agent,generation,proven_at)
SELECT agent,generation,released_at FROM generation_releases WHERE restart_seq IS NOT NULL;
DROP TABLE generation_releases;
ALTER TABLE restart_resume_intents DROP COLUMN continuation_brief;
