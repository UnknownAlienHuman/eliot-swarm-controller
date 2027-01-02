DROP TABLE turn_attention_steps;
DROP TRIGGER native_child_activity_revision;
DROP TRIGGER native_child_progress_pruned;
ALTER TABLE agents DROP COLUMN native_child_revision;
DROP INDEX events_monitoring_agent;
DROP INDEX events_attention_report;
DROP INDEX events_attention_step;
DROP INDEX attention_history_events;
DROP INDEX attention_successful_turns;
DROP INDEX attention_turn_endpoints;
CREATE INDEX agent_attention ON events(agent,generation,json_extract(data,'$.data.reason'),seq)
    WHERE kind='x.user.agent.attention';
