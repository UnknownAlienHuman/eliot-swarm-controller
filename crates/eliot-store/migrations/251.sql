UPDATE commands SET state='interrupted',
    outcome=json_set(COALESCE(outcome,'{}'),'$.state','interrupted')
 WHERE state='unknown';
UPDATE commands SET outcome=json_remove(outcome,'$.resolution_source')
 WHERE json_type(outcome,'$.resolution_source') IS NOT NULL;
UPDATE commands SET outcome=json_set(outcome,'$.brief_state','interrupted')
 WHERE method='swarm.handoff' AND json_extract(outcome,'$.brief_state')='unknown';
UPDATE agents SET active_turn=NULL, pending='[]', state='idle'
 WHERE state IN ('busy','waiting') AND EXISTS (
     SELECT 1 FROM turns t WHERE t.agent=agents.id AND t.generation=agents.generation
       AND t.turn_id=agents.active_turn AND t.state='unknown');
UPDATE pending_requests SET state='stale' WHERE state='pending' AND EXISTS (
    SELECT 1 FROM turns t WHERE t.agent=pending_requests.agent AND t.generation=pending_requests.generation
        AND t.turn_id=pending_requests.turn_id AND t.state='unknown');
UPDATE turns SET state='completed', status='interrupted', outcome='interrupted',
    completed_at=COALESCE(completed_at,started_at)
 WHERE state='unknown' OR outcome='unknown' OR resolution_source='unknown'
    OR (state='completed' AND status='unknown' AND outcome IS NULL);
UPDATE events SET kind='turn.completed',
    data=json_set(data,'$.status','interrupted','$.outcome','interrupted')
 WHERE kind='turn.unknown' OR (kind='turn.completed' AND json_extract(data,'$.outcome')='unknown');
UPDATE events SET kind='command.interrupted', data=CASE WHEN EXISTS (
    SELECT 1 FROM commands c WHERE c.id=json_extract(events.data,'$.command_id')
        AND c.verb='send' AND c.principal='owner' AND c.state='interrupted' AND c.turn_id IS NULL)
    THEN json_set(data,'$.state','interrupted','$.verb','send') ELSE json_set(data,'$.state','interrupted') END
 WHERE kind='command.unknown';
DELETE FROM owner_inbox_snoozes WHERE kind IN ('unknown_command','unknown_turn');
DELETE FROM writes WHERE method IN ('command.resolve','command.settle_stopped','turn.resolve');
DROP INDEX autonomy_fleet_current_unknown_commands;
DROP INDEX autonomy_fleet_unknown_event_lookup;
DROP INDEX events_turn_lifecycle;
CREATE INDEX events_turn_lifecycle ON events(agent,generation,seq DESC)
    WHERE kind IN ('turn.started','turn.completed');
DROP INDEX commands_unsettled_created;
CREATE INDEX commands_unsettled_created ON commands(created_at)
    WHERE state IN ('accepted','queued','dispatched');
DROP INDEX commands_turn_unknown;
DROP INDEX commands_retained_unknown_page;
DROP INDEX owner_inbox_unknown_starts;
DROP INDEX owner_inbox_unknown_receipt;
DROP INDEX owner_inbox_unknown_turns;
DROP INDEX autonomy_unknown_turns_window;
ALTER TABLE turns DROP COLUMN resolution_source;
ALTER TABLE turns DROP COLUMN native_interrupted;
