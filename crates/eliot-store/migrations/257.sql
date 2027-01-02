-- An old PID alone cannot identify a live process. Never bind an unnamed
-- generation to the current installation's Job.
DELETE FROM processes WHERE start_time = 0;
UPDATE processes SET state = 'exited' WHERE state != 'exited' AND owner IN (
    SELECT 'agent:a' || id || '#' || generation FROM agents
    WHERE custody_namespace IS NULL AND generation > 0 AND observe_only = 0
);
UPDATE source_state SET state = 'closed' WHERE source = 'os' AND state = 'open'
    AND (agent, generation) IN (
        SELECT id, generation FROM agents WHERE custody_namespace IS NULL AND observe_only = 0
    );
UPDATE agents SET capacity_generation = NULL
    WHERE custody_namespace IS NULL AND capacity_generation = generation;
