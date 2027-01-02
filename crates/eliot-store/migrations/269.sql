DROP TRIGGER retain_removed_child_process;
DROP TABLE child_process_counts;
DROP INDEX processes_exited_child_updated;
-- A retained leader already identifies its boot for Linux recovery.
DELETE FROM processes WHERE state = 'exited' AND (
    owner NOT IN (
        SELECT 'agent:a' || id || '#' || capacity_generation
        FROM agents WHERE capacity_generation IS NOT NULL
    ) OR (role = 'child' AND (owner, host_boot_id) IN (
        SELECT owner, host_boot_id FROM processes WHERE role = 'plugin'
    ))
);
ALTER TABLE processes DROP COLUMN observed_as_child;

DELETE FROM events WHERE kind = 'activity.heavy';
DROP INDEX events_heavy_agent_generation;
