-- Release unfinished preparations without deleting the accepted commands.
DELETE FROM restart_deferred_sends WHERE sealed=0;
ALTER TABLE restart_deferred_sends DROP COLUMN sealed;
DELETE FROM supervisor_waits WHERE subject GLOB 'update-stop:*';
