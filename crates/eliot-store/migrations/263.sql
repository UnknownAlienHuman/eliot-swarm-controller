-- Keep the ACK, not a second copy of the event payload.
ALTER TABLE source_state ADD COLUMN last_batch_ack TEXT;
UPDATE source_state SET last_batch_ack = json_object(
    'first_seq', last_batch_first_seq, 'last_seq', last_batch_last_seq,
    'cursor', cursor, 'dropped_unclassified', last_batch_dropped)
WHERE last_batch_id IS NOT NULL;
ALTER TABLE source_state DROP COLUMN last_batch_replay;
ALTER TABLE source_state DROP COLUMN last_batch_dropped;
ALTER TABLE source_state DROP COLUMN last_batch_first_seq;
ALTER TABLE source_state DROP COLUMN last_batch_last_seq;
