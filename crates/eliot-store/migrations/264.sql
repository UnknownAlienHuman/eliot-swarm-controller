DROP INDEX messages_prune_legacy_advisory_unread;
DROP INDEX attention_native_turn_activity;
DROP INDEX autonomy_activity_inject_window;
CREATE INDEX events_expiry ON events(ts);
