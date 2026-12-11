//! Read-only forecast with each protection evaluated at the snapshot boundary.
use super::*;
use crate::cleanup::{
    CLEANUP_PLAN_AGE, REMOVED_ARTIFACT, artifact_tombstone_select, cleanup_metadata_cutoff,
    settled_cleanup_plan_select, stale_cleanup_plan_select,
};
use crate::coordination::{
    ACK_UNPINNED, MAIL_ACKNOWLEDGED, OWNER_WAIT_CLOSED, prune_acknowledged_mail_select,
};
use crate::digests::{DIGEST_DELIVERED, prune_digest_select};
use eliot_core::api::{RetentionPreviewRequest, RetentionPreviewResponse, RetentionPreviewRow};
use rusqlite::named_params;
use std::collections::HashSet;

const NONE: &str = "SELECT NULL WHERE 0";
const ALL_ROWS: i64 = -1;

impl Store {
    pub fn preview_retention(
        &self,
        request: &RetentionPreviewRequest,
        now: i64,
    ) -> Result<RetentionPreviewResponse> {
        request.validate()?;
        let cutoffs = retention_cutoffs(
            request.event_window_seconds(),
            request.processes_seconds,
            request.commands_days,
            request.mail_days,
            now,
        )?;
        // The CLI opens a query-only connection and begins a deferred snapshot.
        let db = &self.connection;
        let current_pruned_through = coverage_pruned_through(db)?;
        let (events, projected_pruned_through, first_kept_event) =
            events(db, current_pruned_through, cutoffs.events)?;
        let mut rows = vec![
            events,
            processes(db, cutoffs.processes)?,
            commands(db, cutoffs.commands, self.has_first_owner_message)?,
        ];
        let plan_cutoff = cleanup_metadata_cutoff(now);
        let expiring_plans = format!(
            "SELECT * FROM ({}) UNION ALL SELECT * FROM ({})",
            settled_cleanup_plan_select(),
            stale_cleanup_plan_select(),
        );
        let kept_plans =
            format!("(SELECT body,apply_id FROM cleanup_plans WHERE id NOT IN ({expiring_plans}))");

        let mut plan_row = summary(
            db,
            "cleanup_plans",
            "cleanup ledger",
            "SELECT id,json_extract(body,'$.created_at') FROM cleanup_plans",
            &expiring_plans,
            named_params! {":plan_cutoff": plan_cutoff, ":plan_limit": ALL_ROWS},
        )?;
        let held = count(
            db,
            &format!("SELECT COUNT(*) FROM cleanup_plans p WHERE {CLEANUP_PLAN_AGE}"),
            named_params! {":plan_cutoff": plan_cutoff},
        )? - plan_row.would_delete;
        protect(&mut plan_row, "live_or_uncertain_receipt", held);
        rows.push(plan_row);

        let mut tombstones = summary(
            db,
            "artifacts",
            "removed tombstones",
            &format!(
                "SELECT id,json_extract(body,'$.created_at') FROM artifacts a WHERE {REMOVED_ARTIFACT}"
            ),
            &artifact_tombstone_select(&kept_plans),
            named_params! {":plan_cutoff": plan_cutoff, ":plan_limit": ALL_ROWS, ":tombstone_limit": ALL_ROWS},
        )?;
        let kept = tombstones.kept;
        protect(&mut tombstones, "custody_or_ledger_anchor", kept);
        rows.push(tombstones);

        let write_ledger = "SELECT id,created_at FROM writes";
        let digest_ledger = "SELECT id,created_at FROM completion_digests";
        {
            let cutoff = cutoffs.writes;
            let mut write_row = summary(
                db,
                "writes",
                "mutation receipts",
                write_ledger,
                &prune_write_select(
                    &kept_plans,
                    has_retention_table(db, "trigger_checkpoints")?,
                    has_retention_table(db, "checkpoint_restore_intents")?,
                ),
                named_params! {
                    ":write_cutoff": cutoff,
                    ":write_limit": ALL_ROWS,
                    ":running_goal": crate::goals::goal_round_running_outcome_json()?,
                    ":plan_cutoff": plan_cutoff,
                    ":plan_limit": ALL_ROWS,
                },
            )?;
            let old = count(
                db,
                &format!("SELECT COUNT(*) FROM writes WHERE {WRITE_AGE}"),
                named_params! {":write_cutoff": cutoff},
            )?;
            let separate = count(
                db,
                &format!(
                    "SELECT COUNT(*) FROM writes WHERE {WRITE_AGE} AND NOT ({WRITE_INCLUDED})"
                ),
                named_params! {":write_cutoff": cutoff},
            )?;
            let kept = old - write_row.would_delete - separate;
            protect(&mut write_row, "live_receipt", kept);
            protect(
                &mut write_row,
                "unresolved_command_effect",
                count(
                    db,
                    "SELECT COUNT(*) FROM writes w WHERE w.created_at<=:write_cutoff
                     AND EXISTS (SELECT 1 FROM commands c WHERE c.id=w.id
                       AND c.state IN ('accepted','queued','dispatched','unknown'))",
                    named_params! {":write_cutoff": cutoff},
                )?,
            );
            protect(&mut write_row, "separate_inference_policy", separate);
            rows.push(write_row);
        }
        let mut digests = summary(
            db,
            "completion_digests",
            "completion digests",
            digest_ledger,
            &prune_digest_select(),
            params![cutoffs.deliveries, ALL_ROWS],
        )?;
        protect(
            &mut digests,
            "pending_delivery",
            count(
                db,
                &format!(
                    "SELECT COUNT(*) FROM completion_digests WHERE NOT ({DIGEST_DELIVERED}) AND created_at<=?1"
                ),
                [cutoffs.deliveries],
            )?,
        );
        rows.push(digests);
        mail(db, cutoffs.deliveries, cutoffs.mail, &mut rows)?;

        Ok(RetentionPreviewResponse {
            as_of_ms: now,
            rows,
            current_pruned_through,
            projected_pruned_through,
            first_kept_event_seq: first_kept_event.map(|(seq, _)| seq),
            first_kept_event_ms: first_kept_event.map(|(_, ms)| ms),
        })
    }
}

fn count(db: &Connection, sql: &str, args: impl rusqlite::Params) -> Result<i64> {
    db.query_row(sql, args, |row| row.get(0))
        .map_err(sql_error!())
}

fn protect(row: &mut RetentionPreviewRow, reason: &str, count: i64) {
    if count > 0 {
        row.protected.insert(reason.to_owned(), count);
    }
}

fn row(
    table: &str,
    class: &str,
    would_delete: i64,
    kept: i64,
    oldest_kept_ms: Option<i64>,
) -> RetentionPreviewRow {
    RetentionPreviewRow {
        table: table.to_owned(),
        class: class.to_owned(),
        would_delete,
        kept,
        protected: BTreeMap::new(),
        oldest_kept_ms,
    }
}

// Both queries expose only an identity and its retained clock. The selected
// IDs are the Store's deletion SELECTs with their batch limits lifted.
// Materialize them once so a forced sweep index never runs once per ledger row.
fn summary(
    db: &Connection,
    table: &str,
    class: &str,
    ledger: &str,
    selected: &str,
    args: impl rusqlite::Params,
) -> Result<RetentionPreviewRow> {
    db.query_row(
        &format!(
            "WITH retained(id,ts) AS ({ledger}), selected(id) AS MATERIALIZED ({selected})
         SELECT count(selected.id),count(*)-count(selected.id),
                min(CASE WHEN selected.id IS NULL THEN retained.ts END)
         FROM retained LEFT JOIN selected ON selected.id=retained.id"
        ),
        args,
        |result| {
            Ok(row(
                table,
                class,
                result.get(0)?,
                result.get(1)?,
                result.get(2)?,
            ))
        },
    )
    .map_err(sql_error!())
}

// Row counts, projected replay floor, and the first replayable sequence and time.
type EventPreview = (RetentionPreviewRow, i64, Option<(i64, i64)>);

fn events(db: &Connection, current: i64, cutoff: Option<i64>) -> Result<EventPreview> {
    let high_water = count(
        db,
        "SELECT MAX(COALESCE(MAX(seq),?1),?1) FROM events",
        [current],
    )?;
    let boundary = match cutoff {
        Some(cutoff) => event_prune_end(db, current, high_water, cutoff)?,
        None => EventPruneBoundary {
            end: current,
            blocker: None,
        },
    };
    let prunable = prunable_event_predicate();
    let (prefix_deleted, projected): (i64, i64) = db
        .query_row(
            &format!(
                "SELECT count(*),COALESCE(MAX(seq),?1) FROM events
                 WHERE seq>?1 AND seq<=?2 AND {prunable}"
            ),
            params![current, boundary.end],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .map_err(sql_error!())?;
    let ack_end = match cutoff {
        Some(_) => released_interrupt_ack_end(db, current)?,
        None => 0,
    };
    let expired_ack = expired_interrupt_ack_predicate();
    let (total, oldest, released_acks): (i64, Option<i64>, i64) = db
        .query_row(
            &format!(
                "SELECT count(*),min(CASE WHEN (seq<=:current OR seq>:projected OR NOT ({prunable}))
                          AND NOT ({expired_ack}) THEN ts END),
                        count(CASE WHEN {expired_ack} THEN 1 END) FROM events"
            ),
            rusqlite::named_params! {
                ":current": current, ":projected": projected,
                ":ack_end": ack_end, ":ack_cutoff": cutoff.unwrap_or_default(),
            },
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .map_err(sql_error!())?;
    let deleted = prefix_deleted + released_acks;
    let first_kept = db
        .query_row(
            "SELECT seq,ts FROM events WHERE seq>?1 ORDER BY seq LIMIT 1",
            [projected],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()
        .map_err(sql_error!())?;
    let mut result = row(
        "events",
        "contiguous event prefix",
        deleted,
        total - deleted,
        oldest,
    );
    if let Some(cutoff) = cutoff {
        protect(
            &mut result,
            "below_current_floor",
            count(
                db,
                &format!("SELECT count(*) FROM events WHERE seq<=?1 AND ts<=?2 AND {prunable}"),
                params![current, cutoff],
            )? - released_acks,
        );
        protect(
            &mut result,
            "retained_task_decision",
            count(
                db,
                &format!(
                    "SELECT count(*) FROM events WHERE ts<=?1 AND NOT ({PRUNABLE_EVENT_KIND})"
                ),
                [cutoff],
            )?,
        );
        protect(
            &mut result,
            "pending_interrupt",
            count(
                db,
                &format!("SELECT count(*) FROM events WHERE ts<=?1 AND {PINNED_INTERRUPT_ACK}"),
                [cutoff],
            )?,
        );
    }
    if let (Some(cutoff), Some(reason)) = (cutoff, boundary.blocker) {
        protect(
            &mut result,
            reason,
            count(
                db,
                &format!("SELECT count(*) FROM events WHERE seq>?1 AND ts<=?2 AND {prunable}"),
                params![projected, cutoff],
            )?,
        );
    }
    Ok((result, projected, first_kept))
}

fn processes(db: &Connection, cutoff: Option<i64>) -> Result<RetentionPreviewRow> {
    let ledger = "SELECT rowid,updated_at FROM processes";
    let Some(cutoff) = cutoff else {
        return summary(db, "processes", "process ledger", ledger, NONE, []);
    };
    let candidates = process_retention_candidates(false);
    let mut result = summary(
        db,
        "processes",
        "process ledger",
        ledger,
        &format!("SELECT rowid FROM ({candidates}) WHERE eligible"),
        [cutoff],
    )?;
    let age = count(
        db,
        &format!("SELECT count(*) FROM processes WHERE {PROCESS_AGE}"),
        [cutoff],
    )?;
    let custody = count(
        db,
        &format!("SELECT count(*) FROM ({candidates}) WHERE NOT eligible"),
        [cutoff],
    )?;
    let outside = age - custody - result.would_delete;
    protect(&mut result, "owned_or_nonexited_evidence", outside);
    protect(&mut result, "custody", custody);
    Ok(result)
}

fn commands(
    db: &Connection,
    cutoff: Option<i64>,
    has_first_owner_message: bool,
) -> Result<RetentionPreviewRow> {
    let Some(cutoff) = cutoff else {
        return summary(
            db,
            "commands",
            "whole command sets",
            "SELECT id,created_at FROM commands",
            NONE,
            [],
        );
    };
    let mut deleted = HashSet::new();
    let mut kept = BTreeMap::new();
    let mut select = db
        .prepare(PRUNE_COMMAND_CANDIDATES_FIRST)
        .map_err(sql_error!())?;
    let mut roots = select
        .query(params![cutoff, ALL_ROWS])
        .map_err(sql_error!())?;
    while let Some(root) = roots.next().map_err(sql_error!())? {
        let root: String = root.get(0).map_err(sql_error!())?;
        if let Some(members) = bounded_command_set(db, &root, has_first_owner_message)? {
            if let Some(reason) = command_set_protection(&members, cutoff) {
                *kept.entry(reason.to_owned()).or_insert(0) += members.len() as i64;
            } else {
                for member in members {
                    if member.first_owner_message_ref {
                        *kept.entry("first_owner_message".to_owned()).or_insert(0) += 1;
                    } else {
                        deleted.insert(member.id);
                    }
                }
            }
        } else {
            let members = count(
                db,
                "WITH RECURSIVE tree(id) AS (
                SELECT ?1 UNION SELECT c.id FROM commands c JOIN tree t ON c.parent_command=t.id
            ) SELECT count(*) FROM tree",
                [root],
            )?;
            *kept.entry("whole_set_limit".to_owned()).or_insert(0) += members;
        }
    }
    let mut sql = db
        .prepare("SELECT id,created_at FROM commands ORDER BY created_at,id")
        .map_err(sql_error!())?;
    let mut found = sql.query([]).map_err(sql_error!())?;
    let mut oldest = None;
    while let Some(candidate) = found.next().map_err(sql_error!())? {
        let id: String = candidate.get(0).map_err(sql_error!())?;
        if !deleted.contains(&id) {
            oldest = Some(candidate.get(1).map_err(sql_error!())?);
            break;
        }
    }
    Ok(RetentionPreviewRow {
        protected: kept,
        ..row(
            "commands",
            "whole command sets",
            deleted.len() as i64,
            count(db, "SELECT count(*) FROM commands", [])? - deleted.len() as i64,
            oldest,
        )
    })
}

fn mail(
    db: &Connection,
    delivery_cutoff: i64,
    legacy_mail_cutoff: Option<i64>,
    rows: &mut Vec<RetentionPreviewRow>,
) -> Result<()> {
    let acknowledged = "SELECT delivery_id,read_at FROM messages WHERE read_at IS NOT NULL";
    let advisory = format!(
        "SELECT delivery_id,admitted_at FROM messages WHERE {MAIL_UNREAD} AND {LEGACY_ATTENTION_ADVISORY_MAIL_PREDICATE}"
    );
    let unread = format!(
        "SELECT delivery_id,admitted_at FROM messages WHERE {MAIL_UNREAD} AND NOT ({LEGACY_ATTENTION_ADVISORY_MAIL_PREDICATE})"
    );
    let wake_ledger = "SELECT rowid,woken_at FROM attention_wakes";
    let has_owner_wait_closed: bool = db!(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM pragma_table_info('messages')
                       WHERE name='owner_wait_closed_at')",
        [],
        |row| row.get(0),
    ));
    let owner_wait_closed = if has_owner_wait_closed {
        OWNER_WAIT_CLOSED
    } else {
        "recipient<>0"
    };
    let ack_selected = prune_acknowledged_mail_select(owner_wait_closed);
    let legacy_candidates = legacy_advisory_retention_candidates(false);
    let mut ack = summary(
        db,
        "messages",
        "acknowledged Delivery",
        acknowledged,
        &ack_selected,
        params![delivery_cutoff, ALL_ROWS],
    )?;
    protect(
        &mut ack,
        "inline_ack_or_open_owner_wait",
        count(
            db,
            &format!(
                "SELECT count(*) FROM messages WHERE {MAIL_ACKNOWLEDGED} AND read_at<=?1
                 AND (NOT ({ACK_UNPINNED}) OR NOT ({owner_wait_closed}))"
            ),
            [delivery_cutoff],
        )?,
    );
    rows.push(ack);
    let (legacy_selected, wake_params) = if let Some(cutoff) = legacy_mail_cutoff {
        let selected = format!("SELECT delivery_id FROM ({legacy_candidates}) WHERE eligible");
        let mut legacy = summary(
            db,
            "messages",
            "legacy advisories",
            &advisory,
            &selected,
            [cutoff],
        )?;
        let held = count(
            db,
            &format!("SELECT count(*) FROM ({legacy_candidates}) WHERE NOT eligible"),
            [cutoff],
        )?;
        protect(&mut legacy, "live_recipient", held);
        rows.push(legacy);
        (
            selected.replace("?1", "?3"),
            vec![
                rusqlite::types::Value::from(delivery_cutoff),
                rusqlite::types::Value::from(ALL_ROWS),
                rusqlite::types::Value::from(cutoff),
            ],
        )
    } else {
        rows.push(summary(
            db,
            "messages",
            "legacy advisories",
            &advisory,
            NONE,
            [],
        )?);
        (
            "SELECT NULL WHERE 0".to_owned(),
            vec![
                rusqlite::types::Value::from(delivery_cutoff),
                rusqlite::types::Value::from(ALL_ROWS),
            ],
        )
    };
    let mut ordinary = summary(db, "messages", "ordinary unread", &unread, NONE, [])?;
    protect(
        &mut ordinary,
        "unread",
        count(db, &format!("SELECT count(*) FROM ({unread}) a"), [])?,
    );
    rows.push(ordinary);

    let remaining = format!(
        "(SELECT thread FROM messages WHERE delivery_id NOT IN (
        SELECT * FROM ({ack_selected}) UNION ALL {legacy_selected}
    ))"
    );
    rows.push(summary(
        db,
        "attention_wakes",
        "thread wake ledger",
        wake_ledger,
        &coordination::orphan_attention_wake_select(&remaining),
        rusqlite::params_from_iter(wake_params.iter()),
    )?);
    Ok(())
}
