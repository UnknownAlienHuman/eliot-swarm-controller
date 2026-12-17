//! Readback of a Task probe is bound to its immutable start, revision and turn.
use super::*;

pub(super) struct Claim {
    pub hold: String,
    pub op: String,
    pub absent: bool,
    pub uncertain: bool,
    pub terminal: Option<(i64, TaskTurnOutcome)>,
}

/// A proven exit can settle the exact turn as interrupted, never as success.
/// Only replay live outcomes behind the cursor. Cold readback never advances it.
pub(super) fn readback(conn: &Connection, after: &str) -> Result<Vec<Claim>> {
    let mut stmt = conn.prepare_cached(
        "SELECT h.scope,i.op_id,i.scope_json,
            (i.state IN ('refused','confirmed_absent','superseded') AND c.turn_start_op_id IS NULL
                AND c.process_identity_json IS NULL AND i.credential_digest IS NULL)
              OR (c.turn_start_state='confirmed_absent' AND c.stop_proof_json IS NOT NULL
                  AND NOT EXISTS (SELECT 1 FROM task_runtime_intents later
                        WHERE later.attempt_id=i.attempt_id AND later.kind='start'
                          AND later.op_id<>i.op_id AND later.created_at>=i.created_at)),
            e.seq, e.data, e.source,
            (i.state IN ('unknown','superseded','confirmed_absent','refused')
                OR c.turn_start_state='unknown' OR (i.state='applied' AND c.stop_proof_json IS NOT NULL))
                AS unresolved_start,
            COALESCE((SELECT seq FROM task_provider_cursor WHERE id=1),0) AS live_cursor,
            h.probe_outcome_unknown AS already_unknown
         FROM provider_holds h INDEXED BY provider_holds_task_probe
         JOIN task_runtime_intents i ON i.op_id=h.task_probe_op AND i.kind='start'
         JOIN task_attempt_custody c ON c.task_id=i.task_id AND c.gen=i.gen AND c.attempt_id=i.attempt_id
         LEFT JOIN events e ON e.seq=(SELECT e.seq FROM events e
             WHERE e.task_id=i.task_id AND e.task_gen=i.gen AND e.attempt_id=i.attempt_id
               AND e.task_rev=i.rev AND e.runtime_id=i.op_id AND e.kind='turn.completed'
               AND json_extract(e.data,'$.scope.op_id')=i.op_id
               AND e.family IN ('turn','message','tool','request')
               AND (e.source='native_readback'
                    OR (e.source='runtime_exit' AND json_extract(e.data,'$.outcome')='interrupted')
                    OR (e.source='runtime' AND e.native_id IS NOT NULL))
               AND ((c.turn_start_state='applied' AND json_extract(e.data,'$.turn_id')=c.turn_id)
                    OR (c.turn_start_state='unknown' AND c.turn_id IS NULL AND e.source='runtime'))
               AND json_extract(e.data,'$.outcome') IN ('success','failure','interrupted')
             ORDER BY CASE e.source WHEN 'runtime' THEN 0 WHEN 'native_readback' THEN 1 ELSE 2 END,e.seq DESC LIMIT 1)
         WHERE h.task_probe_op>?1 ORDER BY h.task_probe_op LIMIT ?2"
    ).map_err(sql_error!())?;
    let rows = stmt
        .query_map(params![after, PROVIDER_HOLD_RELEASE_BATCH as i64], |row| {
            let op: String = row.get(1)?;
            let raw: String = row.get(2)?;
            let seq: Option<i64> = row.get(4)?;
            let data: Option<String> = row.get(5)?;
            let source: Option<String> = row.get(6)?;
            // A live terminal ahead of the cursor belongs exclusively to
            // read_task_turn_outcomes. Neither mark it unknown nor free its claim.
            let cursor: i64 = row.get("live_cursor")?;
            let pending = source.as_deref() == Some("runtime") && seq.is_some_and(|s| s > cursor);
            let terminal = seq.zip(data).and_then(|(seq, data)| {
                if pending {
                    return None;
                }
                let scope = serde_json::from_str::<core::CommandScope>(&raw).ok()?;
                // insert_task_native_event stamps the original scope on all
                // three sources. Cold evidence never supplies policy data.
                let mut turn = serde_json::from_str::<TaskTurnOutcome>(&data).ok()?;
                if source.as_deref()? != "runtime" {
                    turn.current = false;
                    turn.origin = None;
                    turn.provider_restriction = None;
                    turn.native_error = None;
                }
                (turn.scope == scope && turn.runtime_id == op && scope.op_id == op)
                    .then_some((seq, turn))
            });
            Ok(Claim {
                hold: row.get(0)?,
                op,
                absent: seq.is_none() && row.get::<_, Option<bool>>(3)?.unwrap_or(false),
                uncertain: !pending
                    && terminal.is_none()
                    && !row.get::<_, bool>("already_unknown")?
                    && (seq.is_some()
                        || row
                            .get::<_, Option<bool>>("unresolved_start")?
                            .unwrap_or(false)),
                terminal,
            })
        })
        .map_err(sql_error!())?;
    rows.collect::<rusqlite::Result<_>>().map_err(sql_error!())
}

// Read only indexed claims. Stop after the first page with a transition.
pub(crate) fn has_actionable(conn: &Connection) -> Result<bool> {
    let mut after = String::new();
    loop {
        let page = readback(conn, &after)?;
        if page
            .iter()
            .any(|claim| claim.absent || claim.uncertain || claim.terminal.is_some())
        {
            return Ok(true);
        }
        if page.len() < PROVIDER_HOLD_RELEASE_BATCH {
            return Ok(false);
        }
        let Some(last) = page.last() else {
            return Ok(false);
        };
        after.clone_from(&last.op);
    }
}
