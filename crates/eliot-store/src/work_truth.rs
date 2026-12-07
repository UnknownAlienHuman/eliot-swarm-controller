//! Where an Agent's work is recorded in Git. The daemon writes the Git objects;
//! Store keeps the latest fact per generation and the event history.
use super::*;
use eliot_core::ErrorCode;
use std::collections::BTreeSet;
mod task_records;

pub enum HandoffTaskBinding {
    Keep,
    Select(String),
    MissingOriginal,
}
use eliot_core::api::{
    AgentHandoffView, AgentWorkTruthView, GitCheckpointState, GitCheckpointView, HandoffReason,
    SendTransfer,
};

pub const GIT_CHECKPOINT: &str = "git.checkpoint";

const CHECKPOINT_RESTORE: &str = "checkpoint.restore";

pub struct CheckpointRestoreIntent {
    pub id: String,
    /// Canonical Workspace reserved by the original restore admission.
    pub workspace: String,
    /// Git common directory captured with that Workspace reservation.
    pub common_dir: String,
    pub writer_key: String,
    pub writer_custody_bound: bool,
    pub writer_boot: Option<String>,
    pub writer_identity: Option<core::ProcessIdentity>,
}

pub(super) fn require_no_checkpoint_restore(conn: &Connection, workspace: &str) -> Result<()> {
    if checkpoint_restore_overlaps(conn, workspace)? {
        return Err(Error::new(
            ErrorCode::Busy,
            "workspace is reserved for checkpoint restore",
        ));
    }
    Ok(())
}

pub(super) fn checkpoint_restore_overlaps(conn: &Connection, workspace: &str) -> Result<bool> {
    let mut statement = conn
        .prepare("SELECT workspace FROM checkpoint_restore_intents")
        .map_err(sql_error!())?;
    let paths = statement
        .query_map([], |row| row.get::<_, String>(0))
        .map_err(sql_error!())?;
    for path in paths {
        if workspace::workspace_paths_overlap(workspace, &path.map_err(sql_error!())?) {
            return Ok(true);
        }
    }
    Ok(false)
}

pub(super) fn require_workspace_agents_idle(tx: &Transaction<'_>, workspace: &str) -> Result<()> {
    cleanup::require_cache_workspace_unreserved(tx, workspace)?;
    let mut statement = tx
        .prepare("SELECT id, workspace, state FROM agents WHERE workspace IS NOT NULL")
        .map_err(sql_error!())?;
    let agents = statement
        .query_map([], |row| {
            Ok((
                row.get::<_, i64>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
            ))
        })
        .map_err(sql_error!())?;
    for agent in agents {
        let (id, path, state) = agent.map_err(sql_error!())?;
        if !workspace::workspace_paths_overlap(workspace, &path) {
            continue;
        }
        if !matches!(state.as_str(), "stopped" | "failed" | "lost") {
            return Err(Error::new(
                ErrorCode::Busy,
                format!("Workspace overlaps active Agent {}", format_agent_id(id)),
            ));
        }
        let agent = load_agent_by_num(tx, id)?
            .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "Workspace Agent is missing"))?;
        if let Some(blocker) = handoff::session_exit_blocker(tx, &agent)? {
            return Err(Error::new(
                ErrorCode::Busy,
                format!("Workspace Agent {} has unproven exit: {blocker}", agent.id),
            ));
        }
        if has_pending_resume_tx(tx, id, agent.generation, "")? {
            return Err(Error::new(
                ErrorCode::Busy,
                "Workspace has a pending Agent Resume",
            ));
        }
    }
    Ok(())
}

fn settle_restore_receipt(conn: &Connection, id: &str, outcome: &Result<Value>) -> Result<()> {
    conn.execute(
        "UPDATE writes SET result = ?1
         WHERE id = ?2 AND method = ?3 AND principal = 'owner' AND result = 'null'",
        params![encode_json(outcome)?, id, CHECKPOINT_RESTORE],
    )
    .map_err(sql_error!())?;
    Ok(())
}

fn interrupted_restore() -> Error {
    Error::new(
        ErrorCode::Unknown,
        "checkpoint restore was interrupted; inspect the worktree",
    )
}

#[derive(Clone, Debug)]
pub struct JournalTurn {
    pub command: Option<String>,
    pub outcome: String,
    pub completed_at: i64,
    pub final_text: Option<String>,
    pub legacy_covered: bool,
}

pub struct LegacyJournalReadback {
    pub references: Vec<String>,
    pub turns: Vec<(String, JournalTurn)>,
}

/// Copy the already-bound Git task through a lifecycle change in the same
/// transaction. Command and event retention cannot change this binding.
pub(super) fn inherit_work_task_tx(
    tx: &Transaction<'_>,
    from: &Agent,
    to: &Agent,
    transfers: &[SendTransfer],
    now: i64,
) -> Result<()> {
    let from = (parse_agent_id(&from.id)?, from.generation);
    let to = (parse_agent_id(&to.id)?, to.generation);
    inherit_work_task_generation_tx(tx, from, to, now)?;
    for transfer in transfers {
        inherit_work_task_binding_tx(tx, from, to, &transfer.original, &transfer.successor, now)?;
    }
    Ok(())
}

fn inherit_work_task_binding_tx(
    tx: &Transaction<'_>,
    from: (i64, i64),
    to: (i64, i64),
    original: &str,
    successor: &str,
    now: i64,
) -> Result<()> {
    tx.execute(
        "INSERT INTO git_work_tasks(agent, generation, task_command, task_ref, principal, updated_at)
         SELECT ?3, ?4, ?7, task_ref, principal, ?5
         FROM git_work_tasks
         WHERE agent = ?1 AND generation = ?2 AND task_command = ?6
         ON CONFLICT(agent, generation, task_command) DO UPDATE SET
             task_ref = excluded.task_ref,
             principal = COALESCE(excluded.principal, git_work_tasks.principal),
             updated_at = excluded.updated_at",
        params![from.0, from.1, to.0, to.1, now, original, successor],
    )
    .map_err(sql_error!())?;
    Ok(())
}

pub(super) fn inherit_work_task_generation_tx(
    tx: &Transaction<'_>,
    from: (i64, i64),
    to: (i64, i64),
    now: i64,
) -> Result<()> {
    tx.execute(
        "INSERT INTO git_work_tasks(agent, generation, task_command, task_ref, principal, updated_at)
         SELECT ?3, ?4, checkpoint.task_command, checkpoint.task_ref,
                COALESCE(task.principal, original.principal), ?5
         FROM git_checkpoints checkpoint
         LEFT JOIN git_work_tasks task
           ON task.agent = checkpoint.agent AND task.generation = checkpoint.generation
          AND task.task_command = checkpoint.task_command
         LEFT JOIN commands original ON original.id = checkpoint.task_command
         WHERE checkpoint.agent = ?1 AND checkpoint.generation = ?2
           AND checkpoint.task_ref IS NOT NULL AND checkpoint.task_command IS NOT NULL
         ON CONFLICT(agent, generation, task_command) DO UPDATE SET
             task_ref = excluded.task_ref,
             principal = COALESCE(excluded.principal, git_work_tasks.principal),
             updated_at = excluded.updated_at",
        params![from.0, from.1, to.0, to.1, now],
    )
    .map_err(sql_error!())?;
    if from.0 == to.0 {
        tx.execute(
            "INSERT INTO git_work_tasks(agent, generation, task_command, task_ref, principal, updated_at)
             SELECT ?3, ?4, task_command, task_ref, principal, ?5
             FROM git_work_tasks
             WHERE agent = ?1 AND generation = ?2
             ON CONFLICT(agent, generation, task_command) DO UPDATE SET
                 task_ref = excluded.task_ref,
                 principal = COALESCE(excluded.principal, git_work_tasks.principal),
                 updated_at = excluded.updated_at",
            params![from.0, from.1, to.0, to.1, now],
        )
        .map_err(sql_error!())?;
    }
    tx.execute(
        "INSERT INTO git_checkpoints(agent, generation, state, task_ref, task_command,
                    inherited_task_command, updated_at)
         SELECT ?3, ?4, 'none', task_ref, task_command, task_command, ?5
         FROM git_checkpoints WHERE agent = ?1 AND generation = ?2 AND task_ref IS NOT NULL
         ON CONFLICT(agent, generation) DO UPDATE SET task_ref = excluded.task_ref,
             task_command = excluded.task_command,
             inherited_task_command = COALESCE(git_checkpoints.inherited_task_command,
                                               excluded.inherited_task_command)",
        params![from.0, from.1, to.0, to.1, now],
    )
    .map_err(sql_error!())?;
    Ok(())
}

impl Store {
    pub fn checkpoint_restore_intents(
        &self,
        settled_id: Option<&str>,
    ) -> Result<Vec<CheckpointRestoreIntent>> {
        self.read_checkpoint_restore_intents(
            "WHERE ?1 IS NULL OR (r.id = ?1 AND w.result <> 'null')",
            [settled_id],
        )
    }

    pub fn pending_checkpoint_restore_writers(
        &self,
        after: &str,
    ) -> Result<Vec<CheckpointRestoreIntent>> {
        self.read_checkpoint_restore_intents(
            "WHERE r.id > ?1 AND r.writer_boot IS NOT NULL AND w.result <> 'null'
             ORDER BY r.id LIMIT 16",
            [after],
        )
    }

    fn read_checkpoint_restore_intents(
        &self,
        filter: &str,
        bindings: impl rusqlite::Params,
    ) -> Result<Vec<CheckpointRestoreIntent>> {
        let mut statement = self
            .connection
            .prepare_cached(&format!(
                "SELECT r.id, r.workspace, r.common_dir, r.writer_boot,
                    r.writer_identity, r.writer_namespace,
                    (SELECT namespace FROM custody_binding WHERE singleton = 1)
             FROM checkpoint_restore_intents r JOIN writes w ON w.id = r.id {filter}"
            ))
            .map_err(sql_error!())?;
        statement
            .query_map(bindings, |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get(3)?,
                    row.get::<_, Option<String>>(4)?,
                    row.get::<_, Option<String>>(5)?,
                    row.get::<_, String>(6)?,
                ))
            })
            .map_err(sql_error!())?
            .map(|row| {
                let (id, workspace, common_dir, writer_boot, identity, captured, namespace) =
                    row.map_err(sql_error!())?;
                Ok(CheckpointRestoreIntent {
                    writer_key: format!("{namespace}-{id}"),
                    writer_custody_bound: captured.as_deref() == Some(namespace.as_str()),
                    id,
                    workspace,
                    common_dir,
                    writer_boot,
                    writer_identity: identity
                        .as_deref()
                        .map(serde_json::from_str)
                        .transpose()
                        .map_err(|_| {
                            Error::new(
                                ErrorCode::SourceIntegrity,
                                "restore writer identity is invalid",
                            )
                        })?,
                })
            })
            .collect()
    }

    /// Settle only the process custody fact. Applied restores keep their
    /// original Workspace fence until an owner inspects and releases it.
    pub fn recover_checkpoint_restore(
        &mut self,
        id: &str,
        writer_closed: bool,
        custody_error: Option<&str>,
    ) -> Result<()> {
        self.ensure_writer_healthy()?;
        let result = (|| {
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            if writer_closed {
                tx.execute(
                    "UPDATE checkpoint_restore_intents SET writer_boot = NULL, writer_identity = NULL,
                        writer_namespace = NULL, custody_error = NULL
                     WHERE id = ?1 AND applying = 1 AND writer_boot IS NOT NULL",
                    [id],
                ).map_err(sql_error!())?;
                tx.execute(
                    "DELETE FROM checkpoint_restore_intents WHERE id = ?1 AND applying = 0",
                    [id],
                )
                .map_err(sql_error!())?;
            } else {
                tx.execute(
                    "UPDATE checkpoint_restore_intents SET custody_error = ?2
                            WHERE id = ?1 AND writer_boot IS NOT NULL AND custody_error IS NOT ?2",
                    params![id, custody_error],
                )
                .map_err(sql_error!())?;
            }
            settle_restore_receipt(&tx, id, &Err(interrupted_restore()))?;
            commit_transaction(tx, &self.write_faulted)
        })();
        self.fault_on_persistence_error(&result);
        result
    }

    pub fn release_checkpoint_restore(
        &mut self,
        action_id: &str,
        restore_id: &str,
        writer_closed: bool,
        now: i64,
    ) -> Result<Value> {
        let method = "checkpoint.restore.release";
        self.ensure_writer_healthy()?;
        let result = (|| {
            let payload = json!({"restore_id": restore_id});
            let digest = canonical::digest(&payload)?;
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            if let Some((principal, saved_method, saved_digest, saved)) =
                write_binding(&tx, action_id)?
            {
                if principal != "owner" || saved_method != method || saved_digest != digest {
                    return Err(Error::new(
                        ErrorCode::IdConflict,
                        "restore release id is already bound",
                    ));
                }
                return decode_json(&saved);
            }
            validate_id_age(action_id, now)?;
            if command_binding(&tx, action_id)?.is_some() || digest_id_bound(&tx, action_id)? {
                return Err(Error::new(
                    ErrorCode::IdConflict,
                    "restore release id is already bound",
                ));
            }
            if !writer_closed {
                return Err(Error::new(
                    ErrorCode::Busy,
                    "checkpoint restore writer exit is unproven",
                ));
            }
            let released = tx
                .execute(
                    "DELETE FROM checkpoint_restore_intents WHERE id = ?1
                     AND EXISTS (
                         SELECT 1 FROM writes
                         WHERE id = ?1 AND principal = 'owner' AND method = ?2 AND result <> 'null'
                     )",
                    params![restore_id, CHECKPOINT_RESTORE],
                )
                .map_err(sql_error!())?;
            if released != 1 {
                return Err(Error::new(
                    ErrorCode::StaleItem,
                    "checkpoint restore no longer needs release",
                ));
            }
            let response = json!({"restore_id": restore_id, "released": true});
            coordination::retain_write_tx(
                &tx, action_id, "owner", method, &digest, &response, now,
            )?;
            commit_transaction(tx, &self.write_faulted)?;
            Ok(response)
        })();
        self.fault_on_persistence_error(&result);
        result
    }

    /// Read at most one outstanding event per Agent, in sequence order.
    pub fn work_truth_events(&self, deferred: &BTreeSet<String>) -> Result<Vec<Event>> {
        let floor = self.event_bounds()?.pruned_through;
        let mut query = db!(self.connection.prepare_cached(
            "SELECT e.seq,e.ts,e.kind,e.agent,e.generation,e.source,e.native_id,e.data,e.subject,e.cause
             FROM agents a
             JOIN work_truth_cursor floor ON floor.id=1
             LEFT JOIN work_truth_cursor cursor ON cursor.agent=a.id
             JOIN events e ON e.seq=(
                 SELECT seq FROM events WHERE agent=a.id
                   AND seq>MAX(?1,floor.seq,COALESCE(cursor.seq,0))
                   AND (kind IN ('turn.completed','turn.resolved')
                       OR source='stream' AND kind IN ('session.ready','turn.started'))
                 ORDER BY seq LIMIT 1)
             WHERE 'a'||a.id NOT IN (SELECT value FROM json_each(?2))
             ORDER BY e.seq LIMIT 128",
        ));
        let rows = db!(query.query_map(
            params![floor, encode_json(deferred)?],
            event_record_from_row
        ));
        let mut events = rows
            .map(|row| event_from_record(row.map_err(sql_error!())?))
            .collect::<Result<Vec<_>>>()?;
        enforce_page_bytes(&mut events)?;
        Ok(events)
    }

    /// Record an Agent's next durable boundary, with an explicit skip fact when required.
    pub fn advance_work_truth_cursor(
        &mut self,
        event: &Event,
        skip: Option<&str>,
        now: i64,
    ) -> Result<Vec<Event>> {
        let agent = parse_agent_id(event.agent.as_deref().unwrap_or_default())?;
        self.task_write(|tx| {
            let advanced = db!(tx.execute(
                "INSERT INTO work_truth_cursor(id,agent,seq)
                 SELECT -id,id,?2 FROM agents WHERE id=?1
                 ON CONFLICT(id) DO UPDATE SET seq=excluded.seq WHERE excluded.seq>work_truth_cursor.seq",
                params![agent, event.seq],
            ));
            let Some(reason) = skip.filter(|_| advanced == 1) else { return Ok(Vec::new()) };
            Ok(vec![insert_daemon_event(tx, now, "git.journal_skipped", "git", Some(agent), event.generation,
                json!({"source_seq":event.seq,"turn_id":event.data["turn_id"],"reason":reason}))?])
        })
    }

    pub fn work_task_ref(&self, agent: &str, generation: i64) -> Result<Option<String>> {
        self.ensure_committed_reads()?;
        let value: Option<Option<String>> = self
            .connection
            .query_row(
                "SELECT task_ref FROM git_checkpoints WHERE agent = ?1 AND generation = ?2",
                params![parse_agent_id(agent)?, generation],
                |row| row.get(0),
            )
            .optional()
            .map_err(sql_error!())?;
        Ok(value.flatten())
    }

    pub fn work_task_command(&self, agent: &str, generation: i64) -> Result<Option<String>> {
        self.ensure_committed_reads()?;
        let value: Option<Option<String>> = self
            .connection
            .query_row(
                "SELECT task_command FROM git_checkpoints WHERE agent = ?1 AND generation = ?2",
                params![parse_agent_id(agent)?, generation],
                |row| row.get(0),
            )
            .optional()
            .map_err(sql_error!())?;
        Ok(value.flatten())
    }

    pub fn generation_journal_binding(
        &self,
        agent: &str,
        generation: i64,
    ) -> Result<Option<(Option<String>, String)>> {
        self.ensure_committed_reads()?;
        self.connection
            .query_row(
                "SELECT w.task_command,c.task_ref FROM git_checkpoints c
             LEFT JOIN git_work_tasks w ON w.agent=c.agent AND w.generation=c.generation
               AND w.task_command=c.task_command AND w.task_ref=c.task_ref
             WHERE c.agent=?1 AND c.generation=?2 AND c.task_ref IS NOT NULL",
                params![parse_agent_id(agent)?, generation],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .map_err(sql_error!())
    }

    pub fn inherited_journal_command(
        &self,
        agent: &str,
        generation: i64,
        send: &str,
    ) -> Result<Option<String>> {
        self.ensure_committed_reads()?;
        let binding = db!(self
            .connection
            .query_row(
                "SELECT inherited_task_command, task_command FROM git_checkpoints
             WHERE agent=?1 AND generation=?2",
                params![parse_agent_id(agent)?, generation],
                |row| Ok((
                    row.get::<_, Option<String>>(0)?,
                    row.get::<_, Option<String>>(1)?
                )),
            )
            .optional());
        let Some((inherited, legacy_selected)) = binding else {
            return Ok(None);
        };
        if inherited.is_some() {
            return Ok(inherited);
        }
        // Pre-206 checkpoints cannot distinguish inherited and selected bindings.
        if result_page::is_restart_continuation_send(&self.connection, send)?
            || handoff::is_brief_tx(&self.connection, send)?
        {
            return Ok(legacy_selected);
        }
        Ok(None)
    }

    /// Recover the preceding task when an older daemon recorded its generated
    /// restart note as a SEND task. The choice comes from the retained binding.
    pub fn handoff_task_command(
        &self,
        agent: &str,
        generation: i64,
        requested: Option<&str>,
    ) -> Result<HandoffTaskBinding> {
        let selected = self.work_task_command(agent, generation)?;
        let command = requested
            .filter(|id| !id.is_empty())
            .or(selected.as_deref());
        let Some(id) = command else {
            return Ok(HandoffTaskBinding::Keep);
        };
        if !result_page::is_restart_continuation_send(&self.connection, id)? {
            return Ok(requested
                .map(|id| HandoffTaskBinding::Select(id.to_owned()))
                .unwrap_or(HandoffTaskBinding::Keep));
        }
        let previous = self
            .connection
            .query_row(
                "SELECT t.task_command FROM git_work_tasks t
                 LEFT JOIN commands c ON c.id=t.task_command
                 LEFT JOIN commands p ON p.id=c.parent_command
                 LEFT JOIN restart_resume_intents r ON r.command_id=c.parent_command
                 WHERE t.agent=?1 AND t.generation=?2 AND t.task_command<>?3
                   AND COALESCE(r.continuation_brief,0)=0
                   AND json_type(p.args,'$.continue_from_stop') IS NOT 'text'
                 ORDER BY t.updated_at DESC,t.rowid DESC LIMIT 1",
                params![parse_agent_id(agent)?, generation, id],
                |row| row.get(0),
            )
            .optional()
            .map_err(sql_error!())?;
        Ok(previous.map_or(
            HandoffTaskBinding::MissingOriginal,
            HandoffTaskBinding::Select,
        ))
    }

    /// Capture bounded Owner corrections in Store admission order.
    /// The Git task record keeps them after command retention or another switch.
    pub fn task_corrections(
        &self,
        agent: &str,
        generation: i64,
        task: &str,
        policy: &core::SecretPolicy,
    ) -> Result<(
        Vec<crate::TaskInstruction>,
        Option<crate::TaskOmissionObservation>,
    )> {
        self.ensure_committed_reads()?;
        const LIMIT: u32 = 64;
        let mut statement = self
            .connection
            .prepare(
                "SELECT c.id, COUNT(*) OVER (), c.created_at, c.rowid FROM commands c
             LEFT JOIN commands parent ON parent.id = c.parent_command
             WHERE c.target = ?1 AND c.generation = ?2 AND c.principal='owner'
               AND c.id <> ?3 AND c.verb IN ('send', 'steer', 'inject')
               AND c.state NOT IN ('rejected','cancelled')
               AND c.link_kind IS NOT 'handoff' AND c.link_kind IS NOT 'rule_action'
               AND json_type(parent.args,'$.continue_from_stop') IS NOT 'text'
               AND NOT EXISTS (SELECT 1 FROM restart_resume_intents r
                               WHERE r.command_id=c.parent_command AND r.continuation_brief)
               AND json_extract(c.cause, '$.rule') IS NULL
               AND json_extract(parent.cause, '$.rule') IS NULL
               AND json_type(c.args, '$.text') = 'text'
               AND NOT EXISTS (SELECT 1 FROM commands t WHERE t.id = ?3
                 AND t.target = c.target AND t.generation = c.generation
                 AND (c.created_at, c.rowid) <= (t.created_at, t.rowid))
               AND NOT EXISTS (SELECT 1 FROM writes w WHERE w.method = 'goal.round'
                 AND json_extract(w.result, '$.continuation_id') = c.id)
             ORDER BY c.created_at DESC, c.rowid DESC LIMIT ?4",
            )
            .map_err(sql_error!())?;
        let rows = statement
            .query_map(
                params![parse_agent_id(agent)?, generation, task, LIMIT + 1],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, i64>(1)?,
                        (row.get(2)?, row.get(3)?),
                    ))
                },
            )
            .map_err(sql_error!())?;
        let mut corrections = Vec::new();
        let mut omitted = None;
        for (index, row) in rows.enumerate() {
            let (id, total, order) = row.map_err(sql_error!())?;
            if index == LIMIT as usize {
                omitted = Some(crate::TaskOmissionObservation {
                    count: usize::try_from(total.saturating_sub(i64::from(LIMIT)))
                        .unwrap_or(usize::MAX),
                    through: order,
                });
                break;
            }
            let command = load_command(&self.connection, &id)?.ok_or_else(|| {
                Error::new(ErrorCode::SourceIntegrity, "task correction disappeared")
            })?;
            let text = input_before_owner_rules(&command).ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "task correction text is unreadable",
                )
            })?;
            if let Some(mut input) =
                crate::TaskInstruction::from_command(&command, policy.redact_text(text))
            {
                input.admission_order = Some(order);
                corrections.push(input);
            }
        }
        corrections.reverse();
        Ok((corrections, omitted))
    }

    pub(super) fn work_task_binding(
        connection: &Connection,
        agent: &str,
        generation: i64,
        command: &str,
    ) -> Result<Option<(String, Option<String>)>> {
        connection
            .query_row(
                "SELECT task_ref, principal FROM git_work_tasks
                 WHERE agent = ?1 AND generation = ?2 AND task_command = ?3",
                params![parse_agent_id(agent)?, generation, command],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .map_err(sql_error!())
    }

    pub(super) fn selected_work_task_command(
        connection: &Connection,
        agent: &str,
        generation: i64,
    ) -> Result<Option<String>> {
        connection
            .query_row(
                "SELECT task_command FROM git_checkpoints
                 WHERE agent = ?1 AND generation = ?2",
                params![parse_agent_id(agent)?, generation],
                |row| row.get(0),
            )
            .optional()
            .map(|value: Option<Option<String>>| value.flatten())
            .map_err(sql_error!())
    }

    /// Select an already-recorded original SEND, even after command retention.
    pub fn select_work_task(
        &mut self,
        agent: &str,
        generation: i64,
        command: &str,
        now: i64,
    ) -> Result<Option<String>> {
        self.ensure_writer_healthy()?;
        let result = (|| {
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            let Some((task_ref, _)) = Self::work_task_binding(&tx, agent, generation, command)?
            else {
                return Ok(None);
            };
            tx.execute(
                "INSERT INTO git_checkpoints(agent, generation, state, task_ref,
                         task_command, updated_at)
                 VALUES (?1, ?2, 'none', ?3, ?4, ?5)
                 ON CONFLICT(agent, generation) DO UPDATE SET
                     task_ref = excluded.task_ref, task_command = excluded.task_command",
                params![parse_agent_id(agent)?, generation, task_ref, command, now],
            )
            .map_err(sql_error!())?;
            commit_transaction(tx, &self.write_faulted)?;
            Ok(Some(task_ref))
        })();
        self.fault_on_persistence_error(&result);
        result
    }

    /// Find an original SEND for an Agent launched without a prompt. A
    /// queued input is eligible for transfer as its own command.
    pub fn first_work_task_send(&self, agent: &str) -> Result<Option<Command>> {
        self.ensure_committed_reads()?;
        let id = self
            .connection
            .query_row(
                "SELECT id FROM commands INDEXED BY commands_target
                 WHERE target = ?1 AND verb = 'send'
                   AND state IN ('dispatched','applied','unknown')
                   AND (link_kind IS NOT 'handoff' OR ordinal > 0)
                   AND principal NOT LIKE 'swarm_note:%'
                   AND NOT EXISTS (SELECT 1 FROM commands p WHERE p.id=commands.parent_command
                                   AND json_type(p.args,'$.continue_from_stop')='text')
                   AND NOT EXISTS (SELECT 1 FROM restart_resume_intents r
                                   WHERE r.command_id=commands.parent_command AND r.continuation_brief)
                   AND json_type(args, '$.text') = 'text'
                 ORDER BY created_at, rowid LIMIT 1",
                [parse_agent_id(agent)?],
                |row| row.get::<_, String>(0),
            )
            .optional()
            .map_err(sql_error!())?;
        match id {
            Some(id) => load_command(&self.connection, &id),
            None => Ok(None),
        }
    }

    pub fn work_task_send(&self, agent: &str, id: &str) -> Result<Option<Command>> {
        self.ensure_committed_reads()?;
        let Some(command) = load_command(&self.connection, id)? else {
            return Ok(None);
        };
        if command.verb != "send"
            || command.target.as_deref() != Some(agent)
            || command.principal.starts_with("swarm_note:")
            || handoff::is_brief_tx(&self.connection, id)?
            || result_page::is_restart_continuation_send(&self.connection, id)?
            || !matches!(
                command.state,
                CommandState::Dispatched | CommandState::Applied | CommandState::Unknown
            )
        {
            return Ok(None);
        }
        Ok(Some(command))
    }

    pub fn record_work_task(
        &mut self,
        agent: &str,
        generation: i64,
        task_ref: &str,
        command: &Command,
        select: bool,
        now: i64,
    ) -> Result<()> {
        self.ensure_writer_healthy()?;
        let result = (|| {
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            let agent = parse_agent_id(agent)?;
            tx.execute(
                "INSERT INTO git_work_tasks(agent, generation, task_command, task_ref,
                         principal, updated_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)
                 ON CONFLICT(agent, generation, task_command) DO UPDATE SET
                     task_ref = excluded.task_ref,
                     principal = COALESCE(excluded.principal, git_work_tasks.principal),
                     updated_at = excluded.updated_at",
                params![
                    agent,
                    generation,
                    command.id,
                    task_ref,
                    command.principal,
                    now
                ],
            )
            .map_err(sql_error!())?;
            tx.execute(
                "INSERT INTO git_checkpoints(agent, generation, state, task_ref,
                         task_command, updated_at)
                 VALUES (?1, ?2, 'none', ?3, ?4, ?5)
                 ON CONFLICT(agent, generation) DO UPDATE SET
                     task_ref = excluded.task_ref, task_command = excluded.task_command
                 WHERE ?6 OR git_checkpoints.task_ref IS NULL",
                params![agent, generation, task_ref, command.id, now, select],
            )
            .map_err(sql_error!())?;
            commit_transaction(tx, &self.write_faulted)?;
            Ok(())
        })();
        self.fault_on_persistence_error(&result);
        result
    }

    /// The managed branch and base of a worktree, shared by its successors.
    pub fn worktree_branch_base(&self, workspace: &str) -> Result<Option<(String, String)>> {
        self.ensure_committed_reads()?;
        self.connection
            .query_row(
                "SELECT requested_branch, base_oid FROM workspaces WHERE worktree_path = ?1",
                [workspace],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .map_err(sql_error!())
    }

    /// The original managed branch namespace belongs to the creator of this
    /// exact worktree. A successor may use it only while the retained
    /// same-checkout handoff chain (or a workspace custody transfer) proves it
    /// currently holds that worktree. Missing lineage fails closed.
    pub fn worktree_commit_namespace_owner(
        &self,
        workspace: &str,
        current_agent: &str,
        current_generation: i64,
    ) -> Result<Option<String>> {
        self.ensure_committed_reads()?;
        let row: Option<(i64, Option<String>)> = self
            .connection
            .query_row(
                "SELECT agent, original_preparation FROM workspaces
                 WHERE worktree_path = ?1 AND phase = 'ready'",
                [workspace],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .map_err(sql_error!())?;
        let Some((custody_agent, original)) = row else {
            return Ok(None);
        };
        let creator = if let Some(original) = original {
            let receipt: Value = serde_json::from_str(&original).map_err(|_| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "workspace creation owner is malformed",
                )
            })?;
            parse_agent_id(receipt["agent"].as_str().ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "workspace creation owner is missing",
                )
            })?)?
        } else {
            custody_agent
        };
        let current = parse_agent_id(current_agent)?;
        let holder = handoff::current_successor(&self.connection, custody_agent)?
            .as_deref()
            .map(parse_agent_id)
            .transpose()?
            .unwrap_or(custody_agent);
        if current != holder
            && !switch::pending_same_checkout_successor(
                &self.connection,
                workspace,
                holder,
                current,
                current_generation,
            )?
        {
            return Ok(None);
        }
        Ok(Some(format_agent_id(creator)))
    }

    /// The checkout identity verified by workspace preparation for this start.
    /// The original requested branch remains the cleanup identity, but a
    /// resumed Agent may be running on an attributed successor branch.
    pub fn worktree_ready_branch(&self, workspace: &str) -> Result<Option<String>> {
        self.ensure_committed_reads()?;
        self.connection
            .query_row(
                "SELECT COALESCE(
                     json_extract(outcome, '$.verified_creation.branch'),
                     CASE WHEN json_extract(outcome, '$.stage') = 'creation'
                               AND json_extract(outcome, '$.result.state') = 'verified'
                          THEN json_extract(outcome, '$.result.branch') END,
                     requested_branch)
                 FROM workspaces
                 WHERE worktree_path = ?1 AND phase = 'ready'",
                [workspace],
                |row| row.get(0),
            )
            .optional()
            .map_err(sql_error!())
            .map(|value| value.flatten())
    }

    /// Whether the Owner wrote this task directly. Text produced by a rule
    /// or other automation can quote outside input, so it never names files
    /// for the daemon to capture.
    pub fn command_is_owner_authored(&self, id: &str) -> Result<bool> {
        self.ensure_committed_reads()?;
        let row: Option<(String, Option<String>, Option<String>)> = self
            .connection
            .query_row(
                "SELECT principal, link_kind, parent_command FROM commands WHERE id = ?1",
                [id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .optional()
            .map_err(sql_error!())?;
        let Some((principal, link, parent)) = row else {
            return Ok(false);
        };
        if principal != "owner" || link.as_deref() == Some("rule_action") {
            return Ok(false);
        }
        for command in std::iter::once(id).chain(parent.as_deref()) {
            if command_cause_tx(&self.connection, command)?
                .is_some_and(|cause| cause.rule.is_some())
            {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Read one closed projected turn and whether the legacy Git tip covers it.
    pub fn journal_turn(
        &self,
        agent: &str,
        generation: i64,
        turn_id: &str,
    ) -> Result<Option<JournalTurn>> {
        self.ensure_committed_reads()?;
        self.connection
            .query_row(
                "SELECT COALESCE(t.outcome, t.state), t.completed_at, t.final_text,
                        t.start_command_id,
                        COALESCE(t.completed_at <= c.journaled_through, 0)
                 FROM turns AS t
                 LEFT JOIN git_checkpoints AS c
                   ON c.agent = t.agent AND c.generation = t.generation
                  AND (t.start_command_id IS NULL OR c.task_command = t.start_command_id)
                 WHERE t.agent = ?1 AND t.generation = ?2 AND t.turn_id = ?3
                   AND t.state <> 'running' AND t.completed_at IS NOT NULL",
                params![parse_agent_id(agent)?, generation, turn_id],
                |row| {
                    Ok(JournalTurn {
                        outcome: row.get(0)?,
                        completed_at: row.get(1)?,
                        final_text: row.get(2)?,
                        command: row.get(3)?,
                        legacy_covered: row.get(4)?,
                    })
                },
            )
            .optional()
            .map_err(sql_error!())
    }

    /// Rematerialize a suffix of the old exporter’s 32-turn batch at cutover.
    pub fn legacy_journal_readback(
        &self,
        event: &Event,
        turn_id: &str,
        destination: Option<&str>,
    ) -> Result<Option<LegacyJournalReadback>> {
        self.ensure_committed_reads()?;
        let in_legacy_window: bool = db!(self.connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM work_truth_cursor
                WHERE id=1 AND ?1>seq AND ?1<=legacy_readback_through)",
            [event.seq],
            |row| row.get(0),
        ));
        if !in_legacy_window {
            return Ok(None);
        }
        let agent = parse_agent_id(event.agent.as_deref().unwrap_or_default())?;
        let mut refs = db!(self.connection.prepare_cached(
            "SELECT task_ref FROM (
                SELECT task_ref FROM git_checkpoints WHERE agent=?1 AND generation=?2
                UNION SELECT task_ref FROM git_work_tasks WHERE agent=?1 AND generation=?2
             ) WHERE task_ref IS NOT NULL AND task_ref IS NOT ?3",
        ));
        let references = db!(refs
            .query_map(params![agent, event.generation, destination], |row| row
                .get(0)))
        .collect::<rusqlite::Result<Vec<String>>>()
        .map_err(sql_error!())?;
        if references.is_empty() {
            return Ok(None);
        }
        let mut query = db!(self.connection.prepare_cached(
            "SELECT t.turn_id,COALESCE(t.outcome,t.state),t.completed_at,t.final_text
             FROM turns t JOIN turns first ON first.agent=t.agent AND first.generation=t.generation
             WHERE first.agent=?1 AND first.generation=?2 AND first.turn_id=?3
               AND t.state<>'running' AND (t.completed_at,t.rowid)>=(first.completed_at,first.rowid)
             ORDER BY t.completed_at,t.rowid LIMIT 32",
        ));
        let turns = db!(
            query.query_map(params![agent, event.generation, turn_id], |row| {
                Ok((
                    row.get(0)?,
                    JournalTurn {
                        command: None,
                        outcome: row.get(1)?,
                        completed_at: row.get(2)?,
                        final_text: row.get(3)?,
                        legacy_covered: false,
                    },
                ))
            })
        )
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(sql_error!())?;
        Ok(Some(LegacyJournalReadback { references, turns }))
    }

    /// Settle a Git-proven turn against its original task ref and Store cursor.
    pub fn settle_journal_turn(
        &mut self,
        agent: &str,
        generation: i64,
        command: Option<&str>,
        expected_task_ref: &str,
        completed_at: i64,
    ) -> Result<bool> {
        self.task_write(|tx| {
            let agent = parse_agent_id(agent)?;
            let matched: bool = db!(tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM git_work_tasks
                    WHERE agent=?1 AND generation=?2 AND task_command=?3 AND task_ref=?4
                    UNION ALL SELECT 1 FROM git_checkpoints
                    WHERE ?3 IS NULL AND agent=?1 AND generation=?2 AND task_ref=?4)",
                params![agent, generation, command, expected_task_ref], |row| row.get(0),
            ));
            if !matched {
                return Ok(false);
            }
            db!(tx.execute(
                "UPDATE git_checkpoints SET journaled_through = MAX(journaled_through, ?1)
                 WHERE agent=?2 AND generation=?3 AND task_ref=?4 AND (?5 IS NULL OR task_command=?5)",
                params![completed_at, agent, generation, expected_task_ref, command],
            ));
            Ok(true)
        })
    }

    pub fn agent_work_truth(
        &self,
        agent: &str,
        generation: i64,
    ) -> Result<Option<AgentWorkTruthView>> {
        self.ensure_committed_reads()?;
        type Row = (
            String,
            Option<String>,
            Option<String>,
            Option<String>,
            Option<String>,
            Option<String>,
            String,
            bool,
            Option<String>,
            Option<String>,
            i64,
            String,
            bool,
            bool,
        );
        let row: Option<Row> = self
            .connection
            .query_row(
                "SELECT state, trigger, turn_id, head, checkpoint_ref, oid, paths,
                        paths_truncated, error, task_ref, updated_at, withheld,
                        withheld_truncated, session_end_pending
                 FROM git_checkpoints WHERE agent = ?1 AND generation = ?2",
                params![parse_agent_id(agent)?, generation],
                |row| {
                    Ok((
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get(4)?,
                        row.get(5)?,
                        row.get(6)?,
                        row.get(7)?,
                        row.get(8)?,
                        row.get(9)?,
                        row.get(10)?,
                        row.get(11)?,
                        row.get(12)?,
                        row.get(13)?,
                    ))
                },
            )
            .optional()
            .map_err(sql_error!())?;
        let (checkpoint, task_ref, awaiting_exit) = match row {
            None => (None, None, false),
            Some((
                state,
                trigger,
                turn,
                head,
                reference,
                oid,
                paths,
                truncated,
                error,
                task,
                at,
                withheld,
                withheld_truncated,
                awaiting_exit,
            )) => {
                let state = match state.as_str() {
                    "snapshot" => Some(GitCheckpointState::Snapshot),
                    "clean" => Some(GitCheckpointState::Clean),
                    "failed" => Some(GitCheckpointState::Failed),
                    _ => None,
                };
                let view = match state {
                    Some(state) => Some(GitCheckpointView {
                        state,
                        trigger: trigger.unwrap_or_default(),
                        turn_id: turn,
                        head,
                        checkpoint_ref: reference,
                        oid,
                        paths: serde_json::from_str(&paths).map_err(|_| {
                            Error::new(ErrorCode::SourceIntegrity, "checkpoint paths are invalid")
                        })?,
                        paths_truncated: truncated,
                        withheld: serde_json::from_str(&withheld).map_err(|_| {
                            Error::new(
                                ErrorCode::SourceIntegrity,
                                "checkpoint withheld list is invalid",
                            )
                        })?,
                        withheld_truncated,
                        error,
                        at,
                    }),
                    None => None,
                };
                (view, task, awaiting_exit)
            }
        };
        let handoff = self
            .latest_handoff_event(agent, generation)?
            .map(|event| handoff_view(&event));
        if checkpoint.is_none() && task_ref.is_none() && handoff.is_none() && !awaiting_exit {
            return Ok(None);
        }
        Ok(Some(AgentWorkTruthView {
            task_ref,
            checkpoint,
            awaiting_exit,
            handoff,
        }))
    }
}

fn handoff_view(event: &Event) -> AgentHandoffView {
    let text = |key: &str| event.data[key].as_str().map(str::to_owned);
    let state = match event.kind.as_str() {
        super::HANDOFF_QUEUED => "queued".to_owned(),
        super::HANDOFF_WAITING => "waiting".to_owned(),
        _ => text("state").unwrap_or_else(|| "unknown".to_owned()),
    };
    AgentHandoffView {
        state,
        reason: serde_json::from_value::<HandoffReason>(event.data["reason"].clone()).ok(),
        kind: serde_json::from_value(event.data["kind"].clone()).ok(),
        continued_to: text("continued_to"),
        profile: text("profile"),
        uncertain: event.data["uncertain"].as_bool().unwrap_or(false),
        message: text("message").or_else(|| text("error")),
        at: event.ts,
    }
}
