//! Durable Store reservations for configured live Agent capacity.
use super::*;
use eliot_core::AcceptedRouteBinding;
use eliot_core::ErrorCode;
use eliot_core::api::AccountDefinition;

/// Loss labels of one physical event: the plugin process family exited
/// without a native session terminal. The actor records whichever of root
/// exit, reader EOF or its closed routing channel it observes first.
const PROCESS_LOSS_REASONS: [&str; 3] = [
    core::PLUGIN_ROOT_EXITED_REASON,
    "stream_eof_without_session_terminal",
    "plugin_owner_closed_without_session_terminal",
];

pub(super) fn is_process_loss(reason: &str) -> bool {
    PROCESS_LOSS_REASONS.contains(&reason)
}

/// Recovery can settle a turn on the stream gap before Host exit replaces
/// source.gap_seq. Follow the terminal's own gap on that closed source.
pub(super) fn process_exit_gap_turn(
    connection: &Connection,
    agent: i64,
    generation: i64,
) -> Result<Option<String>> {
    connection
        .query_row(
            "SELECT t.turn_id FROM source_state source
             JOIN events terminal INDEXED BY events_agent
               ON terminal.agent = source.agent
             JOIN events gap ON gap.seq = json_extract(terminal.data, '$.source_event_seq')
               AND gap.seq <= source.gap_seq AND gap.seq < terminal.seq
             JOIN turns t ON t.agent = terminal.agent AND t.generation = terminal.generation
               AND t.turn_id = json_extract(terminal.data, '$.turn_id')
             WHERE source.agent = ?1 AND source.generation = ?2
               AND source.state = 'closed'
               AND gap.agent = ?1 AND gap.generation = ?2
               AND gap.kind = 'source.gap' AND gap.source = 'daemon'
               AND source.gap_id = 'host-root-exit:a' || ?1 || ':' || ?2 || ':' || source.source
               AND json_extract(gap.data, '$.source') = source.source
               AND terminal.generation = ?2 AND terminal.kind = 'turn.completed' AND t.outcome = 'interrupted'
               AND terminal.source = 'daemon'
               AND t.insertion_seq = (SELECT MAX(latest.insertion_seq) FROM turns latest
                                      WHERE latest.agent = ?1 AND latest.generation = ?2)
             LIMIT 1",
            params![agent, generation],
            |row| row.get(0),
        )
        .optional()
        .map_err(sql_error!())
}

/// Capacity ownership is disjoint between Agent generations and Task Attempts.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum CapacityIdentity {
    AgentGeneration { agent_id: i64, generation: i64 },
    TaskAttempt(String),
}

const RETAINED_PAGE_SIZE: i64 = 128;
pub(super) const RESTART_RETAINED_RESERVATION: &str = "a.observe_only=0
    AND a.state IN ('lost','stopped') AND a.capacity_generation=a.generation
    AND a.custody_namespace IS NOT NULL";

// Both startup Resume and handoff must see these retained process losses.
macro_rules! restart_loss_reasons {
    () => {
        "'daemon_restart', 'root_exited', 'stream_eof_without_session_terminal',
         'stream_task_failed', 'plugin_owner_closed_without_session_terminal',
         'daemon_force_exit_without_session_terminal'"
    };
}
pub(super) use restart_loss_reasons;

// The loss already names the interrupted turn, including a turn closed by
// the host's final stream gap. A normal Stop is not a recovery trigger.
const LOSS: &str = concat!(
    "JOIN events loss ON loss.seq=(
       SELECT max(e.seq) FROM events e WHERE e.agent=a.id AND e.generation=a.generation
        AND e.kind IN ('agent.lost','agent.stopped'))
     AND ((loss.kind='agent.lost' AND json_extract(loss.data,'$.reason') IN (",
    restart_loss_reasons!(),
    ") AND (json_extract(loss.data,'$.previous_state') IN ('idle','busy','waiting')
          OR json_type(loss.data,'$.turn_id')='text'
          OR json_type(loss.data,'$.undelivered_send_id')='text'))
       OR (loss.kind='agent.stopped' AND json_extract(loss.data,'$.reason')='owned_exit_before_restart'))"
);

const UPDATE_ROSTER: &str = "FROM agents a
    LEFT JOIN workspaces w ON w.agent = a.id AND w.target_generation = a.generation
        AND w.phase = 'removed'
    WHERE a.observe_only=0 AND a.archived=0 AND a.generation>0
    AND json_type(a.profile_snapshot,'$._harness_check') IS NULL";

// A handoff or a definitive pre-dispatch refusal visible in Owner Inbox
// leaves no automatic Resume to try.
const RESTART_CHECKOUT_ELIGIBLE: &str = concat!(
    "NOT EXISTS (
    SELECT 1 FROM agent_successors handed WHERE handed.agent = a.id
) AND NOT EXISTS (
    SELECT 1 FROM commands c INDEXED BY owner_inbox_resume_tip
    WHERE c.target = a.id AND c.generation = a.generation AND ",
    coordination::owner_resume_failure_sql!(),
    " AND c.state = 'rejected'
      AND json_extract(c.outcome, '$.stage') = 'workspace_resume_rejected'
      AND json_extract(c.outcome, '$.native_dispatched') = 0
      AND json_extract(c.outcome, '$.target_generation') = a.generation + 1
      AND json_extract(c.outcome, '$.reason') IN (
          'workspace_branch_unattributed', 'workspace_branch_other_agent'
      )
)"
);

#[derive(Clone, Copy)]
pub(super) struct StartupRecovery {
    pub through: i64,
    pub(super) resume: bool,
}

struct Loss {
    seq: i64,
    data: Value,
    task: bool,
}

// Shared by automatic admission, Task replacement and handoff. The boot
// watermark separates on_restart from live Attention, including on readers.
fn resumable_loss(
    db: &Connection,
    agent: i64,
    generation: i64,
    startup: StartupRecovery,
    live: bool,
) -> Result<Option<Loss>> {
    let sql = format!(
        "SELECT loss.seq,loss.data,a.task_id IS NOT NULL FROM agents a {LOSS}
         WHERE a.id=?1 AND a.generation=?2 AND a.state IN ('lost','stopped')
           AND a.observe_only=0 AND a.archived=0 AND a.active_turn IS NULL
           AND a.capacity_generation IS NULL AND a.command_stop_seq<=loss.seq
           AND trim(a.native_scope)<>'' AND trim(a.native_ref)<>''
           AND json_type(a.profile_snapshot,'$._harness_check') IS NULL
           AND {RESTART_CHECKOUT_ELIGIBLE}
           AND NOT EXISTS (SELECT 1 FROM events blocked WHERE blocked.agent=a.id
             AND blocked.generation=a.generation AND blocked.kind='agent.restart_resume_blocked'
             AND blocked.seq>?3)
           AND NOT EXISTS (SELECT 1 FROM commands c WHERE c.target=a.id AND c.generation=a.generation
             AND (c.state='dispatched' OR (c.state IN ('accepted','queued') AND NOT EXISTS (
               SELECT 1 FROM restart_deferred_sends d WHERE d.command_id=c.id
                AND d.native_scope=a.native_scope AND d.native_ref=a.native_ref))))
           AND NOT EXISTS (SELECT 1 FROM turns WHERE agent=a.id AND generation=a.generation AND state='running')
           AND NOT EXISTS (SELECT 1 FROM pending_requests WHERE agent=a.id AND state='pending')"
    );
    let Some((seq, data, task)) = db!(db.prepare_cached(&sql))
        .query_row(params![agent, generation, startup.through], |r| {
            Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?, r.get(2)?))
        })
        .optional()
        .map_err(sql_error!())?
    else {
        return Ok(None);
    };
    let data: Value = decode_json(&data)?;
    let enabled = if seq <= startup.through {
        startup.resume
    } else {
        live && data["reason"].as_str().is_some_and(is_process_loss)
    };
    if !enabled
        || owner_stop_fences_resume_tx(db, agent, generation, true)?
        || !has_owned_exit_and_reader_drain_tx(db, agent, generation)?
    {
        return Ok(None);
    }
    Ok(Some(Loss { seq, data, task }))
}

impl Store {
    pub(super) fn recovery_pending(&self, agent: i64, generation: i64, live: bool) -> Result<bool> {
        let Some(startup) = self.startup_recovery else {
            return Ok(false);
        };
        Ok(resumable_loss(&self.connection, agent, generation, startup, live)?.is_some())
    }
}

// A Stop cut short by loss forbids automatic recovery, not a later manual Resume.
pub(super) fn owner_stop_fences_resume_tx(
    tx: &Connection,
    agent: i64,
    generation: i64,
    automatic: bool,
) -> Result<bool> {
    tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM commands
         WHERE target=?1 AND generation=?2 AND verb='stop'
           AND ((principal='owner' AND state IN ('accepted','queued','dispatched','applied'))
             OR (?3 AND ((principal='owner' AND state='interrupted')
                OR (state='cancelled' AND json_extract(outcome,'$.reason')='generation_lost')))))",
        params![agent, generation, automatic],
        |row| row.get(0),
    )
    .map_err(sql_error!())
}

const PARENT_WAIT: &str = "Waiting for a parent Agent to resume";

// A child cannot overtake a lost parent, including a Resume which was
// already accepted when the previous daemon died.
pub(super) fn restart_ancestor_fences_resume_tx(db: &Connection, agent: i64) -> Result<bool> {
    let sql = format!(
        "WITH RECURSIVE parents(id) AS (
            SELECT parent FROM agents WHERE id=?1
            UNION ALL SELECT a.parent FROM parents p JOIN agents a ON a.id=p.id)
         SELECT EXISTS(SELECT 1 FROM parents p JOIN agents a ON a.id=p.id {LOSS}
             WHERE a.archived=0 AND a.state IN ('lost','stopped'))
           OR EXISTS(SELECT 1 FROM parents p JOIN agents a ON a.id=p.id
             JOIN commands c ON c.target=a.id AND c.generation=a.generation
             JOIN restart_resume_intents i ON i.command_id=c.id
             WHERE a.archived=0 AND c.state IN ('accepted','queued','dispatched','interrupted','failed','rejected'))"
    );
    db!(db.prepare_cached(&sql))
        .query_row([agent], |r| r.get(0))
        .map_err(sql_error!())
}

// A launch with no first turn may not yet have a persistent native session.
pub(super) fn restart_initial_launch_input(
    db: &Connection,
    agent: i64,
    generation: i64,
) -> Result<Option<String>> {
    db.query_row(
        "SELECT json_extract(s.args,'$.text') FROM commands s JOIN commands l ON l.id=s.parent_command
         WHERE s.target=?1 AND s.generation=?2 AND s.id=l.id||'/send' AND s.verb='send'
           AND l.target=?1 AND l.generation=?2 AND l.verb='launch' AND l.state='applied'
           AND s.state='cancelled' AND json_extract(s.outcome,'$.reason')='generation_lost'
           AND NOT EXISTS(SELECT 1 FROM turns WHERE agent=?1)",
        params![agent,generation], |r|r.get(0)
    ).optional().map_err(sql_error!())
}

/// Shared generation proof for stop settlement and restart resume.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OwnedExitProof {
    pub process_custody_exited: bool,
    pub native_source_drained: bool,
}

impl OwnedExitProof {
    pub fn is_complete(self) -> bool {
        self.process_custody_exited && self.native_source_drained
    }

    pub fn missing_reason(self) -> Option<&'static str> {
        match (self.process_custody_exited, self.native_source_drained) {
            (false, false) => Some("process custody exit and native source drain are unproven"),
            (false, true) => Some("process custody exit is unproven"),
            (true, false) => Some("native source drain is unproven"),
            (true, true) => None,
        }
    }
}

/// A controlled generation left `lost` or `stopped` by a daemon replacement
/// while it still reserves capacity, with the process identities recorded in
/// its custody.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RetainedGeneration {
    pub agent: String,
    pub generation: i64,
    /// Namespace committed for this exact generation, independent of the
    /// current data directory's namespace.
    pub custody_namespace: String,
    /// Custody-relevant records only: processes not yet proven exited, plugin
    /// leaders, and one exited witness per boot identity.
    pub processes: Vec<RecordedProcess>,
    /// More custody-relevant records existed than one bounded readback holds,
    /// so closure cannot be proven from them and the reservation stays.
    pub processes_truncated: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RecordedProcess {
    pub identity: ProcessIdentity,
    pub role: String,
    pub exited: bool,
}

impl Store {
    /// Admission and the decision to continue this exact loss are one write.
    /// Accepted commands survive a crash and exclude another admission.
    pub fn resume_after_loss(
        &mut self,
        agent: &str,
        generation: i64,
        event: Option<i64>,
        now: i64,
    ) -> Result<Option<Admission>> {
        let Some(startup) = self.startup_recovery else {
            return Ok(None);
        };
        let id = parse_agent_id(agent)?;
        let limits = self.hierarchy_limits;
        self.task_write(|tx| {
            let Some(loss) = resumable_loss(tx, id, generation, startup, event.is_some())? else {
                return Ok(None);
            };
            if event != (loss.seq > startup.through).then_some(loss.seq) {
                return Ok(None);
            }
            if restart_ancestor_fences_resume_tx(tx, id)? {
                return Err(Error::new(ErrorCode::Busy, PARENT_WAIT));
            }
            let mut request = SubmitCommand::new(Ulid::generate().to_string(), "resume");
            request.target = Some(agent.to_owned());
            request.expected_generation = Some(generation);
            if loss.data.get("undelivered_send_id").is_some() {
                let text = restart_initial_launch_input(tx, id, generation)?.ok_or_else(|| {
                    Error::new(ErrorCode::BadState, "Cannot verify the unsent first launch input")
                })?;
                request.args = json!({"text": text});
            } else if loss.data["turn_id"].is_string()
                || matches!(loss.data["previous_state"].as_str(), Some("busy" | "waiting"))
            {
                let note = if loss.task {
                    "Check the Task card and workspace, reconcile the interrupted turn's effects, \
                     and continue without repeating completed work."
                } else {
                    "Check what took effect during the interrupted turn and continue without repeating completed work."
                };
                request.args = json!({"text": core::swarm_note(note, "swarm_note:daemon_restart")});
            }
            admission::submit_restart_resume_tx(tx, request, now, limits).map(Some)
        })
    }

    /// A parent wait is transient: show it without recording a permanent refusal.
    pub fn restart_resume_blocked(
        &self,
        agent: &str,
        generation: i64,
        live: bool,
    ) -> Result<Option<String>> {
        let agent = parse_agent_id(agent)?;
        if self.recovery_pending(agent, generation, live)?
            && restart_ancestor_fences_resume_tx(&self.connection, agent)?
        {
            return Ok(Some(PARENT_WAIT.into()));
        }
        self.connection.query_row(
            "SELECT json_extract(data,'$.message') FROM events INDEXED BY events_diagnose_resume_blocked
             WHERE agent=?1 AND generation=?2 AND kind='agent.restart_resume_blocked'
             ORDER BY seq DESC LIMIT 1",
            params![agent, generation], |row| row.get(0),
        ).optional().map(Option::flatten).map_err(sql_error!())
    }

    /// Current namespace, bound to this Store identity and canonical data dir.
    /// Existing generations use their separately recorded namespace.
    pub fn custody_namespace(&self) -> Result<String> {
        self.connection
            .query_row(
                "SELECT namespace FROM custody_binding WHERE singleton = 1",
                [],
                |row| row.get(0),
            )
            .map_err(sql_error!())
    }

    /// Process operations must match the exact live or exiting generation.
    pub fn process_custody_namespace(
        &self,
        agent: &str,
        generation: i64,
    ) -> Result<Option<String>> {
        Ok(load_agent_record(&self.connection, parse_agent_id(agent)?)?
            .filter(|record| record.generation == generation)
            .and_then(|record| record.custody_namespace))
    }

    pub(super) fn bind_custody_namespace(&mut self, path: &Path) -> Result<()> {
        let data_dir = if path == Path::new(":memory:") {
            b":memory:".to_vec()
        } else {
            let parent = path
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or(Path::new("."));
            let canonical = std::fs::canonicalize(parent).map_err(|error| {
                Error::new(
                    ErrorCode::PlatformIo,
                    format!("canonicalize Store data directory: {error}"),
                )
            })?;
            #[cfg(windows)]
            {
                use std::os::windows::ffi::OsStrExt;
                canonical
                    .as_os_str()
                    .encode_wide()
                    .flat_map(u16::to_le_bytes)
                    .collect::<Vec<_>>()
            }
            #[cfg(unix)]
            {
                use std::os::unix::ffi::OsStrExt;
                canonical.as_os_str().as_bytes().to_vec()
            }
            #[cfg(not(any(windows, unix)))]
            {
                canonical
                    .to_str()
                    .ok_or_else(|| {
                        Error::new(ErrorCode::Invalid, "unsupported Store path encoding")
                    })?
                    .as_bytes()
                    .to_vec()
            }
        };
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        let store_id: String = tx
            .query_row(
                "SELECT id FROM store_identity WHERE singleton = 1",
                [],
                |row| row.get(0),
            )
            .map_err(sql_error!())?;
        tx.execute(
            "INSERT INTO custody_binding(singleton, store_id, data_dir, namespace) VALUES (1, ?1, ?2, ?3)
             ON CONFLICT(singleton) DO UPDATE SET store_id=excluded.store_id,
               data_dir=excluded.data_dir, namespace=excluded.namespace
             WHERE custody_binding.store_id != excluded.store_id OR custody_binding.data_dir != excluded.data_dir",
            params![store_id, data_dir, Ulid::generate().to_string()],
        ).map_err(sql_error!())?;
        commit_transaction(tx, &self.write_faulted)
    }

    /// Independent process/source facts used to settle a stopped generation.
    pub fn owned_exit_proof(&self, agent: &str, generation: i64) -> Result<OwnedExitProof> {
        let agent_num = parse_agent_id(agent)?;
        owned_exit_proof_tx(&self.connection, agent_num, generation)
    }

    /// Bind recorded process exit to this Store's exact local Windows Job.
    /// The caller still has to verify the named Job and close the OS source.
    #[cfg(windows)]
    pub fn exited_agent_job_namespace(
        &self,
        agent: &str,
        generation: i64,
    ) -> Result<Option<String>> {
        let Some(namespace) = self.process_custody_namespace(agent, generation)? else {
            return Ok(None);
        };
        if namespace != self.custody_namespace()?
            || !recorded_process_family_exited(
                &self.connection,
                parse_agent_id(agent)?,
                generation,
            )?
        {
            return Ok(None);
        }
        Ok(Some(namespace))
    }

    /// One page, ordered by Agent, of lost or stopped generations that still
    /// hold their reservation (a forced stop records no `session.ended`). Call it
    /// at startup before any new generation can start.
    pub fn restart_retained_generations(
        &self,
        after: Option<&str>,
    ) -> Result<Vec<RetainedGeneration>> {
        let after = after.map(parse_agent_id).transpose()?.unwrap_or(0);
        let sql = format!(
            "SELECT a.id,a.generation FROM agents a WHERE a.id>?1 AND {RESTART_RETAINED_RESERVATION}
             ORDER BY a.id LIMIT ?2"
        );
        let mut stmt = db!(self.connection.prepare_cached(&sql));
        let rows = db!(stmt.query_map(params![after, RETAINED_PAGE_SIZE], |r| {
            Ok((format_agent_id(r.get(0)?), r.get(1)?))
        }));
        let mut retained = Vec::new();
        for row in rows {
            let (agent, generation) = db!(row);
            retained.extend(self.restart_retained_generation(&agent, generation)?);
        }
        Ok(retained)
    }

    /// One retained generation by key, or None when it no longer holds a
    /// restart reservation. Same row predicate and custody readback as the
    /// paged inventory, for keyed rechecks after an exact exit or Store fact.
    pub fn restart_retained_generation(
        &self,
        agent: &str,
        generation: i64,
    ) -> Result<Option<RetainedGeneration>> {
        let agent_num = parse_agent_id(agent)?;
        let namespace = load_agent_record_if(
            &self.connection,
            agent_num,
            Some(RESTART_RETAINED_RESERVATION),
        )?
        .filter(|row| row.generation == generation)
        .and_then(|row| row.custody_namespace);
        let Some(custody_namespace) = namespace else {
            return Ok(None);
        };
        let (processes, processes_truncated) =
            self.recorded_custody_processes(agent, generation)?;
        Ok(Some(RetainedGeneration {
            agent: agent.to_owned(),
            generation,
            custody_namespace,
            processes,
            processes_truncated,
        }))
    }

    /// Bounded custody readback and whether any needed records were omitted.
    pub fn recorded_custody_processes(
        &self,
        agent: &str,
        generation: i64,
    ) -> Result<(Vec<RecordedProcess>, bool)> {
        let owner = format!("agent:{agent}#{generation}");
        let mut processes = self
            .connection
            .prepare_cached(
                // Every record still needing a liveness check, every plugin
                // leader, and one exited child per boot: Linux custody decides
                // boot presence and emptiness from any record, so one witness
                // per boot preserves those decisions without reading every
                // compiler a worker ran. SQLite takes the bare columns of a
                // single-MIN() group from the row holding that minimum.
                "SELECT host_boot_id, pid, start_time, role, exited FROM (
                     SELECT host_boot_id, pid, start_time, role, state = 'exited' AS exited
                     FROM processes
                     WHERE owner = ?1 AND (state != 'exited' OR role = 'plugin')
                     UNION ALL
                     SELECT host_boot_id, MIN(pid) AS pid, start_time, role, 1 AS exited
                     FROM processes
                     WHERE owner = ?1 AND state = 'exited' AND role != 'plugin'
                     GROUP BY host_boot_id
                 )
                 ORDER BY host_boot_id, pid, start_time LIMIT ?2",
            )
            .map_err(sql_error!())?;
        let mut rows = processes
            .query_map(params![owner, MAX_PAGE_ENTRIES as i64 + 1], |row| {
                Ok(RecordedProcess {
                    identity: ProcessIdentity {
                        host_boot_id: row.get(0)?,
                        pid: row.get(1)?,
                        start_time: row.get::<_, i64>(2)? as u64,
                    },
                    role: row.get(3)?,
                    exited: row.get(4)?,
                })
            })
            .map_err(sql_error!())?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(sql_error!())?;
        let processes_truncated = rows.len() > MAX_PAGE_ENTRIES;
        rows.truncate(MAX_PAGE_ENTRIES);
        Ok((rows, processes_truncated))
    }

    /// Inventory only; admission reads the current generation after its probe.
    pub fn restart_resume_candidates(&self) -> Result<Vec<(String, i64)>> {
        let Some(startup) = self.startup_recovery.filter(|s| s.resume) else {
            return Ok(Vec::new());
        };
        let sql = format!(
            "SELECT a.id,a.generation FROM agents a {LOSS}
             WHERE a.state IN ('lost','stopped') AND a.archived=0 AND a.observe_only=0
               AND loss.seq<=?1 ORDER BY a.depth,a.id"
        );
        let mut stmt = db!(self.connection.prepare(&sql));
        let rows = db!(stmt.query_map([startup.through], |r| Ok((
            format_agent_id(r.get(0)?),
            r.get(1)?
        ))));
        Ok(db!(rows.collect::<rusqlite::Result<_>>()))
    }

    pub fn has_active_work(&self) -> Result<bool> {
        // The three states name the partial index: without them this query,
        // asked every five seconds, reads the whole table.
        self.connection
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM agents
                               WHERE state IN ('starting', 'busy', 'waiting')
                                 AND observe_only = 0 AND generation > 0)
                     OR EXISTS(SELECT 1 FROM commands
                               WHERE state IN ('accepted', 'queued', 'dispatched')
                                 AND state = 'dispatched'
                                 AND verb IN ('launch', 'resume', 'send', 'compact'))
",
                [],
                |row| row.get(0),
            )
            .map_err(sql_error!())
    }

    /// Rank harness samples within the live roster, before applying either
    /// limit. A historical session is not evidence of a restart request.
    pub fn update_readiness_agents(&self) -> Result<(Vec<Agent>, Vec<Agent>)> {
        let live = format!(
            "{UPDATE_ROSTER} AND a.state IN ('starting','idle','busy','waiting')
             AND w.agent IS NULL"
        );
        let live_sql = format!("SELECT a.id {live} ORDER BY a.id LIMIT ?1");
        let sample_sql = format!(
            "SELECT id FROM (
               SELECT a.id, row_number() OVER(PARTITION BY a.harness ORDER BY
                 (a.native_scope IS NOT NULL AND a.native_ref IS NOT NULL) DESC, a.updated_at DESC, a.id DESC) AS rank
               {live} AND {RESTART_CHECKOUT_ELIGIBLE}
             ) WHERE rank=1 ORDER BY id LIMIT ?1"
        );
        let read = |sql: &str, limit: usize| {
            let mut statement = self.connection.prepare(sql).map_err(sql_error!())?;
            let ids = statement
                .query_map([limit as i64], |row| row.get::<_, i64>(0))
                .map_err(sql_error!())?;
            ids.filter_map(|id| {
                match id
                    .map_err(sql_error!())
                    .and_then(|id| load_agent_by_num(&self.connection, id))
                {
                    Ok(None) => None,
                    Ok(Some(agent)) => Some(Ok(agent)),
                    Err(error) => Some(Err(error)),
                }
            })
            .collect::<Result<Vec<_>>>()
        };
        Ok((
            read(&live_sql, core::api::UPDATE_HEALTH_MAX_SUBJECTS + 1)?,
            read(&sample_sql, core::api::SUPPORTED_HARNESSES.len())?,
        ))
    }

    /// Commit custody closure that the daemon verified outside the Store lock,
    /// then release or transfer that generation's reservation in the same
    /// transaction. A newer reservation or an Agent that is neither lost nor
    /// stopped is left unchanged.
    pub fn release_restart_closed_generation(
        &mut self,
        agent: &str,
        generation: i64,
        evidence: &str,
        orphan_possible: bool,
        now: i64,
    ) -> Result<Vec<Event>> {
        let agent_num = parse_agent_id(agent)?;
        self.task_write(|tx| {
            if load_agent_record_if(tx, agent_num, Some(RESTART_RETAINED_RESERVATION))?
                .is_none_or(|row| row.generation != generation)
            {
                return Ok(Vec::new());
            }
            let open_native: bool = tx
                .query_row(
                    "SELECT EXISTS(
                         SELECT 1 FROM source_state
                         WHERE agent = ?1 AND generation = ?2 AND state = 'open'
                           AND source NOT IN ('daemon', 'os', 'git', 'workspace_process')
                     )",
                    params![agent_num, generation],
                    |row| row.get(0),
                )
                .map_err(sql_error!())?;
            if open_native {
                return Err(Error::new(
                    ErrorCode::BadState,
                    "restart capacity release requires reconciled native sources",
                ));
            }
            let owner = format!("agent:{agent}#{generation}");
            let processes =
                processes::close_custody_processes(tx, &owner, now).map_err(sql_error!())?;
            source_state::close_sources(
                tx,
                now,
                agent_num,
                generation,
                source_state::SourceClose {
                    sources: source_state::SourceSet::Only("os"),
                    state: "closed",
                    health: None,
                    only_open: true,
                },
            )
            .map_err(sql_error!())?;
            let mut events = Vec::new();
            // A pending Resume transfers the slot, but also ends this wait.
            coordination::sync_owner_wait_tx(
                tx,
                &format!("runtime-adoption:agent:{agent}:{generation}"),
                None,
                now,
            )?;
            if release_proven_generation_tx(tx, agent_num, generation)? {
                let custody = if orphan_possible { "degraded" } else { "exact" };
                events.push(generation_release_event_tx(
                    tx,
                    now,
                    agent_num,
                    generation,
                    json!({
                        "reason": "restart_custody_closed",
                        "evidence": evidence,
                        "custody": custody,
                        "orphan_possible": orphan_possible,
                        "processes": processes,
                    }),
                )?);
            }
            if !orphan_possible {
                record_owned_reader_drain_tx(tx, agent_num, generation, now)?;
                git::close_ended_git_source_tx(tx, agent_num, generation, now, &mut events)?;
            }
            Ok(events)
        })
    }

    /// Make a reservation that restart reconciliation cannot release visible
    /// in event readback, naming the custody evidence that is missing.
    pub fn record_restart_capacity_retained(
        &mut self,
        agent: &str,
        generation: i64,
        missing: &str,
        now: i64,
    ) -> Result<Vec<Event>> {
        let agent_num = parse_agent_id(agent)?;
        self.task_write(|tx| {
            if reservation_generation_tx(tx, agent_num)? != Some(generation) {
                return Ok(Vec::new());
            }
            let previous: Option<String> = tx
                .query_row(
                    "SELECT json_extract(data,'$.missing') FROM events
                 WHERE agent=?1 AND generation=?2 AND source='daemon' AND kind='capacity.retained'
                 ORDER BY seq DESC LIMIT 1",
                    params![agent_num, generation],
                    |row| row.get(0),
                )
                .optional()
                .map_err(sql_error!())?;
            if previous.as_deref() == Some(missing) {
                return Ok(Vec::new());
            }
            let event = insert_daemon_event(
                tx,
                now,
                "capacity.retained",
                "source",
                Some(agent_num),
                Some(generation),
                json!({"reason": "restart_custody_unproven", "missing": missing}),
            )?;
            Ok(vec![event])
        })
    }
}

pub(super) fn reserve_tx(
    tx: &Transaction<'_>,
    agent: &Agent,
    generation: i64,
    interactive_owner_launch: bool,
) -> Result<Option<Value>> {
    if agent.observe_only {
        return Ok(None);
    }
    if generation <= 0 {
        return Err(Error::new(
            ErrorCode::Invalid,
            "capacity target generation must be positive",
        ));
    }

    let id = parse_agent_id(&agent.id)?;
    let (revision, routes) = definitions::require_routing_policy(tx)?;
    let binding = definitions::resolve_route(tx, revision, &routes, agent)?;
    match reservation_generation_tx(tx, id)? {
        Some(reserved) if reserved == generation => return Ok(None),
        Some(reserved) => {
            return Err(Error::new(
                ErrorCode::CapacityUnavailable,
                format!(
                    "generation {reserved} retains its capacity reservation until its custody is proven closed"
                ),
            ));
        }
        None => {}
    }

    let original = definitions::frozen_binding(agent)?;
    require_account_room(
        tx,
        &binding.account_id,
        &routes.account[&binding.account_id],
        Some(&CapacityIdentity::AgentGeneration {
            agent_id: id,
            generation,
        }),
        interactive_owner_launch,
    )?;
    // A renamed route authorizes admission without rewriting the identity of
    // a retained native session or dropping its old provider restriction scopes.
    bind_agent_account_tx(tx, id, original.as_ref().unwrap_or(&binding))?;
    set_reservation_generation_tx(tx, id, None, generation)?;
    Ok((original.is_none() && agent.generation > 0).then(|| {
        json!({
            "severity": "warning",
            "reason": "missing_frozen_binding",
            "current_route_id": binding.route_id,
            "current_routes_rev": binding.routes_rev,
        })
    }))
}

pub(super) fn attempt_account_tx(tx: &Transaction<'_>, id: &str) -> Result<Option<String>> {
    tx.prepare_cached(
        "SELECT routing_account FROM agents WHERE attempt_id=?1
        UNION ALL SELECT json_extract(route_binding_json,'$.account_id') FROM task_attempts
        WHERE attempt_id=?1 AND status='starting' LIMIT 1",
    )
    .map_err(sql_error!())?
    .query_row([id], |row| row.get(0))
    .optional()
    .map_err(sql_error!())
}

pub(super) fn released_attempt_tx(
    tx: &Transaction<'_>,
    id: &str,
    before: Option<String>,
    now: i64,
) -> Result<Option<Event>> {
    let Some(account) = before else {
        return Ok(None);
    };
    if attempt_account_tx(tx, id)?.is_some() {
        return Ok(None);
    }
    account_release_tx(tx, &account, now).map(Some)
}

/// A starting Task occupies its account until the Agent takes over the slot.
/// An Agent and its processes count once per generation.
pub(super) fn require_account_room(
    conn: &Connection,
    account: &str,
    limits: &AccountDefinition,
    requested: Option<&CapacityIdentity>,
    interactive_owner_launch: bool,
) -> Result<()> {
    let allowance = if interactive_owner_launch {
        limits.max_live
    } else {
        limits.max_live - limits.reserve
    };
    let (agent, generation, attempt) = match requested {
        Some(CapacityIdentity::AgentGeneration {
            agent_id,
            generation,
        }) => (Some(*agent_id), Some(*generation), None),
        Some(CapacityIdentity::TaskAttempt(id)) => (None, None, Some(id)),
        None => (None, None, None),
    };
    let mut stmt = db!(conn.prepare_cached(
        "WITH occupied(id,generation) AS (
          SELECT id,capacity_generation FROM agents
           WHERE routing_account=:account AND capacity_generation IS NOT NULL
          UNION
          SELECT a.id,CAST(substr(p.owner,length('agent:a'||a.id||'#')+1) AS INTEGER)
           FROM agents a CROSS JOIN processes p INDEXED BY processes_live_owner
           WHERE a.routing_account=:account AND p.state IN ('running','unknown')
             AND p.owner>='agent:a'||a.id||'#' AND p.owner<'agent:a'||a.id||'$'
        )
        SELECT EXISTS(SELECT 1 FROM occupied o JOIN agents a USING(id)
                 WHERE (o.id=:agent AND o.generation=:generation) OR a.attempt_id=:attempt)
          OR (SELECT count(*) FROM occupied) + (
            SELECT count(*) FROM task_attempts t
             WHERE status='starting' AND json_extract(route_binding_json,'$.account_id')=:account
               AND attempt_id IS NOT :attempt
               AND NOT EXISTS(SELECT 1 FROM agents a WHERE a.attempt_id=t.attempt_id)
          ) < :allowance"
    ));
    let room:bool=db!(stmt.query_row(rusqlite::named_params!{
        ":account":account,":agent":agent,":generation":generation,":attempt":attempt,":allowance":allowance as i64,
    },|r|r.get(0)));
    if room {
        return Ok(());
    }
    Err(core::AdmissionRefusal::account_capacity(
        account,
        format!(
            "configured capacity bound account:{account} max_live={allowance} is reserved; Owner can edit the Account with routes.edit"
        ),
    ))
}

pub fn account_wait(error: &Error) -> Option<core::api::LaunchWaitReason> {
    error.launch_wait().cloned()
}

fn bind_agent_account_tx(
    tx: &Transaction<'_>,
    id: i64,
    binding: &AcceptedRouteBinding,
) -> Result<()> {
    let encoded = encode_json(binding)?;
    set_accepted_routing_account(tx, &binding.account_id, &encoded, id).map_err(sql_error!())?;
    Ok(())
}

impl Store {
    /// Passive candidate check of the frozen route. The writer rechecks
    /// provider holds and all applicable capacity during admission.
    pub fn routing_refusal(
        &self,
        profile: &str,
        harness: &str,
        snapshot: &Value,
    ) -> Result<Option<Error>> {
        self.routing_refusal_with_reserve(profile, harness, snapshot, false, None)
    }

    pub fn routing_refusal_with_reserve(
        &self,
        profile: &str,
        harness: &str,
        snapshot: &Value,
        interactive_owner_launch: bool,
        replacement: Option<&Agent>,
    ) -> Result<Option<Error>> {
        self.ensure_committed_reads()?;
        let mut candidate = Agent::new("a1", "routing", harness, profile, 0);
        candidate.profile_snapshot = snapshot.clone();
        let (revision, routes) = definitions::require_routing_policy(&self.connection)?;
        let binding =
            match definitions::resolve_route(&self.connection, revision, &routes, &candidate) {
                Ok(binding) => binding,
                Err(error) if error.code == ErrorCode::ProfileError => return Ok(Some(error)),
                Err(error) => return Err(error),
            };
        if definitions::frozen_binding(&candidate)?.is_none() {
            candidate.profile_snapshot[AcceptedRouteBinding::SNAPSHOT_FIELD] =
                serde_json::to_value(&binding).map_err(|_| {
                    Error::new(ErrorCode::Internal, "route binding could not be encoded")
                })?;
        }
        if let Err(error) = provider_holds::require_unheld_tx(&self.connection, &candidate) {
            return if error.code == ErrorCode::ProviderHeld {
                Ok(Some(error))
            } else {
                Err(error)
            };
        }
        let account = &routes.account[&binding.account_id];
        // Preview the slot that Stop will free. Actual launch checks capacity normally.
        let replacing = replacement
            .map(|a| -> Result<_> {
                Ok(CapacityIdentity::AgentGeneration {
                    agent_id: parse_agent_id(&a.id)?,
                    generation: a.generation,
                })
            })
            .transpose()?;
        match require_account_room(
            &self.connection,
            &binding.account_id,
            account,
            replacing.as_ref(),
            interactive_owner_launch,
        ) {
            Ok(()) => Ok(None),
            Err(error) if error.code == ErrorCode::CapacityUnavailable => Ok(Some(error)),
            Err(error) => Err(error),
        }
    }
}

pub(super) fn require_reservation_tx(
    tx: &Transaction<'_>,
    agent: i64,
    generation: i64,
) -> Result<()> {
    if reservation_generation_tx(tx, agent)? != Some(generation) {
        return Err(Error::new(
            ErrorCode::BadState,
            "native start has no matching capacity reservation",
        ));
    }
    Ok(())
}

pub(super) fn release_unstarted_tx(
    tx: &Transaction<'_>,
    agent: i64,
    generation: i64,
    command_id: &str,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<()> {
    if !has_other_start_claim_tx(tx, agent, generation, command_id)?
        && release_tx(tx, agent, generation)?
    {
        events.extend(released_agent_slot_tx(tx, agent, generation, now)?);
    }
    Ok(())
}

// A generation counts once while either its reservation or any live process
// remains. Only the writer removing the last witness announces the free slot.
pub(super) fn released_agent_slot_tx(
    tx: &Transaction<'_>,
    agent: i64,
    generation: i64,
    now: i64,
) -> Result<Option<Event>> {
    let Some(account) = load_agent_record(tx, agent)?
        .filter(|row| row.capacity_generation != Some(generation))
        .and_then(|row| row.routing_account)
    else {
        return Ok(None);
    };
    let live: bool = db!(tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM processes WHERE owner=?1 AND state IN ('running','unknown'))",
        [format!("agent:{}#{generation}", format_agent_id(agent))],
        |row| row.get(0),
    ));
    if live {
        return Ok(None);
    }
    account_release_tx(tx, &account, now).map(Some)
}

// An Account wake alone is not a custody proof. Do not bind it to the
// Agent/generation index used by restart recovery.
fn account_release_tx(tx: &Transaction<'_>, account: &str, now: i64) -> Result<Event> {
    insert_daemon_event(
        tx,
        now,
        "capacity.released",
        "source",
        None,
        None,
        json!({"account_id":account}),
    )
}

// Tree deletion has already ruled out live processes. Capture any retained
// reservations before the selected Agents and their events are pruned.
pub(super) fn deleted_account_releases_tx(tx: &Transaction<'_>, now: i64) -> Result<Vec<Event>> {
    let mut query = tx.prepare(
        "SELECT DISTINCT routing_account FROM agents WHERE id IN (SELECT id FROM deleted_agents)
         AND capacity_generation IS NOT NULL AND routing_account IS NOT NULL"
    ).map_err(sql_error!())?;
    query
        .query_map([], |row| row.get::<_, String>(0))
        .map_err(sql_error!())?
        .map(|account| account_release_tx(tx, &account.map_err(sql_error!())?, now))
        .collect()
}

pub(super) fn generation_release_event_tx(
    tx: &Transaction<'_>,
    now: i64,
    agent: i64,
    generation: i64,
    mut data: Value,
) -> Result<Event> {
    let account = load_agent_record(tx, agent)?
        .ok_or_else(|| sql_error!(rusqlite::Error::QueryReturnedNoRows))?
        .routing_account;
    data["account_id"] = json!(account);
    insert_daemon_event(
        tx,
        now,
        "capacity.released",
        "source",
        Some(agent),
        Some(generation),
        data,
    )
}

/// Transfer an old generation's slot to an already-admitted resume, or release
/// it after the caller has recorded a terminal session/owned-exit proof.
pub(super) fn release_proven_generation_tx(
    tx: &Transaction<'_>,
    agent: i64,
    generation: i64,
) -> Result<bool> {
    if reservation_generation_tx(tx, agent)? != Some(generation) {
        return Ok(false);
    }
    if has_pending_resume_tx(tx, agent, generation, "")? {
        let Some(next_generation) = generation.checked_add(1) else {
            return release_tx(tx, agent, generation);
        };
        set_reservation_generation_tx(tx, agent, Some(generation), next_generation)?;
        return Ok(false);
    }
    release_tx(tx, agent, generation)
}

pub(super) fn delete_agent_tree_owned_exits_tx(tx: &Transaction<'_>) -> rusqlite::Result<usize> {
    tx.execute(
        "DELETE FROM owned_exits WHERE agent IN (SELECT id FROM deleted_agents)",
        [],
    )
}

/// Record the plugin host's proof that the generation's reader has drained or
/// joined after abandonment. The OS source proves process exit independently.
pub(super) fn record_owned_reader_drain_tx(
    tx: &Transaction<'_>,
    agent: i64,
    generation: i64,
    now: i64,
) -> Result<()> {
    tx.execute(
        "INSERT OR IGNORE INTO owned_exits(agent, generation, proven_at) VALUES (?1, ?2, ?3)",
        params![agent, generation, now],
    )
    .map_err(sql_error!())?;
    Ok(())
}

/// Release the slot as soon as the exit proof is complete. The host's drain
/// record and the monitor's OS-source closure arrive in either order; each of
/// them calls this, and whichever lands last releases.
pub(super) fn release_owned_exit_event_tx(
    tx: &Transaction<'_>,
    agent: i64,
    generation: i64,
    reason: &str,
    now: i64,
) -> Result<Option<Event>> {
    if !has_owned_exit_and_reader_drain_tx(tx, agent, generation)?
        || !release_proven_generation_tx(tx, agent, generation)?
    {
        return Ok(None);
    }
    let (custody, orphan_possible) = if cfg!(windows) {
        ("exact", false)
    } else {
        ("degraded", true)
    };
    let event = generation_release_event_tx(
        tx,
        now,
        agent,
        generation,
        json!({
            "reason": reason,
            "custody": custody,
            "orphan_possible": orphan_possible,
        }),
    )?;
    if !orphan_possible {
        // The release proof and its Owner-facing consequence are one Store
        // transaction. A safe exact exit makes the old adoption refusal stale.
        coordination::sync_owner_wait_tx(
            tx,
            &format!(
                "runtime-adoption:agent:{}:{}",
                format_agent_id(agent),
                generation
            ),
            None,
            now,
        )?;
    }
    Ok(Some(event))
}

fn has_other_start_claim_tx(
    tx: &Transaction<'_>,
    agent: i64,
    generation: i64,
    command_id: &str,
) -> Result<bool> {
    let previous = generation.saturating_sub(1);
    tx.query_row(
        "SELECT EXISTS(
             SELECT 1 FROM commands c
             WHERE c.target = ?1 AND c.id <> ?2 AND (
                 (c.verb = 'launch' AND ?3 = 1 AND c.generation = 0
                   AND c.state IN ('accepted', 'queued'))
                 OR (c.verb = 'resume' AND c.generation = ?4
                   AND c.state IN ('accepted', 'queued'))
                 OR (c.verb IN ('launch', 'resume') AND c.generation = ?3
                   AND c.state IN ('dispatched', 'applied'))
             )
         )",
        params![agent, command_id, generation, previous],
        |row| row.get(0),
    )
    .map_err(sql_error!())
}

/// Live release proof: physical exit plus the plugin host's drain record.
pub(super) fn has_owned_exit_and_reader_drain_tx(
    connection: &Connection,
    agent: i64,
    generation: i64,
) -> Result<bool> {
    Ok(owned_exit_proof_tx(connection, agent, generation)?.is_complete())
}

pub(super) fn owned_exit_proof_tx(
    connection: &Connection,
    agent: i64,
    generation: i64,
) -> Result<OwnedExitProof> {
    Ok(OwnedExitProof {
        process_custody_exited: has_process_custody_exit_tx(connection, agent, generation)?,
        native_source_drained: has_native_source_drain_tx(connection, agent, generation)?,
    })
}

pub(super) fn has_process_custody_exit_tx(
    connection: &Connection,
    agent: i64,
    generation: i64,
) -> Result<bool> {
    let os_closed: bool = connection
        .query_row(
            "SELECT EXISTS(
                 SELECT 1 FROM source_state
                 WHERE agent = ?1 AND generation = ?2 AND source = 'os' AND state = 'closed'
             )",
            params![agent, generation],
            |row| row.get(0),
        )
        .map_err(sql_error!())?;
    Ok(os_closed && recorded_process_family_exited(connection, agent, generation)?)
}

fn recorded_process_family_exited(
    connection: &Connection,
    agent: i64,
    generation: i64,
) -> Result<bool> {
    let owner = format!("agent:{}#{}", format_agent_id(agent), generation);
    let (processes, exited_processes, exited_plugins): (i64, i64, i64) = connection
        .query_row(
            "SELECT COUNT(*), COALESCE(SUM(state = 'exited'), 0),
                    COALESCE(SUM(role IN ('plugin', 'harness') AND state = 'exited'), 0)
             FROM processes WHERE owner = ?1",
            [&owner],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .map_err(sql_error!())?;

    Ok(processes > 0 && processes == exited_processes && exited_plugins > 0)
}

fn has_native_source_drain_tx(db: &Connection, agent: i64, generation: i64) -> Result<bool> {
    db.query_row(
        "SELECT count(*)>0 AND sum(state='open')=0
           AND EXISTS(SELECT 1 FROM owned_exits WHERE agent=?1 AND generation=?2)
         FROM source_state WHERE agent=?1 AND generation=?2
           AND source NOT IN ('daemon','os','git','workspace_process')",
        params![agent, generation],
        |r| r.get(0),
    )
    .map_err(sql_error!())
}

fn reservation_generation_tx(tx: &Connection, agent: i64) -> Result<Option<i64>> {
    Ok(load_agent_record(tx, agent)?
        .ok_or_else(|| sql_error!(rusqlite::Error::QueryReturnedNoRows))?
        .capacity_generation)
}

fn set_reservation_generation_tx(
    tx: &Transaction<'_>,
    agent: i64,
    expected: Option<i64>,
    generation: i64,
) -> Result<()> {
    let changed =
        reserve_capacity_generation(tx, generation, agent, expected).map_err(sql_error!())?;
    if changed != 1 {
        return Err(Error::new(
            ErrorCode::CapacityUnavailable,
            "capacity reservation changed during admission",
        ));
    }
    Ok(())
}

fn release_tx(tx: &Transaction<'_>, agent: i64, generation: i64) -> Result<bool> {
    Ok(release_capacity_generation(tx, agent, generation).map_err(sql_error!())? != 0)
}
