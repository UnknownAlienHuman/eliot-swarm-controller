//! Durable Store reservations for configured live Agent capacity.
use super::*;
use eliot_core::ErrorCode;
use eliot_core::api::{AccountDefinition, RoutesDefinition, ScopeLimits};
use eliot_core::{AcceptedRouteBinding, CapacityScope};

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

/// A source recovery may have settled the active turn before the Host could
/// commit the loss. Only the latest turn bound to this exact exit gap counts.
pub(super) fn process_exit_gap_turn(
    connection: &Connection,
    agent: i64,
    generation: i64,
) -> Result<Option<String>> {
    connection
        .query_row(
            "SELECT t.turn_id FROM source_state source
             JOIN events gap ON gap.seq = source.gap_seq
             JOIN events unknown INDEXED BY events_agent
               ON unknown.agent = source.agent AND unknown.seq > gap.seq
             JOIN turns t ON t.agent = unknown.agent AND t.generation = unknown.generation
               AND t.turn_id = json_extract(unknown.data, '$.turn_id')
             WHERE source.agent = ?1 AND source.generation = ?2
               AND source.state = 'closed'
               AND gap.agent = ?1 AND gap.generation = ?2
               AND gap.kind = 'source.gap' AND gap.source = 'daemon'
               AND source.gap_id = 'host-root-exit:a' || ?1 || ':' || ?2 || ':' || source.source
               AND json_extract(gap.data, '$.gap_id') = source.gap_id
               AND unknown.generation = ?2 AND unknown.kind = 'turn.unknown'
               AND unknown.source = 'daemon'
               AND json_extract(unknown.data, '$.source_event_seq') = gap.seq
               AND t.insertion_seq = (SELECT MAX(latest.insertion_seq) FROM turns latest
                                      WHERE latest.agent = ?1 AND latest.generation = ?2)
             LIMIT 1",
            params![agent, generation],
            |row| row.get(0),
        )
        .optional()
        .map_err(sql_error!())
}

pub(super) type PolicyLoader = dyn Fn() -> Result<ScopeLimits> + Send + Sync;

/// Capacity ownership is disjoint between Agent generations and Task Attempts.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum CapacityIdentity {
    AgentGeneration { agent_id: i64, generation: i64 },
    TaskAttempt(String),
}

const MIGRATION_BATCH_SIZE: i64 = 128;
const RETAINED_PAGE_SIZE: i64 = 128;
pub(super) const RESTART_RETAINED_RESERVATION: &str = "a.observe_only=0
    AND a.state IN ('lost','stopped') AND a.capacity_generation=a.generation";

// Both startup Resume and handoff must see these retained process losses.
macro_rules! restart_loss_reasons {
    () => {
        "'daemon_restart', 'root_exited', 'stream_eof_without_session_terminal',
         'stream_task_failed', 'plugin_owner_closed_without_session_terminal',
         'daemon_force_exit_without_session_terminal'"
    };
}
pub(super) use restart_loss_reasons;

// Bind eligibility and the continuation to the same loss or clean exit.
// Recovery of a terminal source gap can clear active_turn before the loss is
// recorded. In that case use the exact unknown turn bound to that gap.
const RESTART_RESUME_EVENT: &str = concat!(
    r#"
    JOIN events restart ON restart.seq = (
        SELECT e.seq FROM events e
        WHERE e.agent = a.id AND e.generation = a.generation
          AND ((e.kind = 'agent.lost'
                AND json_extract(e.data, '$.reason') IN ("#,
    restart_loss_reasons!(),
    r#"))
            OR (e.kind = 'agent.stopped'
                AND json_extract(e.data, '$.reason') = 'owned_exit_before_restart'))
        ORDER BY e.seq DESC LIMIT 1
    )
    LEFT JOIN events gap_turn ON gap_turn.seq = (
        SELECT unknown.seq FROM source_state source
        JOIN events gap ON gap.seq = source.gap_seq
        JOIN events unknown INDEXED BY events_agent
            ON unknown.agent = source.agent AND unknown.seq > gap.seq AND unknown.seq < restart.seq
        JOIN turns t ON t.agent = unknown.agent AND t.generation = unknown.generation
            AND t.turn_id = json_extract(unknown.data, '$.turn_id')
        WHERE restart.kind = 'agent.lost' AND json_type(restart.data, '$.turn_id') IS NULL
          AND source.agent = a.id AND source.generation = a.generation
          AND source.source = 'stream' AND source.state = 'closed'
          AND gap.agent = a.id AND gap.generation = a.generation
          AND gap.kind = 'source.gap' AND gap.source = 'daemon'
          AND source.gap_id = 'host-root-exit:a' || a.id || ':' || a.generation || ':stream'
          AND json_extract(gap.data, '$.gap_id') = source.gap_id
          AND unknown.generation = a.generation AND t.state = 'unknown'
          AND unknown.kind = 'turn.unknown' AND unknown.source = 'daemon'
          AND json_extract(unknown.data, '$.source_event_seq') = gap.seq
          AND t.insertion_seq = (SELECT MAX(latest.insertion_seq) FROM turns latest
                                 WHERE latest.agent = a.id AND latest.generation = a.generation)
        ORDER BY unknown.seq DESC LIMIT 1
    )
"#
);

const RESTART_INTERRUPTED_WORK: &str = "restart.kind = 'agent.lost'
    AND (json_type(restart.data, '$.turn_id') IS 'text'
         OR gap_turn.seq IS NOT NULL
         OR COALESCE(json_extract(restart.data, '$.previous_state') IN ('busy', 'waiting'), 0))";
// `owned_exit_before_restart` is emitted only after Store proves the prior
// generation was idle. Older live-loss events sometimes omitted previous_state.
// Recover those only from retained idle state and the exact native binding,
// with the same unresolved-work checks as losses carrying previous_state.
const RESTART_CLEAN_IDLE_SESSION: &str = "(
    (restart.kind = 'agent.stopped'
        AND json_extract(restart.data, '$.reason') = 'owned_exit_before_restart')
    OR (restart.kind = 'agent.lost'
        AND (json_extract(restart.data, '$.previous_state') = 'idle'
             OR (json_type(restart.data, '$.previous_state') IS NULL
                 AND (SELECT json_extract(prior.subject, '$.state')
                      FROM events prior INDEXED BY events_agent
                      WHERE prior.agent = a.id AND prior.generation = a.generation
                        AND prior.seq < restart.seq
                        AND prior.seq > (SELECT pruned_through FROM rule_history_coverage WHERE singleton = 1)
                        AND json_type(prior.subject, '$.state') IS 'text'
                      ORDER BY prior.seq DESC LIMIT 1) = 'idle'
                 AND EXISTS (SELECT 1 FROM events ready INDEXED BY events_agent
                             WHERE ready.agent = a.id AND ready.generation = a.generation
                               AND ready.seq < restart.seq AND ready.kind = 'session.ready'
                               AND ready.source = 'stream'
                               AND json_extract(ready.data, '$.native_scope') = a.native_scope
                               AND json_extract(ready.data, '$.native_ref') = a.native_ref)))
        AND json_type(restart.data, '$.turn_id') IS NULL AND gap_turn.seq IS NULL)
)";
const RESTART_UNDELIVERED_INPUT: &str = "json_extract(restart.data, '$.undelivered_input') IS 1";
// A Resume preparation refusal belongs to this startup pass, not future boots.
const STARTUP_RESUME_UNDECIDED: &str = "NOT EXISTS (
    SELECT 1 FROM events blocked INDEXED BY events_diagnose_resume_blocked
    WHERE blocked.agent = a.id AND blocked.generation = a.generation
      AND blocked.kind = 'agent.restart_resume_blocked' AND blocked.seq > ?5
)";
const RESTART_LINKED_LAUNCH_INPUT_VALID: &str = "EXISTS (
    SELECT 1 FROM commands send
    JOIN commands launch ON launch.id = send.parent_command
    WHERE send.id = json_extract(restart.data, '$.undelivered_send_id')
      AND send.id = launch.id || '/send'
      AND launch.verb = 'launch' AND launch.state = 'applied'
      AND launch.target = a.id AND launch.generation = a.generation
      AND send.target = a.id AND send.generation = a.generation
      AND send.verb = 'send' AND send.link_kind = 'send' AND send.ordinal = 0
      AND send.state = 'cancelled'
      AND json_extract(send.outcome, '$.reason') = 'generation_lost'
      AND json_type(send.args, '$.text') = 'text'
      AND NOT EXISTS (SELECT 1 FROM turns t WHERE t.agent = a.id)
)";

const UPDATE_ROSTER: &str = "FROM agents a
    LEFT JOIN workspaces w ON w.agent = a.id AND w.target_generation = a.generation
        AND w.phase = 'removed'
    WHERE a.observe_only=0 AND a.archived=0 AND a.generation>0
    AND json_type(a.profile_snapshot,'$._harness_check') IS NULL
    AND json_extract(a.profile_snapshot,'$._provider_probe') IS NOT 1";

// A handoff or a definitive pre-dispatch refusal visible in Owner Inbox
// leaves no automatic Resume to try.
const RESTART_CHECKOUT_ELIGIBLE: &str = concat!(
    "NOT EXISTS (
    SELECT 1 FROM agent_successors handed WHERE handed.agent = a.id
) AND ",
    coordination::untransferred_resume_lineage_sql!(),
    " AND NOT EXISTS (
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

// Both facts must come from the retained restart event, not a later Store read.
fn restart_resume_base_eligibility() -> String {
    format!(
        r#"
    a.observe_only = 0 AND a.archived = 0
    AND {RESTART_CHECKOUT_ELIGIBLE}
    AND json_extract(a.profile_snapshot, '$._provider_probe') IS NOT 1
    AND json_type(a.profile_snapshot, '$._harness_check') IS NULL
    AND a.state IN ('lost', 'stopped') AND a.active_turn IS NULL
    AND NOT EXISTS (SELECT 1 FROM broken_native_sessions b
                    WHERE b.agent = a.id AND b.generation = a.generation)
    AND (({interrupted_work}) OR ({clean_idle_session}) OR ({undelivered_input}))
    AND a.capacity_generation IS NULL
    AND a.harness IN (SELECT value FROM json_each(?3))
    AND TRIM(COALESCE(a.native_scope, '')) <> ''
    AND TRIM(COALESCE(a.native_ref, '')) <> ''
    AND (EXISTS (
        SELECT 1 FROM events custody_event INDEXED BY events_generation_custody
        WHERE custody_event.agent = a.id
          AND custody_event.generation = a.generation
          AND custody_event.kind = 'capacity.released'
          AND json_extract(custody_event.data, '$.reason') IN (
              'restart_custody_closed', 'owned_control_exit', 'owned_exit_os_closed'
          )
          AND json_extract(custody_event.data, '$.orphan_possible') = 0
    ) OR (
        {windows_owned_exit}
        AND EXISTS (SELECT 1 FROM owned_exits owned
                    WHERE owned.agent = a.id AND owned.generation = a.generation)
        AND NOT EXISTS (
            SELECT 1 FROM events released INDEXED BY events_generation_custody
            WHERE released.agent = a.id AND released.generation = a.generation
              AND released.kind = 'capacity.released'
        )
    )
    )
    AND NOT EXISTS (
        SELECT 1 FROM commands c
        WHERE c.target = a.id AND c.generation = a.generation
          AND (c.state IN ('dispatched', 'unknown')
               OR (c.state IN ('accepted','queued')
                   AND NOT EXISTS (SELECT 1 FROM restart_deferred_sends d WHERE d.command_id=c.id))
               OR (c.verb = 'stop' AND c.principal = 'owner' AND c.state = 'applied')
               OR (c.verb = 'stop' AND c.state = 'cancelled'
                   AND json_extract(c.outcome, '$.reason') = 'generation_lost'))
    )
    AND NOT EXISTS (
        SELECT 1 FROM events stopped
        WHERE stopped.agent = a.id AND stopped.generation = a.generation
          AND stopped.kind = 'agent.stopped' AND stopped.seq > restart.seq
          AND json_type(stopped.data, '$.command_id') = 'text'
    )
    AND NOT EXISTS (
        SELECT 1 FROM turns t
        WHERE t.agent = a.id AND t.generation = a.generation
          AND (t.state = 'running'
               OR (t.state = 'unknown' AND t.turn_id IS NOT COALESCE(
                   json_extract(restart.data, '$.turn_id'), json_extract(gap_turn.data, '$.turn_id'))))
    )
    -- A stale approval belonged to the old native turn. Only a still-pending
    -- request fences restart Resume; command and owned-exit fences remain.
    AND NOT EXISTS (
        SELECT 1 FROM pending_requests r
        WHERE r.agent = a.id AND r.state = 'pending'
    )
 "#,
        interrupted_work = RESTART_INTERRUPTED_WORK,
        clean_idle_session = RESTART_CLEAN_IDLE_SESSION,
        undelivered_input = RESTART_UNDELIVERED_INPUT,
        // Legacy Windows owned Jobs provide exact exit independently of whether
        // a capacity release event was emitted. Admission still checks OS/source
        // closure and the recorded family. Honor any explicit degraded release.
        windows_owned_exit = cfg!(windows),
    )
}

// Closing historical checker custody can reopen the native session. The
// burned key still fences the Goal itself in advance_resume_tx.
fn restart_goal_blocker_predicate() -> String {
    format!(
        r#"(g.state = 'running'
               OR (g.state = 'unknown' AND NOT (
                   ({RESTART_CLEAN_IDLE_SESSION}) IS TRUE
                   AND g.generation < a.generation AND g.custody_closed = 1
                   AND EXISTS (
                       SELECT 1 FROM events checker
                       WHERE checker.agent = g.agent AND checker.generation = g.generation
                         AND checker.source = 'daemon' AND checker.ts = g.updated_at
                         AND (checker.kind = 'goal.check_custody_closed'
                           OR (checker.kind = 'goal.check_custody_asserted'
                               AND json_extract(checker.data, '$.principal') = 'owner'))
                         AND json_extract(checker.data, '$.mode') = g.mode
                         AND json_extract(checker.data, '$.revision') = g.revision
                         AND json_extract(checker.data, '$.round_key') =
                             (g.round_key_kind || ':' || g.round_key)
                   )
               )))"#
    )
}

fn restart_resume_eligibility() -> String {
    format!(
        "{} AND NOT EXISTS (
             SELECT 1 FROM goal_markers g WHERE g.agent = a.id AND {}
         )",
        restart_resume_base_eligibility(),
        restart_goal_blocker_predicate(),
    )
}

#[derive(Clone, Copy)]
pub(super) struct StartupRecovery {
    pub through: i64,
    resume: bool,
}

/// An exact retained generation that can still Resume keeps priority even
/// between passes. A failed scan or preparation does not establish session loss.
pub(super) fn startup_resume_pending(
    connection: &Connection,
    agent: i64,
    generation: i64,
    startup: Option<StartupRecovery>,
) -> Result<bool> {
    let Some(startup) = startup else {
        return Ok(false);
    };
    let eligibility = restart_resume_eligibility();
    let query = format!(
        "SELECT EXISTS(SELECT 1 FROM agents a {RESTART_RESUME_EVENT}
         WHERE a.id = ?1 AND a.generation = ?2 AND restart.seq <= ?5
           AND (NOT ?4 OR ({eligibility} AND {STARTUP_RESUME_UNDECIDED}
               AND (json_type(restart.data, '$.undelivered_send_id') IS NULL
                    OR ({RESTART_LINKED_LAUNCH_INPUT_VALID})))))"
    );
    let pending: bool = connection
        .query_row(
            &query,
            params![
                agent,
                generation,
                encode_json(&core::api::SUPPORTED_HARNESSES)?,
                startup.resume,
                startup.through
            ],
            |row| row.get(0),
        )
        .map_err(sql_error!())?;
    Ok(pending
        && (!startup.resume || has_owned_exit_and_reader_drain_tx(connection, agent, generation)?))
}

pub(super) fn owner_stop_fences_restart_resume_tx(
    tx: &Connection,
    agent: i64,
    generation: i64,
) -> Result<bool> {
    tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM commands
         WHERE target = ?1 AND generation = ?2 AND verb = 'stop' AND principal = 'owner'
           AND state IN ('accepted', 'queued', 'dispatched', 'unknown', 'applied'))",
        params![agent, generation],
        |row| row.get(0),
    )
    .map_err(sql_error!())
}

pub(super) fn restart_resume_blocked_on(
    connection: &Connection,
    agent: i64,
    generation: i64,
    after: i64,
) -> Result<Option<Value>> {
    let data = connection
        .query_row(
            "SELECT data FROM events INDEXED BY events_diagnose_resume_blocked
             WHERE agent = ?1 AND generation = ?2 AND kind = 'agent.restart_resume_blocked'
               AND seq > ?3 ORDER BY seq DESC LIMIT 1",
            params![agent, generation, after],
            |row| row.get::<_, String>(0),
        )
        .optional()
        .map_err(sql_error!())?;
    data.as_deref().map(decode_json).transpose()
}

/// Check in the admission transaction, after the parent batch has settled.
/// Filtering the page itself would skip children across cursor boundaries
/// before their parents can leave the terminal generation. A child deferred
/// solely by ancestors still eligible in this startup pass whose latest
/// restart intent was definitively rejected by a Provider Hold has retryable
/// coverage. A newer refusal or any other ancestor fence leaves the scan
/// incomplete.
fn restart_ancestor_fence_code_tx(
    connection: &Connection,
    agent: i64,
    startup_through: Option<i64>,
) -> Result<Option<ErrorCode>> {
    let query = format!(
        "WITH RECURSIVE ancestors(id, parent) AS (
             SELECT p.id, p.parent FROM agents child JOIN agents p ON p.id = child.parent
             WHERE child.id = ?1
             UNION ALL
             SELECT p.id, p.parent FROM ancestors child JOIN agents p ON p.id = child.parent
         ), eligible(id, generation) AS (
             SELECT a.id, a.generation FROM ancestors p JOIN agents a ON a.id = p.id
             {RESTART_RESUME_EVENT}
             WHERE {eligibility}
               AND (?4 IS NULL OR (restart.seq <= ?5 AND {STARTUP_RESUME_UNDECIDED}))
         ), blocked(id, generation) AS (
             SELECT a.id, a.generation FROM ancestors p JOIN agents a ON a.id = p.id
             {RESTART_RESUME_EVENT}
             WHERE a.state IN ('lost', 'stopped') AND a.archived = 0
                 AND (({RESTART_INTERRUPTED_WORK}) OR ({RESTART_CLEAN_IDLE_SESSION})
                      OR ({RESTART_UNDELIVERED_INPUT}))
             UNION
             SELECT a.id, a.generation FROM ancestors p JOIN agents a ON a.id = p.id
             JOIN commands c ON c.target = a.id AND c.generation = a.generation
             JOIN restart_resume_intents r ON r.command_id = c.id
             WHERE a.archived = 0
                 AND c.state IN ('accepted', 'queued', 'dispatched', 'unknown', 'failed', 'rejected')
         )
         SELECT EXISTS (SELECT 1 FROM blocked),
                NOT EXISTS (
                    SELECT 1 FROM blocked b
                    WHERE NOT EXISTS (
                        SELECT 1 FROM eligible e
                        WHERE e.id = b.id AND e.generation = b.generation
                    )
                    OR NOT EXISTS (
                        SELECT 1 FROM commands c
                        JOIN restart_resume_intents r ON r.command_id = c.id
                        WHERE c.target = b.id AND c.generation = b.generation
                          AND c.id = (
                              SELECT latest.id FROM commands latest
                              JOIN restart_resume_intents intent ON intent.command_id = latest.id
                              WHERE latest.target = b.id AND latest.generation = b.generation
                              ORDER BY latest.created_at DESC, latest.rowid DESC LIMIT 1
                          )
                          AND c.verb = 'resume' AND c.principal = 'owner'
                          AND c.state = 'rejected'
                          AND COALESCE(json_extract(c.outcome, '$.code'),
                                       json_extract(c.outcome, '$.reason')) IS 'provider_held'
                          AND json_extract(c.outcome, '$.native_dispatched') IS NOT 1
                    )
         )",
        eligibility = restart_resume_base_eligibility(),
    );
    let (blocked, held_only): (bool, bool) = connection
        .query_row(
            &query,
            params![
                agent,
                Option::<i64>::None,
                encode_json(&json!(core::api::SUPPORTED_HARNESSES))?,
                startup_through,
                startup_through
            ],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .map_err(sql_error!())?;
    Ok(if !blocked {
        None
    } else if held_only {
        Some(ErrorCode::ProviderHeld)
    } else {
        Some(ErrorCode::Busy)
    })
}

pub(super) fn restart_ancestor_fences_resume_tx(
    connection: &Connection,
    agent: i64,
) -> Result<bool> {
    Ok(restart_ancestor_fence_code_tx(connection, agent, None)?.is_some())
}

pub(super) fn require_restart_resume_candidate_tx(
    connection: &Connection,
    agent: &str,
    generation: i64,
    resume_text: Option<&str>,
    startup_through: Option<i64>,
) -> Result<()> {
    let agent_num = parse_agent_id(agent)?;
    let eligibility = restart_resume_eligibility();
    let query = format!(
        "SELECT EXISTS(SELECT 1 FROM agents a {RESTART_RESUME_EVENT}
         WHERE a.id = ?1 AND a.generation = ?2 AND {eligibility}
           AND (?4 IS NULL OR (restart.seq <= ?5 AND {STARTUP_RESUME_UNDECIDED})))"
    );
    let candidate: bool = connection
        .query_row(
            &query,
            params![
                agent_num,
                generation,
                encode_json(&json!(core::api::SUPPORTED_HARNESSES))?,
                startup_through,
                startup_through
            ],
            |row| row.get(0),
        )
        .map_err(sql_error!())?;
    if !candidate {
        return Err(Error::new(
            ErrorCode::BadState,
            format!(
                "restart Resume eligibility changed before admission. Run swarm why {agent} and review swarm inbox for unsettled work"
            ),
        ));
    }
    if !has_owned_exit_and_reader_drain_tx(connection, agent_num, generation)? {
        return Err(Error::new(
            ErrorCode::BadState,
            format!(
                "the prior process exit or reader drain is unproven. Run swarm why {agent} and swarm processes {agent} to inspect custody"
            ),
        ));
    }
    if let Some(code) = restart_ancestor_fence_code_tx(connection, agent_num, startup_through)? {
        return Err(Error::new(
            code,
            format!("restart Resume for {agent} is waiting for a restart-affected ancestor"),
        ));
    }
    let query = format!(
        "SELECT json_type(restart.data, '$.undelivered_send_id')
         FROM agents a {RESTART_RESUME_EVENT}
         WHERE a.id = ?1 AND a.generation = ?2"
    );
    let captured_id_kind = connection
        .query_row(&query, params![agent_num, generation], |row| {
            row.get::<_, Option<String>>(0)
        })
        .optional()
        .map_err(sql_error!())?
        .flatten();
    match captured_id_kind.as_deref() {
        None => Ok(()),
        Some("text")
            if restart_initial_launch_input(connection, agent_num, generation)?
                .is_some_and(|expected| resume_text == Some(expected.as_str())) =>
        {
            Ok(())
        }
        Some(_) => Err(Error::new(
            ErrorCode::BadState,
            format!(
                "the captured launch input could not be verified. Run swarm why {agent} to review the launch and SEND outcomes before giving fresh input"
            ),
        )),
    }
}

pub(super) fn restart_initial_launch_input(
    connection: &Connection,
    agent: i64,
    generation: i64,
) -> Result<Option<String>> {
    let query = format!(
        "SELECT json_extract(send.args, '$.text')
         FROM agents a {RESTART_RESUME_EVENT}
         JOIN commands send
           ON send.id = json_extract(restart.data, '$.undelivered_send_id')
         WHERE a.id = ?1 AND a.generation = ?2
           AND ({RESTART_LINKED_LAUNCH_INPUT_VALID})"
    );
    connection
        .query_row(&query, params![agent, generation], |row| row.get(0))
        .optional()
        .map_err(sql_error!())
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
    /// current data directory's namespace. None means legacy unnamed custody.
    pub custody_namespace: Option<String>,
    /// Custody-relevant records only: processes not yet proven exited, plugin
    /// leaders, and one exited witness per boot identity.
    pub processes: Vec<RecordedProcess>,
    /// More custody-relevant records existed than one bounded readback holds,
    /// so closure cannot be proven from them and the reservation stays.
    pub processes_truncated: bool,
}

/// One restart candidate, hierarchy position, and any exact initial launch
/// input whose retained command proves it was never dispatched.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RestartResumeCandidate {
    pub agent: String,
    pub generation: i64,
    pub awaiting_custody: bool,
    pub depth: i64,
    pub interrupted: bool,
    pub turn_id: Option<String>,
    pub undelivered_send_id: Option<String>,
    pub undelivered_send_text: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RecordedProcess {
    pub identity: ProcessIdentity,
    pub role: String,
    pub exited: bool,
}

impl Store {
    /// Freeze the startup cohort before the daemon opens IPC to new work.
    pub fn bind_startup_recovery(&mut self, resume: bool) -> Result<()> {
        self.startup_recovery = Some(StartupRecovery {
            through: self.high_water()?,
            resume,
        });
        Ok(())
    }

    /// Look up the exact turn from a physically closed native session.
    pub fn process_loss_turn(
        &self,
        agent: &str,
        generation: i64,
        event_seq: i64,
    ) -> Result<Option<String>> {
        let agent = parse_agent_id(agent)?;
        let turn = self
            .connection
            .query_row(
                "SELECT json_extract(e.data, '$.turn_id') FROM events e
                 JOIN agents a ON a.id=e.agent AND a.generation=e.generation
                 WHERE e.seq=?1 AND e.agent=?2 AND e.generation=?3 AND a.state='lost'
                   AND e.kind='agent.lost' AND json_type(e.data, '$.turn_id')='text'
                   AND json_extract(e.data, '$.reason') IN (?4, ?5, ?6)",
                params![
                    event_seq,
                    agent,
                    generation,
                    PROCESS_LOSS_REASONS[0],
                    PROCESS_LOSS_REASONS[1],
                    PROCESS_LOSS_REASONS[2],
                ],
                |row| row.get(0),
            )
            .optional()
            .map_err(sql_error!())?;
        if turn.is_some()
            && !has_owned_exit_and_reader_drain_tx(&self.connection, agent, generation)?
        {
            return Ok(None);
        }
        Ok(turn)
    }

    /// Reopen only a fully drained, previously live native session. This
    /// read and resume admission use the same serialized Store writer. Every
    /// label of one plugin exit without a session terminal qualifies; the
    /// owned exit and reader drain are proven separately below.
    pub fn process_loss_resume_evidence(
        &self,
        agent: &str,
        generation: i64,
        event_seq: i64,
    ) -> Result<bool> {
        if self
            .startup_recovery
            .is_some_and(|startup| !startup.resume && event_seq <= startup.through)
        {
            return Ok(false);
        }
        let agent = parse_agent_id(agent)?;
        let eligible = self
            .connection
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM events e JOIN agents a ON a.id = e.agent
             WHERE e.seq = ?1 AND e.agent = ?2 AND e.generation = ?3
               AND e.kind = 'agent.lost' AND json_extract(e.data, '$.reason') IN (?4, ?5, ?6)
               AND (json_extract(e.data, '$.previous_state') = 'idle'
                    OR json_type(e.data, '$.turn_id') = 'text')
               AND a.generation = e.generation AND a.state = 'lost'
               AND a.observe_only = 0 AND a.archived = 0 AND a.capacity_generation IS NULL
               AND NOT EXISTS (SELECT 1 FROM agent_successors handed WHERE handed.agent = a.id)
               AND COALESCE(TRIM(a.native_scope), '') <> ''
               AND COALESCE(TRIM(a.native_ref), '') <> ''
               AND json_extract(a.profile_snapshot, '$._provider_probe') IS NOT 1
               AND NOT EXISTS (
                   SELECT 1 FROM commands c WHERE c.target = a.id
                   AND c.generation = e.generation
                   AND (c.state IN ('dispatched', 'unknown')
                        OR (c.state IN ('accepted', 'queued') AND NOT EXISTS (
                           SELECT 1 FROM restart_deferred_sends d WHERE d.command_id = c.id
                             AND d.sealed = 1 AND d.native_ref = a.native_ref
                             AND d.native_scope = a.native_scope))
                        OR (c.verb = 'stop' AND c.principal = 'owner' AND c.state = 'applied')
                        OR (c.verb = 'stop'
                            AND c.state = 'cancelled'
                            AND json_extract(c.outcome, '$.reason') = 'generation_lost'))
               )
               AND NOT EXISTS (
                   SELECT 1 FROM turns t WHERE t.agent = a.id
                   AND t.generation = e.generation
                   AND (t.state = 'running'
                        OR (t.state = 'unknown'
                            AND t.turn_id IS NOT json_extract(e.data, '$.turn_id')))
               )
               AND NOT EXISTS (
                   SELECT 1 FROM pending_requests r WHERE r.agent = a.id
                   AND r.state = 'pending'
               )
               AND NOT EXISTS (
                   SELECT 1 FROM goal_markers g WHERE g.agent = a.id
                   AND g.state IN ('running', 'unknown')
               ))",
                params![
                    event_seq,
                    agent,
                    generation,
                    PROCESS_LOSS_REASONS[0],
                    PROCESS_LOSS_REASONS[1],
                    PROCESS_LOSS_REASONS[2],
                ],
                |row| row.get::<_, bool>(0),
            )
            .map_err(sql_error!())?;
        Ok(eligible && has_owned_exit_and_reader_drain_tx(&self.connection, agent, generation)?)
    }

    /// Read the last automatic-resume refusal for the exact generation,
    /// seeking the partial index so an absent refusal proves nothing over
    /// the Agent's wider journal.
    pub fn restart_resume_blocked(&self, agent: &str, generation: i64) -> Result<Option<Value>> {
        restart_resume_blocked_on(&self.connection, parse_agent_id(agent)?, generation, 0)
    }

    /// Name a Goal fence even when it excludes the Agent before scheduling.
    pub fn restart_goal_custody_blocker(
        &self,
        agent: &str,
        generation: i64,
    ) -> Result<Option<String>> {
        let query = format!(
            "SELECT g.generation, g.mode, g.revision, g.round_key_kind || ':' || g.round_key,
                    g.state
             FROM goal_markers g CROSS JOIN agents a ON a.id = g.agent {RESTART_RESUME_EVENT}
             WHERE g.agent = ?1 AND a.generation = ?2
               AND ({RESTART_CLEAN_IDLE_SESSION}) AND {} AND {}
             ORDER BY g.generation DESC, g.revision DESC, g.round_key DESC LIMIT 1",
            restart_resume_base_eligibility(),
            restart_goal_blocker_predicate(),
        );
        let agent = parse_agent_id(agent)?;
        self.connection
            .query_row(
                &query,
                params![agent, generation, encode_json(&core::api::SUPPORTED_HARNESSES)?],
                |row| {
                    let bound = row.get::<_, i64>(0)?;
                    let mode = row.get::<_, String>(1)?;
                    let revision = row.get::<_, i64>(2)?;
                    let round = row.get::<_, String>(3)?;
                    let state = row.get::<_, String>(4)?;
                    let reason = if state == "running" {
                        "checker round is still marked running"
                    } else if bound >= generation {
                        "burned checker round belongs to the generation being reopened"
                    } else {
                        "exact Goal checker custody closure is unproven"
                    };
                    Ok(format!(
                        "Automatic Resume is fenced by {mode} Goal revision {revision}, generation {bound}, round {round}: {reason}."
                    ))
                },
            )
            .optional()
            .map_err(sql_error!())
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

    pub fn generation_custody_namespace(
        &self,
        agent: &str,
        generation: i64,
    ) -> Result<Option<String>> {
        self.connection
            .query_row(
                "SELECT custody_namespace FROM agents WHERE id = ?1 AND generation = ?2",
                params![parse_agent_id(agent)?, generation],
                |row| row.get(0),
            )
            .optional()
            .map_err(sql_error!())
            .map(Option::flatten)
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

    /// Authoritative owned-exit proof: physical exit plus the plugin host's
    /// drain record. Closed source rows alone are not closure.
    pub fn has_owned_exit_and_reader_drain(&self, agent: &str, generation: i64) -> Result<bool> {
        Ok(self.owned_exit_proof(agent, generation)?.is_complete())
    }

    /// Durable release evidence survives pruning of exited process rows. An
    /// open OS or native source still fences restore for this generation.
    pub fn has_retired_runtime_custody(&self, agent: &str, generation: i64) -> Result<bool> {
        self.ensure_committed_reads()?;
        let agent = parse_agent_id(agent)?;
        if !has_native_source_drain_tx(&self.connection, agent, generation)? {
            return Ok(false);
        }
        let owner = format!("agent:{}#{generation}", format_agent_id(agent));
        self.connection
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM source_state
                      WHERE agent=?1 AND generation=?2 AND source='os' AND state='closed')
                    AND NOT EXISTS(SELECT 1 FROM processes WHERE owner=?3 AND state<>'exited')",
                params![agent, generation, owner],
                |row| row.get(0),
            )
            .map_err(sql_error!())
    }

    /// Bind recorded process exit to this Store's exact local Windows Job.
    /// The caller still has to verify the named Job and close the OS source.
    #[cfg(windows)]
    pub fn exited_agent_job_namespace(
        &self,
        agent: &str,
        generation: i64,
    ) -> Result<Option<String>> {
        let Some(namespace) = self.generation_custody_namespace(agent, generation)? else {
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
        let mut statement = self
            .connection
            .prepare_cached(&format!(
                "SELECT a.id, a.generation, a.custody_namespace FROM agents a
                 WHERE a.id > ?1 AND {RESTART_RETAINED_RESERVATION}
                 ORDER BY a.id LIMIT ?2"
            ))
            .map_err(sql_error!())?;
        let agents = statement
            .query_map(params![after, RETAINED_PAGE_SIZE], |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, Option<String>>(2)?,
                ))
            })
            .map_err(sql_error!())?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(sql_error!())?;
        let mut retained = Vec::with_capacity(agents.len());
        for (agent_num, generation, custody_namespace) in agents {
            let agent = format_agent_id(agent_num);
            let (processes, processes_truncated) =
                self.recorded_custody_processes(&agent, generation)?;
            retained.push(RetainedGeneration {
                agent,
                generation,
                custody_namespace,
                processes,
                processes_truncated,
            });
        }
        Ok(retained)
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

    /// A pending generation reserves its hierarchy position during the first
    /// scan. It needs a fresh eligibility read after its custody probe.
    pub fn restart_resume_after_custody(&self, candidate: &RestartResumeCandidate) -> Result<bool> {
        startup_resume_pending(
            &self.connection,
            parse_agent_id(&candidate.agent)?,
            candidate.generation,
            self.startup_recovery.filter(|startup| startup.resume),
        )
    }

    /// Page in hierarchy order. Only the admission transaction can authorize Resume.
    pub fn restart_resume_candidates(
        &self,
        after: Option<&RestartResumeCandidate>,
        notify_process_loss: bool,
        include_pending: bool,
    ) -> Result<Vec<RestartResumeCandidate>> {
        let Some(startup) = self.startup_recovery.filter(|startup| startup.resume) else {
            return Ok(Vec::new());
        };
        let (depth, after_id) = match after {
            Some(candidate) => (candidate.depth, parse_agent_id(&candidate.agent)?),
            None => (0, 0),
        };
        let interrupted_work = RESTART_INTERRUPTED_WORK;
        let eligibility = restart_resume_eligibility();
        let linked_launch_input_valid = RESTART_LINKED_LAUNCH_INPUT_VALID;
        // When loss delivery is enabled it owns the interrupted process-loss
        // cohort on startup as well, so Resume cannot precede the notice.
        let query = format!(
            "SELECT a.id, a.generation, a.depth,
                    ({interrupted_work}),
                    COALESCE(json_extract(restart.data, '$.turn_id'), json_extract(gap_turn.data, '$.turn_id')),
                    json_extract(restart.data, '$.undelivered_send_id'),
                    (SELECT json_extract(send.args, '$.text') FROM commands send
                     WHERE send.id = json_extract(restart.data, '$.undelivered_send_id')),
                    a.capacity_generation IS NOT NULL
             FROM agents a {RESTART_RESUME_EVENT}
             WHERE (a.depth, a.id) > (?1, ?2)
               AND (({eligibility}) OR (?10 AND {RESTART_RETAINED_RESERVATION}))
               AND restart.seq <= ?5 AND {STARTUP_RESUME_UNDECIDED}
               AND NOT (?6 AND restart.kind = 'agent.lost'
                   AND json_type(restart.data, '$.turn_id') IS 'text'
                   AND COALESCE(json_extract(restart.data, '$.reason') IN (?7, ?8, ?9), 0))
               AND (json_type(restart.data, '$.undelivered_send_id') IS NULL
                    OR ({linked_launch_input_valid}))
             ORDER BY a.depth, a.id LIMIT ?4"
        );
        let mut statement = self.connection.prepare(&query).map_err(sql_error!())?;
        let rows = statement
            .query_map(
                params![
                    depth,
                    after_id,
                    encode_json(&core::api::SUPPORTED_HARNESSES)?,
                    RETAINED_PAGE_SIZE,
                    startup.through,
                    notify_process_loss,
                    PROCESS_LOSS_REASONS[0],
                    PROCESS_LOSS_REASONS[1],
                    PROCESS_LOSS_REASONS[2],
                    include_pending,
                ],
                |row| {
                    Ok(RestartResumeCandidate {
                        agent: format_agent_id(row.get(0)?),
                        generation: row.get(1)?,
                        awaiting_custody: row.get(7)?,
                        depth: row.get(2)?,
                        interrupted: row.get(3)?,
                        turn_id: row.get(4)?,
                        undelivered_send_id: row.get(5)?,
                        undelivered_send_text: row.get(6)?,
                    })
                },
            )
            .map_err(sql_error!())?;
        rows.collect::<rusqlite::Result<Vec<_>>>()
            .map_err(sql_error!())
    }

    /// Whether any managed Agent turn or Task attempt is in flight, including
    /// a dispatched turn-starting command whose turn is not yet observed, an
    /// unknown turn of a live generation, and an unresolved send whose
    /// turn has not been associated. Reads only indexed Agent state, open
    /// commands, unknown turns and Task attempt status.
    pub fn has_active_work(&self) -> Result<bool> {
        self.connection
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM agents
                               WHERE state IN ('starting', 'busy', 'waiting')
                                 AND observe_only = 0 AND generation > 0)
                     OR EXISTS(SELECT 1 FROM commands
                               WHERE state IN ('accepted', 'queued', 'dispatched', 'unknown')
                                 AND state = 'dispatched'
                                 AND verb IN ('launch', 'resume', 'send', 'compact'))
                     OR EXISTS(SELECT 1 FROM turns t
                               JOIN agents a ON a.id = t.agent AND a.generation = t.generation
                               WHERE t.state = 'unknown'
                                 AND a.state IN ('starting', 'idle', 'busy', 'waiting')
                                 AND a.observe_only = 0)
                     OR EXISTS(SELECT 1 FROM agents a
                               JOIN commands c ON c.target = a.id AND c.generation = a.generation
                               WHERE a.state = 'idle' AND a.observe_only = 0
                                 AND c.state IN ('accepted', 'queued', 'dispatched', 'unknown')
                                 AND c.state = 'unknown' AND c.verb = 'send' AND c.turn_id IS NULL)
                     OR EXISTS(SELECT 1 FROM task_attempts
                               WHERE status IN ('starting', 'running', 'stopping'))",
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

    /// Project the drain snapshot without materializing historical Agents.
    /// Removal takes precedence over terminal state. Keep a separate bound
    /// per reason so a large terminal history cannot hide a removed checkout.
    pub fn update_readiness_exclusions(&self) -> Result<Value> {
        let sql = format!(
            "SELECT a.id, a.generation, w.agent IS NOT NULL {UPDATE_ROSTER}
               AND (a.state IN ('stopped','failed','lost') OR w.agent IS NOT NULL)
             ORDER BY a.id DESC"
        );
        let mut statement = self.connection.prepare(&sql).map_err(sql_error!())?;
        let mut rows = statement.query([]).map_err(sql_error!())?;
        let mut terminal = (0usize, Vec::new());
        let mut removed = (0usize, Vec::new());
        while let Some(row) = rows.next().map_err(sql_error!())? {
            let (count, examples) = if row.get::<_, bool>(2).map_err(sql_error!())? {
                &mut removed
            } else {
                &mut terminal
            };
            *count += 1;
            if examples.len() < core::api::UPDATE_HEALTH_MAX_SUBJECTS {
                let agent = format_agent_id(row.get(0).map_err(sql_error!())?);
                let generation: i64 = row.get(1).map_err(sql_error!())?;
                examples.push(json!({"agent": agent, "generation": generation}));
            }
        }
        Ok(json!({
            "terminal": {"count": terminal.0, "examples": terminal.1},
            "workspace_removed": {"count": removed.0, "examples": removed.1},
        }))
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
        self.ensure_writer_healthy()?;
        let result = (|| {
            let agent_num = parse_agent_id(agent)?;
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            let current = load_agent_by_num(&tx, agent_num)?.ok_or_else(|| {
                Error::new(ErrorCode::NotFound, "restart capacity Agent was not found")
            })?;
            observer::require_controlled(&current)?;
            if !matches!(current.state, AgentState::Lost | AgentState::Stopped)
                || current.generation != generation
                || reservation_generation_tx(&tx, agent_num)? != Some(generation)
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
            let processes = processes::close_restart_custody_processes(
                &tx,
                processes::OwnerProcessExit { owner: &owner, now },
            )
            .map_err(sql_error!())?;
            source_state::close_os(&tx, now, agent_num, generation).map_err(sql_error!())?;
            let mut events = Vec::new();
            if release_proven_generation_tx(&tx, agent_num, generation)? {
                coordination::sync_owner_wait_tx(
                    &tx,
                    &format!("runtime-adoption:agent:{agent}:{generation}"),
                    None,
                    now,
                )?;
                let custody = if orphan_possible { "degraded" } else { "exact" };
                events.push(insert_daemon_event(
                    &tx,
                    now,
                    "capacity.released",
                    "source",
                    Some(agent_num),
                    Some(generation),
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
                git::close_ended_git_source_tx(&tx, agent_num, generation, now, &mut events)?;
                switch::settle_restart_checkout_tx(&tx, agent_num, generation, now, &mut events)?;
            }
            commit_transaction(tx, &self.write_faulted).map(|()| events)
        })();
        self.fault_on_persistence_error(&result);
        result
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
        self.ensure_writer_healthy()?;
        let result = (|| {
            let agent_num = parse_agent_id(agent)?;
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            if reservation_generation_tx(&tx, agent_num)? != Some(generation) {
                return Ok(Vec::new());
            }
            let event = insert_daemon_event(
                &tx,
                now,
                "capacity.retained",
                "source",
                Some(agent_num),
                Some(generation),
                json!({"reason": "restart_custody_unproven", "missing": missing}),
            )?;
            commit_transaction(tx, &self.write_faulted).map(|()| vec![event])
        })();
        self.fault_on_persistence_error(&result);
        result
    }
}

/// `since_seq` marks where named custody begins: generations started before
/// this migration ran under unnamed custody that a later daemon cannot find.
pub(super) fn create_store_identity_tx(tx: &Transaction<'_>) -> Result<()> {
    tx.execute_batch(
        "CREATE TABLE store_identity (
             singleton INTEGER PRIMARY KEY CHECK(singleton = 1),
             id TEXT NOT NULL,
             since_seq INTEGER NOT NULL
         );",
    )
    .map_err(sql_error!())?;
    tx.execute(
        "INSERT INTO store_identity(singleton, id, since_seq)
         VALUES (1, ?1, COALESCE(
             (SELECT seq FROM sqlite_sequence WHERE name = 'events'), 0))",
        [Ulid::generate().to_string()],
    )
    .map_err(sql_error!())?;
    Ok(())
}

pub(super) fn scopes(agent: &Agent) -> Result<Vec<CapacityScope>> {
    let mut scopes: Vec<CapacityScope> = match agent.profile_snapshot.get("capacity_scopes") {
        None => Vec::new(),
        Some(value) => serde_json::from_value(value.clone())
            .map_err(|_| Error::new(ErrorCode::Invalid, "frozen capacity scopes are malformed"))?,
    };
    let profile_scope = format!("profile:{}", agent.profile);
    if !scopes.iter().any(|scope| scope.scope == profile_scope) {
        scopes.push(CapacityScope {
            scope: profile_scope.clone(),
            max_live: None,
        });
    }

    // Cross-harness children keep both their own account/proxy scopes and
    // inherited shared bounds. Distinct scopes of one kind are legitimate;
    // duplicate scope identities and another profile's scope are not.
    let mut seen = HashSet::new();
    for scope in &scopes {
        scope.validate()?;
        let kind = scope
            .scope
            .split_once(':')
            .map(|(kind, _)| kind)
            .unwrap_or("");
        if !seen.insert(&scope.scope) || kind == "profile" && scope.scope != profile_scope {
            return Err(Error::new(
                ErrorCode::Invalid,
                "capacity scopes do not match the frozen profile",
            ));
        }
    }
    Ok(scopes)
}

pub(super) fn reserve_tx(
    tx: &Transaction<'_>,
    agent: &Agent,
    generation: i64,
    policy: Option<&PolicyLoader>,
    interactive_owner_launch: bool,
    replacement: Option<(i64, i64)>,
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

    // The switch's checkout fence grants this credit only to its own linked
    // launch. Retain the source reservation until its custody actually exits.
    let replacement = reserved_replacement(tx, replacement)?;
    let replaced_id = replacement.map(|(source, _)| source);
    let original = definitions::frozen_binding(agent)?;
    require_account_room(
        tx,
        &binding.account_id,
        &routes.account[&binding.account_id],
        Some(&CapacityIdentity::AgentGeneration {
            agent_id: id,
            generation,
        }),
        [],
        interactive_owner_launch,
        replacement,
    )?;
    require_free(tx, agent, id, replaced_id)?;
    if let Some(load) = policy {
        let limits = load()?;
        let scope = CapacityScope::global_scope();
        if let Some(limit) = limits.global {
            require_scope_free(
                &scope,
                limit,
                capacity_scope_usage_excluding(tx, &scope, replaced_id)?,
            )?;
        }
        if let Some(limits) = limits.projects.get(&agent.project) {
            if let Some(limit) = limits.project {
                let scope = CapacityScope::project_scope(&agent.project);
                require_scope_free(
                    &scope,
                    limit,
                    capacity_scope_usage_excluding(tx, &scope, replaced_id)?,
                )?;
            }
            if let Some(limit) = launch_queue::effective_manager_limit(tx, &agent.project, limits)?
            {
                let (usage, member) =
                    assignment_usage(tx, &agent.project, Some((id, generation)), replaced_id)?;
                if member {
                    let scope = CapacityScope::manager_assignment_scope(&agent.project);
                    let paused = launch_queue::manager_paused(tx, &agent.project)?;
                    require_scope_free(&scope, limit, usage).map_err(|mut error| {
                        if paused {
                            error.message.push_str(
                                "; the current manager paused new admissions (project budget --resume lifts it)",
                            );
                        } else if limits.manager_min_live.is_some()
                            && limits
                                .manager_assignment
                                .is_some_and(|ceiling| limit < ceiling)
                        {
                            error
                                .message
                                .push_str("; current manager can change the delegated limit");
                        }
                        error
                    })?;
                }
            }
        }
    }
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

fn reserved_replacement(
    conn: &Connection,
    replacement: Option<(i64, i64)>,
) -> Result<Option<(i64, i64)>> {
    if let Some((source, generation)) = replacement
        && reservation_generation_tx(conn, source)? == Some(generation)
    {
        return Ok(replacement);
    }
    Ok(None)
}

/// The union keeps the same Agent generation in one slot as its reservation
/// becomes a live process. The owner key remains occupied if custody is unknown.
pub(super) fn require_account_room(
    conn: &Connection,
    account: &str,
    limits: &AccountDefinition,
    requested: Option<&CapacityIdentity>,
    task_occupancy: impl IntoIterator<Item = CapacityIdentity>,
    interactive_owner_launch: bool,
    replacement: Option<(i64, i64)>,
) -> Result<()> {
    let mut statement = conn
        .prepare(
            "SELECT id, capacity_generation FROM agents
         WHERE routing_account = ?1 AND capacity_generation IS NOT NULL
         UNION
         SELECT a.id, CAST(substr(p.owner, length('agent:a' || a.id || '#') + 1) AS INTEGER)
         FROM agents a JOIN processes p ON p.owner GLOB 'agent:a' || a.id || '#*'
         WHERE a.routing_account = ?1 AND p.state IN ('running', 'unknown')",
        )
        .map_err(sql_error!())?;
    let mut occupied = statement
        .query_map([account], |row| {
            Ok(CapacityIdentity::AgentGeneration {
                agent_id: row.get(0)?,
                generation: row.get(1)?,
            })
        })
        .map_err(sql_error!())?
        .collect::<rusqlite::Result<HashSet<_>>>()
        .map_err(sql_error!())?;
    let mut task_statement = conn
        .prepare(
            "SELECT attempt_id FROM task_attempts
         WHERE json_extract(route_binding_json,'$.account_id')=?1
           AND status IN ('starting','running','stopping','lost')
           AND NOT (budget_charge='released' AND native_work='confirmed_absent')",
        )
        .map_err(sql_error!())?;
    occupied.extend(
        task_statement
            .query_map([account], |row| {
                Ok(CapacityIdentity::TaskAttempt(row.get(0)?))
            })
            .map_err(sql_error!())?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(sql_error!())?,
    );
    // Callers may supply a same-transaction Task reservation not yet present
    // in task_attempts. It uses the same Attempt identity and unions with any
    // already committed slot.
    occupied.extend(task_occupancy);
    if let Some((agent_id, generation)) = replacement {
        occupied.remove(&CapacityIdentity::AgentGeneration {
            agent_id,
            generation,
        });
    }
    let allowance = if interactive_owner_launch {
        limits.max_live
    } else {
        limits.max_live - limits.reserve
    };
    if requested.is_some_and(|owner| occupied.contains(owner))
        || (occupied.len() as u64) < allowance
    {
        return Ok(());
    }
    Err(core::AdmissionRefusal::Capacity.error(format!(
        "configured capacity bound account:{account} max_live={allowance} is reserved; Owner can edit the Account with routes.edit"
    )))
}

pub(super) fn migrate_account_bindings_tx(
    tx: &Transaction<'_>,
    routes: &RoutesDefinition,
) -> Result<()> {
    let mut select = tx
        .prepare("SELECT id FROM agents WHERE observe_only = 0 AND routing_account IS NULL")
        .map_err(sql_error!())?;
    let records = select
        .query_map([], |row| row.get(0))
        .map_err(sql_error!())?
        .collect::<rusqlite::Result<Vec<i64>>>()
        .map_err(sql_error!())?;
    for id in records {
        let Some(agent) = load_agent_by_num(tx, id)? else {
            continue;
        };
        match definitions::resolve_route(tx, 1, routes, &agent) {
            Ok(binding) => bind_agent_account_tx(tx, id, &binding)?,
            Err(error) if error.code == ErrorCode::ProfileError => {
                if let Some(account) = agent.profile_snapshot["account"].as_str() {
                    set_legacy_routing_account(
                        tx,
                        &definitions::legacy_account(routes, &agent.harness, account),
                        id,
                    )
                    .map_err(sql_error!())?;
                }
            }
            Err(error) => return Err(error),
        }
    }
    Ok(())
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

/// Whether `agent` occupies any scope in `blocked_scopes` under the current
/// capacity policy, used by the fair launch arbiter so a later project in the
/// same pass cannot claim a shared scope freed while an earlier project was blocked.
pub(super) fn agent_uses_any_scope_tx(
    tx: &Transaction<'_>,
    agent: &Agent,
    generation: i64,
    policy: Option<&PolicyLoader>,
    blocked_scopes: &std::collections::HashSet<String>,
) -> Result<bool> {
    if blocked_scopes.is_empty() || agent.observe_only {
        return Ok(false);
    }
    let id = parse_agent_id(&agent.id)?;
    if let Some(binding) = definitions::frozen_binding(agent)?
        && blocked_scopes.contains(&format!("account:{}", binding.account_id))
    {
        return Ok(true);
    }
    for scope in scopes(agent)? {
        if scope.max_live.is_some()
            && scope.scope.starts_with("proxy:")
            && blocked_scopes.contains(&scope.scope)
        {
            return Ok(true);
        }
    }
    if let Some(load) = policy {
        let limits = load()?;
        if limits.global.is_some() && blocked_scopes.contains(&CapacityScope::global_scope()) {
            return Ok(true);
        }
        if let Some(project_limits) = limits.projects.get(&agent.project) {
            if project_limits.project.is_some()
                && blocked_scopes.contains(&CapacityScope::project_scope(&agent.project))
            {
                return Ok(true);
            }
            if launch_queue::effective_manager_limit(tx, &agent.project, project_limits)?.is_some()
                && blocked_scopes.contains(&CapacityScope::manager_assignment_scope(&agent.project))
                && assignment_usage(tx, &agent.project, Some((id, generation)), None)?.1
            {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

pub(super) fn reject_if_uses_blocked_scope_tx(
    tx: &Transaction<'_>,
    target: Option<&str>,
    policy: Option<&PolicyLoader>,
    blocked_scopes: &std::collections::HashSet<String>,
) -> Result<()> {
    if blocked_scopes.is_empty() {
        return Ok(());
    }
    let Some(target) = target else {
        return Ok(());
    };
    let agent = load_agent_by_num(tx, parse_agent_id(target)?)?.ok_or_else(|| {
        Error::new(
            ErrorCode::Internal,
            "admitted queued launch Agent disappeared",
        )
    })?;
    if agent_uses_any_scope_tx(tx, &agent, 1, policy, blocked_scopes)? {
        return Err(Error::new(
            ErrorCode::ArbitrationRetry,
            "blocked capacity scope became available during arbitration pass",
        ));
    }
    Ok(())
}

/// Reservations belonging to the current assignment, including the staged
/// successor's slot during transfer. Managed launch and resume can reserve
/// before dispatch installs the new generation. The candidate is evaluated by
/// the same predicate as the retained reservations.
fn assignment_usage(
    conn: &Connection,
    project: &str,
    candidate: Option<(i64, i64)>,
    replaced: Option<i64>,
) -> Result<(usize, bool)> {
    let (candidate_id, candidate_generation) = candidate.unwrap_or((0, 0));
    conn.query_row(
        "WITH members AS (
             SELECT a.id, p.manager, p.manager_generation, m.generation AS current_generation,
                    CASE WHEN a.id = ?2 THEN ?3 ELSE a.capacity_generation END AS reserved
             FROM project_assignments p
             JOIN agents m ON m.id = p.manager AND m.project = p.project
             LEFT JOIN project_transfers transfer ON transfer.project = p.project
             LEFT JOIN commands successor ON successor.id = transfer.launch_command
             JOIN agents a ON a.project = p.project
                 AND (a.root = p.manager OR a.id = successor.target)
             WHERE p.project = ?1 AND (
                 m.generation = p.manager_generation OR
                 (m.generation = 0 AND p.manager_generation = 1 AND p.start_command IS NOT NULL)
             )
         )
         SELECT COUNT(*) FILTER (WHERE id <> ?2), COUNT(*) FILTER (WHERE id = ?2) > 0
         FROM members WHERE id <> ?4 AND reserved IS NOT NULL AND (
             id <> manager OR reserved = manager_generation OR
             (current_generation = manager_generation AND reserved - 1 = manager_generation)
         )",
        params![
            project,
            candidate_id,
            candidate_generation,
            replaced.unwrap_or(0)
        ],
        |row| Ok((row.get::<_, i64>(0)? as usize, row.get(1)?)),
    )
    .map_err(sql_error!())
}

pub(super) fn capacity_scope_usage(conn: &Connection, scope: &str) -> Result<usize> {
    capacity_scope_usage_excluding(conn, scope, None)
}

fn capacity_scope_usage_excluding(
    conn: &Connection,
    scope: &str,
    replaced: Option<i64>,
) -> Result<usize> {
    let replaced_id = replaced.unwrap_or(0);
    if scope == "global:swarm" {
        return conn
            .query_row(
                "SELECT COUNT(*) FROM (
                     SELECT 'agent:'||id||'#'||capacity_generation AS owner
                       FROM agents WHERE capacity_generation IS NOT NULL AND id <> ?1
                     UNION
                     SELECT 'task:'||attempt_id FROM task_attempts
                      WHERE status IN ('starting','running','stopping','lost')
                        AND NOT (budget_charge='released' AND native_work='confirmed_absent')
                 )",
                [replaced_id],
                |row| Ok(row.get::<_, i64>(0)? as usize),
            )
            .map_err(sql_error!());
    }
    if let Some(project) = scope.strip_prefix("project:") {
        return conn
            .query_row(
                "SELECT COUNT(*) FROM (
                     SELECT 'agent:'||id||'#'||capacity_generation AS owner FROM agents
                      WHERE project = ?1 AND capacity_generation IS NOT NULL AND id <> ?2
                     UNION
                     SELECT 'task:'||a.attempt_id FROM task_attempts a JOIN tasks t ON t.id=a.task_id
                      WHERE t.project_id = ?1
                        AND a.status IN ('starting','running','stopping','lost')
                        AND NOT (a.budget_charge='released' AND a.native_work='confirmed_absent')
                 )",
                params![project, replaced_id],
                |row| Ok(row.get::<_, i64>(0)? as usize),
            )
            .map_err(sql_error!());
    }
    if let Some(project) = scope.strip_prefix("manager_assignment:") {
        return Ok(assignment_usage(conn, project, None, replaced)?.0);
    }
    Err(Error::new(
        ErrorCode::Internal,
        "invalid daemon capacity scope",
    ))
}

fn frozen_scope_usage(
    conn: &Connection,
    id: i64,
    scope: &str,
    replaced: Option<i64>,
) -> Result<usize> {
    conn.query_row(
        "SELECT COUNT(*) FROM agents a
         WHERE a.capacity_generation IS NOT NULL AND a.id NOT IN (?1, ?3)
           AND (?2 = 'profile:' || a.profile OR EXISTS (
               SELECT 1 FROM json_each(a.profile_snapshot, '$.capacity_scopes') s
               WHERE CASE WHEN s.type = 'object'
                          THEN json_extract(s.value, '$.scope') END = ?2
           ))",
        params![id, scope, replaced.unwrap_or(0)],
        |row| Ok(row.get::<_, i64>(0)? as usize),
    )
    .map_err(sql_error!())
}

fn require_free(conn: &Connection, agent: &Agent, id: i64, replaced: Option<i64>) -> Result<()> {
    for scope in scopes(agent)? {
        if let Some(max_live) = scope.max_live
            && !CapacityScope::is_daemon_owned(&scope.scope)
            && scope.scope.starts_with("proxy:")
        {
            let usage = frozen_scope_usage(conn, id, &scope.scope, replaced)?;
            require_scope_free(&scope.scope, max_live, usage)?;
        }
    }
    Ok(())
}

pub(super) fn require_assignment_fits(
    tx: &Transaction<'_>,
    project: &str,
    policy: Option<&PolicyLoader>,
) -> Result<()> {
    if let Some(load) = policy
        && let Some(limit) = load()?
            .projects
            .get(project)
            .and_then(|limits| limits.manager_assignment)
    {
        let usage = assignment_usage(tx, project, None, None)?.0;
        if usage as u64 > limit {
            return Err(scope_capacity_error(
                &CapacityScope::manager_assignment_scope(project),
                limit,
            ));
        }
    }
    Ok(())
}

fn require_scope_free(scope: &str, max_live: u64, usage: usize) -> Result<()> {
    if (usage as u64) < max_live {
        return Ok(());
    }
    Err(scope_capacity_error(scope, max_live))
}

fn scope_capacity_error(scope: &str, max_live: u64) -> Error {
    let (kind, name) = scope.split_once(':').unwrap_or_default();
    let name = toml_key(name);
    let setting = match kind {
        "profile" => format!("[profiles.{name}] max_live"),
        "account" => format!("[accounts.{name}] max_live"),
        "proxy" => format!("[proxies.{name}] max_live"),
        "project" => format!("[capacity.projects.{name}] max_live"),
        "manager_assignment" => format!("[capacity.projects.{name}] manager_max_live"),
        _ => "[capacity] global_max_live".to_owned(),
    };
    core::AdmissionRefusal::Capacity.error(format!(
        "configured capacity bound {scope} max_live={max_live} is reserved; Owner may raise it in config.toml {setting}"
    ))
}

fn toml_key(name: &str) -> String {
    if name
        .bytes()
        .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
    {
        name.to_owned()
    } else {
        format!("{name:?}")
    }
}

impl Store {
    /// Passive candidate check of the frozen route. The writer rechecks
    /// provider holds and all applicable capacity during admission.
    pub fn routing_refusal(
        &self,
        profile: &str,
        harness: &str,
        snapshot: &Value,
        probe_at: Option<i64>,
    ) -> Result<Option<Error>> {
        self.routing_refusal_with_reserve(profile, harness, snapshot, probe_at, false, None)
    }

    pub fn routing_refusal_with_reserve(
        &self,
        profile: &str,
        harness: &str,
        snapshot: &Value,
        probe_at: Option<i64>,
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
        if let Err(error) = provider_holds::launch_probe(&self.connection, &candidate, probe_at) {
            return if error.code == ErrorCode::ProviderHeld {
                Ok(Some(error))
            } else {
                Err(error)
            };
        }
        let account = &routes.account[&binding.account_id];
        let replacement = replacement
            .map(|agent| Ok((parse_agent_id(&agent.id)?, agent.generation)))
            .transpose()?;
        let replacement = reserved_replacement(&self.connection, replacement)?;
        match require_account_room(
            &self.connection,
            &binding.account_id,
            account,
            None,
            [],
            interactive_owner_launch,
            replacement,
        )
        .and_then(|()| {
            require_free(
                &self.connection,
                &candidate,
                0,
                replacement.map(|(id, _)| id),
            )
        }) {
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
) -> Result<()> {
    if has_other_start_claim_tx(tx, agent, generation, command_id)? {
        return Ok(());
    }
    release_tx(tx, agent, generation)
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
    if pending_resume_tx(tx, agent, generation)? {
        let Some(next_generation) = generation.checked_add(1) else {
            release_tx(tx, agent, generation)?;
            return Ok(true);
        };
        set_reservation_generation_tx(tx, agent, Some(generation), next_generation)?;
        return Ok(false);
    }
    release_tx(tx, agent, generation)?;
    Ok(true)
}

pub(super) fn release_owned_exit_tx(
    tx: &Transaction<'_>,
    agent: i64,
    generation: i64,
) -> Result<bool> {
    if !has_owned_exit_and_reader_drain_tx(tx, agent, generation)? {
        return Ok(false);
    }
    release_proven_generation_tx(tx, agent, generation)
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
    if !release_owned_exit_tx(tx, agent, generation)? {
        return Ok(None);
    }
    let (custody, orphan_possible) = if cfg!(windows) {
        ("exact", false)
    } else {
        ("degraded", true)
    };
    let event = insert_daemon_event(
        tx,
        now,
        "capacity.released",
        "source",
        Some(agent),
        Some(generation),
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

pub(super) fn migrate_reservations_tx(tx: &Transaction<'_>) -> Result<()> {
    let mut after = 0_i64;
    loop {
        let mut statement = tx
            .prepare(
                "SELECT id, generation, observe_only FROM agents
                 WHERE id > ?1 ORDER BY id LIMIT ?2",
            )
            .map_err(sql_error!())?;
        let rows = statement
            .query_map(params![after, MIGRATION_BATCH_SIZE], |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, bool>(2)?,
                ))
            })
            .map_err(sql_error!())?;
        let mut agents = Vec::with_capacity(MIGRATION_BATCH_SIZE as usize);
        for row in rows {
            agents.push(row.map_err(sql_error!())?);
        }
        drop(statement);
        let Some((last_agent, _, _)) = agents.last().copied() else {
            break;
        };
        after = last_agent;

        for (agent, generation, observe_only) in agents {
            if observe_only {
                continue;
            }
            let reserved = if generation == 0 {
                pending_launch_tx(tx, agent)?.then_some(1)
            } else if generation > 0 {
                if has_physical_exit_tx(tx, agent, generation)?
                    || has_rejected_dispatched_start_tx(tx, agent, generation)?
                {
                    if pending_resume_tx(tx, agent, generation)? {
                        generation.checked_add(1)
                    } else {
                        None
                    }
                } else {
                    Some(generation)
                }
            } else {
                None
            };
            if let Some(reserved) = reserved {
                set_reservation_generation_tx(tx, agent, None, reserved)?;
            }
        }
    }
    Ok(())
}

fn pending_launch_tx(tx: &Transaction<'_>, agent: i64) -> Result<bool> {
    tx.query_row(
        "SELECT EXISTS(
             SELECT 1 FROM commands
             WHERE target = ?1 AND verb = 'launch' AND generation = 0
               AND state IN ('accepted', 'queued', 'unknown')
         )",
        [agent],
        |row| row.get(0),
    )
    .map_err(sql_error!())
}

fn pending_resume_tx(tx: &Transaction<'_>, agent: i64, generation: i64) -> Result<bool> {
    let Some(target_generation) = generation.checked_add(1) else {
        return Ok(false);
    };
    tx.query_row(
        "SELECT EXISTS(
             SELECT 1 FROM commands c
             WHERE c.target = ?1 AND c.verb = 'resume' AND c.generation = ?2
               AND (c.state IN ('accepted', 'queued') OR (
                   c.state = 'unknown' AND EXISTS(
                       SELECT 1 FROM workspaces w
                       WHERE w.start_command_id = c.id AND w.target_generation = ?3
                   )
               ))
         )",
        params![agent, generation, target_generation],
        |row| row.get(0),
    )
    .map_err(sql_error!())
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
                   AND c.state IN ('accepted', 'queued', 'unknown'))
                 OR (c.verb = 'resume' AND c.generation = ?4
                   AND c.state IN ('accepted', 'queued'))
                 OR (c.verb = 'resume' AND c.generation = ?4 AND c.state = 'unknown'
                   AND EXISTS (
                       SELECT 1 FROM workspaces w
                       WHERE w.start_command_id = c.id AND w.target_generation = ?3
                   ))
                 OR (c.verb IN ('launch', 'resume') AND c.generation = ?3
                   AND c.state IN ('dispatched', 'unknown', 'applied'))
             )
         )",
        params![agent, command_id, generation, previous],
        |row| row.get(0),
    )
    .map_err(sql_error!())
}

fn has_rejected_dispatched_start_tx(
    tx: &Transaction<'_>,
    agent: i64,
    generation: i64,
) -> Result<bool> {
    tx.query_row(
        "SELECT EXISTS(
             SELECT 1 FROM commands c
             WHERE c.target = ?1 AND c.generation = ?2
               AND c.verb IN ('launch', 'resume') AND c.state = 'rejected'
               AND EXISTS(
                   SELECT 1 FROM events e
                   WHERE e.agent = ?1 AND e.generation = ?2
                     AND e.kind = 'agent.starting'
                     AND json_extract(e.data, '$.command_id') = c.id
               )
         )",
        params![agent, generation],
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

// Physical exit facts, shared by the reservation migration (which predates the
// drain record) and live release, so neither treats source closure alone as
// custody proof.
fn has_physical_exit_tx(connection: &Connection, agent: i64, generation: i64) -> Result<bool> {
    Ok(has_process_custody_exit_tx(connection, agent, generation)?
        && native_sources_closed_tx(connection, agent, generation)?)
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

fn native_sources_closed_tx(connection: &Connection, agent: i64, generation: i64) -> Result<bool> {
    let (native_sources, open_native_sources): (i64, i64) = connection
        .query_row(
            "SELECT COUNT(*), COALESCE(SUM(state = 'open'), 0)
             FROM source_state
             WHERE agent = ?1 AND generation = ?2
               AND source NOT IN ('daemon', 'os', 'git', 'workspace_process')",
            params![agent, generation],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .map_err(sql_error!())?;
    Ok(native_sources > 0 && open_native_sources == 0)
}

fn has_native_source_drain_tx(
    connection: &Connection,
    agent: i64,
    generation: i64,
) -> Result<bool> {
    if !native_sources_closed_tx(connection, agent, generation)? {
        return Ok(false);
    }
    // Exact restart reconciliation revokes the old publisher and commits the
    // same closed-source fact. Degraded restart evidence cannot supply it.
    let owned_drain: bool = connection
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM owned_exits WHERE agent = ?1 AND generation = ?2)",
            params![agent, generation],
            |row| row.get(0),
        )
        .map_err(sql_error!())?;
    Ok(owned_drain || has_exact_restart_custody_tx(connection, agent, generation)?)
}

pub(super) fn has_exact_restart_custody_tx(
    connection: &Connection,
    agent: i64,
    generation: i64,
) -> Result<bool> {
    Ok(exact_restart_custody_receipt_on(connection, agent, generation)?.is_some())
}

pub(super) fn exact_restart_custody_receipt_on(
    connection: &Connection,
    agent: i64,
    generation: i64,
) -> Result<Option<i64>> {
    connection
        .query_row(
            "SELECT seq FROM events INDEXED BY events_generation_custody
             WHERE agent=?1 AND generation=?2 AND kind='capacity.released' AND source='daemon'
               AND json_extract(data,'$.reason')='restart_custody_closed'
               AND json_extract(data,'$.orphan_possible')=0
             ORDER BY seq DESC LIMIT 1",
            params![agent, generation],
            |row| row.get(0),
        )
        .optional()
        .map_err(sql_error!())
}

fn reservation_generation_tx(tx: &Connection, agent: i64) -> Result<Option<i64>> {
    tx.query_row(
        "SELECT capacity_generation FROM agents WHERE id = ?1",
        [agent],
        |row| row.get(0),
    )
    .map_err(sql_error!())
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

fn release_tx(tx: &Transaction<'_>, agent: i64, generation: i64) -> Result<()> {
    release_capacity_generation(tx, agent, generation).map_err(sql_error!())?;
    Ok(())
}
