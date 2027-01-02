use super::*;

pub(crate) const MAX_NATIVE_FAMILIES: i64 = 9;

pub(crate) const INITIAL_SOURCE: &str = "stream";
pub(crate) const PROCESS_SOURCE: &str = "os";
const WORKSPACE_PROCESS_SOURCE: &str = "workspace_process";
pub(crate) const GIT_SOURCE: &str = "git";

const LIST_PROCESSES_FIRST_PAGE_SQL: &str =
    "SELECT host_boot_id, pid, start_time, owner, role, state, exit_code, updated_at
             FROM processes WHERE owner = ?1
             ORDER BY host_boot_id, pid, start_time LIMIT ?2";
const LIST_PROCESSES_CURSOR_PAGE_SQL: &str =
    "SELECT host_boot_id, pid, start_time, owner, role, state, exit_code, updated_at
             FROM processes WHERE owner = ?1
               AND (host_boot_id, pid, start_time) > (?2, ?3, ?4)
             ORDER BY host_boot_id, pid, start_time LIMIT ?5";

#[derive(Clone, Copy)]
pub(crate) enum ProcessSourceKind {
    Agent,
    Workspace,
}

impl ProcessSourceKind {
    pub(crate) fn source(self) -> &'static str {
        match self {
            Self::Agent => PROCESS_SOURCE,
            Self::Workspace => WORKSPACE_PROCESS_SOURCE,
        }
    }
    pub(crate) fn family(self) -> &'static str {
        match self {
            Self::Agent => "process",
            Self::Workspace => "workspace_process",
        }
    }
    pub(crate) fn owner(self, agent: &str, generation: i64) -> String {
        match self {
            Self::Agent => format!("agent:{agent}#{generation}"),
            Self::Workspace => format!("workspace:{agent}#{generation}"),
        }
    }
}

impl Store {
    pub fn ensure_workspace_process_source(
        &mut self,
        agent: &str,
        target_generation: i64,
        now: i64,
    ) -> Result<Vec<Event>> {
        self.ensure_writer_healthy()?;
        let result = self.ensure_process_source_inner(
            agent,
            target_generation,
            now,
            ProcessSourceKind::Workspace,
        );
        self.fault_on_persistence_error(&result);
        result
    }

    pub fn observe_workspace_processes(
        &mut self,
        agent: &str,
        target_generation: i64,
        snapshot: &ProcessSnapshot,
        now: i64,
    ) -> Result<Vec<Event>> {
        self.ensure_writer_healthy()?;
        if encode_json(snapshot)?.len() > MAX_FRAME_BYTES {
            return Err(Error::new(
                ErrorCode::FrameTooLarge,
                "workspace process snapshot exceeds frame bound",
            ));
        }
        let records: Vec<ProcessRecord> = snapshot
            .samples
            .iter()
            .map(|sample| sample.record.clone())
            .collect();
        // Completeness describes only this custody snapshot. It never proves
        // departure of a missing row from a different/prior runner's Job.
        let result = self.observe_processes_inner(
            agent,
            target_generation,
            &records,
            now,
            ProcessSourceKind::Workspace,
        );
        self.fault_on_persistence_error(&result);
        result
    }

    pub fn set_workspace_process_source_status(
        &mut self,
        agent: &str,
        target_generation: i64,
        health: &str,
        closed: bool,
        now: i64,
    ) -> Result<Vec<Event>> {
        self.ensure_writer_healthy()?;
        let result = self.set_process_source_status_inner(
            agent,
            target_generation,
            health,
            closed,
            now,
            ProcessSourceKind::Workspace,
        );
        self.fault_on_persistence_error(&result);
        result
    }

    /// Install OS process ownership before the caller spawns this generation.
    pub fn ensure_process_source(
        &mut self,
        agent: &str,
        generation: i64,
        now: i64,
    ) -> Result<Vec<Event>> {
        self.ensure_writer_healthy()?;
        let result =
            self.ensure_process_source_inner(agent, generation, now, ProcessSourceKind::Agent);
        self.fault_on_persistence_error(&result);
        result
    }

    fn ensure_process_source_inner(
        &mut self,
        agent: &str,
        generation: i64,
        now: i64,
        scope: ProcessSourceKind,
    ) -> Result<Vec<Event>> {
        let agent_num = parse_agent_id(agent)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        let current = load_agent_by_num(&tx, agent_num)?
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "process source Agent was not found"))?;
        validate_process_generation(&tx, &current, generation, scope, true)?;
        if matches!(scope, ProcessSourceKind::Agent)
            && !current.observe_only
            && current.state != AgentState::Starting
        {
            return Err(Error::new(
                ErrorCode::StaleGeneration,
                "controlled startup requires the current Starting generation",
            ));
        }
        let owner: Option<(String, String)> = tx
            .query_row(
                "SELECT source, mechanism FROM source_owners
                 WHERE agent = ?1 AND generation = ?2 AND family = ?3",
                params![agent_num, generation, scope.family()],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .map_err(sql_error!())?;
        let source = load_source_state(&tx, agent_num, generation, scope.source())?;
        let mut events = Vec::new();
        match (owner, source) {
            (Some((source, mechanism)), Some(_))
                if source == scope.source() && mechanism == "os" => {}
            (None, None)
                if matches!(scope, ProcessSourceKind::Workspace) || !current.is_terminal() =>
            {
                db!(tx.execute(
                    "INSERT INTO source_owners(agent, generation, family, source, mechanism)
                     VALUES (?1, ?2, ?3, ?4, 'os')",
                    params![agent_num, generation, scope.family(), scope.source()],
                ));
                db!(source_state::open_source(
                    &tx,
                    agent_num,
                    generation,
                    scope.source(),
                    now
                ));
                events.push(insert_daemon_event(
                    &tx,
                    now,
                    "source.opened",
                    "source",
                    Some(agent_num),
                    Some(generation),
                    json!({"source": scope.source(), "families": [scope.family()], "mechanism": "os", "owner": scope.owner(agent, generation)}),
                )?);
            }
            _ => {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "process source ownership is missing, conflicting, or terminal",
                ));
            }
        }
        commit_transaction(tx, &self.write_faulted)?;
        Ok(events)
    }

    /// Update OS health independently of lifecycle, and close only after exact drain.
    pub fn set_process_source_status(
        &mut self,
        agent: &str,
        generation: i64,
        health: &str,
        closed: bool,
        now: i64,
    ) -> Result<Vec<Event>> {
        self.ensure_writer_healthy()?;
        let result = self.set_process_source_status_inner(
            agent,
            generation,
            health,
            closed,
            now,
            ProcessSourceKind::Agent,
        );
        self.fault_on_persistence_error(&result);
        result
    }

    fn set_process_source_status_inner(
        &mut self,
        agent: &str,
        generation: i64,
        health: &str,
        closed: bool,
        now: i64,
        scope: ProcessSourceKind,
    ) -> Result<Vec<Event>> {
        if !matches!(health, "ok" | "slow" | "stale" | "error") {
            return Err(Error::new(
                ErrorCode::Invalid,
                "process source health must be ok, slow, stale, or error",
            ));
        }
        let agent_num = parse_agent_id(agent)?;
        if !closed
            && self
                .begin_projection()
                .and_then(|read| {
                    let Some(read) = read else { return Ok(false) };
                    let source = observed_process_source(&read, agent_num, generation, scope)?;
                    read.commit().map_err(sql_error!())?;
                    Ok(source.health == health)
                })
                .unwrap_or(false)
        {
            // Equal health neither changes the source nor publishes an event.
            return Ok(Vec::new());
        }
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        let source = observed_process_source(&tx, agent_num, generation, scope)?;
        if closed {
            if matches!(scope, ProcessSourceKind::Workspace) {
                let workspace = workspace::load_workspace(&tx, agent_num)?.ok_or_else(|| {
                    Error::new(ErrorCode::NotFound, "managed preparation was not found")
                })?;
                if workspace.target_generation == generation
                    && workspace.phase != WorkspacePhase::Removed
                {
                    return Err(Error::new(
                        ErrorCode::BadState,
                        "workspace process source remains open for later preparation or removal work",
                    ));
                }
            }
            let retained: bool = tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM processes
                 WHERE owner = ?1 AND state IN ('running', 'unknown'))",
                    [scope.owner(agent, generation)],
                    |row| row.get(0),
                )
                .map_err(sql_error!())?;
            if retained {
                return Err(Error::new(
                    ErrorCode::BadState,
                    "OS source cannot close while a process is running or unknown",
                ));
            }
        }
        let state = if closed {
            "closed"
        } else {
            source.state.as_str()
        };
        let mut events = Vec::new();
        if state != source.state || health != source.health {
            db!(source_state::set_source_status(
                &tx,
                state,
                health,
                now,
                agent_num,
                generation,
                scope.source()
            ));
            events.push(insert_daemon_event(
                &tx,
                now,
                if state != source.state {
                    "source.closed"
                } else {
                    "source.health"
                },
                "source",
                Some(agent_num),
                Some(generation),
                json!({"source": scope.source(), "state": state, "health": health}),
            )?);
        }
        if closed && matches!(scope, ProcessSourceKind::Agent) {
            events.extend(capacity::release_owned_exit_event_tx(
                &tx,
                agent_num,
                generation,
                "owned_exit_os_closed",
                now,
            )?);
        }
        commit_transaction(tx, &self.write_faulted)?;
        Ok(events)
    }

    /// Accept only host-authoritative OS observations, including historical exits.
    /// Missing records are not evidence of departure; this never reduces an Agent.
    pub fn observe_processes(
        &mut self,
        agent: &str,
        generation: i64,
        records: &[ProcessRecord],
        now: i64,
    ) -> Result<Vec<Event>> {
        self.ensure_writer_healthy()?;
        let result =
            self.observe_processes_inner(agent, generation, records, now, ProcessSourceKind::Agent);
        self.fault_on_persistence_error(&result);
        result
    }

    pub fn list_processes(
        &self,
        owner: &str,
        after: Option<&ProcessIdentity>,
        limit: usize,
    ) -> Result<Vec<ProcessRecord>> {
        require_nonempty(owner, "process owner")?;
        validate_limit(limit)?;
        let cursor = after
            .map(|identity| {
                validate_process_identity(identity).map(|start_time| (identity, start_time))
            })
            .transpose()?;
        let mut statement = self
            .connection
            .prepare_cached(match cursor {
                None => LIST_PROCESSES_FIRST_PAGE_SQL,
                Some(_) => LIST_PROCESSES_CURSOR_PAGE_SQL,
            })
            .map_err(sql_error!())?;
        let rows = match cursor {
            None => statement
                .query_map(params![owner, limit as i64], process_record_from_row)
                .map_err(sql_error!())?,
            Some((identity, start_time)) => statement
                .query_map(
                    params![
                        owner,
                        identity.host_boot_id.as_str(),
                        identity.pid,
                        start_time,
                        limit as i64
                    ],
                    process_record_from_row,
                )
                .map_err(sql_error!())?,
        };
        let mut records = Vec::new();
        for row in rows {
            records.push(row.map_err(sql_error!())?);
        }
        enforce_page_bytes(&mut records)?;
        Ok(records)
    }

    /// Native model facts and validated file-change causes count at their original timestamps.
    /// Ownership was verified on commit; later handoff cannot erase those facts.
    pub fn last_model_progress(&self, agent: &str, generation: i64) -> Result<Option<i64>> {
        let (latest, _) = self.model_progress_times(agent, generation)?;
        Ok(latest)
    }

    /// Latest overall and native-only progress. Git activity is not manager activity.
    pub fn model_progress_times(
        &self,
        agent: &str,
        generation: i64,
    ) -> Result<(Option<i64>, Option<i64>)> {
        let agent_num = parse_agent_id(agent)?;
        if load_agent_record(&self.connection, agent_num)?.is_none() {
            return Ok((None, None));
        }
        let native = native_children::native_progress(&self.connection, agent_num, generation)?;
        let git: Option<i64> = self
            .connection
            .prepare_cached(GIT_PROGRESS_SQL)
            .map_err(sql_error!())?
            .query_row(params![agent_num, generation], |row| row.get(0))
            .optional()
            .map_err(sql_error!())?;
        Ok((native.max(git), native))
    }
}

const GIT_PROGRESS_SQL: &str = "SELECT ts FROM events WHERE agent = ?1 AND generation = ?2
    AND source = 'git' AND kind = 'file.changed' ORDER BY ts DESC LIMIT 1";

#[cfg(test)]
#[test]
fn git_advances_model_progress_but_not_native_progress() {
    crate::store_regression_tests::register_test_harness_metadata();
    let path = std::env::temp_dir().join(format!("swarm-progress-{}.db", ulid::Ulid::generate()));
    let store = Store::open(&path).unwrap();
    store
        .connection
        .execute_batch(
            "INSERT INTO agents(id,generation,project,harness,profile,profile_snapshot,
                 native_scope,native_ref,state,origin,observe_only,token,parent,root,depth,
                 control,created_at,updated_at,chat,project_scope)
             VALUES (1,2,'fixture','fixture','fixture','{}','fixture','fixture',
                 'idle','native',0,NULL,NULL,NULL,0,'self',1,40,0,'fixture');
             INSERT INTO events(ts,kind,agent,generation,source,native_id,data) VALUES
                 (10,'message.completed',1,1,'stream','message-1','{}'),
                 (30,'file.changed',1,1,'git',NULL,'{}'),
                 (40,'file.changed',1,2,'git',NULL,'{}');",
        )
        .unwrap();
    crate::ProjectionReaders::new(path.clone())
        .read(|snapshot| {
            assert_eq!(
                snapshot.model_progress_times("a1", 1)?,
                (Some(30), Some(10))
            );
            assert_eq!(snapshot.last_model_progress("a1", 1)?, Some(30));
            assert_eq!(snapshot.model_progress_times("a1", 2)?, (Some(40), None));
            assert_eq!(snapshot.model_progress_times("a2", 1)?, (None, None));
            Ok(())
        })
        .unwrap();
    drop(store);
    std::fs::remove_file(path).unwrap();
}

impl Store {
    pub fn ensure_git_source(
        &mut self,
        agent: &str,
        generation: i64,
        workspace: &str,
        now: i64,
    ) -> Result<Vec<Event>> {
        self.ensure_writer_healthy()?;
        let result = (|| {
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            let current = git::current_git_agent(&tx, agent, generation, Some(workspace))?;
            let agent_num = parse_agent_id(agent)?;
            let mut statement = tx
                .prepare(
                    "SELECT source, mechanism FROM source_owners
                 WHERE agent = ?1 AND generation = ?2 AND family IN ('git', 'file')",
                )
                .map_err(sql_error!())?;
            let rows = statement
                .query_map(params![agent_num, generation], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
                })
                .map_err(sql_error!())?;
            let owners = rows
                .collect::<rusqlite::Result<Vec<_>>>()
                .map_err(sql_error!())?;
            drop(statement);
            let source = load_source_state(&tx, agent_num, generation, GIT_SOURCE)?;
            let mut events = Vec::new();
            if owners.is_empty() && source.is_none() && !current.is_terminal() {
                for family in ["git", "file"] {
                    db!(tx.execute(
                        "INSERT INTO source_owners(agent, generation, family, source, mechanism)
                         VALUES (?1, ?2, ?3, 'git', 'git')",
                        params![agent_num, generation, family],
                    ));
                }
                db!(source_state::open_source(
                    &tx, agent_num, generation, GIT_SOURCE, now
                ));
                events.push(insert_daemon_event(
                    &tx, now, "source.opened", "source", Some(agent_num), Some(generation),
                    json!({"source": GIT_SOURCE, "families": ["git", "file"], "workspace": workspace}),
                )?);
            } else if owners.len() != 2
                || source.is_none()
                || owners
                    .iter()
                    .any(|(source, mechanism)| source != GIT_SOURCE || mechanism != "git")
            {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "Git source ownership is missing, conflicting, or terminal",
                ));
            }
            commit_transaction(tx, &self.write_faulted)?;
            Ok(events)
        })();
        self.fault_on_persistence_error(&result);
        result
    }
}

pub(crate) fn validate_git_oid(oid: &str) -> Result<()> {
    if !is_git_oid(oid) {
        return Err(Error::new(
            ErrorCode::Invalid,
            "Git object id must be a full SHA-1 or SHA-256 hex id",
        ));
    }
    Ok(())
}

pub(crate) fn validate_process_identity(identity: &ProcessIdentity) -> Result<i64> {
    require_nonempty(&identity.host_boot_id, "host_boot_id")?;
    if identity.pid == 0 || identity.start_time == 0 {
        return Err(Error::new(
            ErrorCode::Invalid,
            "process PID and start time must be positive",
        ));
    }
    i64::try_from(identity.start_time).map_err(|_| {
        Error::new(
            ErrorCode::Invalid,
            "process start_time exceeds a signed 64-bit integer",
        )
    })
}

pub(crate) fn process_record_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<ProcessRecord> {
    let state = serde_json::from_value(Value::String(row.get(5)?)).map_err(|error| {
        rusqlite::Error::FromSqlConversionFailure(5, rusqlite::types::Type::Text, Box::new(error))
    })?;
    Ok(ProcessRecord {
        identity: ProcessIdentity {
            host_boot_id: row.get(0)?,
            pid: row.get(1)?,
            start_time: u64::try_from(row.get::<_, i64>(2)?).map_err(|error| {
                rusqlite::Error::FromSqlConversionFailure(
                    2,
                    rusqlite::types::Type::Integer,
                    Box::new(error),
                )
            })?,
        },
        owner: row.get(3)?,
        role: row.get(4)?,
        state,
        exit_code: row.get(6)?,
        updated_at: row.get(7)?,
    })
}

fn observed_process_source(
    connection: &Connection,
    agent: i64,
    generation: i64,
    scope: ProcessSourceKind,
) -> Result<SourceStateRecord> {
    let current = load_agent_by_num(connection, agent)?
        .ok_or_else(|| Error::new(ErrorCode::NotFound, "process source Agent was not found"))?;
    validate_process_generation(connection, &current, generation, scope, false)?;
    require_process_source(connection, agent, generation, scope)
}

pub(crate) fn require_process_source(
    connection: &Connection,
    agent: i64,
    generation: i64,
    scope: ProcessSourceKind,
) -> Result<SourceStateRecord> {
    let owned: bool = connection
        .query_row(
            "SELECT EXISTS(
             SELECT 1 FROM source_owners o JOIN source_state s
               ON s.agent = o.agent AND s.generation = o.generation AND s.source = o.source
             WHERE o.agent = ?1 AND o.generation = ?2 AND o.family = ?3
               AND o.source = ?4 AND o.mechanism = 'os'
         )",
            params![agent, generation, scope.family(), scope.source()],
            |row| row.get(0),
        )
        .map_err(sql_error!())?;
    if !owned {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "OS process ownership was not committed before observation",
        ));
    }
    load_source_state(connection, agent, generation, scope.source())?
        .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "OS source state is missing"))
}

pub(crate) fn close_finished_workspace_process_source(
    tx: &Transaction<'_>,
    agent: i64,
    generation: i64,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<()> {
    let workspace = workspace::load_workspace(tx, agent)?.ok_or_else(|| {
        Error::new(
            ErrorCode::NotFound,
            "workspace process lifetime has no preparation",
        )
    })?;
    if workspace.target_generation < generation
        || workspace.target_generation == generation && workspace.phase != WorkspacePhase::Removed
    {
        return Ok(());
    }
    close_drained_workspace_process_source(tx, agent, generation, now, events)
}

pub(crate) fn close_drained_workspace_process_source(
    tx: &Transaction<'_>,
    agent: i64,
    generation: i64,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<()> {
    let Some(source) = load_source_state(tx, agent, generation, WORKSPACE_PROCESS_SOURCE)? else {
        return Ok(());
    };
    if source.state != "open" {
        return Ok(());
    }
    let retained: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM processes WHERE owner = ?1 AND state IN ('running','unknown'))",
        [format!("workspace:{}#{generation}", format_agent_id(agent))], |row| row.get(0),
    ).map_err(sql_error!())?;
    let state = if retained { "open" } else { "closed" };
    let health = if retained {
        "stale"
    } else {
        source.health.as_str()
    };
    if state == source.state && health == source.health {
        return Ok(());
    }
    db!(source_state::close_sources(
        tx,
        now,
        agent,
        generation,
        source_state::SourceClose {
            sources: source_state::SourceSet::Only(WORKSPACE_PROCESS_SOURCE),
            state,
            health: Some(health),
            only_open: true,
        }
    ));
    events.push(insert_daemon_event(
        tx,
        now,
        if retained {
            "source.health"
        } else {
            "source.closed"
        },
        "source",
        Some(agent),
        Some(generation),
        json!({"source": WORKSPACE_PROCESS_SOURCE, "state": state, "health": health}),
    )?);
    Ok(())
}

pub(crate) fn validate_process_generation(
    connection: &Connection,
    agent: &Agent,
    generation: i64,
    scope: ProcessSourceKind,
    installing: bool,
) -> Result<()> {
    if agent.observe_only && installing {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "retired observer generations cannot register processes",
        ));
    }
    if generation <= 0 {
        return Err(Error::new(
            ErrorCode::StaleGeneration,
            "process generation must be positive",
        ));
    }
    match scope {
        ProcessSourceKind::Agent
            if generation > agent.generation || installing && generation != agent.generation =>
        {
            return Err(Error::new(
                ErrorCode::StaleGeneration,
                "process generation is not the admitted Agent generation",
            ));
        }
        ProcessSourceKind::Workspace => {
            let workspace = workspace::load_workspace(connection, parse_agent_id(&agent.id)?)?
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::NotFound,
                        "workspace process source requires a managed preparation",
                    )
                })?;
            if installing
                && (workspace.target_generation != generation
                    || workspace.phase == WorkspacePhase::Removed)
                || !installing
                    && workspace.target_generation != generation
                    && generation > agent.generation
            {
                return Err(Error::new(
                    ErrorCode::StaleGeneration,
                    "process generation is not the exact managed preparation target",
                ));
            }
            // Late exits/status for a retired target also require its already
            // committed workspace_process binding; this never creates a past owner.
        }
        ProcessSourceKind::Agent => {}
    }
    Ok(())
}

pub(crate) struct SourceStateRecord {
    pub(crate) cursor: Option<String>,
    pub(crate) last_store_seq: Option<i64>,
    pub(crate) last_batch_id: Option<String>,
    pub(crate) last_batch_digest: Option<Vec<u8>>,
    pub(crate) last_batch_first_seq: Option<i64>,
    pub(crate) last_batch_last_seq: Option<i64>,
    pub(crate) last_batch_dropped: i64,
    pub(crate) state: String,
    pub(crate) health: String,
    pub(crate) gap_id: Option<String>,
    pub(crate) gap_digest: Option<Vec<u8>>,
    pub(crate) gap_from: Option<String>,
    pub(crate) gap_to: Option<String>,
    pub(crate) gap_seq: Option<i64>,
    pub(crate) last_handoff_digest: Option<Vec<u8>>,
    pub(crate) last_handoff: Option<String>,
}

pub(crate) fn load_source_state(
    connection: &Connection,
    agent: i64,
    generation: i64,
    source: &str,
) -> Result<Option<SourceStateRecord>> {
    connection
        .prepare_cached("SELECT cursor, last_store_seq, last_batch_id, last_batch_digest,
                    last_batch_first_seq, last_batch_last_seq, state, health,
                    gap_id, gap_digest, gap_from, gap_to, gap_seq, last_handoff_digest, last_handoff,
                    last_batch_dropped
             FROM source_state WHERE agent = ?1 AND generation = ?2 AND source = ?3").map_err(sql_error!())?.query_row(params![agent, generation, source],
            |row| {
                Ok(SourceStateRecord {
                    cursor: row.get(0)?,
                    last_store_seq: row.get(1)?,
                    last_batch_id: row.get(2)?,
                    last_batch_digest: row.get(3)?,
                    last_batch_first_seq: row.get(4)?,
                    last_batch_last_seq: row.get(5)?,
                    state: row.get(6)?,
                    health: row.get(7)?,
                    gap_id: row.get(8)?,
                    gap_digest: row.get(9)?,
                    gap_from: row.get(10)?,
                    gap_to: row.get(11)?,
                    gap_seq: row.get(12)?,
                    last_handoff_digest: row.get(13)?,
                    last_handoff: row.get(14)?,
                    last_batch_dropped: row.get(15)?,
                })
            },
        )
        .optional()
        .map_err(sql_error!())
}

pub(crate) fn delete_agent_tree_source_owners_tx(tx: &Transaction<'_>) -> rusqlite::Result<usize> {
    tx.execute(
        "DELETE FROM source_owners WHERE agent IN (SELECT id FROM deleted_agents)",
        [],
    )
}

pub(crate) struct ManifestSourceOwner<'a> {
    pub(crate) agent: i64,
    pub(crate) generation: i64,
    pub(crate) family: &'a str,
    pub(crate) mechanism: &'a str,
}

pub(crate) fn insert_manifest_source_owner_tx(
    tx: &Transaction<'_>,
    owner: ManifestSourceOwner<'_>,
) -> rusqlite::Result<usize> {
    tx.execute(
        "INSERT INTO source_owners(agent, generation, family, source, mechanism)
                 VALUES (?1, ?2, ?3, ?4, ?5)",
        params![
            owner.agent,
            owner.generation,
            owner.family,
            INITIAL_SOURCE,
            owner.mechanism,
        ],
    )
}

pub(crate) struct SourceOwnerTransfer<'a> {
    pub(crate) agent: i64,
    pub(crate) generation: i64,
    pub(crate) family: &'a str,
    pub(crate) predecessor: &'a str,
    pub(crate) successor: &'a str,
    pub(crate) mechanism: &'a str,
}

pub(crate) fn transfer_source_owner_tx(
    tx: &Transaction<'_>,
    transfer: SourceOwnerTransfer<'_>,
) -> rusqlite::Result<usize> {
    tx.execute(
        "UPDATE source_owners SET source = ?1, mechanism = ?2
                 WHERE agent = ?3 AND generation = ?4 AND family = ?5 AND source = ?6",
        params![
            transfer.successor,
            transfer.mechanism,
            transfer.agent,
            transfer.generation,
            transfer.family,
            transfer.predecessor,
        ],
    )
}

pub(crate) fn install_initial_source_plan(
    tx: &Transaction<'_>,
    agent: i64,
    generation: i64,
    now: i64,
) -> Result<()> {
    // The initial install is an empty open stream source. The validated
    // manifest plan is installed by `install_plugin_sources` after PluginHost
    // manifest validation and before `agent.start`, so launch/resume dispatch
    // must not choose families per harness here.
    db!(source_state::open_source(
        tx,
        agent,
        generation,
        INITIAL_SOURCE,
        now
    ));
    Ok(())
}

pub(crate) fn install_stream_source_plan(
    tx: &Transaction<'_>,
    agent: i64,
    generation: i64,
    families: &[&str],
    now: i64,
) -> Result<()> {
    for family in families {
        db!(tx.execute(
            "INSERT INTO source_owners(agent, generation, family, source, mechanism)
             VALUES (?1, ?2, ?3, ?4, 'stream')",
            params![agent, generation, family, INITIAL_SOURCE],
        ));
    }
    db!(source_state::open_source(
        tx,
        agent,
        generation,
        INITIAL_SOURCE,
        now
    ));
    Ok(())
}
