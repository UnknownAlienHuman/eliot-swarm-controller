use super::*;
use eliot_core::ErrorCode;
use eliot_core::api::process_state_name;

/// The role of an enumerated descendant inside Agent custody.
const CHILD_ROLE: &str = "child";

pub(super) struct OwnerProcessExit<'a> {
    pub owner: &'a str,
    pub now: i64,
}

pub(super) fn close_restart_custody_processes(
    tx: &Transaction<'_>,
    exit: OwnerProcessExit<'_>,
) -> rusqlite::Result<usize> {
    tx.execute(
        "UPDATE processes SET state = 'exited', exit_code = NULL, updated_at = ?1
                 WHERE owner = ?2 AND state IN ('running', 'unknown')",
        params![exit.now, exit.owner],
    )
}

pub(super) fn close_failed_custody_processes(
    tx: &Transaction<'_>,
    exit: OwnerProcessExit<'_>,
) -> rusqlite::Result<usize> {
    tx.execute(
        "UPDATE processes SET state='exited',exit_code=NULL,updated_at=?1
         WHERE owner=?2 AND state IN ('running','unknown')",
        params![exit.now, exit.owner],
    )
}

pub(super) fn close_resolved_launch_processes(
    tx: &Transaction<'_>,
    exit: OwnerProcessExit<'_>,
) -> rusqlite::Result<usize> {
    tx.execute(
        "UPDATE processes SET state = 'exited', exit_code = NULL, updated_at = ?1
                 WHERE owner = ?2 AND state IN ('running','unknown')",
        params![exit.now, exit.owner],
    )
}

pub(super) fn mark_unadopted_processes_unknown(
    tx: &Transaction<'_>,
    now: i64,
    adopted_owners: &[String],
) -> Result<()> {
    let adopted_process_owners = encode_json(&adopted_owners)?;
    db!(tx.execute(
        "UPDATE processes SET state = 'unknown', exit_code = NULL, updated_at = ?1
             WHERE state = 'running' AND owner NOT IN (SELECT value FROM json_each(?2))",
        params![now, adopted_process_owners],
    ));
    Ok(())
}

pub(super) fn delete_tree_processes(tx: &Transaction<'_>) -> rusqlite::Result<usize> {
    tx.execute("DELETE FROM processes WHERE EXISTS(SELECT 1 FROM deleted_agents d WHERE processes.owner GLOB 'agent:a'||d.id||'#*' OR processes.owner GLOB 'workspace:a'||d.id||'#*')",[])
}

pub(super) fn delete_expired_process_rows(tx: &Transaction<'_>, rowids: &[i64]) -> Result<usize> {
    tx.execute(
        "DELETE FROM processes WHERE rowid IN (SELECT value FROM json_each(?1))",
        [encode_json(&rowids)?],
    )
    .map_err(sql_error!())
}

impl Store {
    pub fn child_process_counts(&self, owner: &str) -> Result<eliot_core::api::ChildProcessCounts> {
        self.connection
            .query_row(
                "SELECT COUNT(*) + COALESCE((SELECT observed FROM child_process_counts WHERE owner = ?1), 0),
                        COALESCE(SUM(state = 'exited'), 0)
                        + COALESCE((SELECT exited FROM child_process_counts WHERE owner = ?1), 0)
                 FROM processes WHERE owner = ?1 AND (role = 'child' OR observed_as_child = 1)",
                [owner],
                |row| {
                    Ok(eliot_core::api::ChildProcessCounts {
                        observed: row.get(0)?,
                        exited: row.get(1)?,
                    })
                },
            )
            .map_err(sql_error!())
    }

    pub(super) fn observe_processes_inner(
        &mut self,
        agent: &str,
        generation: i64,
        records: &[ProcessRecord],
        now: i64,
        scope: ProcessSourceKind,
    ) -> Result<Vec<Event>> {
        let agent_num = parse_agent_id(agent)?;
        let expected_owner = scope.owner(agent, generation);
        validate_process_observation(records, &expected_owner)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        let current = load_agent_by_num(&tx, agent_num)?.ok_or_else(|| {
            Error::new(
                ErrorCode::NotFound,
                "process observation Agent was not found",
            )
        })?;
        validate_process_generation(&tx, &current, generation, scope, false)?;
        let source = require_process_source(&tx, agent_num, generation, scope)?;
        let mut events = Vec::new();
        let mut changed = false;
        let mut exited = false;
        for record in records {
            let start_time = validate_process_identity(&record.identity)?;
            let old = prior_process_record(&tx, record, start_time, &expected_owner)?;
            let mut next = record.clone();
            next.updated_at = now;
            // Reuse a legacy row's stored key for the same Windows process.
            #[cfg(windows)]
            if let Some(old) = &old {
                next.identity.host_boot_id = old.identity.host_boot_id.clone();
            }
            merge_process_record(old.as_ref(), &mut next, scope, &expected_owner)?;
            if source.state == "closed" && next.state != ProcessState::Exited {
                return Err(Error::new(
                    ErrorCode::BadState,
                    "a closed OS source cannot admit a non-exited process",
                ));
            }
            if let Some(old) = &old {
                // Sampling freshness lives in the monitor cache. Retain all
                // validation and merge rules, but do not dirty WAL pages for
                // another observation of the same durable process facts.
                next.updated_at = old.updated_at;
                if &next == old {
                    continue;
                }
                next.updated_at = now;
            }
            db!(tx.execute(
                "INSERT INTO processes(host_boot_id, pid, start_time, owner, role, state, exit_code, updated_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
                 ON CONFLICT(host_boot_id, pid, start_time) DO UPDATE
                 SET observed_as_child = observed_as_child OR (processes.role = 'child' AND excluded.role <> 'child'),
                     role = excluded.role, state = excluded.state,
                     exit_code = excluded.exit_code, updated_at = excluded.updated_at",
                params![
                    next.identity.host_boot_id, next.identity.pid, start_time, next.owner,
                    next.role, process_state_name(next.state), next.exit_code, now,
                ],
            ));
            changed = true;
            exited |= next.state == ProcessState::Exited
                && old
                    .as_ref()
                    .is_some_and(|prior| prior.state != ProcessState::Exited);
            // An enumerated descendant (`child`) is a registry row only; heavy
            // descendants surface as `activity.heavy`. Plugin, harness and
            // workspace-runner rows get lifecycle events; a child promoted to
            // harness gets its start event at promotion.
            if next.role == CHILD_ROLE {
                continue;
            }
            if old.as_ref().is_none_or(|old| old.role == CHILD_ROLE) {
                events.push(insert_process_event(
                    &tx,
                    agent_num,
                    generation,
                    now,
                    "process.started",
                    &next,
                    scope,
                )?);
            }
            let kind = match next.state {
                ProcessState::Exited
                    if old
                        .as_ref()
                        .is_none_or(|old| old.state != ProcessState::Exited) =>
                {
                    Some("process.exited")
                }
                ProcessState::Unknown
                    if old
                        .as_ref()
                        .is_some_and(|old| old.state != ProcessState::Unknown) =>
                {
                    Some("process.unknown")
                }
                _ => None,
            };
            if let Some(kind) = kind {
                events.push(insert_process_event(
                    &tx, agent_num, generation, now, kind, &next, scope,
                )?);
            }
        }
        if changed {
            db!(source_state::advance_process_source_seq(
                &tx,
                events.last().map(|event| event.seq),
                now,
                agent_num,
                generation,
                scope.source()
            ));
        }
        if matches!(scope, ProcessSourceKind::Workspace) {
            close_finished_workspace_process_source(&tx, agent_num, generation, now, &mut events)?;
        } else if exited {
            events.extend(capacity::released_agent_slot_tx(
                &tx, agent_num, generation, now,
            )?);
        }
        commit_transaction(tx, &self.write_faulted)?;
        Ok(events)
    }
}

fn prior_process_record(
    tx: &Transaction<'_>,
    record: &ProcessRecord,
    start_time: i64,
    expected_owner: &str,
) -> Result<Option<ProcessRecord>> {
    let exact = tx
        .query_row(
            "SELECT host_boot_id, pid, start_time, owner, role, state, exit_code, updated_at
             FROM processes WHERE host_boot_id = ?1 AND pid = ?2 AND start_time = ?3",
            params![
                record.identity.host_boot_id,
                record.identity.pid,
                start_time
            ],
            process_record_from_row,
        )
        .optional()
        .map_err(sql_error!())?;
    if exact.is_some() {
        return Ok(exact);
    }

    #[cfg(windows)]
    {
        // The owner index bounds the lookup of a legacy PID/FILETIME row.
        tx.query_row(
            "SELECT host_boot_id, pid, start_time, owner, role, state, exit_code, updated_at
             FROM processes WHERE owner = ?1 AND pid = ?2 AND start_time = ?3
             ORDER BY updated_at DESC, host_boot_id LIMIT 1",
            params![expected_owner, record.identity.pid, start_time],
            process_record_from_row,
        )
        .optional()
        .map_err(sql_error!())
    }
    #[cfg(not(windows))]
    {
        let _ = expected_owner;
        Ok(None)
    }
}

fn validate_process_observation(records: &[ProcessRecord], expected_owner: &str) -> Result<()> {
    if records.len() > MAX_PAGE_ENTRIES || encode_json(&records)?.len() > MAX_PAGE_BYTES {
        return Err(Error::new(
            ErrorCode::FrameTooLarge,
            "process observation exceeds its bound",
        ));
    }
    let mut identities = HashSet::with_capacity(records.len());
    for record in records {
        validate_process_identity(&record.identity)?;
        require_nonempty(&record.role, "process role")?;
        if record.owner != expected_owner || !identities.insert(&record.identity) {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "process observation has another owner or a repeated identity",
            ));
        }
        if record.state != ProcessState::Exited && record.exit_code.is_some() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "only an exited process can have an exit code",
            ));
        }
        if encode_json(record)?.len() > MAX_EVENT_BYTES {
            return Err(Error::new(
                ErrorCode::FrameTooLarge,
                "process record exceeds 64 KiB",
            ));
        }
    }
    Ok(())
}

fn merge_process_record(
    old: Option<&ProcessRecord>,
    next: &mut ProcessRecord,
    scope: ProcessSourceKind,
    expected_owner: &str,
) -> Result<()> {
    if let Some(old) = old {
        if old.owner != expected_owner {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "process identity already has another owner",
            ));
        }
        if next.role != old.role {
            match (old.role.as_str(), next.role.as_str()) {
                (CHILD_ROLE, "harness") => {}
                (CHILD_ROLE, _) if matches!(scope, ProcessSourceKind::Workspace) => {}
                (_, CHILD_ROLE) => next.role = old.role.clone(),
                _ => {
                    return Err(Error::new(
                        ErrorCode::SourceIntegrity,
                        "process role can only be promoted from child to harness",
                    ));
                }
            }
        }
        // An uncertain later query cannot revoke a known departure or exit code.
        if old.state == ProcessState::Exited {
            if next.state == ProcessState::Running {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "an exited process identity cannot run again",
                ));
            }
            if old.exit_code.is_some()
                && next.exit_code.is_some()
                && old.exit_code != next.exit_code
            {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "process exit code changed",
                ));
            }
            next.state = ProcessState::Exited;
            next.exit_code = next.exit_code.or(old.exit_code);
        }
    }
    Ok(())
}

fn insert_process_event(
    tx: &Transaction<'_>,
    agent: i64,
    generation: i64,
    now: i64,
    kind: &str,
    record: &ProcessRecord,
    scope: ProcessSourceKind,
) -> Result<Event> {
    insert_event(
        tx,
        EventInsert {
            ts: now,
            kind,
            family: Some(scope.family()),
            agent: Some(agent),
            generation: Some(generation),
            source: scope.source(),
            native_id: None,
            cursor: None,
            payload_digest: None,
            subject: event_subject_for_generation(tx, agent, generation)?,
            cause: None,
            data: json!(record),
        },
    )
}
