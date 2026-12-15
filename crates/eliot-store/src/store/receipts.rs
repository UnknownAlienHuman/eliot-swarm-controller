use super::*;
pub(crate) use eliot_core::parse_mutation_id as validate_ulid;

pub(crate) const RETRY_WINDOW_MS: i64 = 24 * 60 * 60 * 1_000;
pub(crate) const EXTERNAL_CALL_RETRY_WINDOW_MS: i64 = 7 * 24 * 60 * 60 * 1_000;
/// Allowed generator-clock skew for ULID age checks. A mutation id timestamp
/// may run ahead of the Store commit clock by up to this margin; admission
/// refuses anything further ahead, and retention keeps rows long enough that
/// such an id still reads `id_expired` after pruning. See
/// docs/spec/configuration.md (daemon retention).
pub(crate) const RETRY_CLOCK_SKEW_MS: i64 = 5 * 60 * 1_000;

#[derive(Clone, Debug, PartialEq)]
pub struct WriteAdmission {
    pub result: Value,
    pub is_new: bool,
}

enum ReceiptWrite<'a> {
    Ordinary(&'a str),
    SealedRestart(RestartSources<'a>),
}

#[derive(Default)]
pub struct RestartSources<'a> {
    pub live: &'a [(String, i64)],
    /// Generations whose host read back the retained journal under the startup fence.
    pub exited: &'a [(String, i64)],
}

impl Store {
    /// Persist an idempotent non-command write. L1 uses this for daemon shutdown;
    /// command admission remains in the commands table.
    pub fn record_write(
        &mut self,
        id: &str,
        principal: &str,
        method: &str,
        semantic_payload: &Value,
        result: &Value,
        now: i64,
    ) -> Result<WriteAdmission> {
        self.ensure_writer_healthy()?;
        let outcome = self.record_write_inner(
            id,
            principal,
            ReceiptWrite::Ordinary(method),
            semantic_payload,
            result,
            now,
        );
        self.fault_on_persistence_error(&outcome);
        outcome.map(|(admission, _)| admission)
    }

    /// Publish the restart receipt only if the same transaction can seal the
    /// connection before COMMIT. The caller holds the daemon writer boundary.
    pub fn record_restart_and_seal(
        &mut self,
        id: &str,
        principal: &str,
        semantic_payload: &Value,
        result: &Value,
        now: i64,
        sources: RestartSources<'_>,
    ) -> Result<(WriteAdmission, Vec<Event>)> {
        self.ensure_writer_healthy()?;
        let outcome = self.record_write_inner(
            id,
            principal,
            ReceiptWrite::SealedRestart(sources),
            semantic_payload,
            result,
            now,
        );
        self.fault_on_persistence_error(&outcome);
        outcome
    }

    fn record_write_inner(
        &mut self,
        id: &str,
        principal: &str,
        intent: ReceiptWrite<'_>,
        semantic_payload: &Value,
        result: &Value,
        now: i64,
    ) -> Result<(WriteAdmission, Vec<Event>)> {
        let (method, seal, sources) = match intent {
            ReceiptWrite::Ordinary(method) => (method, false, RestartSources::default()),
            ReceiptWrite::SealedRestart(sources) => ("daemon.shutdown", true, sources),
        };
        require_nonempty(principal, "principal")?;
        require_nonempty(method, "method")?;
        validate_ulid(id)?;
        let digest = canonical::digest(semantic_payload)?;
        let result_json = encode_json(result)?;
        if result_json.len() > MAX_EVENT_BYTES {
            return Err(Error::new(
                ErrorCode::FrameTooLarge,
                "write result exceeds 64 KiB",
            ));
        }
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        let mut restart_events = Vec::new();
        if command_binding(&tx, id)?.is_some() {
            return Err(Error::new(
                ErrorCode::IdConflict,
                "mutation id is already used by a command",
            ));
        }
        // Completion-digest registrations reserve the shared mutation-id
        // namespace: a generic write admitted under a pending digest id
        // would poison the later digest delivery with a write binding.
        // Only the exact registered digest-delivery conversion (through
        // `mail_send_digest_delivery`) may reuse the id.
        if digest_id_bound(&tx, id)? {
            return Err(Error::new(
                ErrorCode::IdConflict,
                "write id is already used by a completion digest",
            ));
        }
        if tx
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM switch_child_id_reservations WHERE id=?1)",
                [id],
                |row| row.get::<_, bool>(0),
            )
            .map_err(sql_error!())?
        {
            return Err(Error::new(
                ErrorCode::IdConflict,
                "write id is reserved by a switch child",
            ));
        }
        if let Some((old_principal, old_method, old_digest, old_result)) = write_binding(&tx, id)? {
            if old_principal != principal || old_method != method || old_digest != digest {
                return Err(Error::new(
                    ErrorCode::IdConflict,
                    "write id is already bound to another principal, method, or payload",
                ));
            }
            // A receipt alone (including one written by an older release)
            // cannot authorize sealing or restarting this daemon epoch.
            if seal {
                return Err(Error::new(
                    ErrorCode::IdConflict,
                    "restart receipt is already recorded",
                ));
            }
            let result = decode_json(&old_result)?;
            commit_transaction(tx, &self.write_faulted)?;
            return Ok((
                WriteAdmission {
                    result,
                    is_new: false,
                },
                Vec::new(),
            ));
        }
        if seal {
            // Recheck under the immediate transaction before gaps and receipt.
            let lossless = semantic_payload["lossless_drain"] == true;
            if lossless && !sources.exited.is_empty() {
                let proven = restart_exited_agents_on(&tx, sources.live)?;
                for (agent, generation) in proven
                    .into_iter()
                    .filter(|key| sources.exited.contains(key))
                {
                    lifecycle::transition_lost_tx(
                        &tx,
                        parse_agent_id(&agent)?,
                        generation,
                        now,
                        core::DAEMON_RESTART_REASON,
                        &AgentLossEvidence::default(),
                        &mut restart_events,
                    )?;
                }
            }
            if has_restart_work_on(&tx, lossless, &[])? {
                return Err(Error::new(
                    ErrorCode::RestartBusy,
                    "admitted work is still running",
                ));
            }
            if lossless {
                let prepare_id = required_string(semantic_payload, "restart_id")?;
                restart_events.push(restart_queue::seal(&tx, &prepare_id, now)?);
            }
            for (agent, generation) in sources.live {
                let agent_num = parse_agent_id(agent)?;
                let current = load_agent_by_num(&tx, agent_num)?.ok_or_else(|| {
                    Error::new(ErrorCode::NotFound, "restart gap Agent was not found")
                })?;
                if *generation <= 0 || current.generation != *generation {
                    return Err(Error::new(
                        ErrorCode::StaleGeneration,
                        "restart gap generation is no longer current",
                    ));
                }
                observer::require_controlled(&current)?;
                if !current.is_terminal() {
                    restart_events.extend(source_handoff::native_restart_gaps_tx(
                        &tx, &current, id, now,
                    )?);
                }
            }
        }
        if method == "daemon.shutdown" && !seal {
            match semantic_payload["mode"].as_str() {
                Some("prepare_restart") if semantic_payload["drain_seconds"].is_u64() => {
                    restart_queue::park(&tx, id)?;
                }
                Some("cancel_restart") => {
                    if let Some(restart_id) = semantic_payload["restart_id"].as_str() {
                        restart_queue::unpark(&tx, restart_id)?;
                        restart_events.push(restart_queue::record_update_cancelled(
                            &tx, restart_id, now,
                        )?);
                    }
                }
                _ => {}
            }
        }
        validate_external_call_id(&tx, id, now)?;
        let pending = method == "cleanup.apply_all" && result["state"] == "running";
        let effect = WriteEffect {
            id,
            effect_id: id,
            settled_at: (!pending).then_some(now),
        };
        insert_effect_write_tx(&tx, effect, principal, method, &digest, &result_json, now)?;
        if principal == "owner" && method == crate::owner_decisions::BATCH_METHOD {
            crate::owner_decisions::enqueue_batch_tx(&tx, id)?;
        }
        let committed = if seal {
            tx.pragma_update(None, "query_only", true)
                .map_err(sql_error!())
                .and_then(|()| commit_transaction(tx, &self.write_faulted))
        } else {
            commit_transaction(tx, &self.write_faulted)
        };
        if seal
            && committed.is_err()
            && !self.write_faulted.corrupt.get()
            && let Err(error) = self.connection.pragma_update(None, "query_only", false)
        {
            let error = sql_error!(error, "PRAGMA query_only = OFF");
            self.write_faulted.record(&error);
            self.write_faulted.defer_recovery();
            if let Some(mut recovery) = self.write_faulted.recovery.get() {
                recovery.undo_failed_seal = true;
                self.write_faulted.recovery.set(Some(recovery));
            }
            return Err(error.with_code(ErrorCode::Unknown));
        }
        committed?;
        Ok((
            WriteAdmission {
                result: result.clone(),
                is_new: true,
            },
            restart_events,
        ))
    }
}

type StoredWriteBinding = (String, String, Vec<u8>, String);

pub(crate) fn insert_write_tx(
    tx: &Transaction<'_>,
    id: &str,
    principal: &str,
    method: &str,
    digest: &[u8],
    result_json: &str,
    now: i64,
) -> Result<()> {
    insert_effect_write_tx(
        tx,
        WriteEffect::direct(id, now),
        principal,
        method,
        digest,
        result_json,
        now,
    )
}

/// A receipt can name a different operation, or be the sole record of
/// an in-flight effect. Only the effect owner can settle the latter.
pub(crate) struct WriteEffect<'a> {
    pub id: &'a str,
    pub effect_id: &'a str,
    pub settled_at: Option<i64>,
}

impl<'a> WriteEffect<'a> {
    pub(crate) fn direct(id: &'a str, now: i64) -> Self {
        Self {
            id,
            effect_id: id,
            settled_at: Some(now),
        }
    }
}

pub(crate) fn insert_effect_write_tx(
    tx: &Transaction<'_>,
    effect: WriteEffect<'_>,
    principal: &str,
    method: &str,
    digest: &[u8],
    result_json: &str,
    now: i64,
) -> Result<()> {
    validate_mutation_admission(tx, effect.id)?;
    insert_write_receipt_tx(tx, effect, principal, method, digest, result_json, now)
}

/// Persist a receipt for an ID already admitted by the caller's transaction.
pub(crate) fn insert_write_receipt_tx(
    tx: &Transaction<'_>,
    effect: WriteEffect<'_>,
    principal: &str,
    method: &str,
    digest: &[u8],
    result_json: &str,
    now: i64,
) -> Result<()> {
    db!(tx.execute(
        "INSERT INTO writes(id, principal, method, payload_digest, result, created_at, effect_id, settled_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
        params![effect.id, principal, method, digest, result_json, now, effect.effect_id, effect.settled_at],
    ));
    Ok(())
}

pub(crate) struct AgentDeleteWriteResult<'a> {
    pub(crate) id: &'a str,
    pub(crate) digest: &'a [u8],
    pub(crate) pending_json: &'a str,
    pub(crate) result_json: &'a str,
}

pub(crate) fn settle_agent_delete_write(
    tx: &Transaction<'_>,
    receipt: AgentDeleteWriteResult<'_>,
) -> rusqlite::Result<usize> {
    tx.execute(
        "UPDATE writes SET result=?1, settled_at=created_at, effect_id=id
                 WHERE id=?2 AND principal='owner' AND method='agent.delete'
                   AND payload_digest=?3 AND result=?4",
        params![
            receipt.result_json,
            receipt.id,
            receipt.digest,
            receipt.pending_json
        ],
    )
}

pub(crate) fn retain_deleted_command_write_tombstones(
    tx: &Transaction<'_>,
    created_at: i64,
) -> rusqlite::Result<usize> {
    tx.execute(
        "INSERT INTO writes(id,principal,method,payload_digest,result,created_at,effect_id,settled_at)
         SELECT c.id,c.principal,c.method,c.payload_digest,'{}',?1,c.id,?1
         FROM deleted_commands d JOIN commands c ON c.id=d.id
         WHERE NOT EXISTS (SELECT 1 FROM writes w WHERE w.id=c.id)",
        [created_at],
    )
}

pub(crate) fn interrupt_running_bulk_cleanup_writes(
    tx: &Transaction<'_>,
    finished_at: i64,
) -> rusqlite::Result<usize> {
    tx.execute(
        "UPDATE writes
             SET result=json_set(result, '$.state', 'interrupted',
                          '$.reason', 'cleanup_worker_lost', '$.finished_at', ?1), settled_at=?1
             WHERE method='cleanup.apply_all' AND json_extract(result, '$.state')='running'",
        [finished_at],
    )
}

pub(crate) struct CleanupWriteResult<'a> {
    pub(crate) id: &'a str,
    pub(crate) principal: &'a str,
    pub(crate) method: &'a str,
    pub(crate) result_json: &'a str,
    pub(crate) finished_at: Option<i64>,
}

pub(crate) fn record_cleanup_write_result(
    tx: &Transaction<'_>,
    receipt: CleanupWriteResult<'_>,
) -> rusqlite::Result<usize> {
    tx.execute(
        "UPDATE writes SET result=?1, settled_at=COALESCE(?5,settled_at)
         WHERE id=?2 AND principal=?3 AND method=?4",
        params![
            receipt.result_json,
            receipt.id,
            receipt.principal,
            receipt.method,
            receipt.finished_at
        ],
    )
}

pub(crate) struct InferenceWriteReceipt<'a> {
    pub(crate) id: &'a str,
    pub(crate) principal: &'a str,
    pub(crate) method: &'a str,
    pub(crate) digest: &'a [u8],
    pub(crate) result_json: &'a str,
    pub(crate) created_at: i64,
    pub(crate) sequence: Option<i64>,
}

pub(crate) fn insert_inference_write_receipt(
    tx: &Connection,
    receipt: InferenceWriteReceipt<'_>,
) -> rusqlite::Result<usize> {
    tx.execute(
        "INSERT INTO writes(id,principal,method,payload_digest,result,created_at,inference_seq) VALUES (?1,?2,?3,?4,?5,?6,?7)",
        params![
            receipt.id,
            receipt.principal,
            receipt.method,
            receipt.digest,
            receipt.result_json,
            receipt.created_at,
            receipt.sequence,
        ],
    )
}

pub(crate) struct ExpiredInferenceWrite<'a> {
    pub(crate) id: &'a str,
    pub(crate) principal: &'a str,
    pub(crate) through_sequence: i64,
}

pub(crate) fn delete_expired_inference_write(
    tx: &Transaction<'_>,
    write: ExpiredInferenceWrite<'_>,
) -> rusqlite::Result<usize> {
    tx.execute(
        "DELETE FROM writes WHERE id=?1 AND principal=?2 AND inference_seq<=?3",
        params![write.id, write.principal, write.through_sequence],
    )
}

pub(crate) const DIRECT_LAUNCH_METHOD: &str = "command.submit.launch";

pub(crate) fn record_launch_intent_write_result(
    tx: &Transaction<'_>,
    view: &core::api::LaunchIntentView,
) -> Result<()> {
    let result = encode_json(view)?;
    let changed = if view.command_id.as_deref() == Some(view.id.as_str()) {
        // Only direct launches keep the reservation ID. Take the exact
        // prepared binding from the command inserted in this transaction.
        tx.execute(
            "UPDATE writes AS w SET method=c.method, payload_digest=c.payload_digest,
                    result=?2, created_at=c.created_at, settled_at=c.created_at
             FROM commands AS c
             WHERE w.id=?1 AND w.method=?3 AND c.id=w.id AND c.principal=w.principal
               AND c.method=?4 AND c.verb='launch'",
            params![view.id, result, DIRECT_LAUNCH_METHOD, COMMAND_METHOD],
        )
    } else {
        tx.execute(
            "UPDATE writes SET result=?2, effect_id=COALESCE(?3,id) WHERE id=?1",
            params![view.id, result, view.command_id],
        )
    }
    .map_err(sql_error!())?;
    if changed != 1 {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "launch intent receipt does not match its admission",
        ));
    }
    Ok(())
}

pub(crate) const PENDING_VAR_SET: &str = "var.set.pending";
pub(crate) const REJECTED_VAR_SET: &str = "var.set.rejected";

impl Store {
    /// An indexed FIFO boundary for a rule that writes a variable directly.
    /// Rechecking the same prefix excludes later admissions, including when
    /// the worker had to recover an uncertain commit.
    pub fn pending_var_write_tail(&self, through: Option<i64>) -> Result<Option<i64>> {
        self.connection
            .query_row(
                "SELECT rowid FROM writes WHERE method='var.set.pending' AND rowid<=?1
                 ORDER BY rowid DESC LIMIT 1",
                [through.unwrap_or(i64::MAX)],
                |row| row.get(0),
            )
            .optional()
            .map_err(sql_error!())
    }
}

/// The partial index contains only pending rows, in insertion order for
/// this one method. The payload is replaced in place by its final receipt.
pub(crate) fn pending_var_writes(
    conn: &Connection,
) -> Result<Vec<(crate::GroupedVarSet, Vec<u8>)>> {
    let mut statement = conn
        .prepare_cached(
            "SELECT id, principal, result, payload_digest FROM writes
         WHERE method='var.set.pending' ORDER BY rowid LIMIT ?1",
        )
        .map_err(sql_error!())?;
    let mut rows = statement
        .query([crate::MAX_VAR_WRITE_GROUP as i64])
        .map_err(sql_error!())?;
    let mut writes = Vec::new();
    while let Some(row) = rows.next().map_err(sql_error!())? {
        let payload: String = row.get(2).map_err(sql_error!())?;
        let write: crate::GroupedVarSet = decode_typed_json(&payload)?;
        if write.request.id != row.get::<_, String>(0).map_err(sql_error!())?
            || write.principal != row.get::<_, String>(1).map_err(sql_error!())?
        {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "variable intent binding changed",
            ));
        }
        writes.push((write, row.get(3).map_err(sql_error!())?));
    }
    Ok(writes)
}

pub(crate) fn settle_var_write_tx(
    tx: &Transaction<'_>,
    id: &str,
    method: &str,
    result: &str,
    now: i64,
) -> Result<()> {
    let changed = tx
        .execute(
            "UPDATE writes SET method=?2, result=?3, created_at=?4, settled_at=?4
         WHERE id=?1 AND method='var.set.pending'",
            params![id, method, result, now],
        )
        .map_err(sql_error!())?;
    if changed != 1 {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "variable intent was not pending",
        ));
    }
    Ok(())
}

pub(crate) struct WriteRetentionBatch {
    pub(crate) cutoff: i64,
    limit: i64,
    candidates: String,
    recheck: String,
}

impl WriteRetentionBatch {
    pub(crate) fn prepare(db: &Connection, cutoff: i64, limit: i64) -> Result<Self> {
        let select = retention::prune_write_select("cleanup_plans");
        let candidates = db
            .query_row(
                &format!("SELECT json_group_array(id) FROM ({select})"),
                rusqlite::named_params! { ":write_cutoff": cutoff, ":write_limit": limit },
                |row| row.get(0),
            )
            .map_err(sql_error!())?;
        let recheck = retention::write_candidates("cleanup_plans", true);
        Ok(Self {
            cutoff,
            limit,
            candidates,
            recheck,
        })
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.candidates == "[]"
    }
}

pub(crate) fn delete_expired_writes(
    tx: &Transaction<'_>,
    batch: WriteRetentionBatch,
) -> Result<usize> {
    tx.execute(
        &format!("DELETE FROM writes WHERE id IN ({})", batch.recheck),
        rusqlite::named_params! {
            ":write_cutoff": batch.cutoff,
            ":write_limit": batch.limit,
            ":candidates": batch.candidates,
        },
    )
    .map_err(sql_error!())
}

/// Whether a remote manager admitted `id`: its `remote.mutation` Event is retained.
pub(crate) fn remote_receipt_on(conn: &Connection, id: &str, method: &str) -> Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM events WHERE kind='remote.mutation'
         AND json_extract(data,'$.request_id')=?1 AND json_extract(data,'$.method')=?2)",
        params![id, method],
        |row| row.get(0),
    )
    .map_err(sql_error!())
}

/// Check the shared ULID namespace at insertion, after authorization and exact
/// replay. Derived and opaque IDs retain their own format rules.
pub(crate) fn validate_mutation_admission(connection: &Connection, id: &str) -> Result<()> {
    let refusal = if let Err(error) = validate_ulid(id) {
        if Ulid::from_string(id).is_err() {
            return Ok(());
        }
        error
    } else {
        let collides: bool = connection
            .prepare_cached(
                "SELECT EXISTS(
                    SELECT 1 FROM commands WHERE length(id)=26 AND id<>upper(id) AND upper(id)=?1
                    UNION ALL
                    SELECT 1 FROM writes WHERE length(id)=26 AND id<>upper(id) AND upper(id)=?1
                    UNION ALL
                    SELECT 1 FROM task_admissions
                        WHERE length(id)=26 AND id<>upper(id) AND upper(id)=?1
                    UNION ALL
                    SELECT 1 FROM completion_digests
                        WHERE length(id)=26 AND id<>upper(id) AND upper(id)=?1
                )",
            )
            .map_err(sql_error!())?
            .query_row([id], |row| row.get(0))
            .map_err(sql_error!())?;
        if !collides {
            return Ok(());
        }
        Error::new(
            ErrorCode::IdConflict,
            "mutation ULID conflicts with a retained noncanonical spelling; use the original stored ID",
        )
    };
    // Restore recreates previously admitted IDs under the exact journal hash
    // guard. The original spelling is part of that evidence.
    if tasks::task_control_replay_active(connection)? {
        return Ok(());
    }
    Err(refusal)
}

pub(crate) fn write_binding(
    connection: &Connection,
    id: &str,
) -> Result<Option<StoredWriteBinding>> {
    // Task operations keep their admissions after retention prunes the shared
    // binding, so their IDs stay reserved. A retained shared binding takes precedence.
    connection
        .query_row(
            "SELECT principal, method, payload_digest, result FROM writes WHERE id = ?1
             UNION ALL
             SELECT principal, method, digest, 'null' FROM task_admissions
             WHERE id = ?1 AND method IN ('task.create', 'task.edit', 'task.cancel', 'task.stop', 'task.resume', 'task.move', 'task.steer',
                 'task.interrupt', 'task.gate.decide', 'task.manager.start', 'task.done', 'task.note', 'task.blocked')
             LIMIT 1",
            [id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .optional()
        .map_err(sql_error!())
}

pub(crate) fn digest_id_bound(connection: &Connection, id: &str) -> Result<bool> {
    connection
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM completion_digests WHERE id = ?1)",
            [id],
            |row| row.get(0),
        )
        .map_err(sql_error!())
}

pub(crate) fn read_cleanup_receipt<T: DeserializeOwned>(json: &str) -> Result<T> {
    serde_json::from_str(json)
        .map_err(|_| Error::new(ErrorCode::SourceIntegrity, "invalid cleanup receipt"))
}

pub(crate) fn replay_cleanup_write<T: DeserializeOwned>(
    conn: &Connection,
    principal: &str,
    id: &str,
    method: &str,
    digest: &[u8],
) -> Result<Option<T>> {
    if let Some((p, m, d, result)) = write_binding(conn, id)? {
        if p != principal || m != method || d != digest {
            return Err(Error::new(
                ErrorCode::IdConflict,
                "cleanup write id has another binding",
            ));
        }
        return read_cleanup_receipt(&result).map(Some);
    }
    if command_binding(conn, id)?.is_some() || digest_id_bound(conn, id)? {
        return Err(Error::new(
            ErrorCode::IdConflict,
            "cleanup id is already in use",
        ));
    }
    Ok(None)
}

/// Shared digest-ID reservation: no public write path may bind a fresh
/// pending digest id. Only the exact registered digest-delivery conversion
/// (through `mail_send_digest_delivery`) may reuse the id.
pub(crate) fn ensure_no_digest_id(
    connection: &Connection,
    id: &str,
    what: &'static str,
) -> Result<()> {
    if digest_id_bound(connection, id)? {
        return Err(Error::new(ErrorCode::IdConflict, what));
    }
    Ok(())
}

pub(crate) fn write_exists(connection: &Connection, id: &str) -> Result<bool> {
    connection
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM writes WHERE id = ?1
                UNION ALL SELECT 1 FROM task_admissions
                WHERE id = ?1 AND method IN ('task.create', 'task.edit', 'task.cancel', 'task.stop', 'task.resume', 'task.move', 'task.steer',
                 'task.interrupt', 'task.gate.decide', 'task.manager.start', 'task.done', 'task.note', 'task.blocked'))",
            [id],
            |row| row.get(0),
        )
        .map_err(sql_error!())
}

/// Historical lookups can include legacy spellings. Admission requires a canonical ID.
pub(crate) fn ulid_timestamp_ms(id: &str) -> Option<i64> {
    Ulid::from_string(id).ok().map(timestamp_ms)
}

fn timestamp_ms(id: Ulid) -> i64 {
    i64::try_from(id.timestamp_ms()).unwrap_or(i64::MAX)
}

pub(crate) fn validate_id_age(id: &str, now: i64) -> Result<()> {
    let created_at = timestamp_ms(validate_ulid(id)?);
    if now.saturating_sub(created_at) > RETRY_WINDOW_MS {
        return Err(Error::new(
            ErrorCode::IdExpired,
            "mutation id is older than the 24-hour retry window",
        )
        .with_field(
            "params.id",
            "ULID minted within the last 24 hours; the window has passed, so mint a fresh ULID for a new write (retries reuse the id returned by the first write)",
        ));
    }
    // A ULID further ahead than the allowed generator-clock skew is a client
    // clock error, not a retry: refusing it at admission keeps every retained
    // id skew-bounded, so the retention floors can promise `id_expired` (and
    // mail `history_gap`) after pruning instead of a re-admitted-as-new id.
    if created_at.saturating_sub(now) > RETRY_CLOCK_SKEW_MS {
        return Err(Error::new(
            ErrorCode::Invalid,
            "mutation id is more than the allowed clock skew in the future",
        )
        .with_field(
            "params.id",
            "ULID with a timestamp within 5 minutes of the daemon clock; check the caller clock and mint a fresh ULID",
        ));
    }
    Ok(())
}

/// Validate a caller-supplied external call ID that has no retained receipt.
/// The retention migration fences pre-upgrade IDs whose receipts may have been
/// pruned under the former 24-hour policy. Exact retained bindings are read
/// back before this check so an existing operation can still be settled.
pub(crate) fn validate_external_call_id(connection: &Connection, id: &str, now: i64) -> Result<()> {
    let created_at = timestamp_ms(validate_ulid(id)?);
    let expired_through: i64 = connection
        .query_row(
            "SELECT expired_through_ms FROM external_call_id_policy WHERE singleton=1",
            [],
            |row| row.get(0),
        )
        .map_err(sql_error!())?;
    if created_at <= expired_through
        || now.saturating_sub(created_at) > EXTERNAL_CALL_RETRY_WINDOW_MS
    {
        return Err(Error::new(
            ErrorCode::IdExpired,
            "external call id is outside the retry window or below the retained expiry fence",
        )
        .with_field(
            "params.id",
            "reuse the original id only while its receipt is retained; otherwise resolve the outcome before starting new work",
        ));
    }
    if created_at.saturating_sub(now) > RETRY_CLOCK_SKEW_MS {
        return Err(Error::new(
            ErrorCode::Invalid,
            "external call id is more than the allowed clock skew in the future",
        ));
    }
    Ok(())
}

pub(crate) fn advance_external_call_id_fence_tx(
    tx: &Transaction<'_>,
    cutoff: i64,
) -> rusqlite::Result<()> {
    tx.execute(
        "UPDATE external_call_id_policy
         SET expired_through_ms = ?1
         WHERE singleton=1 AND expired_through_ms < ?1",
        [cutoff.saturating_add(RETRY_CLOCK_SKEW_MS)],
    )?;
    Ok(())
}
