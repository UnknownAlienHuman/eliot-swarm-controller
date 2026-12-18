//! Plan and apply orchestration, job receipts and manager worktree commands.
use super::native::settle_native_cascade;
use super::*;

type ReservedCleanup = (CleanupPlan, CleanupApplyResponse, Option<Arc<Vec<String>>>);

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum CleanupAdmission {
    Explicit,
    Job,
    Automatic,
}

const CLEANUP_SWEEP_DECISIONS: &str = "cleanup.sweep.decisions";

pub(crate) fn latest_cleanup_sweep_decisions(db: &Connection) -> Result<Option<(i64, i64, Value)>> {
    let latest = db
        .prepare_cached("SELECT seq, ts, data FROM events INDEXED BY events_kind WHERE kind=?1 ORDER BY seq DESC LIMIT 1")
        .map_err(sql_error!())?
        .query_row([CLEANUP_SWEEP_DECISIONS], |row| Ok((row.get(0)?, row.get(1)?, row.get::<_, String>(2)?)))
        .optional()
        .map_err(sql_error!())?;
    latest
        .map(|(seq, ts, data)| Ok((seq, ts, decode_json(&data)?)))
        .transpose()
}

fn cleanup_sweep_payload_changed(previous: Option<&Value>, next: &Value) -> bool {
    previous.map_or_else(|| next["total"].as_u64() != Some(0), |data| data != next)
}

pub enum CleanupJobReceipt {
    Apply(CleanupApplyResponse),
    Bulk(CleanupJobStatus),
}

/// An apply can read back its exact workspace command even after a crash
/// between native removal and cleanup receipt settlement.
pub fn cleanup_worktree_command_id(apply_id: &str, artifact_id: &str) -> Result<String> {
    let apply = validate_ulid(apply_id)?;
    let digest = canonical::digest(&json!(["worktree.remove", apply_id, artifact_id]))?;
    let mut randomness = [0; 16];
    randomness[6..].copy_from_slice(&digest[..10]);
    Ok(Ulid::from_parts(apply.timestamp_ms(), u128::from_be_bytes(randomness)).to_string())
}

impl Store {
    pub fn record_automatic_cleanup(&mut self, data: Value, now: i64) -> Result<Event> {
        self.ensure_writer_healthy()?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        let event =
            insert_daemon_event(&tx, now, "cleanup.automatic", "cleanup", None, None, data)?;
        commit_transaction(tx, &self.write_faulted)?;
        Ok(event)
    }

    pub fn record_automatic_cache_cleanup(
        &mut self,
        items: &[CleanupWorktreeCache],
        now: i64,
    ) -> Result<Event> {
        self.record_automatic_cleanup(
            json!({
                "plan_id": ulid::Ulid::generate().to_string(),
                "worktree_caches": items,
                "items": [],
                "reclaimed_bytes": items.iter().filter_map(|item| item.bytes).sum::<u64>(),
            }),
            now,
        )
    }

    pub fn cleanup_sweep_decisions_changed(
        &self,
        total: usize,
        entries: &[(String, i64, String)],
    ) -> Result<bool> {
        self.cleanup_sweep_payload_needs_record(&json!({"total": total, "worktrees": entries}))
    }

    fn cleanup_sweep_payload_needs_record(&self, next: &Value) -> Result<bool> {
        let previous = latest_cleanup_sweep_decisions(&self.connection)?;
        Ok(cleanup_sweep_payload_changed(
            previous.as_ref().map(|(_, _, data)| data),
            next,
        ))
    }

    pub fn record_cleanup_sweep_decisions(
        &mut self,
        total: usize,
        entries: &[(String, i64, String)],
        now: i64,
    ) -> Result<Option<Event>> {
        let data = json!({"total": total, "worktrees": entries});
        if !self.cleanup_sweep_payload_needs_record(&data)? {
            return Ok(None);
        }
        self.ensure_writer_healthy()?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        let event = insert_daemon_event(
            &tx,
            now,
            CLEANUP_SWEEP_DECISIONS,
            "cleanup",
            None,
            None,
            data,
        )?;
        commit_transaction(tx, &self.write_faulted)?;
        Ok(Some(event))
    }

    pub fn cleanup_replay<T: DeserializeOwned>(
        &self,
        principal: &str,
        id: &str,
        method: &str,
        payload: &Value,
    ) -> Result<Option<T>> {
        replay_cleanup_write(
            &self.connection,
            principal,
            id,
            method,
            &canonical::digest(payload)?,
        )
    }

    pub fn cleanup_job_receipt(&self, principal: &str, id: &str) -> Result<CleanupJobReceipt> {
        self.ensure_committed_reads()?;
        let Some((author, method, _, result)) = write_binding(&self.connection, id)? else {
            return Err(Error::new(ErrorCode::NotFound, "cleanup receipt absent"));
        };
        if !matches!(method.as_str(), "cleanup.apply" | "cleanup.apply_all") {
            return Err(Error::new(ErrorCode::NotFound, "cleanup receipt absent"));
        }
        if author != principal {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "cleanup receipt belongs to another principal",
            ));
        }
        if method == "cleanup.apply" {
            read_cleanup_receipt(&result).map(CleanupJobReceipt::Apply)
        } else {
            read_cleanup_receipt(&result).map(CleanupJobReceipt::Bulk)
        }
    }

    /// Use the authority of one reserved cleanup item without changing its
    /// caller identity or enabling direct Agent worktree commands.
    pub fn submit_manager_worktree_cleanup(
        &mut self,
        principal: &str,
        apply_id: &str,
        artifact_id: &str,
        request: &SubmitCommand,
        now: i64,
    ) -> Result<Admission> {
        self.ensure_writer_healthy()?;
        let candidate =
            reserved_manager_worktree(&self.connection, principal, apply_id, artifact_id)?;
        let artifact = &candidate.artifact;
        let planned_args = manager_worktree_args(&candidate)?;
        if request.verb != "worktree.remove"
            || request.id != cleanup_worktree_command_id(apply_id, artifact_id)?
            || request.target.as_deref() != Some(artifact.agent.as_str())
            || request.expected_generation != Some(artifact.generation)
            || request.args != planned_args
            || !self.cleanup_agent_quiescent(artifact)?
        {
            return Err(manager_cleanup_refused());
        }
        let result = (|| {
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            let admission = admission::submit_manager_worktree_cleanup_tx(
                &tx,
                principal,
                request,
                (apply_id, artifact_id),
                now,
            )?;
            commit_transaction(tx, &self.write_faulted)?;
            Ok(admission)
        })();
        self.fault_on_persistence_error(&result);
        result
    }

    pub fn update_cleanup_job(
        &mut self,
        principal: &str,
        id: &str,
        method: &str,
        mut result: Value,
        finished_at: Option<i64>,
    ) -> Result<()> {
        self.ensure_writer_healthy()?;
        if method == "cleanup.apply_all"
            && let Some(finished_at) = finished_at
        {
            result["finished_at"] = Value::from(finished_at);
        }
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        update_cleanup_result(&tx, principal, id, method, &result, finished_at)?;
        commit_transaction(tx, &self.write_faulted)
    }

    /// An interrupted bulk traversal keeps its last tallies and page receipt.
    /// Daemon startup has exclusive Store custody and never resumes effects.
    pub fn interrupt_bulk_cleanup_jobs(&mut self, now: i64) -> Result<()> {
        self.ensure_writer_healthy()?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        interrupt_running_bulk_cleanup_writes(&tx, now).map_err(sql_error!())?;
        commit_transaction(tx, &self.write_faulted)
    }

    /// Retain one cleanup plan preview. Retention prunes settled and stale
    /// plan rows; the retain itself never refuses admission.
    pub fn retain_cleanup_plan(&mut self, principal: &str, plan: &CleanupPlan) -> Result<()> {
        self.retain_cleanup_plan_page(principal, plan, None)
    }

    pub fn retain_cleanup_plan_page(
        &mut self,
        principal: &str,
        plan: &CleanupPlan,
        listing: Option<&str>,
    ) -> Result<()> {
        self.ensure_writer_healthy()?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        Self::retain_cleanup_plan_tx(&tx, principal, plan, listing)?;
        commit_transaction(tx, &self.write_faulted)
    }

    pub fn cleanup_plan(&self, principal: &str, id: &str) -> Result<CleanupPlan> {
        let row: Option<(String, String)> = self
            .connection
            .query_row(
                "SELECT principal,body FROM cleanup_plans WHERE id=?1",
                [id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()
            .map_err(sql_error!())?;
        let (author, body) =
            row.ok_or_else(|| Error::new(ErrorCode::NotFound, "cleanup plan absent"))?;
        if author != principal {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "cleanup plan belongs to another principal",
            ));
        }
        serde_json::from_str(&body)
            .map_err(|_| Error::new(ErrorCode::SourceIntegrity, "invalid cleanup plan row"))
    }

    // Keep each persisted page bounded and carry over only the explicit
    // selection when the Owner or Agent applies across the same listing.
    fn cleanup_listing_selection(
        &self,
        principal: &str,
        plan: &CleanupPlan,
        selected: &[String],
    ) -> Result<Vec<CleanupCandidate>> {
        let mut candidates: BTreeMap<String, CleanupCandidate> = plan
            .items
            .iter()
            .filter(|item| selected.contains(&item.artifact.id))
            .map(|item| (item.artifact.id.clone(), item.clone()))
            .collect();
        let mut stmt = self.connection.prepare_cached(
            "SELECT item.value FROM cleanup_plans base JOIN cleanup_plans page
              ON page.principal=base.principal AND page.assignment_binding IS base.assignment_binding
              AND json_extract(page.body,'$.listing')=json_extract(base.body,'$.listing')
             CROSS JOIN json_each(page.body,'$.items') item
             WHERE base.id=?1 AND base.principal=?2 AND page.id<>base.id AND page.apply_id IS NULL
               AND json_extract(item.value,'$.artifact.id') IN (SELECT value FROM json_each(?3))
             ORDER BY page.rowid DESC",
        ).map_err(sql_error!())?;
        let mut rows = stmt
            .query(params![plan.plan_id, principal, encode_json(&selected)?])
            .map_err(sql_error!())?;
        while candidates.len() < selected.len() {
            let Some(row) = rows.next().map_err(sql_error!())? else {
                break;
            };
            let raw: String = row.get(0).map_err(sql_error!())?;
            let candidate: CleanupCandidate = serde_json::from_str(&raw)
                .map_err(|_| Error::new(ErrorCode::SourceIntegrity, "invalid cleanup candidate"))?;
            candidates
                .entry(candidate.artifact.id.clone())
                .or_insert(candidate);
        }
        selected.iter().map(|id| {
            candidates.remove(id).filter(|candidate| candidate.verdict == "safe").ok_or_else(|| {
                Error::new(ErrorCode::Invalid, "cleanup selection names an artifact that is not a safe candidate of the plan")
            })
        }).collect()
    }

    /// Persist unknown outcomes before any external effect. A consumed plan cannot
    /// be applied under a different id, even after write-history retention.
    pub fn begin_cleanup_apply(
        &mut self,
        principal: &str,
        request: &CleanupApplyRequest,
        now: i64,
        job: bool,
    ) -> Result<ReservedCleanup> {
        let mode = if job {
            CleanupAdmission::Job
        } else {
            CleanupAdmission::Explicit
        };
        self.reserve_cleanup_apply(principal, request, now, mode)
    }

    pub fn begin_automatic_cleanup_apply(
        &mut self,
        request: &CleanupApplyRequest,
        now: i64,
    ) -> Result<ReservedCleanup> {
        self.reserve_cleanup_apply("owner", request, now, CleanupAdmission::Automatic)
    }

    /// Reconcile an exact retry without admitting new cleanup work.
    pub fn reconcile_cleanup_receipt(
        &mut self,
        principal: &str,
        request: &CleanupApplyRequest,
    ) -> Result<Option<(CleanupPlan, CleanupApplyResponse)>> {
        self.ensure_writer_healthy()?;
        request.validate()?;
        let payload = serde_json::to_value(request)
            .map_err(|_| Error::new(ErrorCode::Invalid, "cleanup request cannot encode"))?;
        // Exact replay precedes plan load: a settled plan may already have
        // been reclaimed from the ledger while its receipt is retained, and
        // the retry must still read back the retained response instead of
        // `not_found` for the missing plan row.
        if let Some(mut response) = self.cleanup_replay::<CleanupApplyResponse>(
            principal,
            &request.id,
            "cleanup.apply",
            &payload,
        )? {
            let plan = match self.cleanup_plan(principal, &request.plan_id) {
                Ok(plan) => plan,
                Err(error) if error.code == ErrorCode::NotFound => CleanupPlan {
                    plan_id: request.plan_id.clone(),
                    created_at: 0,
                    items: Vec::new(),
                    worktree_caches: Vec::new(),
                    held_worktrees: Vec::new(),
                    inventory_issues: Vec::new(),
                    truncated: false,
                    continuation: None,
                },
                Err(error) => return Err(error),
            };
            if response.items.iter().any(|item| item.outcome == "unknown") {
                let tx = self
                    .connection
                    .transaction_with_behavior(TransactionBehavior::Immediate)
                    .map_err(sql_error!())?;
                replay::reconcile_worktrees(&tx, principal, request, &plan, &mut response)?;
                commit_transaction(tx, &self.write_faulted)?;
            }
            return Ok(Some((plan, response)));
        }
        Ok(None)
    }

    fn reserve_cleanup_apply(
        &mut self,
        principal: &str,
        request: &CleanupApplyRequest,
        now: i64,
        mode: CleanupAdmission,
    ) -> Result<ReservedCleanup> {
        if let Some((plan, response)) = self.reconcile_cleanup_receipt(principal, request)? {
            return Ok((plan, response, None));
        }
        let mut plan = self.cleanup_plan(principal, &request.plan_id)?;
        validate_external_call_id(&self.connection, &request.id, now)?;
        let mut selected_plan = None;
        if let Some(selected) = &request.artifacts {
            // Nested bindings are explicitly selectable but never a second dispatch.
            let selected: Vec<_> =
                selected
                    .iter()
                    .filter(|id| {
                        !plan.items.iter().any(|root| {
                            root.verdict == "safe"
                                && root.artifact.workspace_native_session()
                                && request.selects(&root.artifact.id)
                                && root.native_cascade.iter().flatten().any(|child| {
                                    child.artifact.as_ref().is_some_and(|a| a.id == **id)
                                })
                        })
                    })
                    .cloned()
                    .collect();
            if selected.iter().any(|id| {
                !plan
                    .items
                    .iter()
                    .any(|item| item.verdict == "safe" && item.artifact.id == *id)
            }) {
                plan.items = self.cleanup_listing_selection(principal, &plan, &selected)?;
                selected_plan = Some(encode_json(&plan)?);
            }
        }
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        let response =
            Self::admit_cleanup_apply_tx(&tx, principal, request, &plan, selected_plan, now, mode)?;
        commit_transaction(tx, &self.write_faulted)?;
        let paths = self.track_cleanup_attempt(&plan, &response);
        Ok((plan, response, Some(paths)))
    }

    pub(crate) fn track_cleanup_attempt(
        &mut self,
        plan: &CleanupPlan,
        response: &CleanupApplyResponse,
    ) -> Arc<Vec<String>> {
        let paths = Arc::new(
            plan.items
                .iter()
                .zip(&response.items)
                .filter(|(_, outcome)| outcome.outcome == "unknown")
                .flat_map(|(item, _)| {
                    // A root DELETE also owns its registered descendants until settlement.
                    std::iter::once(item.artifact.path.clone()).chain(
                        item.native_cascade
                            .iter()
                            .flatten()
                            .filter_map(|child| child.artifact.as_ref())
                            .map(|artifact| artifact.path.clone()),
                    )
                })
                .collect(),
        );
        self.cleanup_attempts
            .retain(|attempt| attempt.strong_count() != 0);
        self.cleanup_attempts.push(Arc::downgrade(&paths));
        paths
    }

    pub fn settle_project_cleanup(
        &mut self,
        request: &CleanupApplyRequest,
        response: &CleanupApplyResponse,
    ) -> Result<()> {
        self.ensure_writer_healthy()?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        update_cleanup_receipt(&tx, "owner", request, response)?;
        commit_transaction(tx, &self.write_faulted)
    }

    pub fn settle_cleanup_item(
        &mut self,
        principal: &str,
        request: &CleanupApplyRequest,
        response: &mut CleanupApplyResponse,
        artifact: &ArtifactView,
        outcome: &CleanupItemOutcome,
        preserved_archive: Option<&str>,
    ) -> Result<()> {
        self.ensure_writer_healthy()?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        if artifact.kind != ArtifactKind::NativeSession {
            if let Some(oid) = preserved_archive {
                ledger::record_preserved_archive_tx(&tx, &request.id, artifact, oid)?;
            }
            Self::settle_cleanup_item_tx(&tx, principal, request, response, artifact, outcome)?;
            return commit_transaction(tx, &self.write_faulted);
        }
        let mut outcome = outcome.clone();
        settle_native_cascade(&tx, principal, request, artifact, &mut outcome)?;
        let mut settled = response.clone();
        let root = settled
            .items
            .iter_mut()
            .find(|item| item.artifact_id == artifact.id)
            .ok_or_else(native_cascade_custody_changed)?;
        *root = outcome.clone();
        for child in outcome.native_cascade.iter().flatten() {
            if let Some(row) = &child.artifact
                && let Some(item) = settled
                    .items
                    .iter_mut()
                    .find(|item| item.artifact_id == row.id)
            {
                item.outcome = if child.already_removed()
                    || outcome.native_effects.contains(&child.native_ref)
                {
                    "removed"
                } else if outcome.outcome == "unknown" {
                    "unknown"
                } else {
                    "skipped"
                }
                .to_owned();
                item.reason = Some("native_cascade".to_owned());
            }
        }
        Self::settle_cleanup_item_tx(&tx, principal, request, &settled, artifact, &outcome)?;
        commit_transaction(tx, &self.write_faulted)?;
        *response = settled;
        Ok(())
    }
}

pub(super) fn update_cleanup_receipt(
    tx: &Transaction<'_>,
    principal: &str,
    request: &CleanupApplyRequest,
    response: &CleanupApplyResponse,
) -> Result<()> {
    // An item outcome is progress, not the end of the enclosing job.
    update_cleanup_result(tx, principal, &request.id, "cleanup.apply", response, None)
}

fn update_cleanup_result(
    tx: &Transaction<'_>,
    principal: &str,
    id: &str,
    method: &str,
    response: &impl serde::Serialize,
    finished_at: Option<i64>,
) -> Result<()> {
    let changed = record_cleanup_write_result(
        tx,
        CleanupWriteResult {
            result_json: &encode_json(response)?,
            id,
            principal,
            method,
            finished_at,
        },
    )
    .map_err(sql_error!())?;
    if changed != 1 {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "cleanup receipt disappeared",
        ));
    }
    Ok(())
}

pub(super) fn prior_project_cleanup(
    tx: &Transaction<'_>,
    apply_id: &str,
    artifact: &ArtifactView,
) -> Result<bool> {
    // The receipt fences the exact project/settings revision even across
    // plans and restart. Retention pins unresolved project cleanup receipts.
    tx.query_row(
        "SELECT EXISTS(
           SELECT 1 FROM cleanup_plans p
             JOIN json_each(p.body, '$.items') i
             JOIN writes w ON w.id=p.apply_id
            WHERE p.principal='owner' AND p.apply_id <> ?3
              AND json_extract(i.value, '$.verdict')='safe'
              AND json_extract(i.value, '$.artifact.kind')='project_registration'
              AND json_extract(i.value, '$.artifact.project')=?1
              AND json_extract(i.value, '$.artifact.identity')=?2
              AND EXISTS(
                  SELECT 1 FROM json_each(w.result, '$.items') r
                   WHERE json_extract(r.value, '$.artifact_id')=json_extract(i.value, '$.artifact.id')
                     AND json_extract(r.value, '$.outcome')='unknown'
              )
         )",
        params![artifact.project, artifact.identity, apply_id], |row| row.get(0),
    ).map_err(sql_error!())
}

/// Fence resume at admission and dispatch while cleanup is unknown, or after
/// the current native session has been removed but before its Agent is deleted.
fn manager_cleanup_refused() -> Error {
    Error::new(
        ErrorCode::NotAllowed,
        "worktree removal has no matching manager cleanup reservation",
    )
}

fn reserved_manager_worktree(
    connection: &Connection,
    principal: &str,
    apply_id: &str,
    artifact_id: &str,
) -> Result<CleanupCandidate> {
    let row: Option<(String, String)> = connection
        .query_row(
            "SELECT w.result, p.body
             FROM writes w JOIN cleanup_plans p ON p.id = json_extract(w.result, '$.plan_id')
             WHERE w.id = ?1 AND w.principal = ?2 AND w.method = 'cleanup.apply'
               AND p.apply_id = w.id AND p.principal = w.principal",
            params![apply_id, principal],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()
        .map_err(sql_error!())?;
    let (receipt, plan) = row.ok_or_else(manager_cleanup_refused)?;
    let receipt: CleanupApplyResponse = serde_json::from_str(&receipt)
        .map_err(|_| Error::new(ErrorCode::SourceIntegrity, "invalid cleanup receipt"))?;
    let plan: CleanupPlan = serde_json::from_str(&plan)
        .map_err(|_| Error::new(ErrorCode::SourceIntegrity, "invalid cleanup plan row"))?;
    let reserved = receipt.items.iter().any(|item| {
        item.artifact_id == artifact_id
            && item.outcome == "unknown"
            && item.reason.as_deref() == Some("attempt_reserved")
    });
    let candidate = plan.items.into_iter().find(|item| {
        item.artifact.id == artifact_id
            && item.artifact.kind == ArtifactKind::Worktree
            && item.verdict == "safe"
    });
    let candidate = candidate.ok_or_else(manager_cleanup_refused)?;
    if !principal.starts_with("agent:")
        || receipt.state != Some(CleanupJobState::Running)
        || !reserved
        || !Store::cleanup_authorized_at(connection, principal, &candidate.artifact)?
    {
        return Err(manager_cleanup_refused());
    }
    Ok(candidate)
}

fn manager_worktree_args(candidate: &CleanupCandidate) -> Result<Value> {
    if candidate.reason == "already_absent" {
        return Ok(json!({"observe_missing": true}));
    }
    let tip = candidate
        .artifact
        .git
        .as_ref()
        .and_then(|git| git.planned_tip.as_deref())
        .ok_or_else(manager_cleanup_refused)?;
    Ok(json!({"expected_tip": tip}))
}

pub(crate) fn require_manager_cleanup_dispatch(
    connection: &Connection,
    command: &Command,
    binding: &Value,
) -> Result<()> {
    let apply_id = binding["apply_id"]
        .as_str()
        .ok_or_else(manager_cleanup_refused)?;
    let artifact_id = binding["artifact_id"]
        .as_str()
        .ok_or_else(manager_cleanup_refused)?;
    let candidate =
        reserved_manager_worktree(connection, &command.principal, apply_id, artifact_id)?;
    let artifact = &candidate.artifact;
    let planned_args = manager_worktree_args(&candidate)?;
    if command.id != cleanup_worktree_command_id(apply_id, artifact_id)?
        || command.target.as_deref() != Some(artifact.agent.as_str())
        || command.generation != Some(artifact.generation)
        || command.args.get("expected_tip") != planned_args.get("expected_tip")
        || command.args.get("observe_missing") != planned_args.get("observe_missing")
    {
        return Err(manager_cleanup_refused());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cleanup_sweep_decisions_change_only_with_the_visible_payload() {
        let empty = json!({"total": 0, "worktrees": []});
        let dirty = json!({"total": 1, "worktrees": [["a1", 2, "dirty"]]});
        let unmerged = json!({"total": 1, "worktrees": [["a1", 2, "unmerged"]]});
        let other = json!({"total": 1, "worktrees": [["a2", 2, "dirty"]]});
        let more = json!({"total": 2, "worktrees": [["a1", 2, "dirty"]]});

        assert!(!cleanup_sweep_payload_changed(None, &empty));
        assert!(cleanup_sweep_payload_changed(None, &dirty));
        assert!(!cleanup_sweep_payload_changed(Some(&dirty), &dirty));
        assert!(cleanup_sweep_payload_changed(Some(&dirty), &unmerged));
        assert!(cleanup_sweep_payload_changed(Some(&dirty), &other));
        assert!(cleanup_sweep_payload_changed(Some(&dirty), &more));
        assert!(cleanup_sweep_payload_changed(Some(&dirty), &empty));
        assert!(!cleanup_sweep_payload_changed(Some(&empty), &empty));
    }

    #[test]
    fn unchanged_cleanup_sweep_preserves_owner_revision_and_snooze() {
        use eliot_core::api::{
            OwnerDecideRequest, OwnerInboxItemRef, OwnerInboxKind,
            harness::{HarnessCapabilities, ProfileCapabilities, SUPPORTED_HARNESSES},
            instructions::InstructionInventoryPath,
            native_profile::NativeSubagentsPolicy,
        };

        // Store requires adapter metadata at startup even though this test
        // neither launches nor exercises a harness.
        const INVENTORY: &[InstructionInventoryPath] = &[InstructionInventoryPath {
            path: "AGENTS.md",
            inventory_rank: 0,
            primary_rank: 0,
        }];
        eliot_core::api::register_harness_capabilities(SUPPORTED_HARNESSES.iter().enumerate().map(
            |(index, &name)| {
                (
                    name,
                    HarnessCapabilities {
                        documentation_section: Some("cleanup regression"),
                        instruction_inventory: if index == 0 { INVENTORY } else { &[] },
                        profile: ProfileCapabilities {
                            native_subagents_policy: Some(NativeSubagentsPolicy::deny_by_default()),
                            ..Default::default()
                        },
                        ..Default::default()
                    },
                )
            },
        ))
        .unwrap();

        struct TempStore(std::path::PathBuf);
        impl Drop for TempStore {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }

        let path = std::env::temp_dir().join(format!("eliot-cleanup-sweep-{}", Ulid::generate()));
        std::fs::create_dir(&path).unwrap();
        let temp = TempStore(path);
        let path = temp.0.join("eliot.db");
        let mut store = Store::open(&path).unwrap();
        let confirmed = Default::default();
        let dirty = [("a1".to_owned(), 2, "dirty".to_owned())];
        let unmerged = [("a1".to_owned(), 2, "unmerged".to_owned())];
        let now = i64::try_from(Ulid::generate().timestamp_ms()).unwrap();
        let decision = |at| {
            Store::open_read_only(&path)
                .unwrap()
                .owner_projection_from_snapshot(
                    at,
                    &confirmed,
                    Some(crate::OwnerInboxPage {
                        after: None,
                        aged_only: false,
                        limit: 50,
                    }),
                )
                .unwrap()
                .items
                .into_iter()
                .find(|item| item.kind == OwnerInboxKind::CleanupWorktrees)
        };

        assert!(!store.cleanup_sweep_decisions_changed(0, &[]).unwrap());
        assert!(
            store
                .record_cleanup_sweep_decisions(0, &[], now)
                .unwrap()
                .is_none()
        );

        let first = store
            .record_cleanup_sweep_decisions(1, &dirty, now)
            .unwrap()
            .unwrap();
        assert_eq!(
            first.data,
            json!({"total": 1, "worktrees": [["a1", 2, "dirty"]]})
        );
        let initial = decision(now + 10).unwrap();
        assert_eq!(initial.age_ms, 10);

        assert!(!store.cleanup_sweep_decisions_changed(1, &dirty).unwrap());
        assert!(
            store
                .record_cleanup_sweep_decisions(1, &dirty, now + 20)
                .unwrap()
                .is_none()
        );
        let repeated = decision(now + 30).unwrap();
        assert_eq!(repeated.revision, initial.revision);
        assert_eq!(repeated.age_ms, 30);

        let request = OwnerDecideRequest {
            id: Ulid::generate().to_string(),
            item: OwnerInboxItemRef {
                kind: initial.kind,
                subject: initial.subject,
                revision: initial.revision,
            },
            choice: "snooze".to_owned(),
            args: None,
        };
        store
            .admit_owner_decision(&request, Ulid::generate().to_string(), now + 40, &confirmed)
            .unwrap();
        assert!(decision(now + 50).is_none());
        assert!(
            store
                .record_cleanup_sweep_decisions(1, &dirty, now + 60)
                .unwrap()
                .is_none()
        );
        assert!(decision(now + 70).is_none());

        assert!(store.cleanup_sweep_decisions_changed(1, &unmerged).unwrap());
        let changed = store
            .record_cleanup_sweep_decisions(1, &unmerged, now + 80)
            .unwrap()
            .unwrap();
        let visible = decision(now + 90).unwrap();
        assert!(changed.seq > first.seq);
        assert_ne!(visible.revision, repeated.revision);
        assert_eq!(visible.age_ms, 10);
        assert!(visible.instructions.unwrap().contains("(unmerged)"));

        assert!(store.cleanup_sweep_decisions_changed(0, &[]).unwrap());
        assert!(
            store
                .record_cleanup_sweep_decisions(0, &[], now + 100)
                .unwrap()
                .is_some()
        );
        assert!(decision(now + 110).is_none());
        assert!(!store.cleanup_sweep_decisions_changed(0, &[]).unwrap());
        assert!(
            store
                .record_cleanup_sweep_decisions(0, &[], now + 120)
                .unwrap()
                .is_none()
        );
    }
}
