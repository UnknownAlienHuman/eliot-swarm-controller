//! Explicit cleanup jobs outlive their admission RPC, while the Store owns
//! the original binding, every attempt fence and the visible progress.
use super::*;
use crate::rpc_latency::StoreChecks as _;
use eliot_core::ErrorCode;
use eliot_store::CleanupJobReceipt;

const APPLY: &str = "cleanup.apply";
const APPLY_ALL: &str = "cleanup.apply_all";
const OWNER: &str = "owner";

pub(super) struct CleanupWorker(Router, String);

impl Drop for CleanupWorker {
    fn drop(&mut self) {
        let mut active = self.0.inner.cleanup_worker.lock_recover();
        if active.as_deref() == Some(&self.1) {
            *active = None;
            drop(active);
            self.0.signal_progress();
        }
    }
}

impl Router {
    pub(in crate::router) async fn cleanup_apply(
        &self,
        params: RpcParams<'_, CleanupApplyRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<CleanupApplyResponse>> {
        let request = params.decode_with(|raw| {
            coordination::decode_coordination_request(
                raw,
                &self.inner.secrets,
                APPLY,
                CleanupApplyRequest::validate,
            )
        })?;
        if request.delete_remote {
            require_owner(principal)?;
        }
        let name = principal_name(principal);
        let mut store = self.inner.store.admission().await;
        // A busy slot permits readback only. Reconcile late worktree results
        // for an inactive job without competing with its own live worker.
        let worker = match self.claim_cleanup_worker(&request.id) {
            Ok(worker) => worker,
            Err(error) => {
                let active = self.cleanup_worker_is_live(&request.id);
                let retained = if active {
                    store.cleanup_apply_replay(&name, &request.id, APPLY, &encoded(&request)?)?
                } else {
                    store
                        .reconcile_cleanup_receipt(&name, &request)?
                        .map(|(_, response)| response)
                };
                return cleanup_reply(visible_apply(retained.ok_or(error)?, active));
            }
        };
        // One Store statement replays and reserves under the writer lock, so an
        // unrelated write cannot invalidate the admission. A None attempt is the
        // retained receipt, including late worktree reconciliation.
        let (plan, mut response, attempt) =
            store.begin_cleanup_apply(&name, &request, now_ms(), true)?;
        if attempt.is_none() {
            if self.resume_native_apply(worker, &mut store, &name, &request, &plan, &response)? {
                response.state = Some(CleanupJobState::Running);
                return cleanup_reply(visible_apply(response, true));
            }
            let active = self.cleanup_worker_is_live(&request.id);
            return cleanup_reply(visible_apply(response, active));
        }
        let accepted = visible_apply(response.clone(), true);
        tokio::spawn(async move {
            let _attempt = attempt;
            let router = &worker.0;
            let result = router
                .run_cleanup_page(
                    &name,
                    &request,
                    &plan,
                    &mut response,
                    CleanupApplyMode::Manual,
                )
                .await;
            response.state = Some(settlement_state(&result));
            let settle = router
                .persist_apply_status(&name, &request.id, &response)
                .await;
            router.log_cleanup_error(&request.id, result.and(settle));
        });
        cleanup_reply(accepted)
    }

    /// Only the bound native items may run again. Ordinary commands, project
    /// mutations and worktree removals keep their original dispatch fence.
    pub(super) fn resume_native_apply(
        &self,
        worker: CleanupWorker,
        store: &mut crate::rpc_latency::StoreAdmission<'_>,
        principal: &str,
        request: &CleanupApplyRequest,
        plan: &CleanupPlan,
        response: &CleanupApplyResponse,
    ) -> Result<bool> {
        let Some(attempt) = store.reserve_native_recovery(principal, request, plan, response)?
        else {
            return Ok(false);
        };
        let (principal, request, plan, mut response) = (
            principal.to_owned(),
            request.clone(),
            plan.clone(),
            response.clone(),
        );
        if response.state.is_some() {
            response.state = Some(CleanupJobState::Running);
            store.update_cleanup_job(&principal, &request.id, APPLY, encoded(&response)?, None)?;
        }
        tokio::spawn(async move {
            let _attempt = attempt;
            let router = &worker.0;
            let result = router
                .apply_cleanup_artifacts(
                    &principal,
                    &request,
                    &plan,
                    &mut response,
                    CleanupApplyMode::Recovery,
                )
                .await;
            let settle = if response.state.is_some() {
                response.state = Some(settlement_state(&result));
                router
                    .persist_apply_status(&principal, &request.id, &response)
                    .await
            } else {
                Ok(())
            };
            router.log_cleanup_error(&request.id, result.and(settle));
        });
        Ok(true)
    }

    pub(in crate::router) async fn cleanup_apply_all(
        &self,
        params: RpcParams<'_, CleanupApplyAllRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<CleanupJobStatus>> {
        require_owner(principal)?;
        let request = params.decode_with(|raw| {
            coordination::decode_coordination_request(
                raw,
                &self.inner.secrets,
                APPLY_ALL,
                CleanupApplyAllRequest::validate,
            )
        })?;
        let payload = encoded(&request)?;
        let mut store = self.inner.store.admission().await;
        // Reserve the slot before persisting Running. A busy slot can still
        // serve an exact retry, but must never leave an unstarted job behind.
        let worker = match self.claim_cleanup_worker(&request.id) {
            Ok(worker) => worker,
            Err(error) => {
                let retained = store
                    .cleanup_bulk_replay(OWNER, &request.id, APPLY_ALL, &payload)?
                    .ok_or(error)?;
                return cleanup_reply(self.visible_bulk_status(
                    &store,
                    OWNER,
                    retained,
                    self.cleanup_worker_is_live(&request.id),
                )?);
            }
        };
        let mut status = CleanupJobStatus {
            id: request.id.clone(),
            state: CleanupJobState::Running,
            tally: CleanupTally::default(),
            apply: None,
            current_apply_id: None,
            reason: None,
        };
        let accepted = status.clone();
        let accepted_value = encoded(&accepted)?;
        let admission = store.record_write(
            &request.id,
            OWNER,
            APPLY_ALL,
            &payload,
            &accepted_value,
            now_ms(),
        )?;
        if !admission.is_new {
            drop(worker);
            let retained: CleanupJobStatus = serde_json::from_value(admission.result)
                .map_err(|_| Error::new(ErrorCode::SourceIntegrity, "invalid cleanup receipt"))?;
            return cleanup_reply(self.visible_bulk_status(&store, OWNER, retained, false)?);
        }
        tokio::spawn(async move {
            let router = &worker.0;
            let result = router
                .run_bulk_cleanup(request.plan_request(), &mut status)
                .await;
            status.state = settlement_state(&result);
            status.reason = result
                .as_ref()
                .err()
                .map(|error| error.code.as_str().to_owned());
            let settle = router.persist_bulk_status(&status).await;
            router.log_cleanup_error(&status.id, result.and(settle));
        });
        cleanup_reply(accepted)
    }

    pub(in crate::router) async fn cleanup_status(
        &self,
        params: RpcParams<'_, CleanupStatusRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<CleanupJobStatus>> {
        let request = params.decode_with(|raw| {
            coordination::decode_coordination_request(
                raw,
                &self.inner.secrets,
                "cleanup.status",
                CleanupStatusRequest::validate,
            )
        })?;
        let store = self.inner.store.readers().snapshot()?;
        cleanup_reply(self.read_cleanup_status(&store, &principal_name(principal), &request.id)?)
    }

    pub(super) fn check_cleanup_admission(&self) -> Result<()> {
        self.check_cleanup_slot(self.inner.cleanup_worker.lock_recover().as_deref())
    }

    fn check_cleanup_slot(&self, active: Option<&str>) -> Result<()> {
        if self.inner.mode.load(Ordering::SeqCst) != MODE_OPEN {
            return Err(Error::new(
                ErrorCode::BadState,
                "daemon admission is closed",
            ));
        }
        if active.is_some() {
            return Err(Error::new(
                ErrorCode::Busy,
                "a cleanup apply is already running",
            ));
        }
        Ok(())
    }

    pub(super) fn claim_cleanup_worker(&self, id: &str) -> Result<CleanupWorker> {
        let mut active = self.inner.cleanup_worker.lock_recover();
        self.check_cleanup_slot(active.as_deref())?;
        *active = Some(id.to_owned());
        Ok(CleanupWorker(self.clone(), id.to_owned()))
    }

    pub(super) fn cleanup_worker_is_live(&self, id: &str) -> bool {
        self.inner.cleanup_worker.lock_recover().as_deref() == Some(id)
    }

    fn read_cleanup_status(
        &self,
        store: &eliot_store::Store,
        principal: &str,
        id: &str,
    ) -> Result<CleanupJobStatus> {
        let live = self.cleanup_worker_is_live(id);
        match store.cleanup_job_receipt(principal, id)? {
            CleanupJobReceipt::Apply(apply) => Ok(page_status(id, apply, live)),
            CleanupJobReceipt::Bulk(status) => {
                self.visible_bulk_status(store, principal, status, live)
            }
        }
    }

    fn visible_bulk_status(
        &self,
        store: &impl crate::rpc_latency::StoreChecks,
        principal: &str,
        mut status: CleanupJobStatus,
        live: bool,
    ) -> Result<CleanupJobStatus> {
        if status.state == CleanupJobState::Running && !live {
            status.state = CleanupJobState::Interrupted;
            status.reason = Some("cleanup_worker_lost".to_owned());
        }
        if let Some(page) = status.current_apply_id.take() {
            match store.cleanup_job_receipt(principal, &page) {
                Ok(CleanupJobReceipt::Apply(apply)) => status
                    .tally
                    .count(&apply, status.state == CleanupJobState::Running),
                Ok(CleanupJobReceipt::Bulk(_)) => {
                    return Err(Error::new(
                        ErrorCode::SourceIntegrity,
                        "invalid cleanup receipt",
                    ));
                }
                Err(error) if error.code == ErrorCode::NotFound => {}
                Err(error) => return Err(error),
            }
        }
        Ok(status)
    }

    async fn run_cleanup_page(
        &self,
        name: &str,
        request: &CleanupApplyRequest,
        plan: &CleanupPlan,
        response: &mut CleanupApplyResponse,
        mode: CleanupApplyMode<'_>,
    ) -> Result<()> {
        self.check_cleanup_worker_shutdown()?;
        self.apply_project_registrations(request, plan, response)
            .await?;
        self.apply_cleanup_artifacts(name, request, plan, response, mode)
            .await
    }

    async fn run_bulk_cleanup(
        &self,
        mut request: CleanupPlanRequest,
        status: &mut CleanupJobStatus,
    ) -> Result<()> {
        let mut native_kept = HashSet::new();
        let inventory = loop {
            self.check_cleanup_worker_shutdown()?;
            let mut page = match self
                .cleanup_plan_page(
                    request.clone(),
                    &Principal::Owner,
                    None,
                    false,
                    Some(&mut status.tally),
                )
                .await
            {
                Ok(page) => page,
                Err(error) => {
                    record_page_error(&mut status.tally, &error);
                    self.persist_bulk_status(status).await?;
                    break Err(error);
                }
            };
            status.tally.inventory_issues += page.inventory_issues.len() as u64;
            let after = page.continuation.take();
            self.apply_bulk_page(page, status, &mut native_kept).await?;
            let Some(after) = after else { break Ok(()) };
            if request.continuation.as_ref() == Some(&after) {
                let error = Error::new(ErrorCode::Internal, "cleanup inventory did not advance");
                record_page_error(&mut status.tally, &error);
                break Err(error);
            }
            request.continuation = Some(after);
        };

        let projects = self
            .apply_bulk_projects(&request, status, &mut native_kept)
            .await;
        inventory.and(projects)
    }

    async fn apply_bulk_projects(
        &self,
        request: &CleanupPlanRequest,
        status: &mut CleanupJobStatus,
        native_kept: &mut HashSet<String>,
    ) -> Result<()> {
        // Project removals change the settings revision used by preview
        // continuations. Snapshot project identities once, then recheck each
        // bounded batch against its current settings revision.
        let (projects, _) = self
            .plan_project_registrations(request)
            .await
            .inspect_err(|error| record_page_error(&mut status.tally, error))?;
        for batch in projects.chunks(MAX_CLEANUP_ITEMS) {
            self.check_cleanup_worker_shutdown()?;
            let (current, _) = match self.plan_project_registrations(request).await {
                Ok(current) => current,
                Err(error) => {
                    count_unstarted_page(batch, &mut status.tally, native_kept, &error);
                    self.persist_bulk_status(status).await?;
                    continue;
                }
            };
            let by_id: HashMap<_, _> = current
                .into_iter()
                .map(|item| (item.artifact.project.clone(), item))
                .collect();
            let mut items = batch.to_vec();
            for item in items.iter_mut().filter(|item| item.verdict == "safe") {
                if let Some(current) = by_id.get(&item.artifact.project)
                    && current.artifact.path == item.artifact.path
                {
                    *item = current.clone();
                } else {
                    item.verdict = "keep".to_owned();
                    item.reason = "identity_changed".to_owned();
                }
            }
            let now = now_ms();
            let plan = CleanupPlan {
                plan_id: ulid::Ulid::generate().to_string(),
                created_at: now,
                items,
                worktree_caches: Vec::new(),
                held_worktrees: Vec::new(),
                inventory_issues: Vec::new(),
                truncated: false,
                continuation: None,
            };
            self.apply_bulk_page(plan, status, native_kept).await?;
        }
        Ok(())
    }

    async fn apply_bulk_page(
        &self,
        plan: CleanupPlan,
        status: &mut CleanupJobStatus,
        native_kept: &mut HashSet<String>,
    ) -> Result<()> {
        if plan.items.iter().any(|item| item.verdict == "safe") {
            let request = CleanupApplyRequest {
                id: ulid::Ulid::generate().to_string(),
                plan_id: plan.plan_id.clone(),
                delete_remote: false,
                artifacts: None,
            };
            status.current_apply_id = Some(request.id.clone());
            self.persist_bulk_status(status).await?;
            let admission = {
                let mut store = self.inner.store.admission().await;
                self.check_cleanup_worker_shutdown()?;
                let now = now_ms();
                store
                    .retain_cleanup_plan(OWNER, &plan, now)
                    .and_then(|()| store.begin_cleanup_apply(OWNER, &request, now, false))
            };
            let (_, mut response, _attempt) = match admission {
                Ok(admission) => admission,
                Err(error) => {
                    count_unstarted_page(&plan.items, &mut status.tally, native_kept, &error);
                    status.current_apply_id = None;
                    return self.persist_bulk_status(status).await;
                }
            };
            if let Err(error) = self
                .run_cleanup_page(
                    OWNER,
                    &request,
                    &plan,
                    &mut response,
                    CleanupApplyMode::Bulk(native_kept),
                )
                .await
            {
                if error.code == ErrorCode::Interrupted
                    || self.inner.store.admission().await.is_write_faulted()
                {
                    return Err(error);
                }
                record_page_error(&mut status.tally, &error);
            }
            for (item, outcome) in plan.items.iter().zip(&response.items) {
                if item.artifact.kind == ArtifactKind::NativeSession
                    && matches!(item.verdict.as_str(), "safe" | "failed")
                    && outcome.outcome != "removed"
                {
                    keep_native_workspace(native_kept, &item.artifact);
                }
            }
            status.tally.count(&response, false);
            status.current_apply_id = None;
        } else {
            for item in &plan.items {
                count_unstarted_item(item, &mut status.tally, native_kept);
            }
        }
        status.tally.pages += 1;
        self.persist_bulk_status(status).await
    }

    async fn persist_apply_status(
        &self,
        principal: &str,
        id: &str,
        response: &CleanupApplyResponse,
    ) -> Result<()> {
        self.inner
            .store
            .update_cleanup_job(
                principal,
                id,
                APPLY,
                encoded(response)?,
                (response.state != Some(CleanupJobState::Running)).then(now_ms),
            )
            .await
    }

    async fn persist_bulk_status(&self, status: &CleanupJobStatus) -> Result<()> {
        self.inner
            .store
            .update_cleanup_job(
                OWNER,
                &status.id,
                APPLY_ALL,
                encoded(status)?,
                (status.state != CleanupJobState::Running).then(now_ms),
            )
            .await
    }

    pub(super) fn check_cleanup_worker_shutdown(&self) -> Result<()> {
        if self.is_force_requested() {
            return Err(Error::new(
                ErrorCode::Interrupted,
                "forced shutdown interrupted cleanup",
            ));
        }
        Ok(())
    }

    fn log_cleanup_error(&self, id: &str, result: Result<()>) {
        if let Err(error) = result {
            crate::logging::record(
                &self.secret_policy_snapshot(),
                "daemon.cleanup_worker_failed",
                &[("cleanup_id", id)],
                Some(&error),
            );
        }
    }
}

pub(super) fn record_page_error(tally: &mut CleanupTally, error: &Error) {
    *tally
        .page_errors
        .entry(error.code.as_str().to_owned())
        .or_default() += 1;
}

fn count_unstarted_page(
    items: &[CleanupCandidate],
    tally: &mut CleanupTally,
    native_kept: &mut HashSet<String>,
    error: &Error,
) {
    record_page_error(tally, error);
    tally.pages += 1;
    for item in items {
        count_unstarted_item(item, tally, native_kept);
    }
}

fn count_unstarted_item(
    item: &CleanupCandidate,
    tally: &mut CleanupTally,
    native_kept: &mut HashSet<String>,
) {
    match item.verdict.as_str() {
        "safe" | "failed" => {
            tally.failed += 1;
            if item.artifact.kind == ArtifactKind::NativeSession {
                keep_native_workspace(native_kept, &item.artifact);
            }
        }
        _ => *tally.skipped.entry(item.reason.clone()).or_default() += 1,
    }
}

fn keep_native_workspace(native_kept: &mut HashSet<String>, artifact: &ArtifactView) {
    native_kept.insert(
        cleanup_tree_root(artifact)
            .unwrap_or(&artifact.agent)
            .to_owned(),
    );
}

fn settlement_state(result: &Result<()>) -> CleanupJobState {
    match result {
        Ok(()) => CleanupJobState::Completed,
        Err(error) if error.code == ErrorCode::Interrupted => CleanupJobState::Interrupted,
        Err(_) => CleanupJobState::Failed,
    }
}

fn visible_apply(mut apply: CleanupApplyResponse, live: bool) -> CleanupApplyResponse {
    if apply.state == Some(CleanupJobState::Running) {
        if live {
            for item in &mut apply.items {
                if item.outcome == "unknown" && item.reason.as_deref() == Some("attempt_reserved") {
                    item.outcome = "pending".to_owned();
                }
            }
        } else {
            apply.state = Some(CleanupJobState::Interrupted);
        }
    }
    apply
}

fn page_status(id: &str, apply: CleanupApplyResponse, live: bool) -> CleanupJobStatus {
    let mut tally = CleanupTally {
        pages: 1,
        ..CleanupTally::default()
    };
    tally.count(&apply, live);
    let apply = visible_apply(apply, live);
    let state = apply.state.unwrap_or(CleanupJobState::Completed);
    CleanupJobStatus {
        id: id.to_owned(),
        state,
        tally,
        apply: Some(apply),
        current_apply_id: None,
        reason: match state {
            CleanupJobState::Failed => Some("cleanup_worker_failed".to_owned()),
            CleanupJobState::Interrupted => Some("cleanup_worker_interrupted".to_owned()),
            _ => None,
        },
    }
}
