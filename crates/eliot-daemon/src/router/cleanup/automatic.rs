use super::*;
use crate::platform::script_file::measurement::advisory_directory_bytes;
use crate::rpc_latency::StoreChecks;
use sha2::{Digest, Sha256};

const MAX_DIRECTORY_MEASUREMENTS: usize = 4;
const DIRECTORY_MEASUREMENT_REFRESH: Duration = Duration::from_secs(5 * 60);

#[derive(Default)]
pub(in crate::router) struct AutomaticCleanupState {
    inventory_changed: Arc<tokio::sync::Notify>,
    directory_measurements: HashSet<String>,
    directory_sizes: HashMap<String, (ArtifactView, Option<u64>, Instant)>,
    owner_decision_worktrees: usize,
    first_sweep_complete: bool,
    active_sweep: Option<AutomaticCleanupProgress>,
    last_sweep: Option<eliot_core::api::AutomaticCleanupSweep>,
    #[cfg(any(windows, target_os = "linux"))]
    pub(in crate::router) check_cargo_targets:
        Arc<Mutex<crate::git_actions::task_publication::CheckCargoTargets>>,
    #[cfg(windows)]
    pub(super) cache_plans: HashMap<String, worktree_cache::ParkedCachePass>,
    #[cfg(windows)]
    pub(super) cache_pressure: Option<tokio::sync::watch::Receiver<()>>,
    runtime_retention: crate::update_backup::RuntimeRetention,
    terminal_scratch_done: HashSet<(String, i64)>,
    terminal_scratch_refusals: HashMap<(String, i64), Arc<TerminalScratchRefusal>>,
}

fn same_measured_directory(left: &ArtifactView, right: &ArtifactView) -> bool {
    left.id == right.id
        && left.identity == right.identity
        && left.path == right.path
        && left.agent == right.agent
        && left.generation == right.generation
}

fn measure_cleanup_directory(artifact: &ArtifactView) -> bool {
    artifact.state == "registered"
        && matches!(
            artifact.kind,
            ArtifactKind::Build
                | ArtifactKind::Temp
                | ArtifactKind::DataDir
                | ArtifactKind::Other
                | ArtifactKind::Worktree
        )
}

#[derive(Default)]
struct AutomaticCleanupProgress {
    summary: eliot_core::api::AutomaticCleanupSweep,
    owner_decision_worktrees: usize,
    owner_decisions: Vec<(String, i64, String)>,
    removed_now: usize,
}
const MAX_SWEEP_OWNER_DECISIONS: usize = 256;

impl Router {
    pub(in crate::router) fn automatic_cleanup_view(
        &self,
    ) -> (eliot_core::api::AutomaticCleanupView, usize) {
        let (policy, after, config_error) =
            match crate::config::load_automation_config(&self.inner.data_root) {
                Ok(config) => (
                    config.auto_cleanup_policy(),
                    Some(config.auto_cleanup_after),
                    None,
                ),
                Err(error) => (
                    AutomaticCleanupPolicy::Disabled,
                    None,
                    Some(error.code.as_str().to_owned()),
                ),
            };
        let state = self.inner.automatic_cleanup.lock_recover();
        let view = eliot_core::api::AutomaticCleanupView {
            policy,
            enabled: policy == AutomaticCleanupPolicy::Enabled,
            startup_plan_only_pending: !state.first_sweep_complete,
            after,
            config_error,
            last_sweep: state.last_sweep.clone(),
        };
        (view, state.owner_decision_worktrees)
    }

    fn automatic_cleanup_failed(&self, error: &Error) {
        let policy = self.secret_policy_snapshot();
        crate::logging::record(&policy, "daemon.auto_cleanup_failed", &[], Some(error));
        self.inner.automatic_cleanup.lock_recover().last_sweep =
            Some(eliot_core::api::AutomaticCleanupSweep {
                finished_at: now_ms(),
                error_code: Some(error.code.as_str().to_owned()),
                ..Default::default()
            });
    }

    async fn record_automatic_cleanup(
        &self,
        plan: &CleanupPlan,
        applied: Option<&CleanupApplyResponse>,
        enabled: bool,
        plan_only: bool,
    ) -> Result<(AutomaticCleanupSweep, usize)> {
        let now = now_ms();
        let mut sweep = eliot_core::api::AutomaticCleanupSweep {
            finished_at: now,
            enabled,
            plan_only,
            ..Default::default()
        };
        let mut disk_usage = CleanupDiskUsage::default();
        let policy = self.secret_policy_snapshot();
        let mut effects = Vec::new();
        let mut removed_now = 0;
        for item in &plan.items {
            if matches!(
                item.artifact.kind,
                ArtifactKind::Branch | ArtifactKind::NativeSession
            ) {
                continue;
            }
            let settled = applied
                .filter(|_| item.verdict == "safe")
                .and_then(|response| {
                    response
                        .items
                        .iter()
                        .find(|outcome| outcome.artifact_id == item.artifact.id)
                });
            if item.verdict == "safe" {
                sweep.planned += 1;
            }
            let (outcome, reason, reclaimed) = if item.artifact.state == "removed" {
                ("removed", "already_absent", 0)
            } else if item.verdict != "safe" {
                ("kept", item.reason.as_str(), 0)
            } else if plan_only {
                ("would_remove", item.reason.as_str(), 0)
            } else if let Some(settled) = settled {
                match settled.outcome.as_str() {
                    "removed" => ("removed", item.reason.as_str(), settled.bytes_reclaimed),
                    "skipped" | "failed" => {
                        ("kept", settled.reason.as_deref().unwrap_or("skipped"), 0)
                    }
                    _ => ("unknown", settled.reason.as_deref().unwrap_or("unknown"), 0),
                }
            } else {
                ("unknown", "missing_cleanup_outcome", 0)
            };
            let measured = if outcome != "removed" && measure_cleanup_directory(&item.artifact) {
                item.bytes
                    .or_else(|| self.cleanup_directory_bytes(&item.artifact))
            } else {
                item.bytes
            };
            if outcome != "removed" {
                let bytes = measured.unwrap_or(0);
                let unmeasured = usize::from(measured.is_none());
                disk_usage.measured_bytes = disk_usage.measured_bytes.saturating_add(bytes);
                disk_usage.unmeasured_items += unmeasured;
                if outcome == "would_remove" {
                    disk_usage.reclaimable_bytes =
                        disk_usage.reclaimable_bytes.saturating_add(bytes);
                } else {
                    disk_usage.held_bytes = disk_usage.held_bytes.saturating_add(bytes);
                    let held = disk_usage
                        .held_by_reason
                        .entry(reason.to_owned())
                        .or_default();
                    held.items += 1;
                    held.measured_bytes = held.measured_bytes.saturating_add(bytes);
                    held.unmeasured_items += unmeasured;
                }
            }
            let class = sweep
                .bytes_by_class
                .entry(item.artifact.cleanup_byte_class().to_owned())
                .or_default();
            if let Some(size) = measured {
                if item.verdict == "safe" {
                    class.planned = class.planned.saturating_add(size);
                }
                match outcome {
                    "would_remove" => class.would_remove = class.would_remove.saturating_add(size),
                    "kept" => class.kept = class.kept.saturating_add(size),
                    _ => {}
                }
            } else {
                class.unmeasured += 1;
            }
            class.removed = class.removed.saturating_add(reclaimed);
            match outcome {
                "would_remove" => sweep.would_remove += 1,
                "removed" => sweep.removed += 1,
                "kept" => sweep.kept += 1,
                _ => sweep.unknown += 1,
            }
            // Apply receipts also include unselected items and planning failures.
            let Some(effect) = settled.filter(|effect| {
                matches!(effect.outcome.as_str(), "removed" | "failed")
                    && effect.reason.as_deref() != Some("already_absent")
            }) else {
                continue;
            };
            if effect.outcome == "removed" {
                removed_now += 1;
            }
            let mut data = json!({
                "artifact_id": item.artifact.id,
                "agent": item.artifact.agent,
                "generation": item.artifact.generation,
                "kind": item.artifact.kind,
                "path": policy.redact_bounded(&item.artifact.path, 384),
                "outcome": effect.outcome,
                "reason": reason,
                "bytes": measured,
                "bytes_reclaimed": reclaimed,
            });
            if let Some(detail) = effect.detail.as_ref().or(item.detail.as_ref()) {
                data["detail"] = json!(detail);
            }
            effects.push(data);
        }
        sweep.disk_usage = Some(disk_usage);
        if !effects.is_empty() {
            let mut store = self.inner.store.admission().await;
            let event = store.record_automatic_cleanup(
                json!({"plan_id": plan.plan_id, "items": effects}),
                now,
            )?;
            self.publish_locked(&[event]);
        }
        Ok((sweep, removed_now))
    }

    fn cleanup_directory_bytes(&self, artifact: &ArtifactView) -> Option<u64> {
        let mut state = self.inner.automatic_cleanup.lock_recover();
        if let Some((previous, bytes, at)) = state.directory_sizes.get(&artifact.id)
            && same_measured_directory(previous, artifact)
            && at.elapsed() < DIRECTORY_MEASUREMENT_REFRESH
        {
            return *bytes;
        }
        if state.directory_measurements.len() < MAX_DIRECTORY_MEASUREMENTS
            && state.directory_measurements.insert(artifact.id.clone())
        {
            drop(state);
            self.start_directory_measurement(artifact.clone());
        }
        None
    }

    /// An advisory read may remain blocked in the filesystem. Give it a
    /// reserved slot and a separate thread so it cannot hold up cleanup,
    /// exhaust Tokio's blocking pool, or hold up runtime shutdown.
    fn start_directory_measurement(&self, artifact: ArtifactView) {
        let id = artifact.id.clone();
        let router = self.clone();
        if std::thread::Builder::new()
            .name("cleanup-measurement".to_owned())
            .spawn(move || {
                let bytes = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    let path = router.cleanup_ownership(&artifact, true, None).ok()??;
                    advisory_directory_bytes(path.path(), &artifact.identity).ok()
                }))
                .ok()
                .flatten();
                let registered = router
                    .inner
                    .store
                    .read(|store| {
                        StoreChecks::cleanup_artifact_matches_registration(store, &artifact)
                    })
                    .unwrap_or_else(|error| {
                        crate::logging::record(
                            &router.secret_policy_snapshot(),
                            "daemon.cleanup_measurement_failed",
                            &[],
                            Some(&error),
                        );
                        false
                    });
                let mut state = router.inner.automatic_cleanup.lock_recover();
                state.directory_measurements.remove(&artifact.id);
                if registered {
                    state
                        .directory_sizes
                        .insert(artifact.id.clone(), (artifact, bytes, Instant::now()));
                }
            })
            .is_err()
        {
            self.inner
                .automatic_cleanup
                .lock_recover()
                .directory_measurements
                .remove(&id);
        }
    }

    fn owner_decision_worktree_page(
        plan: &CleanupPlan,
        applied: Option<&CleanupApplyResponse>,
    ) -> Vec<(String, i64, String)> {
        plan.items
            .iter()
            .filter_map(|item| {
                if item.artifact.kind != ArtifactKind::Worktree {
                    return None;
                }
                let reason = if item.verdict != "safe" {
                    item.reason.as_str()
                } else {
                    applied
                        .and_then(|response| {
                            response.items.iter().find(|outcome| {
                                outcome.artifact_id == item.artifact.id
                                    && outcome.outcome == "skipped"
                            })
                        })?
                        .reason
                        .as_deref()?
                };
                Self::owner_decision_reason(reason).then(|| {
                    (
                        item.artifact.agent.clone(),
                        item.artifact.generation,
                        reason.to_owned(),
                    )
                })
            })
            .collect()
    }

    fn owner_decision_reason(reason: &str) -> bool {
        matches!(reason, "dirty" | "unmerged" | "untracked_or_ignored")
    }

    fn accumulate_automatic_cleanup_page(
        &self,
        page: AutomaticCleanupSweep,
        removed_now: usize,
        first_page: bool,
        complete: bool,
        owner_decisions: Vec<(String, i64, String)>,
    ) -> Option<AutomaticCleanupProgress> {
        let mut state = self.inner.automatic_cleanup.lock_recover();
        let new_sweep = || AutomaticCleanupProgress {
            summary: AutomaticCleanupSweep {
                plan_only: true,
                ..Default::default()
            },
            ..Default::default()
        };
        if first_page {
            state
                .directory_sizes
                .retain(|_, (_, _, at)| at.elapsed() < DIRECTORY_MEASUREMENT_REFRESH);
            state.active_sweep = Some(new_sweep());
        }
        let progress = state.active_sweep.get_or_insert_with(new_sweep);
        progress.summary.finished_at = page.finished_at;
        progress.summary.enabled = page.enabled;
        progress.summary.plan_only &= page.plan_only;
        progress.summary.planned += page.planned;
        progress.summary.would_remove += page.would_remove;
        progress.summary.removed += page.removed;
        progress.removed_now += removed_now;
        progress.summary.kept += page.kept;
        progress.summary.unknown += page.unknown;
        for (class, bytes) in page.bytes_by_class {
            progress
                .summary
                .bytes_by_class
                .entry(class)
                .or_default()
                .accumulate(bytes);
        }
        if let Some(page) = page.disk_usage {
            let report = progress
                .summary
                .disk_usage
                .get_or_insert_with(CleanupDiskUsage::default);
            report.measured_bytes = report.measured_bytes.saturating_add(page.measured_bytes);
            report.reclaimable_bytes = report
                .reclaimable_bytes
                .saturating_add(page.reclaimable_bytes);
            report.held_bytes = report.held_bytes.saturating_add(page.held_bytes);
            report.unmeasured_items = report
                .unmeasured_items
                .saturating_add(page.unmeasured_items);
            for (reason, usage) in page.held_by_reason {
                let held = report.held_by_reason.entry(reason).or_default();
                held.items = held.items.saturating_add(usage.items);
                held.measured_bytes = held.measured_bytes.saturating_add(usage.measured_bytes);
                held.unmeasured_items =
                    held.unmeasured_items.saturating_add(usage.unmeasured_items);
            }
        }
        progress.owner_decision_worktrees = progress
            .owner_decision_worktrees
            .saturating_add(owner_decisions.len());
        let remaining = MAX_SWEEP_OWNER_DECISIONS - progress.owner_decisions.len();
        progress
            .owner_decisions
            .extend(owner_decisions.into_iter().take(remaining));
        if !complete {
            return None;
        }
        state.active_sweep.take()
    }

    async fn notify_automatic_cleanup_sweep(&self, sweep: &AutomaticCleanupProgress) -> Result<()> {
        let summary = &sweep.summary;
        let enablement = match (summary.enabled, summary.plan_only) {
            (true, true) => "Automatic cleanup is enabled. This first sweep was plan-only.",
            (true, false) => "Automatic cleanup is enabled.",
            (false, _) => "Set automation.auto_cleanup = true to apply.",
        };
        let message = format!(
            "{} worktrees/artifacts planned for removal. Would remove {}, removed {}, kept {}, unknown {}; {} need an Owner decision. {enablement}",
            summary.planned,
            summary.would_remove,
            sweep.removed_now,
            summary.kept,
            summary.unknown,
            sweep.owner_decision_worktrees,
        );
        let id = ulid::Ulid::generate().to_string();
        let mut progress = self.progress_receiver();
        let request = json!({
            "id": id,
            "verb": "notify",
            "args": {
                "title": "Automatic cleanup sweep",
                "message": message,
            },
        });
        self.submit(&request, &Principal::Owner, "daemon.archive")
            .await?;
        timeout(Duration::from_secs(10), async {
            loop {
                let state = self
                    .inner
                    .store
                    .read(|snapshot| snapshot.get_command(&id))?
                    .map(|c| c.state);
                match state {
                    Some(CommandState::Applied) => return Ok(()),
                    Some(state) if state.is_terminal() => {
                        return Err(Error::new(
                            ErrorCode::CleanupNoticeFailed,
                            "Owner cleanup notice did not apply",
                        ));
                    }
                    _ => {}
                }
                progress.changed().await.map_err(|_| {
                    Error::new(
                        ErrorCode::Unavailable,
                        "Owner cleanup notice settlement is unavailable",
                    )
                })?;
            }
        })
        .await
        .map_err(|_| {
            Error::new(
                ErrorCode::Unknown,
                "Owner cleanup notice settlement timed out",
            )
        })?
    }

    // Ledger-only settlements do not all publish a Bus event. The permit
    // coalesces changes, including those committed while a page is in flight.
    pub(crate) fn cleanup_wake(&self) -> Arc<tokio::sync::Notify> {
        self.inner
            .automatic_cleanup
            .lock_recover()
            .inventory_changed
            .clone()
    }

    pub(crate) async fn auto_cleanup_worktrees(&self) -> Result<Option<i64>> {
        let (children, automatic) = futures_util::future::join(
            self.sweep_child_worktree_cleanup(),
            self.drain_automatic_cleanup(),
        )
        .await;
        if let Err(error) = &automatic {
            self.inner.automatic_cleanup.lock_recover().active_sweep = None;
            self.automatic_cleanup_failed(error);
        }
        Ok(automatic?.into_iter().chain(children?).min())
    }

    async fn drain_automatic_cleanup(&self) -> Result<Option<i64>> {
        let mut after = None;
        let mut next_at = None;
        loop {
            self.check_cleanup_worker_shutdown()?;
            if !self.background_admission_open() {
                return Err(Error::new(
                    ErrorCode::Interrupted,
                    "cleanup admission closed",
                ));
            }
            let previous = after.clone();
            let repeat = self
                .sweep_automatic_cleanup(&mut after, &mut next_at)
                .await?;
            if after.is_none() {
                if !repeat {
                    return Ok(next_at);
                }
                // A new complete sweep supersedes all deadlines of the dry
                // run or the page set that removed descendants.
                next_at = None;
            } else if after == previous {
                return Err(Error::new(
                    ErrorCode::InventoryTimeout,
                    "cleanup cursor did not advance",
                ));
            }
            tokio::task::yield_now().await;
        }
    }

    /// Windows change handles and path stamps are independent of SQLite.
    /// Inspect them outside the cleanup lock; only changed keys get a retry.
    pub(crate) fn terminal_scratch_changes(&self) -> Vec<(String, i64)> {
        let refusals = self
            .inner
            .automatic_cleanup
            .lock_recover()
            .terminal_scratch_refusals
            .clone();
        refusals
            .into_iter()
            .filter_map(|(key, refusal)| refusal.observation.changed().then_some(key))
            .collect()
    }

    pub(crate) async fn retry_terminal_scratch(&self, changed: &[(String, i64)]) -> Result<()> {
        for keys in changed.chunks(MAX_CLEANUP_ITEMS) {
            self.check_cleanup_worker_shutdown()?;
            let ready = self
                .inner
                .store
                .read(|store| self.scratch_workspaces(store, keys))?;
            self.reclaim_scratch_page(ready).await;
        }
        Ok(())
    }

    /// Discover on startup, a custody change or a lost wake, never on the
    /// presence of a cached refusal. Only discovery can retire unseen keys.
    pub(crate) async fn auto_reclaim_terminal_scratch(&self) -> Result<()> {
        let mut after = None;
        let mut seen = HashSet::new();
        loop {
            self.check_cleanup_worker_shutdown()?;
            let (ready, more) = self.inner.store.read(|store| {
                let mut keys = store.terminal_scratch_page(after.as_deref(), MAX_CLEANUP_ITEMS)?;
                let more = keys.len() == MAX_CLEANUP_ITEMS;
                after = keys.last().map(|(agent, _)| agent.clone());
                seen.extend(keys.iter().cloned());
                {
                    let state = self.inner.automatic_cleanup.lock_recover();
                    keys.retain(|key| !state.terminal_scratch_done.contains(key));
                }
                Ok((self.scratch_workspaces(store, &keys)?, more))
            })?;
            self.reclaim_scratch_page(ready).await;
            if !more {
                break;
            }
            tokio::task::yield_now().await;
        }
        let mut state = self.inner.automatic_cleanup.lock_recover();
        state.terminal_scratch_done.retain(|key| seen.contains(key));
        state
            .terminal_scratch_refusals
            .retain(|key, _| seen.contains(key));
        Ok(())
    }

    fn scratch_workspaces(
        &self,
        store: &eliot_store::Store,
        keys: &[(String, i64)],
    ) -> Result<Vec<eliot_core::WorkspacePreparation>> {
        let mut ready = Vec::new();
        for key in keys {
            if let Some(workspace) = store.get_workspace(&key.0)?
                && workspace.target_generation == key.1
                && workspace.phase == WorkspacePhase::Ready
                && !store.has_open_git_sources_within(&workspace.worktree_path)?
                && store.worktree_scratch_binding(&workspace)?.is_some()
                && TerminalScratchObservation::source_present(&workspace)
            {
                ready.push(workspace);
            } else {
                self.inner
                    .automatic_cleanup
                    .lock_recover()
                    .terminal_scratch_refusals
                    .remove(key);
            }
        }
        Ok(ready)
    }

    // No SQLite reader survives the Git or deletion work. Custody is
    // rechecked by the workspace manager when it reserves the effect.
    async fn reclaim_scratch_page(&self, ready: Vec<eliot_core::WorkspacePreparation>) {
        futures_util::future::join_all(
            ready
                .into_iter()
                .map(|workspace| self.reclaim_workspace_scratch(workspace)),
        )
        .await;
    }

    async fn reclaim_workspace_scratch(&self, workspace: eliot_core::WorkspacePreparation) {
        let key = (workspace.agent.clone(), workspace.target_generation);
        let previous = self
            .inner
            .automatic_cleanup
            .lock_recover()
            .terminal_scratch_refusals
            .get(&key)
            .cloned();
        if previous.as_ref().is_some_and(|r| {
            r.diagnostic
                .as_ref()
                .is_some_and(|(code, _)| *code != ErrorCode::Unavailable)
                && r.observation.workspace_update == workspace.updated_at
                && !r.observation.changed()
        }) {
            return;
        }
        let observation = TerminalScratchObservation::observe(&self.inner.data_root, &workspace);
        match self
            .inner
            .workspaces
            .reclaim_terminal_scratch(&workspace, || self.signal_disk_reclaimed())
            .await
        {
            Ok(Some(_)) => {
                let mut state = self.inner.automatic_cleanup.lock_recover();
                state.terminal_scratch_refusals.remove(&key);
                state.terminal_scratch_done.insert(key);
            }
            Ok(None) => {
                // A competing reservation is not a permanent refusal. Recheck
                // on a custody wake or checkout change, not every idle tick.
                self.inner
                    .automatic_cleanup
                    .lock_recover()
                    .terminal_scratch_refusals
                    .insert(
                        key,
                        Arc::new(TerminalScratchRefusal {
                            observation,
                            diagnostic: None,
                        }),
                    );
            }
            Err(error) => {
                let diagnostic = (
                    error.code.clone(),
                    Sha256::digest(error.message.as_bytes()).into(),
                );
                let repeated =
                    previous.as_ref().and_then(|r| r.diagnostic.as_ref()) == Some(&diagnostic);
                self.inner
                    .automatic_cleanup
                    .lock_recover()
                    .terminal_scratch_refusals
                    .insert(
                        key,
                        Arc::new(TerminalScratchRefusal {
                            observation,
                            diagnostic: Some(diagnostic),
                        }),
                    );
                if repeated {
                    return;
                }
                crate::logging::record(
                    &self.secret_policy_snapshot(),
                    "daemon.terminal_workspace_scratch_cleanup_failed",
                    &[("agent", &workspace.agent)],
                    Some(&error),
                );
            }
        }
    }

    pub(crate) async fn sweep_runtime_retention(&self) -> Result<()> {
        let config = crate::config::load_automation_config(&self.inner.data_root)?;
        if config.auto_cleanup_policy() != AutomaticCleanupPolicy::Enabled {
            return Ok(());
        }
        let retention_ms = crate::common::parse_positive_duration_ms(&config.auto_cleanup_after)?;
        let policy = self.secret_policy_snapshot();
        #[cfg(windows)]
        {
            let removed = crate::platform::data_dir::repair_live_data_root(&self.inner.data_root)?;
            self.report_acl_repairs(&policy, &self.inner.data_root, removed)
                .await;
        }
        let mut retention = std::mem::take(
            &mut self
                .inner
                .automatic_cleanup
                .lock_recover()
                .runtime_retention,
        );
        let root = self.inner.data_root.clone();
        let store = self.inner.store.clone();
        let (retention, result) = tokio::task::spawn_blocking(move || {
            let result = crate::update_backup::sweep_runtime_retention(
                &root,
                &store,
                &mut retention,
                retention_ms,
                &policy,
            );
            (retention, result)
        })
        .await
        .map_err(|_| Error::new(ErrorCode::Internal, "Runtime retention sweep stopped"))?;
        self.inner
            .automatic_cleanup
            .lock_recover()
            .runtime_retention = retention;
        result
    }

    async fn sweep_automatic_cleanup(
        &self,
        after: &mut Option<String>,
        next_at: &mut Option<i64>,
    ) -> Result<bool> {
        let config = crate::config::load_automation_config(&self.inner.data_root)?;
        let policy = config.auto_cleanup_policy();
        if policy == AutomaticCleanupPolicy::Disabled {
            *after = None;
            self.inner.automatic_cleanup.lock_recover().active_sweep = None;
            return Ok(false);
        }
        let first_page = after.is_none();
        let enabled = policy == AutomaticCleanupPolicy::Enabled;
        if first_page && enabled {
            // Remote merges and released filesystem locks have no Store event.
            *next_at = Some(now_ms().saturating_add(3_600_000));
        }
        let plan_only = !enabled
            || !self
                .inner
                .automatic_cleanup
                .lock_recover()
                .first_sweep_complete;
        let retention_ms = crate::common::parse_positive_duration_ms(&config.auto_cleanup_after)?;
        let params = json!({"scope": "all", "continuation": after.clone()});
        let mut automatic = paths::AutomaticPlan {
            retention_ms,
            next_at: *next_at,
        };
        let mut plan = self
            .auto_cleanup_plan(&params, &mut automatic, !plan_only)
            .await?;
        *next_at = automatic.next_at;
        let applied = if plan_only {
            None
        } else {
            let applied = self.apply_automatic_cleanup_plan(&plan).await?;
            // Only after the page's live reservations have drained. A previous
            // interrupted apply may have removed a directory before settlement.
            for item in &mut plan.items {
                if item.artifact.state == "unknown"
                    && eliot_store::Store::generation_directory(&item.artifact)
                {
                    match self.reconcile_missing_directory(&item.artifact).await {
                        Ok(Some(removed)) => item.artifact = removed,
                        Ok(None) => {}
                        Err(error) => item.reason = error.code.as_str().to_owned(),
                    }
                }
            }
            applied
        };
        let (page, removed_now) = self
            .record_automatic_cleanup(&plan, applied.as_ref(), enabled, plan_only)
            .await?;
        let owner_decisions = Self::owner_decision_worktree_page(&plan, applied.as_ref());
        *after = plan.continuation.clone();
        if let Some(sweep) = self.accumulate_automatic_cleanup_page(
            page,
            removed_now,
            first_page,
            plan.continuation.is_none(),
            owner_decisions,
        ) {
            // Read committed decisions first so an unchanged sweep does not
            // acquire the Store writer. The writer rechecks before publishing.
            let decisions_changed = self.inner.store.read(|store| {
                store.cleanup_sweep_decisions_changed(
                    sweep.owner_decision_worktrees,
                    &sweep.owner_decisions,
                )
            })?;
            let mut new_owner_action = false;
            if decisions_changed {
                let mut store = self.inner.store.admission().await;
                if let Some(event) = store.record_cleanup_sweep_decisions(
                    sweep.owner_decision_worktrees,
                    &sweep.owner_decisions,
                    sweep.summary.finished_at,
                )? {
                    self.publish_locked(&[event]);
                    new_owner_action = sweep.owner_decision_worktrees != 0;
                }
            }
            {
                let mut state = self.inner.automatic_cleanup.lock_recover();
                state.owner_decision_worktrees = sweep.owner_decision_worktrees;
                state.last_sweep = Some(sweep.summary.clone());
                state.first_sweep_complete = true;
            }
            if sweep.removed_now != 0 || new_owner_action {
                self.notify_automatic_cleanup_sweep(&sweep).await?;
            }
            // Startup must publish a complete dry run before any apply.
            // Removing descendants can make a previously held root eligible.
            return Ok(
                sweep.summary.enabled && (sweep.summary.plan_only || sweep.summary.removed > 0)
            );
        }
        Ok(false)
    }

    async fn apply_automatic_cleanup_plan(
        &self,
        plan: &CleanupPlan,
    ) -> Result<Option<CleanupApplyResponse>> {
        let selected: Vec<_> = plan
            .items
            .iter()
            .filter(|item| item.verdict == "safe")
            .map(|item| item.artifact.id.clone())
            .collect();
        if selected.is_empty() {
            return Ok(None);
        }
        let request = CleanupApplyRequest {
            id: ulid::Ulid::generate().to_string(),
            plan_id: plan.plan_id.clone(),
            artifacts: Some(selected),
            delete_remote: false,
        };
        // The restart seal observes the whole receipt until every dispatched
        // effect settles. Only the admission transition needs the writer.
        let (_worker, _attempt, plan, mut response) = {
            let mut store = self.inner.store.admission().await;
            let worker = self.claim_cleanup_worker(&request.id)?;
            let (plan, response, attempt) =
                store.begin_automatic_cleanup_apply(&request, now_ms())?;
            let Some(attempt) = attempt else {
                return Ok(Some(response));
            };
            (worker, attempt, plan, response)
        };
        self.apply_cleanup_artifacts(
            "owner",
            &request,
            &plan,
            &mut response,
            CleanupApplyMode::Automatic,
        )
        .await?;
        Ok(Some(response))
    }

    pub(super) fn automatic_cleanup_effect_gate(&self, item: &CleanupCandidate) -> Result<()> {
        let artifact = &item.artifact;
        let early_reclaim = artifact.kind == ArtifactKind::Worktree && item.reason == EARLY_RECLAIM;
        let config = crate::config::load_automation_config(&self.inner.data_root)?;
        if config.auto_cleanup_policy() != AutomaticCleanupPolicy::Enabled {
            return Err(Error::new(
                ErrorCode::CleanupDisabled,
                "automatic cleanup apply requires explicit enablement",
            ));
        }
        if !self
            .inner
            .automatic_cleanup
            .lock_recover()
            .first_sweep_complete
        {
            return Err(Error::new(
                ErrorCode::CleanupStartupSweepPending,
                "the first complete daemon-startup cleanup sweep must be plan-only",
            ));
        }
        let age = crate::common::parse_positive_duration_ms(&config.auto_cleanup_after)?;
        let mut check = paths::AutomaticPlan {
            retention_ms: age,
            next_at: None,
        };
        if let Some(reason) = self
            .inner
            .store
            .read(|store| self.automatic_cleanup_keep_reason(store, artifact, &mut check, true))?
            && !(early_reclaim && reason == ErrorCode::RetentionAge)
        {
            return Err(Error::new(reason, "automatic cleanup eligibility changed"));
        }
        Ok(())
    }
}

struct TerminalScratchRefusal {
    observation: TerminalScratchObservation,
    diagnostic: Option<(ErrorCode, [u8; 32])>,
}

#[cfg(windows)]
type ScratchStamp = std::result::Result<(u64, u64, u32), std::io::ErrorKind>;
#[cfg(not(windows))]
type ScratchStamp = std::result::Result<(std::time::SystemTime, u64), std::io::ErrorKind>;

struct TerminalScratchObservation {
    workspace_update: i64,
    root: PathBuf,
    missing_source: Option<PathBuf>,
    root_stamp: ScratchStamp,
    dot_git_stamp: ScratchStamp,
    #[cfg(windows)]
    worktree: Option<crate::platform::windows::DirectoryChange>,
    #[cfg(windows)]
    git_admin: Option<crate::platform::windows::DirectoryChange>,
}

impl TerminalScratchObservation {
    /// Frozen source checkouts that are already gone can never supply a
    /// scratch subject. The sweep list skips them before any Git work or
    /// logging; a restored checkout lists the workspace again on the next
    /// pass because the workspace row is retained.
    fn source_present(workspace: &eliot_core::WorkspacePreparation) -> bool {
        [&workspace.repo_path, &workspace.repo_common_dir]
            .into_iter()
            .all(|path| Self::stamp(Path::new(path)) != Err(std::io::ErrorKind::NotFound))
    }

    fn observe(_data_root: &Path, workspace: &eliot_core::WorkspacePreparation) -> Self {
        #[cfg(windows)]
        use crate::platform::windows::DirectoryChange;

        let root = Path::new(&workspace.worktree_path);
        #[cfg(windows)]
        let worktree = crate::workspaces::require_managed_cleanup_path(_data_root, root)
            .ok()
            .and_then(|()| DirectoryChange::watch(root));
        #[cfg(windows)]
        let git_admin = worktree.as_ref().and_then(|_| {
            let common = Path::new(&workspace.repo_common_dir);
            let admin = crate::workspace_git::linked_watch_admin(root, common)?;
            DirectoryChange::watch(&admin)
        });
        let missing_source = [&workspace.repo_path, &workspace.repo_common_dir]
            .into_iter()
            .map(Path::new)
            .find(|path| Self::stamp(path) == Err(std::io::ErrorKind::NotFound))
            .map(Path::to_owned);
        Self {
            workspace_update: workspace.updated_at,
            root: root.to_owned(),
            missing_source,
            root_stamp: Self::stamp(root),
            dot_git_stamp: Self::stamp(&root.join(".git")),
            #[cfg(windows)]
            worktree,
            #[cfg(windows)]
            git_admin,
        }
    }

    fn changed(&self) -> bool {
        #[cfg(windows)]
        if self
            .worktree
            .iter()
            .chain(&self.git_admin)
            .any(crate::platform::windows::DirectoryChange::changed)
        {
            return true;
        }
        self.root_stamp != Self::stamp(&self.root)
            || self.dot_git_stamp != Self::stamp(&self.root.join(".git"))
            || self
                .missing_source
                .as_ref()
                .is_some_and(|path| Self::stamp(path) != Err(std::io::ErrorKind::NotFound))
    }

    // Windows subtree notifications omit the watched directory's own metadata.
    // The stamps also detect an absent or unavailable root being restored.
    #[cfg(windows)]
    fn stamp(path: &Path) -> ScratchStamp {
        use std::os::windows::fs::MetadataExt;

        let metadata = std::fs::symlink_metadata(path).map_err(|error| error.kind())?;
        Ok((
            metadata.creation_time(),
            metadata.last_write_time(),
            metadata.file_attributes(),
        ))
    }

    #[cfg(not(windows))]
    fn stamp(path: &Path) -> ScratchStamp {
        let metadata = std::fs::symlink_metadata(path).map_err(|error| error.kind())?;
        Ok((
            metadata.modified().map_err(|error| error.kind())?,
            metadata.len(),
        ))
    }
}
