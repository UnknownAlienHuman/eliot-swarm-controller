use super::*;
use crate::platform::script_file::measurement::advisory_directory_bytes;
use sha2::{Digest, Sha256};

const MAX_DIRECTORY_MEASUREMENTS: usize = 4;
const DIRECTORY_MEASUREMENT_REFRESH: Duration = Duration::from_secs(5 * 60);

const MAX_REPORTED_CLEANUP_OBSERVATIONS: usize = 4096;
const TRANSIENT_SCRATCH_RETRIES: u32 = 1;
const TRANSIENT_SCRATCH_RETRY_DELAY: Duration = Duration::from_secs(2);

#[derive(Default)]
pub(in crate::router) struct AutomaticCleanupState {
    reported_observations: HashMap<String, ([u8; 32], Instant)>,
    directory_measurements: HashMap<String, (ArtifactView, Option<(String, Value)>)>,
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
    runtime_retention_after: Option<String>,
    terminal_scratch_done: HashSet<(String, i64)>,
    terminal_scratch_refusals: HashMap<(String, i64), TerminalScratchRefusal>,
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

impl AutomaticCleanupState {
    fn refresh_observations(&mut self, observed: Vec<(String, Option<[u8; 32]>)>) {
        let now = Instant::now();
        for (id, digest) in observed {
            if let Some(digest) = digest {
                self.reported_observations.insert(id, (digest, now));
            } else {
                self.reported_observations.remove(&id);
            }
        }
        if self.reported_observations.len() > MAX_REPORTED_CLEANUP_OBSERVATIONS {
            // Forget old entries in batches so an overflow never discards the
            // observations just refreshed by the current sweep.
            let keep = MAX_REPORTED_CLEANUP_OBSERVATIONS * 7 / 8;
            let evict = self.reported_observations.len() - keep;
            let mut oldest: Vec<_> = self
                .reported_observations
                .iter()
                .map(|(id, (_, at))| (*at, id.clone()))
                .collect();
            oldest.select_nth_unstable(evict);
            for (_, id) in oldest.into_iter().take(evict) {
                self.reported_observations.remove(&id);
            }
        }
    }
}

#[derive(Default)]
struct AutomaticCleanupProgress {
    summary: eliot_core::api::AutomaticCleanupSweep,
    owner_decision_worktrees: usize,
    owner_decisions: Vec<(String, i64, String)>,
}
const MAX_SWEEP_OWNER_DECISIONS: usize = 256;

impl Router {
    pub(in crate::router) fn automatic_cleanup_view(
        &self,
    ) -> (eliot_core::api::AutomaticCleanupView, usize) {
        let (policy, enabled, after, config_error) =
            match crate::config::load_automation_config(&self.inner.data_root) {
                Ok(config) => {
                    let policy = match config.auto_cleanup {
                        Some(true) => AutomaticCleanupPolicy::Enabled,
                        Some(false) => AutomaticCleanupPolicy::Disabled,
                        None => AutomaticCleanupPolicy::PlanOnly,
                    };
                    (
                        policy,
                        config.auto_cleanup == Some(true),
                        Some(config.auto_cleanup_after),
                        None,
                    )
                }
                Err(error) => (
                    AutomaticCleanupPolicy::Disabled,
                    false,
                    None,
                    Some(error.code.as_str().to_owned()),
                ),
            };
        let state = self.inner.automatic_cleanup.lock_recover();
        let view = eliot_core::api::AutomaticCleanupView {
            policy,
            enabled,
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
    ) -> Result<AutomaticCleanupSweep> {
        let now = now_ms();
        let mut sweep = eliot_core::api::AutomaticCleanupSweep {
            finished_at: now,
            enabled,
            plan_only,
            ..Default::default()
        };
        let mut disk_usage = CleanupDiskUsage::default();
        let policy = self.secret_policy_snapshot();
        let mut store = self.inner.store.lock().await;
        let mut state = self.inner.automatic_cleanup.lock_recover();
        let mut observations = Vec::new();
        let mut measurement_updates = Vec::new();
        for item in &plan.items {
            if matches!(
                item.artifact.kind,
                ArtifactKind::Branch | ArtifactKind::NativeSession
            ) {
                continue;
            }
            let settled = applied.and_then(|response| {
                response
                    .items
                    .iter()
                    .find(|outcome| outcome.artifact_id == item.artifact.id)
            });
            if item.verdict == "safe" {
                sweep.planned += 1;
            }
            let (outcome, reason, reclaimed) = if item.verdict != "safe" {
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
            let wants_measurement = item.bytes.is_none()
                && outcome != "removed"
                && measure_cleanup_directory(&item.artifact);
            let sample = wants_measurement
                .then(|| state.directory_sizes.get(&item.artifact.id))
                .flatten()
                .filter(|(artifact, _, at)| {
                    same_measured_directory(artifact, &item.artifact)
                        && at.elapsed() < DIRECTORY_MEASUREMENT_REFRESH
                });
            let measured = item
                .bytes
                .or_else(|| sample.and_then(|(_, bytes, _)| *bytes));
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
            let mut data = json!({
                "artifact_id": item.artifact.id,
                "agent": item.artifact.agent,
                "generation": item.artifact.generation,
                "kind": item.artifact.kind,
                "path": policy.redact_bounded(&item.artifact.path, 384),
                "outcome": outcome,
                "reason": reason,
                "bytes": measured,
                "bytes_reclaimed": reclaimed,
            });
            if let Some(detail) = &item.detail {
                data["detail"] = json!(detail);
            }
            let needs_measurement = wants_measurement && sample.is_none();
            if needs_measurement || state.directory_measurements.contains_key(&item.artifact.id) {
                let pending = needs_measurement.then(|| (plan.plan_id.clone(), data.clone()));
                measurement_updates.push((item.artifact.clone(), pending));
            }
            let digest = (settled.is_none() && matches!(outcome, "kept" | "would_remove"))
                .then(|| eliot_core::canonical_json_sha256(&data))
                .transpose()
                .map_err(|_| {
                    Error::new(
                        ErrorCode::Internal,
                        "automatic cleanup observation could not be hashed",
                    )
                })?;
            observations.push((item.artifact.id.clone(), data, digest));
        }
        sweep.disk_usage = Some(disk_usage);
        if observations.is_empty() {
            return Ok(sweep);
        }
        let mut changed = Vec::new();
        let mut cache_updates = Vec::new();
        for (id, data, digest) in observations {
            if digest.is_none_or(|digest| {
                state
                    .reported_observations
                    .get(&id)
                    .is_none_or(|(previous, _)| *previous != digest)
            }) {
                changed.push(data);
            }
            cache_updates.push((id, digest));
        }
        if !changed.is_empty() {
            let event = store.record_automatic_cleanup(
                json!({"plan_id": plan.plan_id, "items": changed}),
                now,
            )?;
            self.publish_locked(&[event]);
        }
        state.refresh_observations(cache_updates);
        let mut requests = Vec::new();
        for (artifact, pending) in measurement_updates {
            if let Some((running, observation)) = state.directory_measurements.get_mut(&artifact.id)
            {
                *observation = if same_measured_directory(running, &artifact) {
                    pending
                } else {
                    None
                };
            } else if pending.is_some()
                && state.directory_measurements.len() < MAX_DIRECTORY_MEASUREMENTS
            {
                requests.push(artifact.clone());
                state
                    .directory_measurements
                    .insert(artifact.id.clone(), (artifact, pending));
            }
        }
        drop(state);
        drop(store);
        for artifact in requests {
            self.start_directory_measurement(artifact);
        }
        Ok(sweep)
    }

    /// An advisory read may remain blocked in the filesystem. Give it a
    /// reserved slot and a separate thread so it cannot hold up cleanup,
    /// exhaust Tokio's blocking pool, or hold up runtime shutdown.
    fn start_directory_measurement(&self, artifact: ArtifactView) {
        let id = artifact.id.clone();
        let router = self.clone();
        let runtime = tokio::runtime::Handle::current();
        if std::thread::Builder::new()
            .name("cleanup-measurement".to_owned())
            .spawn(move || {
                let bytes = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    let path = runtime
                        .block_on(router.cleanup_measurement_path(&artifact))
                        .ok()??;
                    advisory_directory_bytes(path.path(), &artifact.identity).ok()
                }))
                .ok()
                .flatten();
                runtime.spawn(async move {
                    if let Err(error) = router.publish_directory_measurement(artifact, bytes).await
                    {
                        crate::logging::record(
                            &router.secret_policy_snapshot(),
                            "daemon.cleanup_measurement_failed",
                            &[],
                            Some(&error),
                        );
                    }
                });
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

    async fn publish_directory_measurement(
        &self,
        artifact: ArtifactView,
        bytes: Option<u64>,
    ) -> Result<()> {
        let mut store = self.inner.store.lock().await;
        let mut state = self.inner.automatic_cleanup.lock_recover();
        let Some((_, Some((plan_id, mut observation)))) =
            state.directory_measurements.remove(&artifact.id)
        else {
            return Ok(());
        };
        if !store.cleanup_artifact_matches_registration(&artifact)? {
            return Ok(());
        }
        if state.directory_sizes.len() >= MAX_REPORTED_CLEANUP_OBSERVATIONS
            && let Some(id) = state
                .directory_sizes
                .iter()
                .min_by_key(|(_, (_, _, at))| *at)
                .map(|(id, _)| id.clone())
        {
            state.directory_sizes.remove(&id);
        }
        if let Some(bytes) = bytes {
            observation["bytes"] = json!(bytes);
            let digest = eliot_core::canonical_json_sha256(&observation).map_err(|_| {
                Error::new(
                    ErrorCode::Internal,
                    "automatic cleanup observation could not be hashed",
                )
            })?;
            let event = store.record_automatic_cleanup(
                json!({"plan_id": plan_id, "items": [observation]}),
                now_ms(),
            )?;
            self.publish_locked(&[event]);
            state.refresh_observations(vec![(artifact.id.clone(), Some(digest))]);
        }
        state
            .directory_sizes
            .insert(artifact.id.clone(), (artifact, bytes, Instant::now()));
        Ok(())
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
            state.active_sweep = Some(new_sweep());
        }
        let progress = state.active_sweep.get_or_insert_with(new_sweep);
        progress.summary.finished_at = page.finished_at;
        progress.summary.enabled = page.enabled;
        progress.summary.plan_only &= page.plan_only;
        progress.summary.planned += page.planned;
        progress.summary.would_remove += page.would_remove;
        progress.summary.removed += page.removed;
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

    async fn notify_automatic_cleanup_sweep(&self, sweep: &AutomaticCleanupSweep) -> Result<()> {
        let enablement = match (sweep.enabled, sweep.plan_only) {
            (true, true) => "Automatic cleanup is enabled. This first sweep was plan-only.",
            (true, false) => "Automatic cleanup is enabled.",
            (false, _) => "Set automation.auto_cleanup = true to apply.",
        };
        let message = format!(
            "{} worktrees/artifacts planned for removal. Would remove {}, removed {}, kept {}, unknown {}. {enablement}",
            sweep.planned, sweep.would_remove, sweep.removed, sweep.kept, sweep.unknown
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
                    .lock()
                    .await
                    .get_command(&id)?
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

    pub(crate) async fn auto_cleanup_worktrees(&self, after: &mut Option<String>) {
        let (children, automatic, runtime) = tokio::join!(
            self.sweep_child_worktree_cleanup(),
            self.drain_automatic_cleanup(after),
            self.sweep_runtime_retention(),
        );
        for (result, event) in [
            (children, "daemon.child_worktree_cleanup_failed"),
            (runtime, "daemon.runtime_retention_failed"),
        ] {
            if let Err(error) = result {
                crate::logging::record(&self.secret_policy_snapshot(), event, &[], Some(&error));
            }
        }
        if let Err(error) = automatic {
            if error.code == ErrorCode::Invalid {
                *after = None;
                self.inner.automatic_cleanup.lock_recover().active_sweep = None;
            }
            self.automatic_cleanup_failed(&error);
        }
    }

    async fn drain_automatic_cleanup(&self, after: &mut Option<String>) -> Result<()> {
        loop {
            self.check_cleanup_worker_shutdown()?;
            if self.inner.mode.load(Ordering::SeqCst) != MODE_OPEN {
                return Ok(());
            }
            let previous = after.clone();
            let repeat = self.sweep_automatic_cleanup(after).await?;
            if after.is_none() && !repeat {
                return Ok(());
            }
            if after.is_some() && *after == previous {
                return Err(Error::new(
                    ErrorCode::InventoryTimeout,
                    "cleanup cursor did not advance",
                ));
            }
            tokio::task::yield_now().await;
        }
    }

    async fn sweep_terminal_workspace_scratch(&self) -> Result<()> {
        let mut after = None;
        let mut seen = HashSet::new();
        let mut pending = futures_util::stream::FuturesUnordered::new();
        let mut more = true;
        while more || !pending.is_empty() {
            tokio::select! {
                result = pending.next(), if !pending.is_empty() => {
                    if let Some(result) = result {
                        result?;
                    }
                }
                store = self.inner.store.lock(), if more => {
                    self.check_cleanup_worker_shutdown()?;
                    let keys = store.terminal_scratch_page(after.as_deref(), MAX_CLEANUP_ITEMS)?;
                    more = keys.len() == MAX_CLEANUP_ITEMS;
                    after = keys.last().map(|(agent, _)| agent.clone());
                    let state = self.inner.automatic_cleanup.lock_recover();
                    for key in keys {
                        if !state.terminal_scratch_done.contains(&key) {
                            pending.push(self.reclaim_workspace_scratch(key.clone()));
                        }
                        seen.insert(key);
                    }
                }
            }
        }
        let mut state = self.inner.automatic_cleanup.lock_recover();
        state.terminal_scratch_done.retain(|key| seen.contains(key));
        state
            .terminal_scratch_refusals
            .retain(|key, refusal| seen.contains(key) && std::mem::take(&mut refusal.seen));
        Ok(())
    }

    async fn reclaim_workspace_scratch(&self, key: (String, i64)) -> Result<()> {
        let Some(workspace) =
            self.inner
                .store
                .lock()
                .await
                .get_workspace(&key.0)?
                .filter(|workspace| {
                    workspace.target_generation == key.1 && workspace.phase == WorkspacePhase::Ready
                })
        else {
            return Ok(());
        };
        let previous = self
            .inner
            .automatic_cleanup
            .lock_recover()
            .terminal_scratch_refusals
            .remove(&key);
        if previous
            .as_ref()
            .is_some_and(|refusal| !refusal.observation.changed(&workspace))
            && let Some(mut refusal) = previous
        {
            refusal.seen = true;
            self.inner
                .automatic_cleanup
                .lock_recover()
                .terminal_scratch_refusals
                .insert(key, refusal);
            return Ok(());
        }
        let previous_diagnostic = previous.map(|refusal| refusal.diagnostic);
        let observation = TerminalScratchObservation::observe(&self.inner.data_root, &workspace);
        let mut attempts = 0;
        let outcome = loop {
            attempts += 1;
            let outcome = self
                .inner
                .workspaces
                .reclaim_terminal_scratch(&workspace)
                .await;
            let retry = attempts <= TRANSIENT_SCRATCH_RETRIES
                && outcome
                    .as_ref()
                    .is_err_and(|error| error.code == ErrorCode::Unavailable);
            if !retry {
                break outcome;
            }
            tokio::time::sleep_until(Instant::now() + TRANSIENT_SCRATCH_RETRY_DELAY).await;
        };
        match outcome {
            Ok(Some(_)) => {
                let mut state = self.inner.automatic_cleanup.lock_recover();
                state.terminal_scratch_done.insert(key);
            }
            Ok(None) => {}
            Err(error) => {
                // Transient preflight failures stay out of the refusal map
                // even after the retry: only proven persistent refusals earn
                // change-based suppression.
                if error.code != ErrorCode::Unavailable {
                    let diagnostic = (
                        error.code.clone(),
                        Sha256::digest(error.message.as_bytes()).into(),
                    );
                    let repeated = previous_diagnostic.as_ref() == Some(&diagnostic);
                    self.inner
                        .automatic_cleanup
                        .lock_recover()
                        .terminal_scratch_refusals
                        .insert(
                            key,
                            TerminalScratchRefusal {
                                seen: true,
                                observation,
                                diagnostic,
                            },
                        );
                    if repeated {
                        return Ok(());
                    }
                }
                crate::logging::record(
                    &self.secret_policy_snapshot(),
                    "daemon.terminal_workspace_scratch_cleanup_failed",
                    &[("agent", &workspace.agent)],
                    Some(&error),
                );
            }
        }
        Ok(())
    }

    pub(crate) async fn auto_reclaim_terminal_scratch(&self) {
        if let Err(error) = self.sweep_terminal_workspace_scratch().await {
            crate::logging::record(
                &self.secret_policy_snapshot(),
                "daemon.terminal_workspace_scratch_cleanup_failed",
                &[],
                Some(&error),
            );
        }
    }

    async fn sweep_runtime_retention(&self) -> Result<()> {
        let config = crate::config::load_automation_config(&self.inner.data_root)?;
        if config.auto_cleanup != Some(true) {
            return Ok(());
        }
        let retention_ms = crate::common::parse_positive_duration_ms(&config.auto_cleanup_after)?;
        let mut after = self
            .inner
            .automatic_cleanup
            .lock_recover()
            .runtime_retention_after
            .take();
        let root = self.inner.data_root.clone();
        let store = self.inner.store.clone();
        let policy = self.secret_policy_snapshot();
        let (after, observation, result) = tokio::task::spawn_blocking(move || {
            let mut observation = crate::update_backup::RuntimeRetentionObservation::default();
            let result = crate::update_backup::sweep_runtime_retention(
                &root,
                &store,
                &mut after,
                &mut observation,
                retention_ms,
                &policy,
                #[cfg(windows)]
                remove_runtime_temp,
            );
            (after, observation, result)
        })
        .await
        .map_err(|_| Error::new(ErrorCode::Internal, "Runtime retention sweep stopped"))?;
        self.inner
            .automatic_cleanup
            .lock_recover()
            .runtime_retention_after = after;
        if let Err(error) = result {
            // The selected journal and validated temp binding are only known
            // inside the sweep. Early setup failures still reach the caller.
            let valid_id = |id: &str| {
                eliot_core::validate_command_id(id).is_ok()
                    && id.trim() == id
                    && !id.chars().any(char::is_control)
            };
            let mut ids = Vec::new();
            if let Some(journal) = observation.journal.as_deref() {
                ids.push(("runtime_journal", journal));
            }
            match observation.target.as_ref() {
                Some(eliot_core::ExecutionScope::TaskAttempt {
                    task_id,
                    attempt_id,
                    ..
                }) if valid_id(task_id) && valid_id(attempt_id) => {
                    ids.push(("task_id", task_id.as_str()));
                    ids.push(("attempt", attempt_id.as_str()));
                }
                Some(eliot_core::ExecutionScope::AgentGeneration { agent_id, .. })
                    if eliot_core::parse_agent_id(agent_id).is_ok() =>
                {
                    ids.push(("agent", agent_id.as_str()));
                }
                _ => {}
            }
            crate::logging::record(
                &self.secret_policy_snapshot(),
                "daemon.runtime_retention_failed",
                &ids,
                Some(&error),
            );
        }
        Ok(())
    }

    async fn sweep_automatic_cleanup(&self, after: &mut Option<String>) -> Result<bool> {
        let config = crate::config::load_automation_config(&self.inner.data_root)?;
        if config.auto_cleanup == Some(false) {
            *after = None;
            self.inner.automatic_cleanup.lock_recover().active_sweep = None;
            return Ok(false);
        }
        let first_page = after.is_none();
        let plan_only = config.auto_cleanup != Some(true)
            || !self
                .inner
                .automatic_cleanup
                .lock_recover()
                .first_sweep_complete;
        let retention_ms = crate::common::parse_positive_duration_ms(&config.auto_cleanup_after)?;
        let params = json!({"scope": "all", "continuation": after.clone()});
        let plan = self
            .auto_cleanup_plan(&params, retention_ms, !plan_only)
            .await?;
        let applied = if plan_only {
            None
        } else {
            self.apply_automatic_cleanup_plan(&plan).await?
        };
        let page = self
            .record_automatic_cleanup(
                &plan,
                applied.as_ref(),
                config.auto_cleanup == Some(true),
                plan_only,
            )
            .await?;
        let owner_decisions = Self::owner_decision_worktree_page(&plan, applied.as_ref());
        *after = plan.continuation.clone();
        if let Some(sweep) = self.accumulate_automatic_cleanup_page(
            page,
            first_page,
            plan.continuation.is_none(),
            owner_decisions,
        ) {
            {
                let mut store = self.inner.store.lock().await;
                if let Some(event) = store.record_cleanup_sweep_decisions(
                    sweep.owner_decision_worktrees,
                    &sweep.owner_decisions,
                    sweep.summary.finished_at,
                )? {
                    self.publish_locked(&[event]);
                }
                let mut state = self.inner.automatic_cleanup.lock_recover();
                state.owner_decision_worktrees = sweep.owner_decision_worktrees;
                state.last_sweep = Some(sweep.summary.clone());
                state.first_sweep_complete = true;
            }
            self.notify_automatic_cleanup_sweep(&sweep.summary).await?;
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
            let mut store = self.inner.store.lock().await;
            self.check_cleanup_admission()?;
            let (plan, response, attempt) =
                store.begin_automatic_cleanup_apply(&request, now_ms())?;
            let Some(attempt) = attempt else {
                return Ok(Some(response));
            };
            (
                self.claim_cleanup_worker(&request.id),
                attempt,
                plan,
                response,
            )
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

    pub(super) async fn automatic_cleanup_effect_gate(
        &self,
        item: &CleanupCandidate,
    ) -> Result<()> {
        let artifact = &item.artifact;
        let early_reclaim = artifact.kind == ArtifactKind::Worktree && item.reason == EARLY_RECLAIM;
        let config = crate::config::load_automation_config(&self.inner.data_root)?;
        if config.auto_cleanup != Some(true) {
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
        if let Some(reason) = self
            .automatic_cleanup_keep_reason(artifact, age, now_ms(), true)
            .await?
            && !(early_reclaim && reason == ErrorCode::RetentionAge)
        {
            return Err(Error::new(reason, "automatic cleanup eligibility changed"));
        }
        Ok(())
    }
}

#[cfg(windows)]
fn remove_runtime_temp(parent: Arc<Directory>, name: &str, identity: &str) -> Result<()> {
    let path = parent.path.join(name);
    match std::fs::symlink_metadata(&path) {
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(_) => {
            return Err(Error::new(
                ErrorCode::Unavailable,
                "Runtime temporary directory could not be inspected",
            ));
        }
    }
    let deadline = std::time::Instant::now() + CLEANUP_PLAN_MAX_PREFLIGHT;
    let tree = CleanupTree::open(parent, &path, deadline, true)?;
    if tree.creation_identity()? != identity || tree.contains_daemon_lock {
        return Err(Error::new(
            ErrorCode::IdentityChanged,
            "Runtime temporary directory custody changed",
        ));
    }
    tree.remove(|| std::time::Instant::now() >= deadline)?;
    Ok(())
}

struct TerminalScratchRefusal {
    seen: bool,
    observation: TerminalScratchObservation,
    diagnostic: (ErrorCode, [u8; 32]),
}

#[cfg(windows)]
struct TerminalScratchObservation {
    workspace_update: i64,
    root_stamp: Option<(u64, u64, u32)>,
    dot_git_stamp: Option<(u64, u64, u32)>,
    worktree: Option<crate::platform::windows::DirectoryChange>,
    git_admin: Option<crate::platform::windows::DirectoryChange>,
}

#[cfg(windows)]
impl TerminalScratchObservation {
    fn observe(data_root: &Path, workspace: &eliot_core::WorkspacePreparation) -> Self {
        use crate::platform::windows::DirectoryChange;

        let root = Path::new(&workspace.worktree_path);
        let worktree = crate::workspaces::require_managed_cleanup_path(data_root, root)
            .ok()
            .and_then(|()| DirectoryChange::watch(root));
        let git_admin = worktree.as_ref().and_then(|_| {
            let common = Path::new(&workspace.repo_common_dir);
            let admin = crate::workspace_git::linked_watch_admin(root, common)?;
            DirectoryChange::watch(&admin)
        });
        Self {
            workspace_update: workspace.updated_at,
            root_stamp: Self::stamp(root),
            dot_git_stamp: Self::stamp(&root.join(".git")),
            worktree,
            git_admin,
        }
    }

    fn changed(&self, workspace: &eliot_core::WorkspacePreparation) -> bool {
        use crate::platform::windows::DirectoryChange;

        let root = Path::new(&workspace.worktree_path);
        self.workspace_update != workspace.updated_at
            || self.worktree.as_ref().is_some_and(DirectoryChange::changed)
            || self
                .git_admin
                .as_ref()
                .is_some_and(DirectoryChange::changed)
            || self.root_stamp != Self::stamp(root)
            || self.dot_git_stamp != Self::stamp(&root.join(".git"))
    }

    // Windows subtree notifications omit the watched directory's own metadata.
    // The stamps also detect an absent or unavailable root being restored.
    fn stamp(path: &Path) -> Option<(u64, u64, u32)> {
        use std::os::windows::fs::MetadataExt;

        let metadata = std::fs::symlink_metadata(path).ok()?;
        Some((
            metadata.creation_time(),
            metadata.last_write_time(),
            metadata.file_attributes(),
        ))
    }
}

#[cfg(not(windows))]
struct TerminalScratchObservation {
    workspace_update: i64,
    root_stamp: Option<(std::time::SystemTime, u64)>,
    dot_git_stamp: Option<(std::time::SystemTime, u64)>,
}

#[cfg(not(windows))]
impl TerminalScratchObservation {
    fn observe(_data_root: &Path, workspace: &eliot_core::WorkspacePreparation) -> Self {
        let root = Path::new(&workspace.worktree_path);
        Self {
            workspace_update: workspace.updated_at,
            root_stamp: Self::stamp(root),
            dot_git_stamp: Self::stamp(&root.join(".git")),
        }
    }

    fn changed(&self, workspace: &eliot_core::WorkspacePreparation) -> bool {
        let root = Path::new(&workspace.worktree_path);
        self.workspace_update != workspace.updated_at
            || self.root_stamp != Self::stamp(root)
            || self.dot_git_stamp != Self::stamp(&root.join(".git"))
    }

    fn stamp(path: &Path) -> Option<(std::time::SystemTime, u64)> {
        let metadata = std::fs::symlink_metadata(path).ok()?;
        Some((metadata.modified().ok()?, metadata.len()))
    }
}
