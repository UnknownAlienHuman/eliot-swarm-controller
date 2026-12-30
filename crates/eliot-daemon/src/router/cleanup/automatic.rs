use super::*;

#[derive(Default)]
pub(in crate::router) struct AutomaticCleanupState {
    inventory_changed: Arc<tokio::sync::Notify>,
    owner_decision_worktrees: usize,
    last_sweep: Option<AutomaticCleanupSweep>,
    runtime_retention: crate::update_backup::RuntimeRetention,
}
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
            startup_plan_only_pending: false,
            after,
            config_error,
            last_sweep: state.last_sweep.clone(),
        };
        (view, state.owner_decision_worktrees)
    }
    pub(crate) fn cleanup_wake(&self) -> Arc<tokio::sync::Notify> {
        self.inner
            .automatic_cleanup
            .lock_recover()
            .inventory_changed
            .clone()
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

    pub(crate) async fn auto_cleanup_worktrees(&self) -> Result<Option<i64>> {
        let config = crate::config::load_automation_config(&self.inner.data_root)?;
        if config.auto_cleanup_policy() != AutomaticCleanupPolicy::Enabled {
            return Ok(None);
        }
        let age = crate::common::parse_positive_duration_ms(&config.auto_cleanup_after)?;
        let cutoff = now_ms().saturating_sub(age);
        let items = self
            .finished_items(&Principal::Owner, None, Some(cutoff), false)
            .await?;
        let mut sweep = AutomaticCleanupSweep {
            enabled: true,
            planned: items.len(),
            ..Default::default()
        };
        let mut decisions = 0;
        for item in items {
            if !self.background_admission_open() {
                break;
            }
            let a = &item.artifact;
            if item.verdict == "safe" && self.free_item(a).await.is_ok() {
                sweep.removed += 1;
            } else {
                sweep.kept += 1;
                if a.kind == ArtifactKind::Worktree && item.reason != "busy" {
                    decisions += 1;
                }
            }
        }
        if sweep.removed > 0 {
            self.signal_disk_reclaimed();
        }
        sweep.finished_at = now_ms();
        let mut state = self.inner.automatic_cleanup.lock_recover();
        state.owner_decision_worktrees = decisions;
        state.last_sweep = Some(sweep);
        Ok(Some(now_ms() + 60_000))
    }

    pub(in crate::router) async fn retire_assignment_cleanup(&self, agent: &str, generation: i64) {
        if let Ok(Some(key)) = self
            .inner
            .store
            .read(|s| s.assignment_key_for_agent(agent, generation))
            && let Ok(config) = crate::config::load_automation_config(&self.inner.data_root)
            && config
                .assignments
                .get(&key)
                .is_some_and(|a| a.cleanup_on_retire)
            && let Ok(items) = self
                .finished_items(&Principal::Owner, None, None, false)
                .await
        {
            for item in items {
                let a = &item.artifact;
                if a.agent == agent && a.generation == generation && item.verdict == "safe" {
                    let _ = self.free_item(a).await;
                }
            }
        }
    }
}
