//! Execute a first scanner under the same custody rules as its explicit retry.
use super::*;

impl Router {
    pub(in crate::router) async fn ensure_task_secret_scan(
        &self,
        scope: &eliot_core::CommandScope,
        input: &eliot_core::WorkspacePreparationInput,
        tree: &str,
        tip: &str,
        shutdown: tokio::sync::watch::Receiver<bool>,
    ) -> Result<Option<SecretScanKey>> {
        let (outcome, detail) = match self
            .read_task_secret_scan(scope, input, tree, tip, shutdown)
            .await
        {
            Ok(Some(TaskSecretScan::Passed(key))) => return Ok(Some(key)),
            Ok(Some(TaskSecretScan::Unavailable(detail))) => {
                (SecretScanOutcome::Unavailable, detail)
            }
            Ok(Some(TaskSecretScan::Finding)) => (SecretScanOutcome::Finding, None),
            Ok(None) => return Ok(None),
            Err(error) if error.code == ErrorCode::CustodyUnproven => {
                (SecretScanOutcome::Unavailable, None)
            }
            Err(error) => return Err(error),
        };

        let events = self
            .inner
            .store
            .hold_task_secret_scan(scope, outcome, detail.as_deref())
            .await?;
        self.publish_locked(&events);
        Ok(None)
    }

    // Analysis and publication can run outside drive_task_result. Recovery
    // must not terminate a live writer or consume its pre-spawn receipt.
    pub(super) fn scan_lane(&self, task: &str) -> std::sync::Arc<tokio::sync::Mutex<()>> {
        self.inner
            .workspaces
            .check_lock(&format!(".task-scanner/{task}"))
    }

    pub(in crate::router) async fn run_task_scan(
        &self,
        scope: &eliot_core::CommandScope,
        prepared: &crate::git_integration::PreparedSecretScan,
        policy: std::sync::Arc<eliot_core::SecretPolicy>,
        shutdown: tokio::sync::watch::Receiver<bool>,
    ) -> Result<Option<SecretScanOutcome>> {
        let _active = self.scan_lane(&scope.task).lock_owned().await;
        let now = now_ms();
        let receipt = crate::git_integration::PreparedSecretScan::receipt(now)?;
        let work = {
            let (mut store, _admission) = self.lock_after_task_controls(false).await?;
            store.begin_secret_scan(scope, &prepared.key, &receipt, now)?
        };
        let unfinished = || {
            Error::new(
                ErrorCode::CustodyUnproven,
                "The secret scanner has no confirmed process exit",
            )
        };
        let id = match work {
            None => return Ok(None),
            Some(SecretScanWork::Settled(outcome)) => return Ok(Some(outcome)),
            Some(SecretScanWork::Interrupted(_)) => return Err(unfinished()),
            Some(SecretScanWork::Run(id)) => id,
        };
        let lease = self.check_process_lease(prepared.check_owner(
            eliot_store::ScanLaunch::First {
                id: id.clone(),
                scope: scope.clone(),
            },
            receipt,
        ));
        let outcome = prepared
            .run_with_custody(policy, shutdown, Some(lease))
            .await
            .ok_or_else(unfinished)?;
        let (mut store, _admission) = self.lock_after_task_controls(false).await?;
        let (saved, events) =
            store.settle_secret_scan(scope, &prepared.key, &id, outcome, now_ms())?;
        self.publish_locked(&events);
        if !events.is_empty() {
            return Ok(None);
        }
        Ok(saved.then_some(outcome))
    }

    pub(super) async fn read_task_secret_scan(
        &self,
        scope: &eliot_core::CommandScope,
        input: &eliot_core::WorkspacePreparationInput,
        tree: &str,
        tip: &str,
        shutdown: tokio::sync::watch::Receiver<bool>,
    ) -> Result<Option<TaskSecretScan>> {
        // Serialize receipt lookup and scanner execution in the repository's
        // existing check lane so simultaneous Tasks can reuse the receipt.
        let scan_lock = self.inner.workspaces.check_lock(&input.repo_common_dir);
        let _scan = scan_lock.lock().await;
        let prepared = match crate::git_integration::prepare_secret_scan_bound(
            &input.worktree_path,
            Some(&input.repo_common_dir),
            &input.base_oid,
            tree,
            tip,
        )
        .await
        {
            Ok(prepared) => prepared,
            Err(error) => {
                let detail = self.safe_task_check_error(&error);
                let detail = eliot_core::api::truncate_bytes(&detail, 512).0;
                return Ok(Some(TaskSecretScan::Unavailable(Some(format!(
                    "{}: {detail}",
                    error.code.as_str()
                )))));
            }
        };
        let Some(outcome) = self
            .run_task_scan(scope, &prepared, self.secret_policy_snapshot(), shutdown)
            .await?
        else {
            return Ok(None);
        };
        Ok(Some(match outcome {
            SecretScanOutcome::Passed => TaskSecretScan::Passed(prepared.key),
            SecretScanOutcome::Finding => TaskSecretScan::Finding,
            SecretScanOutcome::Unavailable => TaskSecretScan::Unavailable(None),
        }))
    }
}
