//! Settle fences left by turn restores admitted before the cutover.
use super::{Principal, Router, now_ms, require_owner};
use eliot_core::{Error, ErrorCode, Result, api::discovery::decode_params};
use eliot_store::CheckpointRestoreIntent;
use serde_json::Value;

#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
struct ResetRelease {
    id: String,
    restore_id: String,
}

impl Router {
    pub(crate) async fn settle_legacy_reset_fences(&self) -> Result<()> {
        let intents = self
            .inner
            .store
            .lock()
            .await
            .checkpoint_restore_intents(None)?;
        for intent in intents {
            self.settle_legacy_reset_custody(&intent).await?;
        }
        Ok(())
    }

    pub(super) async fn recheck_legacy_reset_custody(&self, after: &str) -> Result<String> {
        let intents = self
            .inner
            .store
            .lock()
            .await
            .pending_checkpoint_restore_writers(after)?;
        let mut cursor = String::new();
        for intent in intents {
            self.settle_legacy_reset_custody(&intent).await?;
            cursor = intent.id;
        }
        Ok(cursor)
    }

    async fn settle_legacy_reset_custody(&self, intent: &CheckpointRestoreIntent) -> Result<()> {
        let (closed, diagnostic) = match writer_closed(intent) {
            Ok(closed) => (closed, None),
            Err(error) => {
                crate::logging::record(
                    &self.secret_policy_snapshot(),
                    "daemon.legacy_reset_custody_check_failed",
                    &[("restore_id", &intent.id)],
                    Some(&error),
                );
                (false, Some(error.code.as_str().to_owned()))
            }
        };
        self.inner.store.lock().await.recover_checkpoint_restore(
            &intent.id,
            closed,
            diagnostic.as_deref(),
        )?;
        if closed {
            self.signal_progress();
        }
        Ok(())
    }

    pub(super) async fn release_legacy_reset_fence(
        &self,
        params: &Value,
        principal: &Principal,
    ) -> Result<Value> {
        require_owner(principal)?;
        let request: ResetRelease = decode_params(params.clone())?;
        let intent = self
            .inner
            .store
            .lock()
            .await
            .checkpoint_restore_intents(Some(&request.restore_id))?
            .pop();
        let _guard = match &intent {
            Some(intent) => Some(
                self.workspace_check_lock(&intent.workspace)
                    .lock_owned()
                    .await,
            ),
            None => None,
        };
        let closed = match &intent {
            Some(intent) if writer_closed(intent)? => {
                let (workspace, common_dir) = crate::workspace_git::WorkspaceGit::new()?
                    .repository_identity(&intent.workspace)
                    .await?;
                if workspace != intent.workspace || common_dir != intent.common_dir {
                    return Err(Error::new(
                        ErrorCode::SourceIntegrity,
                        "legacy reset Workspace or Git common directory changed",
                    ));
                }
                true
            }
            _ => false,
        };
        let mut store = self.inner.store.lock().await;
        super::owner_inbox::check_binding(&store)?;
        let result =
            store.release_checkpoint_restore(&request.id, &request.restore_id, closed, now_ms())?;
        drop(store);
        self.signal_progress();
        Ok(result)
    }
}

fn writer_closed(intent: &CheckpointRestoreIntent) -> Result<bool> {
    let Some(_boot) = &intent.writer_boot else {
        return Ok(true);
    };
    if !intent.writer_custody_bound {
        return Err(Error::new(
            ErrorCode::CustodyUnproven,
            "the legacy reset writer has no custody binding to this Store",
        ));
    }
    #[cfg(windows)]
    {
        use crate::platform::{custody, windows};
        let job = custody::agent_custody_name("checkpoint-restore", &intent.writer_key, 1);
        if !windows::named_job_closed(&job)? {
            return Ok(false);
        }
        match &intent.writer_identity {
            Some(identity) => eliot_client::platform::windows::recorded_process_alive(
                identity.pid,
                identity.start_time,
            )
            .map(|live| !live),
            None => Ok(true),
        }
    }
    #[cfg(target_os = "linux")]
    {
        use crate::platform::unix;
        if unix::host_boot_id()? != *_boot {
            return Ok(true);
        }
        match unix::restore_writer_custody(&intent.writer_key) {
            Ok(_) => Ok(true),
            Err(error) if error.kind() == std::io::ErrorKind::AddrInUse => Ok(false),
            Err(_) => Err(Error::new(
                ErrorCode::Unavailable,
                "legacy reset writer custody could not be checked",
            )),
        }
    }
    #[cfg(not(any(windows, target_os = "linux")))]
    {
        Err(Error::new(
            ErrorCode::Unsupported,
            "legacy reset writer custody is unavailable on this platform",
        ))
    }
}
