//! Retire a refused detached Runtime by its retained process and generation.

#[cfg(target_os = "linux")]
use super::is_retained_runtime;
use super::{AgentKey, AgentSourceReplay, PluginHost, replay_agent_source};
use crate::{
    common::now_ms,
    logging,
    platform::data_dir::{read_private_bytes, replace_file_atomically, sync_directory},
};
use eliot_core::{Agent, Error, ErrorCode, ProcessIdentity, Result, SecretPolicy};
use eliot_store::RetainedGeneration;
use serde::{Deserialize, Serialize};
use std::{fs, io, path::Path};

const ATTEMPT_LIMIT: u8 = 3;
const RETRY_INTERVAL_MS: i64 = 30_000;

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Retirement {
    identity: ProcessIdentity,
    namespace: String,
    failed_attempts: u8,
    next_at_ms: i64,
    escalated: bool,
}

impl Retirement {
    fn name(key: &AgentKey) -> Result<String> {
        key.execution_scope().validate()?;
        Ok(format!(
            "runtime-retirement-{}-g{}.json",
            key.id, key.generation
        ))
    }

    fn read(root: &Path, key: &AgentKey) -> Result<Option<Self>> {
        let path = root.join(Self::name(key)?);
        match fs::symlink_metadata(&path) {
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(retirement_io("inspect Runtime retirement", error)),
            Ok(_) => {}
        }
        serde_json::from_slice(&read_private_bytes(&path, 4096)?)
            .map(Some)
            .map_err(|_| Error::new(ErrorCode::SourceIntegrity, "invalid Runtime retirement"))
    }

    fn save(&self, root: &Path, key: &AgentKey) -> Result<()> {
        let bytes = serde_json::to_vec(self)
            .map_err(|_| Error::new(ErrorCode::Internal, "cannot encode Runtime retirement"))?;
        replace_file_atomically(root, &Self::name(key)?, &bytes, true)
    }

    fn remove(root: &Path, key: &AgentKey) -> Result<()> {
        fs::remove_file(root.join(Self::name(key)?))
            .map_err(|error| retirement_io("remove settled Runtime retirement", error))?;
        sync_directory(root)
    }
}

impl PluginHost {
    pub(super) fn has_refused_runtime_retirement(&self, agent: &Agent) -> Result<bool> {
        let key = AgentKey {
            id: agent.id.clone(),
            generation: agent.generation,
        };
        Ok(Retirement::read(&self.state.data_root, &key)?.is_some())
    }

    /// True only after the retained Runtime is stopped and its source is drained.
    pub(super) async fn retire_refused_agent(&self, agent: &Agent) -> Result<bool> {
        let key = AgentKey {
            id: agent.id.clone(),
            generation: agent.generation,
        };
        let namespace = {
            let store = self.state.store.lock().await;
            let namespace = store.generation_custody_namespace(&key.id, key.generation)?;
            #[cfg(windows)]
            if namespace.as_deref() != Some(store.custody_namespace()?.as_str()) {
                return Ok(false);
            }
            namespace.unwrap_or_default()
        };
        let identity = match self.agent_plugin_identity(agent).await {
            #[cfg(target_os = "linux")]
            Ok(Some(identity)) if !is_retained_runtime(&identity)? => return Ok(false),
            Ok(Some(identity)) => identity,
            Ok(None) => return Ok(false),
            Err(error) => {
                logging::record(
                    &SecretPolicy::default(),
                    "daemon.refused_runtime_identity_unconfirmed",
                    &[("agent", &key.id)],
                    Some(&error),
                );
                return Ok(false);
            }
        };
        let mut retirement = Retirement {
            identity,
            namespace,
            failed_attempts: 0,
            next_at_ms: 0,
            escalated: false,
        };
        retirement.save(&self.state.data_root, &key)?;
        if let Err(error) = self.try_refused_runtime_stop(&key, &retirement).await {
            self.note_retirement_failure(&key, &mut retirement, &error)
                .await?;
            return Ok(false);
        }
        if let Err(error) = self.finish_retirement(&key).await {
            self.report_runtime_custody(&key.execution_scope(), &retirement.identity, &error)
                .await?;
            return Err(error);
        }
        Ok(true)
    }

    /// True holds restart-capacity release until exact exit and source drain.
    pub(crate) async fn reap_refused_runtime(
        &self,
        generation: &RetainedGeneration,
        exit_proven: bool,
        allow_stop: bool,
    ) -> Result<bool> {
        let key = AgentKey {
            id: generation.agent.clone(),
            generation: generation.generation,
        };
        let Some(mut retirement) = Retirement::read(&self.state.data_root, &key)? else {
            return Ok(false);
        };
        if !exit_proven && now_ms() < retirement.next_at_ms {
            return Ok(true);
        }
        let result = if generation.custody_namespace.as_deref()
            != Some(retirement.namespace.as_str())
            || generation.processes_truncated
            || !generation
                .processes
                .iter()
                .any(|record| record.role == "plugin" && record.identity == retirement.identity)
            || generation.processes.iter().any(|record| {
                record.role == "plugin" && !record.exited && record.identity != retirement.identity
            }) {
            Err(Error::new(
                ErrorCode::ProcessIdentity,
                "Runtime retirement no longer matches retained generation custody",
            ))
        } else if self.state.store.lock().await.custody_namespace()? != retirement.namespace {
            Err(Error::new(
                ErrorCode::ProcessCustodyForeign,
                "Runtime retirement belongs to another data-directory binding",
            ))
        } else if exit_proven {
            self.finish_retirement(&key).await
        } else if allow_stop && retirement.failed_attempts < ATTEMPT_LIMIT {
            match self.try_refused_runtime_stop(&key, &retirement).await {
                Ok(()) => self.finish_retirement(&key).await,
                Err(error) => Err(error),
            }
        } else if retirement.failed_attempts == ATTEMPT_LIMIT && !retirement.escalated {
            Err(Error::new(
                ErrorCode::ProcessCustodyUnproven,
                "Runtime exit is still unproven",
            ))
        } else {
            return Ok(true);
        };
        match result {
            Ok(()) => Ok(false),
            Err(error) => {
                self.note_retirement_failure(&key, &mut retirement, &error)
                    .await?;
                Ok(true)
            }
        }
    }

    async fn try_refused_runtime_stop(
        &self,
        key: &AgentKey,
        retirement: &Retirement,
    ) -> Result<()> {
        self.stop_retained_runtime(
            &retirement.namespace,
            &key.id,
            key.generation,
            &retirement.identity,
            #[cfg(windows)]
            &key.execution_scope(),
            #[cfg(windows)]
            None,
        )
        .await
    }

    async fn finish_retirement(&self, key: &AgentKey) -> Result<()> {
        replay_agent_source(
            &self.state,
            &key.id,
            key.generation,
            AgentSourceReplay::ProducerExited,
        )
        .await?;
        Retirement::remove(&self.state.data_root, key)
    }

    async fn note_retirement_failure(
        &self,
        key: &AgentKey,
        retirement: &mut Retirement,
        error: &Error,
    ) -> Result<()> {
        retirement.next_at_ms = now_ms().saturating_add(RETRY_INTERVAL_MS);
        logging::record(
            &SecretPolicy::default(),
            "daemon.runtime_retirement_failed",
            &[
                ("agent", &key.id),
                ("generation", &key.generation.to_string()),
            ],
            Some(error),
        );
        if retirement.failed_attempts < ATTEMPT_LIMIT {
            retirement.failed_attempts += 1;
        }
        retirement.save(&self.state.data_root, key)?;
        if retirement.failed_attempts == ATTEMPT_LIMIT && !retirement.escalated {
            self.report_runtime_custody(&key.execution_scope(), &retirement.identity, error)
                .await?;
            retirement.escalated = true;
            retirement.save(&self.state.data_root, key)?;
        }
        Ok(())
    }
}

fn retirement_io(action: &str, error: io::Error) -> Error {
    Error::new(ErrorCode::PlatformIo, format!("{action}: {error}"))
}
