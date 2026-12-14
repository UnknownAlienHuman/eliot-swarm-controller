//! Owned read-only native query transport for discovery and retained evidence.
use super::{
    AgentKey, PluginClient, PluginConnection, PluginHost, RPC_GRACE, STOP_GRACE,
    metadata_secret_snapshot, remove_empty_instance_dir, source_secret_snapshot,
};
#[cfg(unix)]
use crate::platform::CustodyObserver;
use crate::platform::{OwnedChild, custody::AgentSpawnError};
use eliot_core::ErrorCode;
use eliot_core::{Error, Result, SecretPolicy, StderrSnapshot};
use eliot_plugin::{PluginManifest, StderrCapture, spawn_stderr, sync::LockExt};
use serde_json::{Value, json};
#[cfg(unix)]
use std::time::Duration;
use std::{path::PathBuf, sync::Arc};
use tokio::{
    task::JoinHandle,
    time::{Instant, timeout_at},
};

// Covers shutdown/input close (2s), leader waits (2s + 5s), Windows Job
// waits (2s + 5s), request drain (2s), and stderr drain (2s). Unix uses a
// single 5s process-group check, so its worst case is 18s.
pub(super) const READER_CLOSE_BUDGET: std::time::Duration = std::time::Duration::from_secs(20);

pub(super) struct ReaderTransport {
    pub child: OwnedChild,
    pub client: PluginClient,
    pub secrets: Arc<[String]>,
    pub metadata_secrets: Arc<[String]>,
    pub credential: String,
    instance_dir: PathBuf,
    model_catalogue_dir: Option<PathBuf>,
    store_root: PathBuf,
    #[cfg(unix)]
    observer: Option<CustodyObserver>,
    requests: JoinHandle<()>,
    stderr: StderrCapture,
}

pub(super) enum ReaderCleanup {
    Pending,
    Confirmed,
    // Keep the private catalogue until the whole process family has exited.
    Closing {
        child: Box<OwnedChild>,
        model_catalogue_dir: Option<PathBuf>,
    },
    // An uncertain spawn provides no handle to recheck.
    Unknown,
}

impl ReaderCleanup {
    pub(super) fn confirmed(&self) -> bool {
        matches!(self, Self::Confirmed)
    }
}

pub(super) struct ReaderClose {
    pub cleanup: ReaderCleanup,
    pub stderr: StderrSnapshot,
}

pub(super) struct ReaderOpen {
    pub result: Result<ReaderTransport>,
    pub cleanup: ReaderCleanup,
}

impl ReaderOpen {
    fn failed(error: Error, cleanup: ReaderCleanup) -> Self {
        Self {
            result: Err(error),
            cleanup,
        }
    }
}

#[derive(Clone, Copy)]
enum ReaderPurpose {
    Metadata,
    AccountQuota { deadline: Instant },
    TaskTurn,
    ExternalDiscovery,
}

impl PluginHost {
    pub(super) async fn open_reader_with_cleanup(
        &self,
        key: &AgentKey,
        harness: &str,
        profile: &Value,
        environment: &Value,
    ) -> ReaderOpen {
        self.open_reader_with_policy(key, harness, profile, environment, ReaderPurpose::Metadata)
            .await
    }

    pub(super) async fn open_quota_reader(
        &self,
        harness: &str,
        profile: &Value,
        environment: &Value,
        deadline: Instant,
    ) -> ReaderOpen {
        let key = AgentKey {
            id: "quota-read".to_owned(),
            generation: 0,
        };
        self.open_reader_with_policy(
            &key,
            harness,
            profile,
            environment,
            ReaderPurpose::AccountQuota { deadline },
        )
        .await
    }

    pub(super) async fn open_task_turn_reader(
        &self,
        key: &AgentKey,
        harness: &str,
        profile: &Value,
        environment: &Value,
    ) -> ReaderOpen {
        // Terminal readback uses the verified native store without an inference route.
        self.open_reader_with_policy(key, harness, profile, environment, ReaderPurpose::TaskTurn)
            .await
    }

    pub(super) async fn open_discovery_reader(
        &self,
        key: &AgentKey,
        harness: &str,
        profile: &Value,
        environment: &Value,
    ) -> ReaderOpen {
        self.open_reader_with_policy(
            key,
            harness,
            profile,
            environment,
            ReaderPurpose::ExternalDiscovery,
        )
        .await
    }

    async fn open_reader_with_policy(
        &self,
        key: &AgentKey,
        harness: &str,
        profile: &Value,
        environment: &Value,
        purpose: ReaderPurpose,
    ) -> ReaderOpen {
        if let Err(error) = crate::config::verify_stand_native_route(
            self.state.stand_store_root.as_deref(),
            harness,
            profile,
            environment.as_object(),
        ) {
            return ReaderOpen::failed(error, ReaderCleanup::Confirmed);
        }
        let credentialless_discovery = matches!(purpose, ReaderPurpose::ExternalDiscovery);
        let instance = if credentialless_discovery {
            self.create_discovery_instance_dir(key)
                .map(|instance_dir| (instance_dir, None))
        } else {
            self.create_instance_dir(key)
                .map(|(instance_dir, credential)| (instance_dir, Some(credential)))
        };
        let (instance_dir, credential) = match instance {
            Ok(instance) => instance,
            Err(error) => {
                return ReaderOpen::failed(error, ReaderCleanup::Confirmed);
            }
        };
        let mut known = vec![self.state.owner_token.clone()];
        if let Some(credential) = &credential {
            known.push(credential.clone());
        }
        let secrets = source_secret_snapshot(profile, environment, known.clone());
        let metadata_secrets = metadata_secret_snapshot(profile, environment, known);
        let quota_deadline = match purpose {
            ReaderPurpose::AccountQuota { deadline } => Some(deadline),
            _ => None,
        };
        // Account quota has no Agent artifact root. Its synthetic key is
        // not an Agent ID; no Store lookup can supply managed scratch.
        let scratch = if quota_deadline.is_some() {
            None
        } else {
            self.ensure_agent_scratch(&key.id, key.generation)
                .await
                .ok()
        };
        let command = match self.plugin_command(harness, &instance_dir, false, scratch.as_deref()) {
            Ok(command) => command,
            Err(error) => {
                remove_empty_instance_dir(&instance_dir);
                return ReaderOpen::failed(error, ReaderCleanup::Confirmed);
            }
        };
        if quota_deadline.is_some_and(|deadline| Instant::now() >= deadline) {
            remove_empty_instance_dir(&instance_dir);
            return ReaderOpen::failed(crate::adhoc::discovery_timeout(), ReaderCleanup::Confirmed);
        }
        let mut child = match OwnedChild::spawn_report(command) {
            Ok(child) => child,
            Err(error) => {
                remove_empty_instance_dir(&instance_dir);
                let cleanup = match error {
                    AgentSpawnError::Uncertain(_) => ReaderCleanup::Unknown,
                    _ => ReaderCleanup::Confirmed,
                };
                return ReaderOpen::failed(error.into_error(), cleanup);
            }
        };
        #[cfg(unix)]
        let observer = child.observer().ok();
        let (Some(stdin), Some(stdout), Some(stderr)) =
            (child.take_stdin(), child.take_stdout(), child.take_stderr())
        else {
            // OwnedChild retains its original Job/group authority on this path.
            let _ = child.terminate();
            let reaped = matches!(
                timeout_at(Instant::now() + STOP_GRACE, child.wait()).await,
                Ok(Ok(_))
            );
            #[cfg(windows)]
            let empty = matches!(child.wait_family_empty(STOP_GRACE).await, Ok(true));
            #[cfg(unix)]
            let empty = {
                let until = Instant::now() + STOP_GRACE;
                loop {
                    match observer
                        .as_ref()
                        .map(CustodyObserver::known_process_group_empty)
                    {
                        Some(Ok(true)) => break true,
                        Some(Ok(false)) if Instant::now() < until => {
                            tokio::time::sleep_until(
                                (Instant::now() + Duration::from_millis(10)).min(until),
                            )
                            .await;
                        }
                        _ => break false,
                    }
                }
            };
            #[cfg(not(any(unix, windows)))]
            let empty = false;
            remove_empty_instance_dir(&instance_dir);
            return ReaderOpen::failed(
                Error::new(
                    ErrorCode::ProcessPipes,
                    "reader plugin pipes are unavailable",
                ),
                if reaped && empty {
                    ReaderCleanup::Confirmed
                } else {
                    ReaderCleanup::Closing {
                        child: Box::new(child),
                        model_catalogue_dir: None,
                    }
                },
            );
        };
        let stderr = spawn_stderr(stderr, Arc::new(SecretPolicy::new(secrets.iter())));
        let mut connection = PluginConnection::new(stdout, stdin);
        let client = connection.client();
        let replies = client.clone();
        let requests = tokio::spawn(async move {
            while let Some(request) = connection.next_request().await {
                let _ = replies
                    .respond(
                        request.id,
                        Err(Error::new(
                            ErrorCode::Unsupported,
                            "native query readers cannot publish Agent facts",
                        )),
                    )
                    .await;
            }
        });
        if let Some(credential) = &credential {
            self.state.secrets.lock_recover().insert(credential.clone());
        }
        ReaderOpen {
            result: Ok(ReaderTransport {
                child,
                client,
                secrets,
                metadata_secrets,
                credential: credential.unwrap_or_default(),
                instance_dir,
                model_catalogue_dir: None,
                store_root: self.state.data_root.join("plugins"),
                #[cfg(unix)]
                observer,
                requests,
                stderr,
            }),
            cleanup: ReaderCleanup::Pending,
        }
    }
}

impl ReaderTransport {
    pub(super) fn create_model_catalogue_dir(&mut self) -> Result<()> {
        let dir = self
            .instance_dir
            .join(eliot_plugin::protocol::MODEL_READER_DIR);
        #[cfg(windows)]
        if !crate::platform::windows::create_private_directory(&dir)? {
            return Err(Error::new(
                ErrorCode::PlatformIo,
                "model reader directory already exists",
            ));
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            std::fs::DirBuilder::new()
                .mode(0o700)
                .create(&dir)
                .map_err(|_| {
                    Error::new(
                        ErrorCode::PlatformIo,
                        "could not create private model reader directory",
                    )
                })?;
        }
        self.model_catalogue_dir = Some(dir);
        Ok(())
    }

    pub(super) async fn initialize(&mut self, harness: &str) -> Result<PluginManifest> {
        let method = if self.credential.is_empty() {
            "discover.initialize"
        } else {
            "initialize"
        };
        let params = json!({
            "protocol": eliot_plugin::protocol::PLUGIN_PROTOCOL,
            "protocol_range": eliot_plugin::protocol::PLUGIN_PROTOCOL_RANGE,
            "credential": self.credential,
            "instance_dir": self.instance_dir.to_string_lossy(),
            "store_root": self.store_root.to_string_lossy(),
            "config": {"harness": harness},
        });
        let value = self.client.call(method, params).await?;
        super::compatible_manifest(value, harness)
    }

    pub(super) async fn close_until(
        mut self,
        host: &PluginHost,
        close_until: Instant,
    ) -> ReaderClose {
        let shutdown = bounded_deadline(close_until, RPC_GRACE);
        let _ = tokio::time::timeout_at(shutdown, self.client.call("shutdown", json!({}))).await;
        let _ = self.client.close_input(shutdown).await;
        #[cfg(unix)]
        let _ = self.child.terminate();
        let mut reaped = matches!(
            timeout_at(bounded_deadline(close_until, RPC_GRACE), self.child.wait()).await,
            Ok(Ok(_))
        );
        if !reaped {
            let _ = self.child.terminate();
            reaped = matches!(
                timeout_at(bounded_deadline(close_until, STOP_GRACE), self.child.wait()).await,
                Ok(Ok(_))
            );
        }
        #[cfg(windows)]
        let empty = {
            let mut empty = matches!(
                self.child
                    .wait_family_empty(remaining(bounded_deadline(close_until, RPC_GRACE)))
                    .await,
                Ok(true)
            );
            if !empty {
                let _ = self.child.terminate();
                empty = matches!(
                    self.child
                        .wait_family_empty(remaining(bounded_deadline(close_until, STOP_GRACE)))
                        .await,
                    Ok(true)
                );
            }
            empty
        };
        #[cfg(unix)]
        let empty = {
            let until = bounded_deadline(close_until, STOP_GRACE);
            loop {
                match self
                    .observer
                    .as_ref()
                    .map(CustodyObserver::known_process_group_empty)
                {
                    Some(Ok(true)) => break true,
                    Some(Ok(false)) if Instant::now() < until => {
                        tokio::time::sleep_until(
                            (Instant::now() + Duration::from_millis(10)).min(until),
                        )
                        .await;
                    }
                    _ => break false,
                }
            }
        };
        #[cfg(not(any(unix, windows)))]
        let empty = false;
        let drained = matches!(
            timeout_at(bounded_deadline(close_until, RPC_GRACE), &mut self.requests).await,
            Ok(Ok(()))
        );
        self.requests.abort();
        if !drained {
            let _ = self.requests.await;
        }
        let stderr = self
            .stderr
            .finish(bounded_deadline(close_until, RPC_GRACE))
            .await;
        if !self.credential.is_empty() {
            host.remove_plugin_secret(&self.credential);
        }
        if self.model_catalogue_dir.is_none() {
            remove_empty_instance_dir(&self.instance_dir);
        }
        let model_catalogue_dir = self
            .model_catalogue_dir
            .filter(|dir| !reaped || !empty || !remove_model_catalogue_dir(dir));
        ReaderClose {
            cleanup: if reaped && empty && drained && model_catalogue_dir.is_none() {
                ReaderCleanup::Confirmed
            } else {
                ReaderCleanup::Closing {
                    child: Box::new(self.child),
                    model_catalogue_dir,
                }
            },
            stderr,
        }
    }
}

pub(super) fn remove_model_catalogue_dir(dir: &std::path::Path) -> bool {
    // This directory was created exclusively by this live reader. Reader
    // transports and their temporary paths are never loaded from Store.
    let Some(instance) = dir.parent() else {
        return false;
    };
    if let Ok(parent) = crate::platform::script_file::Directory::open(instance) {
        let _ = crate::platform::script_file::cleanup::remove_dir_all(&parent, dir);
    }
    let removed = std::fs::symlink_metadata(dir)
        .is_err_and(|error| error.kind() == std::io::ErrorKind::NotFound);
    if removed {
        remove_empty_instance_dir(instance);
    }
    removed
}

fn bounded_deadline(close_until: Instant, budget: std::time::Duration) -> Instant {
    (Instant::now() + budget).min(close_until)
}

#[cfg(windows)]
fn remaining(until: Instant) -> std::time::Duration {
    let now = Instant::now();
    if until > now {
        until - now
    } else {
        std::time::Duration::ZERO
    }
}
