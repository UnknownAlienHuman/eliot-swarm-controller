//! Owned reader transport shared by no-Agent discovery and bound observation.
use super::{
    AgentKey, EventSource, PluginClient, PluginConnection, PluginHost, RPC_GRACE, STOP_GRACE,
    deadline, metadata_secret_snapshot, remove_empty_instance_dir, serve_plugin_requests,
    source_secret_snapshot,
};
use crate::{
    monitor::Monitoring,
    platform::{CustodyObserver, OwnedChild},
};
use eliot_core::ErrorCode;
use eliot_core::{Agent, Error, Result, SecretPolicy, StderrSnapshot};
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
    observer: Option<CustodyObserver>,
    requests: JoinHandle<()>,
    stderr: StderrCapture,
}

pub(super) struct ReaderClose {
    pub closed: bool,
    pub stderr: StderrSnapshot,
}

pub(super) struct ReaderOpen {
    pub result: Result<ReaderTransport>,
    pub cleanup_confirmed: bool,
}

#[derive(Clone, Copy)]
enum ReaderPurpose {
    Metadata,
    Observation,
    ExternalDiscovery,
}

impl ReaderOpen {
    fn failed_spawn(error: Error) -> Self {
        Self {
            result: Err(error),
            cleanup_confirmed: false,
        }
    }
}

impl PluginHost {
    pub(super) async fn open_observation_reader(
        &self,
        key: &AgentKey,
        harness: &str,
        profile: &Value,
        environment: &Value,
        observation: &Agent,
    ) -> Result<ReaderTransport> {
        self.open_reader_with_policy(
            key,
            harness,
            profile,
            environment,
            Some(observation),
            ReaderPurpose::Observation,
        )
        .await
        .result
    }

    pub(super) async fn open_reader_with_cleanup(
        &self,
        key: &AgentKey,
        harness: &str,
        profile: &Value,
        environment: &Value,
        observation: Option<&Agent>,
    ) -> ReaderOpen {
        self.open_reader_with_policy(
            key,
            harness,
            profile,
            environment,
            observation,
            ReaderPurpose::Metadata,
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
        self.open_reader_with_policy(
            key,
            harness,
            profile,
            environment,
            None,
            ReaderPurpose::Observation,
        )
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
            None,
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
        observation: Option<&Agent>,
        purpose: ReaderPurpose,
    ) -> ReaderOpen {
        let verify_policy = match purpose {
            ReaderPurpose::Observation | ReaderPurpose::ExternalDiscovery => {
                crate::config::verify_stand_observation_store
            }
            ReaderPurpose::Metadata => crate::config::verify_stand_native_route,
        };
        if let Err(error) = verify_policy(
            self.state.stand_store_root.as_deref(),
            harness,
            profile,
            environment.as_object(),
        ) {
            return ReaderOpen {
                result: Err(error),
                cleanup_confirmed: true,
            };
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
                return ReaderOpen {
                    result: Err(error),
                    cleanup_confirmed: true,
                };
            }
        };
        let mut known = vec![self.state.owner_token.clone()];
        if let Some(credential) = &credential {
            known.push(credential.clone());
        }
        let secrets = source_secret_snapshot(profile, environment, known.clone());
        let metadata_secrets = metadata_secret_snapshot(profile, environment, known);
        let mut child = match self.spawn_plugin_process(harness, &instance_dir, observation) {
            Ok(child) => child,
            Err(error) => {
                remove_empty_instance_dir(&instance_dir);
                return ReaderOpen::failed_spawn(error);
            }
        };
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
            drop(child);
            remove_empty_instance_dir(&instance_dir);
            return ReaderOpen {
                result: Err(Error::new(
                    ErrorCode::ProcessPipes,
                    "reader plugin pipes are unavailable",
                )),
                cleanup_confirmed: reaped && empty,
            };
        };
        let stderr = spawn_stderr(stderr, Arc::new(SecretPolicy::new(secrets.iter())));
        let mut connection = PluginConnection::new(stdout, stdin);
        let client = connection.client();
        let requests = if let (Some(agent), Some(credential)) = (observation, &credential) {
            tokio::spawn(serve_plugin_requests(
                connection,
                EventSource {
                    store: Arc::clone(&self.state.store),
                    bus: self.state.bus.clone(),
                    monitoring: self.state.monitoring.clone(),
                    source_credentials: Arc::clone(&secrets),
                    state: Arc::downgrade(&self.state),
                    key: key.clone(),
                    agent_id: agent.id.clone(),
                    generation: agent.generation,
                    expected_credential: credential.clone(),
                    observation: Some(agent.clone()),
                    command_guard_policy: crate::command_guard::CommandGuardPolicy::empty(),
                    journal: None,
                },
            ))
        } else {
            let replies = client.clone();
            tokio::spawn(async move {
                while let Some(request) = connection.next_request().await {
                    let _ = replies
                        .respond(
                            request.id,
                            Err(Error::new(
                                ErrorCode::Unsupported,
                                "discovery cannot publish Agent facts",
                            )),
                            deadline(),
                        )
                        .await;
                }
            })
        };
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
                observer,
                requests,
                stderr,
            }),
            cleanup_confirmed: false,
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

    pub(super) fn diagnose(&self, error: Error) -> Error {
        super::diagnose_error(error, &self.stderr.view(), &self.secrets)
    }
    pub(super) async fn initialize(
        &mut self,
        harness: &str,
        until: Instant,
    ) -> Result<PluginManifest> {
        let method = if self.credential.is_empty() {
            "discover.initialize"
        } else {
            "initialize"
        };
        let value = self
            .client
            .call(
                method,
                json!({
                    "protocol": eliot_plugin::protocol::PLUGIN_PROTOCOL,
                    "protocol_range": eliot_plugin::protocol::PLUGIN_PROTOCOL_RANGE,
                    "credential": self.credential,
                    "instance_dir": self.instance_dir.to_string_lossy(),
                    "store_root": self.store_root.to_string_lossy(),
                    "config": {"harness": harness},
                }),
                until,
            )
            .await?;
        super::compatible_manifest(value, harness)
    }

    pub(super) async fn observe_os(
        &mut self,
        monitoring: &Monitoring,
        agent: &Agent,
    ) -> Result<()> {
        let observer = self.observer.clone().ok_or_else(|| {
            Error::new(
                ErrorCode::ProcessObservation,
                "reader custody observation is unavailable",
            )
        })?;
        monitoring.attach(agent, observer).await
    }

    pub(super) async fn close(self, host: &PluginHost, agent: Option<&Agent>) -> ReaderClose {
        self.close_until(host, agent, Instant::now() + READER_CLOSE_BUDGET)
            .await
    }

    pub(super) async fn close_until(
        mut self,
        host: &PluginHost,
        agent: Option<&Agent>,
        close_until: Instant,
    ) -> ReaderClose {
        let shutdown = bounded_deadline(close_until, RPC_GRACE);
        let _ = self.client.call("shutdown", json!({}), shutdown).await;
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
        if let Some(agent) = agent {
            let _ = timeout_at(close_until, host.state.monitoring.sample_generation(agent)).await;
        }
        let drained = matches!(
            timeout_at(bounded_deadline(close_until, RPC_GRACE), &mut self.requests).await,
            Ok(Ok(()))
        );
        self.requests.abort();
        if !drained {
            let _ = self.requests.await;
        }
        drop(self.child);
        let stderr = self
            .stderr
            .finish(bounded_deadline(close_until, RPC_GRACE))
            .await;
        if !self.credential.is_empty() {
            host.remove_plugin_secret(&self.credential);
        }
        let removed = self.model_catalogue_dir.as_deref().is_none_or(|dir| {
            reaped && empty && remove_model_catalogue_dir(&self.instance_dir, dir)
        });
        if removed {
            remove_empty_instance_dir(&self.instance_dir);
        }
        ReaderClose {
            closed: reaped && empty && drained && removed,
            stderr,
        }
    }
}

fn remove_model_catalogue_dir(instance: &std::path::Path, dir: &std::path::Path) -> bool {
    // This directory was created exclusively by this live reader. Reader
    // transports and their temporary paths are never loaded from Store.
    if let Ok(parent) = crate::platform::script_file::Directory::open(instance) {
        let _ = crate::router::cleanup::remove_dir_all(&parent, dir);
    }
    std::fs::symlink_metadata(dir).is_err_and(|error| error.kind() == std::io::ErrorKind::NotFound)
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
