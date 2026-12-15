//! Owned read-only native query transport for discovery and retained evidence.
use super::{
    AgentKey, PluginClient, PluginConnection, PluginHost, RPC_GRACE, STOP_GRACE, StoreHandle,
    metadata_secret_snapshot, now_ms, source_secret_snapshot,
};
#[cfg(unix)]
use crate::platform::CustodyObserver;
use crate::platform::script_file::{Directory, cleanup};
use crate::platform::{OwnedChild, custody::AgentSpawnError};
use eliot_core::ErrorCode;
use eliot_core::{Error, ExecutionScope, Result, SecretPolicy, StderrSnapshot};
use eliot_plugin::protocol::MODEL_READER_DIR;
use eliot_plugin::{PluginManifest, StderrCapture, spawn_stderr, sync::LockExt};
use eliot_store::{ModelCatalogueArtifact, ModelCatalogueSettlement};
use serde_json::{Value, json};
#[cfg(unix)]
use std::time::Duration;
use std::{path::PathBuf, sync::Arc};
use tokio::{
    task::JoinHandle,
    time::{Instant, timeout_at},
};
use ulid::Ulid;

// Covers shutdown/input close (2s), leader waits (2s + 5s), Windows Job
// waits (2s + 5s), request drain (2s), and stderr drain (2s). Unix uses a
// single 5s process-group check, so its worst case is 18s.
pub(super) const READER_CLOSE_BUDGET: std::time::Duration = std::time::Duration::from_secs(20);
pub(super) const MODEL_LIST_READER: &str = ModelCatalogueArtifact::READER;

pub(super) struct ReaderTransport {
    pub child: OwnedChild,
    pub client: PluginClient,
    pub secrets: Arc<[String]>,
    pub metadata_secrets: Arc<[String]>,
    pub credential: String,
    instance_dir: PathBuf,
    scope: ExecutionScope,
    model_catalogue_dir: Option<Box<ReaderCatalogue>>,
    scratch: Box<ReaderScratch>,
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
        model_catalogue_dir: Option<Box<ReaderCatalogue>>,
        scratch: Box<ReaderScratch>,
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
    Catalogue { deadline: Instant },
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
        self.open_reader_with_scope(key, None, harness, profile, environment)
            .await
    }

    pub(super) async fn open_reader_with_scope(
        &self,
        key: &AgentKey,
        scope: Option<ExecutionScope>,
        harness: &str,
        profile: &Value,
        environment: &Value,
    ) -> ReaderOpen {
        self.open_reader_with_policy(
            key,
            scope,
            harness,
            profile,
            environment,
            ReaderPurpose::Metadata,
        )
        .await
    }

    pub(super) async fn open_catalogue_reader(
        &self,
        id: &str,
        harness: &str,
        profile: &Value,
        environment: &Value,
        deadline: Instant,
    ) -> ReaderOpen {
        let key = AgentKey {
            id: id.to_owned(),
            generation: 0,
        };
        self.open_reader_with_policy(
            &key,
            None,
            harness,
            profile,
            environment,
            ReaderPurpose::Catalogue { deadline },
        )
        .await
    }

    pub(super) async fn open_task_turn_reader(
        &self,
        key: &AgentKey,
        scope: ExecutionScope,
        harness: &str,
        profile: &Value,
        environment: &Value,
    ) -> ReaderOpen {
        // Terminal readback uses the verified native store without an inference route.
        self.open_reader_with_policy(
            key,
            Some(scope),
            harness,
            profile,
            environment,
            ReaderPurpose::TaskTurn,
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
            None,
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
        scope: Option<ExecutionScope>,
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
        let reserved = self.reserve_reader_instance_dir(key, scope).await;
        let (instance_dir, scratch) = match reserved {
            Ok(instance) => instance,
            Err(error) => {
                return ReaderOpen::failed(error, ReaderCleanup::Confirmed);
            }
        };
        let scratch = Box::new(ReaderScratch {
            store: self.state.store.clone(),
            owner: scratch.owner,
        });
        let credential = if credentialless_discovery {
            None
        } else {
            Some(format!("{}{}", Ulid::generate(), Ulid::generate()))
        };
        let mut known = vec![self.state.owner_token.clone()];
        if let Some(credential) = &credential {
            known.push(credential.clone());
        }
        let secrets = source_secret_snapshot(profile, environment, known.clone());
        let metadata_secrets = metadata_secret_snapshot(profile, environment, known);
        // Reader keys are synthetic. Only the instance directory is theirs.
        let command = match self.plugin_command(harness, &instance_dir, false, None) {
            Ok(command) => command,
            Err(error) => {
                let _ = scratch.settle(true).await;
                return ReaderOpen::failed(error, ReaderCleanup::Confirmed);
            }
        };
        if let ReaderPurpose::Catalogue { deadline } = purpose
            && Instant::now() >= deadline
        {
            let _ = scratch.settle(true).await;
            return ReaderOpen::failed(crate::adhoc::discovery_timeout(), ReaderCleanup::Confirmed);
        }
        let mut child = match crate::scripts::process::spawn_process(command) {
            Ok(child) => child,
            Err(error) => {
                let cleanup = match error {
                    AgentSpawnError::Uncertain(_) => ReaderCleanup::Unknown,
                    _ => ReaderCleanup::Confirmed,
                };
                if cleanup.confirmed() {
                    let _ = scratch.settle(true).await;
                } else if let Ok(Some(row)) =
                    scratch.store.read(|s| s.active_scratch(&scratch.owner))
                {
                    let _ = scratch
                        .store
                        .settle_scratch(
                            &row,
                            eliot_store::ScratchOutcome::Orphan(
                                "Reader spawn has no process handle.",
                            ),
                        )
                        .await;
                }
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
            let cleanup = if reaped && empty {
                let _ = scratch.settle(true).await;
                ReaderCleanup::Confirmed
            } else {
                let _ = scratch.settle(false).await;
                ReaderCleanup::Closing {
                    child: Box::new(child),
                    model_catalogue_dir: None,
                    scratch,
                }
            };
            return ReaderOpen::failed(
                Error::new(
                    ErrorCode::ProcessPipes,
                    "reader plugin pipes are unavailable",
                ),
                cleanup,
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
                scope: key.execution_scope(),
                scratch,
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
    pub(super) async fn create_model_catalogue_dir(&mut self, host: &PluginHost) -> Result<()> {
        // Quota reads share the opener but never own catalogue directories.
        if !ModelCatalogueArtifact::owns_scope(&self.scope) {
            return Ok(());
        }
        let instance = host.canonical_plugin_instance_dir(&self.instance_dir)?;
        let parent = Directory::open(&instance)?;
        let dir = instance.join(MODEL_READER_DIR);
        let mut row = ModelCatalogueArtifact::planned(
            ulid::Ulid::generate().to_string(),
            self.scope.clone(),
            self.child.root_process_identity()?,
            dir.to_str()
                .ok_or_else(|| Error::new(ErrorCode::Invalid, "invalid catalogue path"))?
                .to_owned(),
            cleanup::catalogue_identity(&parent)?,
            now_ms(),
        );
        // No cancellation point between the committed reservation and bind.
        host.state
            .store
            .admission()
            .await
            .create_model_catalogue(&mut row, || create_private_catalogue(&parent, &dir))?;
        self.model_catalogue_dir = Some(Box::new(ReaderCatalogue {
            store: host.state.store.clone(),
            row,
        }));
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
        if reaped
            && empty
            && let Some(catalogue) = &mut self.model_catalogue_dir
            && matches!(
                timeout_at(close_until, catalogue.retire()).await,
                Ok(Ok(()))
            )
        {
            self.model_catalogue_dir = None;
        }
        // The child has its own durable removal plan. Only retire the empty
        // reader instance after the catalogue has settled.
        let closed = self.model_catalogue_dir.is_none()
            && matches!(
                timeout_at(close_until, self.scratch.settle(reaped && empty && drained)).await,
                Ok(Ok(true))
            );
        ReaderClose {
            cleanup: if closed {
                ReaderCleanup::Confirmed
            } else {
                ReaderCleanup::Closing {
                    child: Box::new(self.child),
                    model_catalogue_dir: self.model_catalogue_dir,
                    scratch: self.scratch,
                }
            },
            stderr,
        }
    }
}

fn create_private_catalogue(parent: &Directory, dir: &std::path::Path) -> Result<String> {
    #[cfg(windows)]
    {
        if !crate::platform::windows::create_private_directory(dir)? {
            return Err(Error::new(
                ErrorCode::PlatformIo,
                "model reader directory already exists",
            ));
        }
        let child = parent.open_chat_child(MODEL_READER_DIR)?.ok_or_else(|| {
            Error::new(
                ErrorCode::IdentityChanged,
                "model reader directory disappeared",
            )
        })?;
        cleanup::catalogue_identity(&child)
    }
    #[cfg(not(windows))]
    {
        let _ = dir;
        cleanup::catalogue_identity(&parent.create_directory(MODEL_READER_DIR)?)
    }
}

pub(super) struct ReaderCatalogue {
    store: StoreHandle,
    row: ModelCatalogueArtifact,
}

impl ReaderCatalogue {
    /// Only called after the owned handle proves family closure. A timeout
    /// can drop this future at either lock. The next pass uses the same row.
    pub(super) async fn retire(&self) -> Result<()> {
        if !self
            .store
            .admission()
            .await
            .plan_model_catalogue_removal(&self.row)?
        {
            return Ok(());
        }
        // No Store lock during recursive I/O. A lost or failed return still
        // requires readback, including any interrupted Linux staging move.
        let _ = cleanup::remove_model_catalogue_dir(&self.row);
        let settlement = self
            .store
            .admission()
            .await
            .settle_model_catalogue(&self.row, cleanup::confirm_catalogue_absent)?;
        match settlement {
            ModelCatalogueSettlement::Removed | ModelCatalogueSettlement::Retained => (),
            ModelCatalogueSettlement::Retry => {
                return Err(Error::new(
                    ErrorCode::Unavailable,
                    "model catalogue removal pending",
                ));
            }
        }
        Ok(())
    }
}

pub(super) struct ReaderScratch {
    store: StoreHandle,
    owner: eliot_store::ScratchOwner,
}

impl ReaderScratch {
    pub(super) async fn settle(&self, closed: bool) -> Result<bool> {
        use eliot_store::ScratchOutcome;
        let Some(row) = self.store.read(|s| s.active_scratch(&self.owner))? else {
            return Ok(true);
        };
        if row.artifact.state == "orphan" {
            return Ok(closed);
        }
        if !closed {
            self.store
                .settle_scratch(
                    &row,
                    ScratchOutcome::Retained("Reader process closure is unconfirmed."),
                )
                .await?;
            return Ok(false);
        }
        let path = std::path::Path::new(&row.artifact.path);
        let absent = |p: &std::path::Path| {
            std::fs::symlink_metadata(p).is_err_and(|e| e.kind() == std::io::ErrorKind::NotFound)
        };
        let plan = self
            .store
            .apply(crate::rpc_latency::PlanScratch(&row))
            .await?;
        if !absent(path) {
            let Ok(parent) = Directory::open(path) else {
                self.store
                    .settle_scratch(
                        &plan,
                        ScratchOutcome::Retained("Reader directory cannot be opened."),
                    )
                    .await?;
                return Ok(false);
            };
            if parent.identity()? != row.artifact.identity {
                self.store
                    .settle_scratch(
                        &plan,
                        ScratchOutcome::Orphan("Reader directory was replaced."),
                    )
                    .await?;
                return Ok(true);
            }
            drop(parent);
            // Only the private catalogue permits recursion. Keep other content.
            if std::fs::remove_dir(path).is_err() && !absent(path) {
                self.store
                    .settle_scratch(
                        &plan,
                        ScratchOutcome::Orphan("Reader closed with remaining directory content."),
                    )
                    .await?;
                return Ok(true);
            }
        }
        self.store
            .settle_scratch(&plan, ScratchOutcome::Removed)
            .await?;
        Ok(true)
    }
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
