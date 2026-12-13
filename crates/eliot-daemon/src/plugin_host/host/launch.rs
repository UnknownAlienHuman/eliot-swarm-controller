use super::*;

#[cfg(target_os = "linux")]
pub(super) fn is_retained_runtime(identity: &ProcessIdentity) -> Result<bool> {
    Ok(runtime_platform::is_retained_runtime(identity))
}

pub(super) enum StartingPlugin {
    Owned(OwnedChild),
    #[cfg(windows)]
    Detached {
        child: Box<tokio::process::Child>,
        identity: ProcessIdentity,
        bootstrap: Bootstrap,
    },
    #[cfg(target_os = "linux")]
    Supervised {
        registration: tokio::net::UnixStream,
        identity: ProcessIdentity,
        bootstrap: Bootstrap,
    },
}

impl StartingPlugin {
    pub(super) fn source_credential(&self, fallback: String) -> String {
        match self {
            Self::Owned(_) => fallback,
            #[cfg(windows)]
            Self::Detached { bootstrap, .. } => bootstrap.source_credential(),
            #[cfg(target_os = "linux")]
            Self::Supervised { bootstrap, .. } => bootstrap.source_credential(),
        }
    }

    pub(super) fn is_detached(&self) -> bool {
        match self {
            Self::Owned(_) => false,
            #[cfg(windows)]
            Self::Detached { .. } => true,
            #[cfg(target_os = "linux")]
            Self::Supervised { .. } => true,
        }
    }

    pub(super) fn identity(&self) -> Result<ProcessIdentity> {
        match self {
            Self::Owned(child) => child.root_process_identity(),
            #[cfg(windows)]
            Self::Detached { identity, .. } => Ok(identity.clone()),
            #[cfg(target_os = "linux")]
            Self::Supervised { identity, .. } => Ok(identity.clone()),
        }
    }

    pub(super) async fn attach(
        self,
        custodies: &AgentCustodies,
        custody_key: &str,
        crash_nonce: &str,
    ) -> Result<(
        OwnedChild,
        PluginConnection,
        Box<dyn tokio::io::AsyncRead + Send + Unpin>,
    )> {
        let missing_pipe = || {
            Error::new(
                ErrorCode::ProcessPipes,
                "Plugin did not expose its launch pipes",
            )
        };
        #[cfg(not(any(windows, target_os = "linux")))]
        let _ = (custodies, custody_key);
        match self {
            Self::Owned(mut child) => {
                let mut stdin = child.take_stdin().ok_or_else(missing_pipe)?;
                let stdout = child.take_stdout().ok_or_else(missing_pipe)?;
                let stderr = child.take_stderr().ok_or_else(missing_pipe)?;
                write_plugin_crash_nonce(&mut stdin, crash_nonce).await;
                Ok((
                    child,
                    PluginConnection::new(stdout, stdin),
                    Box::new(stderr),
                ))
            }
            #[cfg(windows)]
            Self::Detached {
                mut child,
                identity,
                bootstrap,
            } => {
                let mut stdin = child.stdin.take().ok_or_else(missing_pipe)?;
                let stderr = child.stderr.take().ok_or_else(missing_pipe)?;
                write_plugin_crash_nonce(&mut stdin, crash_nonce).await;
                bootstrap.send(&mut stdin).await?;
                drop(stdin);
                let (stream, process) = bootstrap.attach(&identity, true).await?;
                let owned = OwnedChild::detached_runtime(process, bootstrap.job_name);
                let owned = custodies
                    .register(custody_key, owned)
                    .map_err(AgentSpawnError::into_error)?;
                let (reader, writer) = tokio::io::split(stream);
                Ok((
                    owned,
                    PluginConnection::new(reader, writer),
                    Box::new(stderr),
                ))
            }
            #[cfg(target_os = "linux")]
            Self::Supervised {
                mut registration,
                identity,
                bootstrap,
            } => {
                crate::platform::unix::supervisor::activate_runtime(
                    &mut registration,
                    crash_nonce,
                    &bootstrap,
                )
                .await?;
                let attached = async {
                    let stream = runtime_platform::attach(&bootstrap, &identity, true).await?;
                    let owned = OwnedChild::detached_runtime(identity.clone(), bootstrap.job_name)?;
                    Ok((stream, owned))
                }
                .await;
                let (stream, owned) = match attached {
                    Ok(attached) => attached,
                    Err(error) => {
                        // Activation happened, but no caller owns a plugin connection yet.
                        // Keep the committed identity and original failure for recovery.
                        if let Ok(root) = runtime_platform::DetachedProcess::open(identity) {
                            let _ = root.terminate();
                        }
                        return Err(error);
                    }
                };
                let owned = custodies
                    .register(custody_key, owned)
                    .map_err(AgentSpawnError::into_error)?;
                let (reader, writer) = tokio::io::split(stream);
                Ok((
                    owned,
                    PluginConnection::new(reader, writer),
                    Box::new(tokio::io::empty()),
                ))
            }
        }
    }
}

#[cfg(any(windows, target_os = "linux"))]
pub(super) async fn read_runtime_start(
    client: &PluginClient,
    binding: &eliot_plugin::peer::journal::Binding,
) -> Result<Value> {
    let params = serde_json::to_value(binding)
        .map_err(|_| Error::new(ErrorCode::Internal, "encode retained Runtime start binding"))?;
    let result = client.call("runtime.start_readback", params).await?;
    if result["native_ref"].as_str().is_none_or(str::is_empty)
        || result["native_scope"].as_str().is_none_or(str::is_empty)
    {
        return Err(Error::new(
            ErrorCode::NativeReadback,
            "Runtime has no retained native session for the original start",
        ));
    }
    Ok(result)
}

impl PluginHost {
    #[cfg(any(windows, target_os = "linux"))]
    pub(super) fn detached_runtime_enabled(&self, harness: &str) -> bool {
        HarnessCapabilities::of(harness).detached_runtime
            && (cfg!(windows) || std::env::var_os("ELIOT_CONTAINER_SUPERVISOR").is_some())
    }

    #[cfg(any(windows, target_os = "linux"))]
    pub(super) fn runtime_bootstrap(
        &self,
        binding: eliot_plugin::peer::journal::Binding,
        namespace: &str,
        key: &str,
        generation: i64,
        #[cfg(windows)] boot_id: String,
    ) -> Result<Bootstrap> {
        #[cfg(windows)]
        let name = crate::platform::custody::agent_custody_name(namespace, key, generation);
        #[cfg(target_os = "linux")]
        let (name, boot_id) = (
            format!("{namespace}/{key}/{generation}"),
            runtime_platform::identity(std::process::id())?.host_boot_id,
        );
        Bootstrap::new(
            binding,
            name,
            eliot_client::identity_data_scope(&self.state.data_root),
            &self.state.owner_token,
            boot_id,
        )
    }

    #[cfg(any(windows, target_os = "linux"))]
    pub(super) async fn report_runtime_custody(
        &self,
        scope: &ExecutionScope,
        identity: &ProcessIdentity,
        error: &Error,
    ) -> Result<()> {
        let owner = match scope {
            ExecutionScope::AgentGeneration {
                agent_id,
                generation,
            } => {
                format!("Agent {agent_id} generation {generation}")
            }
            ExecutionScope::TaskAttempt {
                task_id,
                r#gen,
                attempt_id,
            } => {
                format!("Task {task_id} generation {gen} Attempt {attempt_id}")
            }
        };
        self.state.store.lock().await.sync_runtime_custody_wait(
            scope,
            Some(&eliot_core::api::OwnerWait {
                reason: format!("{owner}: custody is unproven for Runtime PID {} (birth {}).", identity.pid, identity.start_time),
                next_step: "Swarm keeps the old custody reserved and blocks replacement until it can prove exit and drain the retained source.".to_owned(),
                next_at_ms: None,
                owner_action: Some(match error.code {
                    ErrorCode::ProcessIdentity => "The recorded process identity could not be verified. Verify the original Runtime and preserve its journal.",
                    ErrorCode::ProcessCustodyForeign => "This Runtime belongs to another data directory. Check it from the original data directory and preserve its journal.",
                    _ => "Verify whether the original Runtime and its harness have stopped, and preserve the source journal for readback.",
                }.to_owned()),
            }),
            now_ms(),
        )
    }

    #[cfg(any(windows, target_os = "linux"))]
    pub(super) async fn terminate_detached_runtime(
        &self,
        scope: &ExecutionScope,
        namespace: &str,
        key: &str,
        generation: i64,
        identity: &ProcessIdentity,
        #[cfg(windows)] original_task_start: Option<&eliot_core::CommandScope>,
    ) -> Result<()> {
        let result = self
            .stop_retained_runtime(
                namespace,
                key,
                generation,
                identity,
                #[cfg(windows)]
                scope,
                #[cfg(windows)]
                original_task_start,
            )
            .await;
        if let Err(error) = &result {
            self.report_runtime_custody(scope, identity, error).await?;
        }
        result
    }

    #[cfg(any(windows, target_os = "linux"))]
    pub(super) async fn stop_retained_runtime(
        &self,
        namespace: &str,
        key: &str,
        generation: i64,
        identity: &ProcessIdentity,
        #[cfg(windows)] scope: &ExecutionScope,
        #[cfg(windows)] original_task_start: Option<&eliot_core::CommandScope>,
    ) -> Result<()> {
        {
            let store = self.state.store.lock().await;
            crate::platform::custody::require_local_namespace(&store, Some(namespace))?;
        }
        #[cfg(windows)]
        {
            use eliot_plugin::peer::journal::Binding;

            let job = crate::platform::custody::agent_custody_name(namespace, key, generation);
            let attached = self.state.agent_custodies.detached_runtime(&job, identity);
            let legacy_bootstrap = async {
                let binding = match scope {
                    ExecutionScope::AgentGeneration {
                        agent_id,
                        generation,
                    } => self
                        .state
                        .store
                        .lock()
                        .await
                        .generation_start_command(agent_id, *generation)?
                        .map(|start| Binding {
                            scope: scope.clone(),
                            start_op_id: start.id,
                            start_rev: None,
                        }),
                    ExecutionScope::TaskAttempt { .. } => original_task_start.map(Binding::from),
                }
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::ProcessCustodyUnrecorded,
                        "Legacy Runtime stop requires its original start binding",
                    )
                })?;
                if binding.scope != *scope {
                    return Err(Error::new(
                        ErrorCode::ScopeMismatch,
                        "Legacy Runtime stop named another execution scope",
                    ));
                }
                self.runtime_bootstrap(
                    binding,
                    namespace,
                    key,
                    generation,
                    identity.host_boot_id.clone(),
                )
            };
            runtime_platform::terminate_retained(
                identity,
                &job,
                attached,
                legacy_bootstrap,
                Instant::now() + STOP_GRACE + STOP_GRACE,
            )
            .await?;
            if let ExecutionScope::AgentGeneration { agent_id, .. } = scope {
                let (processes, processes_truncated) = self
                    .state
                    .store
                    .lock()
                    .await
                    .recorded_custody_processes(agent_id, generation)?;
                let retained = eliot_store::RetainedGeneration {
                    agent: agent_id.clone(),
                    generation,
                    custody_namespace: Some(namespace.to_owned()),
                    processes,
                    processes_truncated,
                };
                if let crate::platform::RestartCustody::Retained { missing } =
                    crate::platform::restart_custody(&retained)?
                {
                    return Err(Error::new(
                        ErrorCode::ProcessCustodyUnproven,
                        format!("Windows Runtime family exit is unproven ({missing})"),
                    ));
                }
            }
            Ok(())
        }
        #[cfg(target_os = "linux")]
        {
            let _ = (key, generation);
            if runtime_platform::namespace_ended(identity)? {
                return Ok(());
            }
            // A live sibling can be signalled by pinned birth. Its
            // escaped descendants cannot be ruled out in this image.
            match runtime_platform::DetachedProcess::open(identity.clone()) {
                Ok(process) => process.terminate()?,
                Err(error) if error.code == ErrorCode::ProcessGone => {}
                Err(error) => return Err(error),
            }
            Err(Error::new(
                ErrorCode::ProcessCustodyUnproven,
                "Runtime custody stays reserved until its old PID namespace exits",
            ))
        }
    }

    #[expect(
        clippy::disallowed_types,
        reason = "The plugin host passes the fully prepared command to platform custody."
    )]
    pub(super) async fn start_plugin_process(
        &self,
        command: ProcessCommand,
        namespace: &str,
        custody_key: &str,
        generation: i64,
        harness: &str,
        binding: eliot_plugin::peer::journal::Binding,
    ) -> std::result::Result<StartingPlugin, AgentSpawnError> {
        #[cfg(windows)]
        if self.detached_runtime_enabled(harness) {
            let boot_id =
                runtime_platform::legacy_boot_id().map_err(AgentSpawnError::NotSpawned)?;
            let bootstrap = self
                .runtime_bootstrap(binding, namespace, custody_key, generation, boot_id)
                .map_err(AgentSpawnError::NotSpawned)?;
            let mut command = command;
            command.arg("--detached-runtime");
            let (child, identity) = runtime_platform::spawn_detached(command, &bootstrap.boot_id)?;
            return Ok(StartingPlugin::Detached {
                child: Box::new(child),
                identity,
                bootstrap,
            });
        }
        #[cfg(target_os = "linux")]
        if self.detached_runtime_enabled(harness) {
            use std::os::unix::ffi::OsStrExt;
            let bootstrap = self
                .runtime_bootstrap(binding, namespace, custody_key, generation)
                .map_err(AgentSpawnError::NotSpawned)?;
            let process = command.as_std();
            let workspace = process.get_current_dir().ok_or_else(|| {
                AgentSpawnError::NotSpawned(Error::new(
                    ErrorCode::Invalid,
                    "Runtime workspace is missing",
                ))
            })?;
            let environment = process
                .get_envs()
                .filter_map(|(key, value)| {
                    value.map(|value| (key.as_bytes().to_vec(), value.as_bytes().to_vec()))
                })
                .collect();
            let (identity, registration) = crate::platform::unix::supervisor::start_runtime(
                &self.state.data_root,
                workspace,
                environment,
                harness,
            )
            .await
            .map_err(AgentSpawnError::Uncertain)?;
            return Ok(StartingPlugin::Supervised {
                registration,
                identity,
                bootstrap,
            });
        }
        #[cfg(not(any(windows, target_os = "linux")))]
        let _ = binding;
        self.state
            .agent_custodies
            .spawn(custody_key, || {
                OwnedChild::spawn_agent(command, namespace, custody_key, generation)
            })
            .map(StartingPlugin::Owned)
    }

    pub(super) async fn spawn_plugin(
        &self,
        agent: &Agent,
        binding: eliot_plugin::peer::journal::Binding,
        runtime_temp: Option<&str>,
    ) -> std::result::Result<StartingPlugin, AgentSpawnError> {
        let workspace = agent.workspace.as_deref().ok_or_else(|| {
            AgentSpawnError::NotSpawned(Error::new(
                ErrorCode::Invalid,
                "Agent launch requires a workspace",
            ))
        })?;
        let namespace = self
            .state
            .store
            .lock()
            .await
            .generation_custody_namespace(&agent.id, agent.generation)
            .map_err(AgentSpawnError::NotSpawned)?
            .ok_or_else(|| {
                AgentSpawnError::NotSpawned(Error::new(
                    ErrorCode::ProcessCustodyUnrecorded,
                    "Agent generation has no recorded custody namespace",
                ))
            })?;
        if crate::adhoc::uses_qualified_executable(&agent.harness) {
            let cmd = agent.profile_snapshot["cmd"].as_str().ok_or_else(|| {
                AgentSpawnError::NotSpawned(Error::new(
                    ErrorCode::ProfileError,
                    "qualified Antigravity executable is missing",
                ))
            })?;
            crate::adhoc::resolve_qualified_executable(
                &self.state.store,
                Some(&agent.profile),
                &agent.harness,
                Some(cmd),
                std::time::Instant::now() + crate::adhoc::DISCOVERY_BUDGET,
            )
            .await
            .map_err(AgentSpawnError::NotSpawned)?;
        }
        let command = self
            .plugin_command(&agent.harness, Path::new(workspace), true, runtime_temp)
            .map_err(AgentSpawnError::NotSpawned)?;
        self.start_plugin_process(
            command,
            &namespace,
            &agent.id,
            agent.generation,
            &agent.harness,
            binding,
        )
        .await
    }

    pub(crate) async fn authorize_local_owner(
        &self,
        peer: Option<LocalPeer>,
    ) -> Result<Option<LocalPeer>> {
        self.state.agent_custodies.authorize_owner(peer).await
    }

    #[expect(
        clippy::disallowed_types,
        reason = "This builds the configured process command for one harness plugin."
    )]
    pub(super) fn plugin_command(
        &self,
        harness: &str,
        workspace: &Path,
        crash_nonce_stdin: bool,
        runtime_temp: Option<&str>,
    ) -> Result<ProcessCommand> {
        let executable = std::env::current_exe().map_err(|error| {
            Error::new(
                ErrorCode::PlatformIo,
                format!("locate Eliot executable: {error}"),
            )
        })?;
        #[expect(
            clippy::disallowed_methods,
            reason = "This statement constructs a process owned by this module."
        )]
        let mut command = ProcessCommand::new(executable);
        command
            .arg("--data-dir")
            .arg(&self.state.data_root)
            .arg("plugin");
        if crash_nonce_stdin {
            command.arg("--crash-nonce-stdin");
        }
        command
            .arg(harness)
            .current_dir(workspace)
            .env_clear()
            .envs(minimal_plugin_environment())
            .kill_on_drop(true)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        for (name, value) in runtime_temp_entries(runtime_temp) {
            command.env(name, value);
        }
        // Rust builds inherit the managed scratch as their target dir, so
        // agent `target/` output is removed with the agent's artifacts.
        // An explicit profile CARGO_TARGET_DIR still wins for native
        // children through target_environment.
        if let Some(temp) = runtime_temp {
            command.env("CARGO_TARGET_DIR", temp);
        }
        #[cfg(windows)]
        if crash_nonce_stdin && let Some(path) = std::env::var_os("PATH") {
            command.env(
                "PATH",
                eliot_plugin::install::windows_command_path(&path, false)?,
            );
        }
        // The install launcher reads this interval outside the profile's
        // credential-bearing pass_env. A malformed value uses its default.
        for setting in
            crate::config::profile_environments().filter_map(|profile| profile.forwarded_update)
        {
            if let Ok(interval) = std::env::var(setting)
                && interval.bytes().all(|byte| byte.is_ascii_digit())
                && interval.parse::<i64>().is_ok()
            {
                command.env(setting, interval);
            }
        }
        // Exercise the owned runtime's authenticated stderr pipe. A reader
        // used during preflight would fail before the runtime is spawned.
        #[cfg(debug_assertions)]
        if crash_nonce_stdin && let Some(value) = std::env::var_os("ELIOT_DEBUG_PLUGIN_PANIC") {
            command.env("ELIOT_DEBUG_PLUGIN_PANIC", value);
        }
        Ok(command)
    }

    pub(super) fn remove_plugin_secret(&self, credential: &str) {
        self.state.secrets.lock_recover().remove(credential);
    }
}

async fn write_plugin_crash_nonce(stdin: &mut (impl tokio::io::AsyncWrite + Unpin), nonce: &str) {
    use tokio::io::AsyncWriteExt;
    let _ = stdin.write_all(format!("{nonce}\n").as_bytes()).await;
    let _ = stdin.flush().await;
}
