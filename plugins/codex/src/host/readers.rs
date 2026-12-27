use super::*;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TaskHookQualificationRequest {
    profile: Value,
    target_environment: Value,
}

impl CodexPlugin {
    pub(super) async fn task_turn_evidence(&self, raw: &Value) -> Result<Value> {
        ensure_dedicated_reader(
            self.session.is_some() || self.task_session.is_some() || self.failed_start.is_some(),
            "Codex",
            "task.turn_evidence",
        )?;
        let request: NativeTurnEvidenceRequest =
            decode(raw, "Codex task.turn_evidence params are invalid")?;
        let (launch, secrets, metadata_secrets) =
            self.reader_launch(&request.profile, &request.target_environment)?;
        crate::history::task_read(request, launch, metadata_secrets, secrets).await
    }

    pub(super) async fn task_hooks_qualify(&self, raw: &Value) -> Result<Value> {
        ensure_dedicated_reader(
            self.session.is_some() || self.task_session.is_some() || self.failed_start.is_some(),
            "Codex",
            "task.hooks.qualify",
        )?;
        let request: TaskHookQualificationRequest =
            decode(raw, "Codex task.hooks.qualify params are invalid")?;
        let (launch, secrets, metadata_secrets) =
            self.reader_launch(&request.profile, &request.target_environment)?;
        let cwd = launch.cwd.to_string_lossy().into_owned();
        let (mut native, drainer, _) =
            crate::discovery::start_initialized_reader_with_experimental_api(
                launch,
                &metadata_secrets,
                &secrets,
                true,
            )
            .await?;
        let client = native.client();
        let readback = async {
            let route = CodexRoute::from_profile(&request.profile)?;
            let fields: ProfileFields =
                serde_json::from_value(request.profile.clone()).map_err(|error| {
                    Error::new(
                        ErrorCode::ProfileError,
                        format!("Codex hook qualification profile is invalid: {error}"),
                    )
                })?;
            let mut params = json!({
                "cwd": cwd,
                "modelProvider": route.provider(),
                "sandbox": "read-only",
                "approvalPolicy": "never",
                "ephemeral": true,
                "config": {}
            });
            if let Some(model) = fields.model.filter(|model| !model.trim().is_empty()) {
                params["model"] = json!(model);
            }
            let config = HookConfig::candidate();
            config.configure(&mut params);
            let response = client
                .call_unbounded("thread/start", params)
                .await
                .map_err(|error| client.diagnostic_error(error))?;
            let thread_id = response
                .pointer("/thread/id")
                .and_then(Value::as_str)
                .filter(|thread_id| !thread_id.trim().is_empty())
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::NativeReadback,
                        "Codex Task hook qualification omitted its native thread identity",
                    )
                })?;
            let hooks = TaskHooks::read(&client, thread_id, &config).await;
            Ok::<_, Error>(json!({
                "configuration_digest": hooks.configuration_digest()
            }))
        }
        .await;
        let cleanup = crate::discovery::finish_reader(&mut native, Some(drainer)).await;
        cleanup?;
        readback
    }

    pub(super) async fn discover(&self, raw: &Value) -> Result<Value> {
        if !self.initialized.as_ref().is_some_and(|initialized| {
            initialized.discovery_only && initialized.credential.is_empty()
        }) {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "Codex discovery requires the credentialless read-only bootstrap",
            ));
        }
        ensure_dedicated_reader(
            self.session.is_some() || self.failed_start.is_some(),
            "Codex",
            "discovery",
        )?;
        let params: DiscoverParams = decode(raw, "Codex discover params are invalid")?;
        let (launch, secrets, metadata_secrets) =
            self.reader_launch(&params.profile, &params.target_environment)?;
        crate::discovery::discover(params, launch, secrets, metadata_secrets).await
    }

    /// Read-only native model catalogue for `harness.models`. A dedicated
    /// reader plugin instance pages `model/list` with no thread, no input
    /// and no inference; the default entry is the native `isDefault`.
    pub(super) async fn model_list(&self, raw: &Value) -> Result<Value> {
        let occupied = self.session.is_some() || self.failed_start.is_some();
        let snapshot =
            eliot_plugin::session::model_catalogue_profile(raw, occupied, "codex", "Codex", false)?;
        let route = CodexRoute::from_profile(snapshot)?;
        let program = if raw["qualify_cyber_access_program"] == true {
            profile_cyber_access_program(snapshot.get("cyber_access_program"))?
        } else {
            None
        };
        // Stand catalogues must use the same pinned native store as launch.
        // Ordinary reads need its selectors, not the full route environment.
        let mut store_environment = json!({});
        if program.is_none()
            && snapshot["stand_native_store"] == true
            && let Some(target) = raw["target_environment"].as_object()
        {
            for (name, value) in target {
                if crate::capabilities::is_route_selector_env_name(name) {
                    store_environment[name] = value.clone();
                }
            }
        }
        let environment = raw
            .get("target_environment")
            .filter(|_| program.is_some())
            .unwrap_or(&store_environment);
        let (launch, secrets, metadata_secrets) = self.reader_launch(snapshot, environment)?;
        let entries = crate::discovery::list_models(
            launch,
            &route,
            &metadata_secrets,
            &secrets,
            program.is_some(),
        )
        .await?;
        if let Some(program) = program {
            require_cyber_access_program(&entries, snapshot["model"].as_str(), program)?;
        }
        let default = entries
            .iter()
            .find(|entry| entry.is_default)
            .map(|entry| entry.id.clone());
        let models: Vec<Value> = entries
            .into_iter()
            .map(|entry| {
                json!({
                    "id": entry.id,
                    "display_name": eliot_core::api::harness::native_model_display_name(&entry.display_name),
                    "default": entry.is_default,
                    "efforts": entry.supported_reasoning_efforts.into_iter().map(|effort| effort.reasoning_effort).collect::<Vec<_>>(),
                    "default_effort": entry.default_reasoning_effort,
                })
            })
            .collect();
        Ok(json!({"models": models, "default": default}))
    }

    /// Read-only native account quota for `harness.quota`. A dedicated
    /// reader plugin instance calls `account/rateLimits/read` (plus
    /// `account/usage/read` when useful) with no thread, no input and no
    /// inference. Only quota signals are projected into `details`; account
    /// identity (including any email) is never read or returned.
    pub(super) async fn quota_read(&self, raw: &Value) -> Result<Value> {
        ensure_dedicated_reader(
            self.session.is_some() || self.failed_start.is_some(),
            "Codex",
            "quota.read",
        )?;
        let params = eliot_plugin::quota::decode(raw)?;
        let snapshot = &params.profile;
        ensure_reader_harness(snapshot, "codex", "Codex", "quota.read")?;
        let (launch, secrets, metadata_secrets) =
            self.reader_launch(snapshot, &params.environment)?;
        let details = crate::discovery::read_quota(launch, &metadata_secrets, &secrets).await?;
        Ok(json!({"details": details}))
    }

    /// Archive one thread through the documented `thread/archive` method. A
    /// dedicated reader plugin instance performs the call with no turn and
    /// no inference; raw session files are never touched. Used by Swarm
    /// cleanup for terminal Swarm-created Codex Agents; harnesses without a
    /// documented archive surface report no native archive and keep their
    /// sessions.
    pub(super) async fn native_archive(&self, raw: &Value) -> Result<Value> {
        ensure_dedicated_reader(
            self.session.is_some() || self.failed_start.is_some(),
            "Codex",
            "native.archive",
        )?;
        let params: NativeArchiveParams = decode(raw, "Codex native.archive params are invalid")?;
        let profile = &params.profile;
        ensure_reader_harness(profile, "codex", "Codex", "native.archive")?;
        let environment = params.target_environment.unwrap_or_else(|| json!({}));
        let (launch, secrets, metadata_secrets) = self.reader_launch(profile, &environment)?;
        let binding = frozen_store_binding(profile.as_object().ok_or_else(|| {
            Error::new(ErrorCode::ProfileError, "archive requires a frozen profile")
        })?)?;
        crate::discovery::archive_thread(
            launch,
            &binding,
            params.native_ref,
            &metadata_secrets,
            &secrets,
        )
        .await?;
        Ok(json!({"archived": true}))
    }

    /// Prove whether a retained thread still exists in its exact frozen
    /// Codex store. A successful exact `thread/read` is presence evidence;
    /// only an explicit archived marker proves retirement. Reader failures
    /// remain errors because they cannot establish absence.
    pub(super) async fn native_session_presence(&self, raw: &Value) -> Result<Value> {
        ensure_dedicated_reader(
            self.session.is_some() || self.failed_start.is_some(),
            "Codex",
            "native.session_presence",
        )?;
        let params: NativeArchiveParams =
            decode(raw, "Codex native.session_presence params are invalid")?;
        let profile = &params.profile;
        ensure_reader_harness(profile, "codex", "Codex", "native.session_presence")?;
        if params.native_ref.is_empty()
            || params.native_ref.len() > 512
            || params.native_ref.chars().any(char::is_control)
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "Codex thread reference is invalid",
            ));
        }
        let environment = params.target_environment.unwrap_or_else(|| json!({}));
        let (launch, secrets, metadata_secrets) = self.reader_launch(profile, &environment)?;
        let binding = frozen_store_binding(profile.as_object().ok_or_else(|| {
            Error::new(
                ErrorCode::ProfileError,
                "presence requires a frozen profile",
            )
        })?)?;
        crate::discovery::verify_archive_scope(&binding)?;
        if params.native_scope.as_deref() != Some(binding.native_scope.as_str()) {
            return Err(Error::new(
                ErrorCode::NativeScopeUnverified,
                "Codex presence scope differs from the retained store",
            ));
        }
        let cwd = launch.cwd.clone();
        let launch = crate::discovery::pinned_launch_for_binding(&launch, &binding)?;
        let (mut probe, drainer, initialized) =
            crate::discovery::start_initialized_reader(launch, &metadata_secrets, &secrets).await?;
        let result = async {
            let client = probe.client();
            crate::discovery::verify_initialized_store(
                &client,
                &initialized,
                &binding,
                &cwd,
                &metadata_secrets,
            )
            .await?;
            let thread = crate::host::read_owned_thread(&client, &params.native_ref).await?;
            Ok(json!({
                "native_scope": binding.native_scope,
                "native_ref": params.native_ref,
                "present": thread.get("archived").and_then(Value::as_bool) != Some(true),
            }))
        }
        .await;
        let cleanup = crate::discovery::finish_reader(&mut probe, Some(drainer)).await;
        let result = result.map_err(|error: Error| probe.client().diagnostic_error(error));
        drop(probe);
        cleanup?;
        result
    }

    /// Delete from the exact frozen store through a dedicated app-server reader.
    /// It performs no turn or inference and never opens raw session files to delete them.
    pub(super) async fn native_delete(&self, raw: &Value) -> Result<Value> {
        ensure_dedicated_reader(
            self.session.is_some() || self.failed_start.is_some(),
            "Codex",
            "native.delete",
        )?;
        let params: NativeDeleteParams = decode(raw, "Codex native.delete params are invalid")?;
        let profile = &params.profile;
        ensure_reader_harness(profile, "codex", "Codex", "native.delete")?;
        let environment = params.target_environment.unwrap_or_else(|| json!({}));
        let (launch, diagnostic_secrets, metadata_secrets) =
            self.reader_launch(profile, &environment)?;
        let binding = frozen_store_binding(profile.as_object().ok_or_else(|| {
            Error::new(ErrorCode::ProfileError, "delete requires a frozen profile")
        })?)?;
        if params.native_scope.as_deref() != Some(binding.native_scope.as_str()) {
            return Err(Error::new(
                ErrorCode::NativeDeleteRefused,
                "Codex delete scope differs from the retained native store",
            ));
        }
        let evidence = crate::discovery::delete_thread(
            launch,
            &binding,
            params.native_ref,
            &metadata_secrets,
            &diagnostic_secrets,
        )
        .await?;
        Ok(json!(evidence))
    }

    fn reader_launch(
        &self,
        profile: &Value,
        environment: &Value,
    ) -> Result<(NativeLaunch, Vec<String>, Vec<String>)> {
        let initialized = self
            .initialized
            .as_ref()
            .ok_or_else(|| not_initialized("Codex"))?;
        let route = CodexRoute::from_profile(profile)?;
        let profile = profile.as_object().ok_or_else(|| {
            Error::new(
                ErrorCode::ProfileError,
                "Codex discovery requires a frozen profile object",
            )
        })?;
        if profile.get("harness").and_then(Value::as_str) != Some("codex") {
            return Err(Error::new(
                ErrorCode::ProfileError,
                "Codex discovery received another harness",
            ));
        }
        let program = match profile.get("cmd") {
            Some(Value::String(program)) if !program.trim().is_empty() => OsString::from(program),
            None => OsString::from("codex"),
            _ => {
                return Err(Error::new(
                    ErrorCode::ProfileError,
                    "Codex discovery cmd must name one executable",
                ));
            }
        };
        let TargetEnvironment {
            mut variables,
            mut secrets,
            mut metadata_secrets,
        } = target_environment(Some(environment), profile.get("pass_env"))?;
        route.capture_client_secret(&variables, &mut secrets, &mut metadata_secrets, false)?;
        route.strip_client_key(&mut variables);
        if variables.iter().any(|(name, _)| {
            name.to_string_lossy()
                .to_ascii_uppercase()
                .starts_with("ELIOT_AGENT_")
        }) {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "discovery cannot receive Agent identity or tokens",
            ));
        }
        if !initialized.credential.is_empty() {
            secrets.push(initialized.credential.clone());
            metadata_secrets.push(initialized.credential.clone());
        }
        let native_subagents = profile.get("native_subagents").and_then(Value::as_str);
        let launch = NativeLaunch {
            program,
            args: route.args_with_native_subagents(native_subagents)?,
            cwd: PathBuf::from(&initialized.instance_dir),
            environment: variables,
        };
        let launch = if profile.get("stand_native_store") == Some(&Value::Bool(true)) {
            let root = environment["CODEX_SQLITE_HOME"]
                .as_str()
                .map(Path::new)
                .filter(|root| root.is_absolute())
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::ProfileError,
                        "stand Codex SQLite root is missing",
                    )
                })?;
            crate::discovery::pinned_launch(&launch, root)?
        } else {
            launch
        };
        Ok((launch, secrets, metadata_secrets))
    }

    pub(super) async fn profile_store(&mut self, raw: &Value) -> Result<Value> {
        if self.session.is_some() || self.failed_start.is_some() {
            return Err(Error::new(
                ErrorCode::BadState,
                "Codex profile.store requires a dedicated metadata instance",
            ));
        }
        if !raw.is_object() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "Codex profile.store params are invalid",
            ));
        }
        let params: ProfileStoreParams = decode(raw, "Codex profile.store params are invalid")?;
        let workspace = Path::new(&params.workspace);
        if params.workspace.trim().is_empty() || !workspace.is_dir() {
            return Err(Error::new(
                ErrorCode::ProfileError,
                "Codex profile.store requires an existing workspace",
            ));
        }
        let (mut launch, diagnostic_secrets, metadata_secrets) =
            self.reader_launch(&params.profile, &params.target_environment)?;
        launch.cwd = workspace.to_path_buf();
        let profile_object = params.profile.as_object().ok_or_else(|| {
            Error::new(
                ErrorCode::ProfileError,
                "Codex profile.store requires a frozen profile object",
            )
        })?;
        let (mcp_policy, mcp_allow) = policy_from_profile(profile_object)?;
        let mcp_cloud_hostname = cloud_hostname_from_profile(profile_object);
        let controller_executable = std::env::current_exe().ok();
        let controller_executable = controller_executable
            .as_ref()
            .and_then(|path| path.to_str());
        let binding = crate::discovery::profile_store(
            &launch,
            &params.target_environment,
            &metadata_secrets,
            &diagnostic_secrets,
            mcp_policy == McpPolicy::Minimal,
            &mcp_allow,
            controller_executable,
            mcp_cloud_hostname.as_deref(),
        )
        .await?;
        serde_json::to_value(binding).map_err(|_| {
            Error::new(
                ErrorCode::NativeScopeUnverified,
                "Codex native store binding could not be encoded",
            )
        })
    }
}
