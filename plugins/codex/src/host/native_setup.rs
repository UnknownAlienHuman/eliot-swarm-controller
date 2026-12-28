use super::*;

pub(crate) const NETWORK_PERMISSION_REVOKED: &str =
    "Fatal error: application network permission was revoked";

pub(super) fn restart_deadline_error() -> Error {
    Error::new(
        ErrorCode::NativeNotDispatched,
        "Codex app-server replacement timed out before input dispatch",
    )
}

/// Non-secret native identity retained for automatic-resume comparison. A
/// ChatGPT login proves its user and workspace; an adopted Responses route
/// carries only its frozen credential selector. Raw identities are never
/// retained: only an in-memory digest or a marker. The native CLI owns
/// sign-in; Swarm never inspects its credential files or starts a login.
#[derive(PartialEq, Eq)]
pub(super) enum CodexPrincipal {
    ChatGpt(String),
    FrozenProxyKey,
}

fn account_fence_error() -> Error {
    Error::new(
        ErrorCode::NativeNotDispatched,
        "Codex provider Account differs from the retained Account. Restore that login or use an admitted route for the new Account.",
    )
    .with_where(eliot_core::api::harness::CODEX_ACCOUNT_FENCE_LOCATION)
}

pub(super) fn account_unavailable_error() -> Error {
    Error::new(
        ErrorCode::NativeNotDispatched,
        "Codex automatic resume is waiting for proof of the retained provider Account",
    )
    .with_where("plugin.codex.restart.account_unavailable")
}

fn chatgpt_principal(account: &Value) -> Option<CodexPrincipal> {
    let user = account["userId"]
        .as_str()
        .filter(|id| !id.trim().is_empty())?;
    let workspace = account
        .pointer("/workspaceRouting/chatgptAccountId")?
        .as_str()
        .filter(|id| !id.trim().is_empty())?;
    // Only an in-memory digest is retained. Do not retain display names or raw identities.
    Some(CodexPrincipal::ChatGpt(
        eliot_core::api::inference::sha256_hex(json!([user, workspace]).to_string().as_bytes()),
    ))
}

/// Prove the live native identity for automatic-resume comparison. A ChatGPT
/// route reads its non-secret digest via `account/read`; an adopted proxy
/// route carries its frozen selector marker. Preserve errors for replacement
/// callers. An initial launch may proceed without a retained proof.
pub(super) async fn prove_current_principal(
    client: &NativeClient,
    route: &CodexRoute,
) -> Result<Option<CodexPrincipal>> {
    if !route.requires_chatgpt() {
        return Ok(match route {
            CodexRoute::Responses(binding) if binding.client_key_env_name.is_some() => {
                Some(CodexPrincipal::FrozenProxyKey)
            }
            _ => None,
        });
    }
    let deadline = Instant::now() + RPC_TIMEOUT;
    let mut retry = Retry::new(RetryOperation::SessionBinding);
    let account = loop {
        match client
            .call("account/read", json!({"refreshToken": false}), deadline)
            .await
        {
            Ok(account) => break account,
            Err(error)
                if error.failure_where.as_deref() == Some(WORKSPACE_ROUTING_TIMEOUT_LOCATION) =>
            {
                if !retry.wait(RetryFact::Idempotent, Some(deadline)).await {
                    return Err(error.with_code(ErrorCode::Timeout));
                }
            }
            Err(error) => return Err(error),
        }
    };
    if account
        .get("account")
        .and_then(|value| value.get("type"))
        .and_then(Value::as_str)
        != Some("chatgpt")
    {
        return Ok(None);
    }
    Ok(chatgpt_principal(&account))
}

/// Compare the retained provider Account against the replacement's proof
/// before an automatic resume. A store path stays the same when its
/// signed-in user or workspace changes, so scope and thread checks alone
/// cannot prove the Account. Only unequal proofs establish an Account change.
pub(super) async fn prove_replacement_principal(
    native: &mut NativeProcess,
    route: &CodexRoute,
    retained: Option<&CodexPrincipal>,
) -> Result<CodexPrincipal> {
    let result = prove_current_principal(&native.client(), route)
        .await
        .and_then(|current| match (retained, current) {
            (Some(retained), Some(current)) if retained == &current => Ok(current),
            (Some(_), Some(_)) => Err(account_fence_error()),
            _ => Err(account_unavailable_error()),
        });
    if result.is_err() {
        native.terminate(true, Instant::now() + RPC_TIMEOUT).await?;
    }
    result
}

pub(super) struct NativeStartContext<'a> {
    pub(super) route: &'a CodexRoute,
    pub(super) store: &'a NativeStoreBinding,
    pub(super) catalogue_digest: Option<&'a str>,
    pub(super) metadata_secrets: &'a [String],
    pub(super) resuming: bool,
    pub(super) cyber_access_program: Option<CyberAccessProgram>,
}

pub(super) struct SelectedModel {
    pub(super) id: String,
    pub(super) effort: Option<String>,
    pub(super) catalogue_omits_model: bool,
}

pub(super) fn agent_thread_params(
    plan: &ValidatedStartPlan,
    params: &AgentStartParams,
    selected: &SelectedModel,
    thread: Option<&str>,
) -> Result<(&'static str, Value)> {
    // Deny via agents.enabled=false and multi_agent_v2=false: the deprecated
    // features.multi_agent key is ignored by the version override and only
    // logs a deprecation warning per session.
    // Apply the documented dotted config overrides to every start and resume,
    // including profiles that preserve the native reasoning-effort default.
    let thread_config = NativeThreadConfigOverrides::from_profile(
        selected.effort.clone(),
        plan.native_subagents.as_deref(),
        params.pass_agent_identity_to_shell.unwrap_or(true),
        &params.commit_roots,
    );
    let thread_params = NativeThreadStartParams {
        cwd: Some(plan.workspace.to_string_lossy().into_owned()),
        model: Some(selected.id.clone()),
        model_provider: Some(plan.route.provider().to_owned()),
        sandbox: Some(plan.sandbox_mode),
        approval_policy: Some(json!(plan.approval_policy)),
        developer_instructions: params.owner_rules.clone(),
        config: thread_config,
        service_tier: None,
        ephemeral: None,
    };
    let resume = thread.map(|id| {
        let roots = (!params.commit_roots.is_empty()).then(|| {
            std::iter::once(plan.workspace.to_string_lossy().into_owned())
                .chain(params.commit_roots.iter().cloned())
                .collect()
        });
        (id, roots)
    });
    thread_launch_params(thread_params, resume)
}

pub(super) fn thread_launch_params(
    start: NativeThreadStartParams,
    resume: Option<(&str, Option<Vec<String>>)>,
) -> Result<(&'static str, Value)> {
    let (method, params) = if let Some((thread_id, runtime_workspace_roots)) = resume {
        (
            "thread/resume",
            serde_json::to_value(NativeThreadResumeParams {
                thread_id: thread_id.to_owned(),
                exclude_turns: true,
                runtime_workspace_roots,
                model: start.model,
                model_provider: start.model_provider,
                cwd: start.cwd,
                sandbox: start.sandbox,
                approval_policy: start.approval_policy,
                developer_instructions: start.developer_instructions,
                config: start.config,
            }),
        )
    } else {
        ("thread/start", serde_json::to_value(start))
    };
    params.map(|params| (method, params)).map_err(|_| {
        Error::new(
            ErrorCode::Internal,
            "Codex thread start/resume params could not be encoded",
        )
    })
}

pub(super) fn verify_thread_settings(
    readback: &ThreadStartReadback,
    selected: &SelectedModel,
    route: &CodexRoute,
    workspace: &Path,
    approval_policy: &str,
) -> Result<()> {
    if readback.model != selected.id
        || readback.model_provider != route.provider()
        || !paths_equal(Path::new(&readback.cwd), workspace)
        || readback.approval_policy.as_str() != Some(approval_policy)
    {
        return Err(Error::new(
            ErrorCode::ProfileError,
            "Codex effective model, provider, cwd, or approval policy did not match the frozen profile",
        ));
    }
    if selected.effort.is_some() && readback.reasoning_effort != selected.effort {
        return Err(Error::new(
            ErrorCode::ProfileError,
            "Codex thread readback did not confirm the requested reasoning effort",
        ));
    }
    Ok(())
}

impl CodexPlugin {
    pub(super) async fn initialize_native(
        client: &NativeClient,
        workspace: &Path,
        requested_model: Option<&str>,
        daemon_model: Option<&str>,
        requested_effort: Option<&str>,
        experimental_api: bool,
        context: NativeStartContext<'_>,
    ) -> Result<(SelectedModel, String, PathBuf)> {
        let init_params = NativeInitializeParams {
            client_info: NativeClientInfo {
                name: "eliot".to_owned(),
                version: env!("CARGO_PKG_VERSION").to_owned(),
                title: Some("Eliot".to_owned()),
            },
            capabilities: (experimental_api
                || context.cyber_access_program.is_some()
                || context.route.requires_chatgpt())
            .then_some(NativeInitializeCapabilities {
                experimental_api: true,
            }),
        };
        let init_value = serde_json::to_value(init_params).map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "Codex initialize params could not be encoded",
            )
        })?;
        let initialized: NativeInitializeResponse = serde_json::from_value(
            client
                .call("initialize", init_value, Instant::now() + RPC_TIMEOUT)
                .await
                .map_err(|error| {
                    // Only prerequisite reads ran; no thread or input was dispatched.
                    pre_dispatch_read_error(
                        error,
                        ErrorCode::ProfileError,
                        "Codex app-server initialize failed",
                    )
                })?,
        )
        .map_err(|_| {
            Error::new(
                ErrorCode::ProfileError,
                "Codex app-server initialize response was invalid",
            )
        })?;
        if initialized.codex_home.trim().is_empty() {
            return Err(Error::new(
                ErrorCode::ProfileError,
                "Codex app-server did not identify its data scope",
            ));
        }
        if initialized.platform_family.trim().is_empty()
            || initialized.platform_os.trim().is_empty()
            || initialized.user_agent.trim().is_empty()
        {
            return Err(Error::new(
                ErrorCode::ProfileError,
                "Codex app-server initialize omitted runtime identity fields",
            ));
        }
        client
            .notify("initialized", None, Instant::now() + RPC_TIMEOUT)
            .await
            .map_err(|error| {
                // Only prerequisite reads ran; no thread or input was dispatched.
                pre_dispatch_read_error(
                    error,
                    ErrorCode::ProfileError,
                    "Codex app-server did not accept initialized",
                )
            })?;

        let config = crate::discovery::verify_initialized_store(
            client,
            &initialized,
            context.store,
            workspace,
            context.metadata_secrets,
        )
        .await
        .map_err(|error| {
            // Only prerequisite reads ran; no thread or input was dispatched.
            if error.code == ErrorCode::Unknown {
                pre_dispatch_read_error(
                    error,
                    ErrorCode::NativeScopeUnverified,
                    "Codex native store selection could not be verified",
                )
            } else {
                error
            }
        })?;
        let catalogue_changed = context
            .route
            .verify_effective_config(
                &config,
                context.metadata_secrets,
                context.catalogue_digest,
                context.resuming,
            )
            .await?;

        drop(config);
        let native_scope = context.store.native_scope.clone();
        let codex_home = PathBuf::from(&context.store.home);

        // Requested vs observed MCP surface is read after thread dispatch
        // (see `read_mcp_status`): the installed `mcpServerStatus/list`
        // reports per-thread runtime state, and without a loaded thread
        // every entry's status is unavailable, so a pre-thread read cannot
        // prove anything about the isolated surface. Inherit performs no
        // inventory readback at all and reports the set as unknown instead
        // of echoing the requested set.
        if !context.route.requires_chatgpt() {
            let requested = requested_model.ok_or_else(|| {
                Error::new(
                    ErrorCode::ProfileError,
                    "Codex Responses route requires an explicit model id",
                )
            })?;
            let catalogue_omits_model =
                if catalogue_changed || context.cyber_access_program.is_some() {
                    let entries = discover_models(client).await;
                    if let Some(program) = context.cyber_access_program {
                        require_cyber_access_program(
                            entries.as_ref().map_err(Clone::clone)?,
                            Some(requested),
                            program,
                        )?;
                    }
                    let entry = entries
                        .as_deref()
                        .ok()
                        .and_then(|entries| entries.iter().find(|entry| entry.id == requested));
                    if let Some(effort) = requested_effort {
                        verify_catalogue_effort(entry, effort, true)?;
                    }
                    entries.is_ok() && entry.is_none()
                } else {
                    false
                };
            return Ok((
                SelectedModel {
                    id: requested.to_owned(),
                    effort: context.route.optional_effort(requested_effort)?,
                    catalogue_omits_model,
                },
                native_scope,
                codex_home,
            ));
        }

        let entries = discover_models(client).await?;
        let frozen = daemon_model.filter(|id| !id.trim().is_empty());
        if catalogue_changed && requested_model.or(frozen).is_none() {
            return Err(Error::new(
                ErrorCode::ResumeModelUnbound,
                "Codex catalogue changed and the retained Agent has no exact model selector. Switch the Agent to an explicit model to continue from its worktree.",
            ));
        }
        let selection = if let Some(id) = requested_model.or(frozen) {
            ModelSelection::new(
                id,
                entries.iter().find(|entry| {
                    entry.id == id
                        && requested_model.is_none_or(|requested| entry.model == requested)
                }),
            )
        } else {
            let default = entries
                .iter()
                .find(|entry| entry.is_default)
                .ok_or_else(|| {
                    eliot_plugin::start_classification::harness_unavailable_model(
                        "codex",
                        "model_list",
                        "Codex model/list reported no default model; use an explicit model",
                    )
                })?;
            ModelSelection::new(&default.id, Some(default))
        };
        if let Some(program) = context.cyber_access_program {
            require_cyber_access_program(&entries, Some(selection.id), program)?;
        }
        // An unchanged catalogue may omit an explicit profile selector as an
        // advisory. A daemon-selected default needs a row to verify its effort.
        let advisory_omission =
            !catalogue_changed && requested_model.is_some() && selection.catalogue_omits_model();
        if let Some(effort) = requested_effort
            && !advisory_omission
        {
            verify_catalogue_effort(selection.catalogue_entry, effort, catalogue_changed)?;
        }
        Ok((
            SelectedModel {
                id: selection.id.to_owned(),
                effort: requested_effort.map(str::to_owned),
                catalogue_omits_model: selection.catalogue_omits_model(),
            },
            native_scope,
            codex_home,
        ))
    }

    /// Read the native MCP inventory for requested-vs-observed reporting,
    /// scoped to the owned thread. The installed `mcpServerStatus/list`
    /// reports per-thread runtime state (null/unavailable without a loaded
    /// thread per the 0.167.1 schema), so only a thread-scoped read can
    /// prove which servers are actually present and enabled; callers run
    /// this after thread/start|resume and before any input. Names only:
    /// tool/resource payloads are never retained. A page that echoes a
    /// known credential fails the read; truncation of the page loop leaves
    /// the inventory incomplete. The inventory itself is a read, so a failed
    /// read stays deterministic: no input was dispatched and the caller
    /// settles the empty thread without replaying an uncertain effect.
    pub(super) async fn read_mcp_status(
        client: &NativeClient,
        thread_id: &str,
        allow: Option<&[String]>,
        own_mcp_server: Option<&str>,
        required_own_tools: &[&str],
        metadata_secrets: &[String],
        deadline: Option<Instant>,
    ) -> Result<McpReadback> {
        let mut accumulated: Vec<String> = Vec::new();
        let mut seen: HashSet<String> = HashSet::new();
        let mut cursor: Option<String> = None;
        let mut incomplete = true;
        let mut own_tools_ready = required_own_tools.is_empty();
        let mut own_tools_starting = false;
        for _ in 0..crate::mcp::MAX_MCP_STATUS_PAGES {
            let mut params = json!({
                "detail": "toolsAndAuthOnly",
                "limit": 100,
                "threadId": thread_id,
            });
            if let Some(cursor) = cursor.as_deref() {
                params["cursor"] = Value::String(cursor.to_owned());
            }
            let response = client
                .call(
                    "mcpServerStatus/list",
                    params,
                    deadline.unwrap_or_else(|| Instant::now() + RPC_TIMEOUT),
                )
                .await
                .map_err(|error| {
                    // The inventory is a read: no input was dispatched, so a
                    // failed read stays deterministic.
                    let cause = if deadline.is_some_and(|end| Instant::now() >= end) {
                        "Codex mcpServerStatus/list readiness deadline elapsed; no input was sent"
                    } else {
                        "Codex mcpServerStatus/list read failed; no input was sent"
                    };
                    pre_dispatch_read_error(error, ErrorCode::NativeReadback, cause)
                })?;
            let page = parse_status_page(
                &response,
                allow.unwrap_or_default(),
                own_mcp_server.unwrap_or_default(),
            )?;
            if !own_tools_ready && let Some(entries) = response["data"].as_array() {
                for entry in entries
                    .iter()
                    .filter(|entry| entry["name"].as_str() == own_mcp_server)
                {
                    match entry["runtimeStatus"].as_str() {
                        Some("notStarted" | "starting") => own_tools_starting = true,
                        Some("connected") if entry["toolsError"].is_null() => {
                            own_tools_ready |= entry["tools"].as_object().is_some_and(|tools| {
                                required_own_tools
                                    .iter()
                                    .all(|tool| tools.contains_key(*tool))
                            });
                        }
                        _ => {}
                    }
                }
            }
            let names = Value::Array(page.effective.iter().cloned().map(Value::String).collect());
            if SecretPolicy::new(metadata_secrets.iter().cloned()).contains_value(&names) {
                return Err(Error::new(
                    ErrorCode::SecretInPayload,
                    "Codex MCP inventory contains a known secret",
                ));
            }
            cursor = merge_status_page(&mut accumulated, &mut seen, page, allow.is_some())?;
            if cursor.is_none() {
                incomplete = false;
                break;
            }
        }
        if incomplete {
            return Err(Error::new(
                ErrorCode::NativeReadback,
                "Codex MCP inventory is paginated beyond its bound",
            ));
        }
        if !own_tools_ready {
            if own_tools_starting {
                return Err(Error::new(
                    ErrorCode::Busy,
                    "Codex managed reporting tools are still starting",
                ));
            }
            return Err(Error::new(
                ErrorCode::ProfileError,
                "Codex did not connect the managed Swarm MCP server with its reporting tools",
            ));
        }
        // The thread-scoped inventory must show Eliot's own server enabled.
        if let Some(server) = own_mcp_server {
            require_minimal_own_server(&accumulated, server)?;
        } else if !accumulated.is_empty() {
            return Err(Error::new(
                ErrorCode::ProfileError,
                "Codex provider probe must have an empty MCP inventory",
            ));
        }
        Ok(McpReadback::verified(accumulated))
    }
}

pub(super) fn verify_catalogue_effort(
    entry: Option<&NativeModelEntry>,
    effort: &str,
    changed: bool,
) -> Result<()> {
    if entry.is_some_and(|entry| {
        entry
            .supported_reasoning_efforts
            .iter()
            .any(|supported| supported.reasoning_effort == effort)
    }) {
        return Ok(());
    }
    if changed {
        return Err(Error::new(
            ErrorCode::ResumeEffortUnverified,
            "The changed Codex catalogue does not verify the frozen model and reasoning effort. Switch to a profile with a supported model and effort.",
        ));
    }
    Err(Error::new(
        ErrorCode::ProfileError,
        "Codex profile effort is not supported by the exact selected model",
    ))
}

/// Read the launch catalogue through one live client. The native app-server
/// determines when each page is ready; the loop keeps a finite page count.
pub(super) fn profile_cyber_access_program(
    value: Option<&Value>,
) -> Result<Option<CyberAccessProgram>> {
    value
        .map(|value| {
            serde_json::from_value(value.clone()).map_err(|_| {
                local_start_plan_profile_error(
                    "Codex cyber_access_program must be standard, daybreakBlue or daybreakRed",
                )
            })
        })
        .transpose()
}

pub(super) fn require_cyber_access_program(
    entries: &[NativeModelEntry],
    model: Option<&str>,
    program: CyberAccessProgram,
) -> Result<()> {
    let entry = entries
        .iter()
        .find(|entry| model.map_or(entry.is_default, |id| entry.id == id));
    if entry
        .and_then(|entry| entry.available_access_programs.as_ref())
        .is_some_and(|advertised| {
            advertised
                .cyber
                .iter()
                .any(|value| value == program.as_str())
        })
    {
        return Ok(());
    }
    let model = model.or_else(|| entry.map(|entry| entry.id.as_str()));
    Err(Error::new(
        ErrorCode::ProfileError,
        format!(
            "Codex model/list did not advertise cyber access program {program} for {}",
            model.unwrap_or("the native default model")
        ),
    ))
}

pub(super) async fn discover_models(client: &NativeClient) -> Result<Vec<NativeModelEntry>> {
    // Only prerequisite reads ran; no thread or input was dispatched.
    let (entries, truncated) = crate::discovery::collect_model_pages(
        client,
        || {
            Error::new(
                ErrorCode::Internal,
                "Codex model/list params could not be encoded",
            )
        },
        |error| {
            pre_dispatch_read_error(
                error,
                ErrorCode::ProfileError,
                "Codex model/list did not return a catalogue page",
            )
        },
        || {
            Error::new(
                ErrorCode::ProfileError,
                "Codex model/list page did not match the installed schema",
            )
        },
        || {
            Error::new(
                ErrorCode::ProfileError,
                "Codex model/list returned a repeated or invalid cursor",
            )
        },
    )
    .await?;
    if truncated {
        return Err(Error::new(
            ErrorCode::ProfileError,
            "Codex model/list exceeded the bounded pagination limit",
        ));
    }
    Ok(entries)
}

#[cfg(windows)]
pub(super) async fn verify_windows_sandbox_ready(client: &NativeClient) -> Result<()> {
    use crate::native::types::{
        NativeWindowsSandboxReadiness, NativeWindowsSandboxReadinessResponse,
    };

    let response = match client
        .call(
            "windowsSandbox/readiness",
            json!({}),
            Instant::now() + RPC_TIMEOUT,
        )
        .await
    {
        Ok(response) => response,
        // The thread's exact sandbox readback still gates readiness when an
        // installed Codex version does not expose this diagnostic.
        Err(error)
            if error.failure_where.as_deref()
                == Some("plugin.codex.native.response.method_not_found") =>
        {
            return Ok(());
        }
        Err(error) => return Err(error),
    };
    let readiness: NativeWindowsSandboxReadinessResponse =
        decode(&response, "invalid Codex windowsSandbox/readiness response")?;
    let (status, action) = match readiness.status {
        NativeWindowsSandboxReadiness::Ready => return Ok(()),
        NativeWindowsSandboxReadiness::NotConfigured => (
            "notConfigured",
            "Configure a Windows sandbox in Codex to use workspace-write.",
        ),
        NativeWindowsSandboxReadiness::UpdateRequired => (
            "updateRequired",
            "Complete the administrator-approved Codex Windows sandbox setup to use workspace-write.",
        ),
    };
    Err(Error::new(
        ErrorCode::NativeRejected,
        format!("Codex windowsSandbox/readiness returned {status}. {action}"),
    )
    .with_where("plugin.codex.start.windows_sandbox")
    .with_origin(
        eliot_core::FailureOrigin::Harness,
        "native app-server reported that the Windows sandbox is not ready",
    ))
}

pub(super) fn verify_sandbox(
    readback: &ThreadStartReadback,
    requested: &str,
    workspace: &Path,
    commit_roots: &[String],
) -> Result<()> {
    if sandbox_matches(&readback.sandbox, requested, workspace, commit_roots) {
        return Ok(());
    }
    let actual = readback
        .sandbox
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or("unavailable");
    let network = readback
        .sandbox
        .get("networkAccess")
        .and_then(Value::as_bool)
        .map_or_else(String::new, |value| format!(" (networkAccess={value})"));
    Err(Error::new(ErrorCode::ProfileError,
        format!("Codex returned sandbox type {actual:?}{network} with a policy that does not match the requested {requested:?} permissions"))
        .with_where("plugin.codex.start.sandbox_readback")
        .with_origin(eliot_core::FailureOrigin::Harness, "native thread readback disagreed with the frozen sandbox policy"))
}

pub(super) fn sandbox_matches(
    sandbox: &Value,
    requested: &str,
    workspace: &Path,
    commit_roots: &[String],
) -> bool {
    let sandbox_type = sandbox.get("type").and_then(Value::as_str);
    let no_network = match sandbox.get("networkAccess") {
        None => true,
        Some(value) => value.as_bool() == Some(false),
    };
    match requested {
        "read-only" => sandbox_type == Some("readOnly") && no_network,
        "danger-full-access" => sandbox_type == Some("dangerFullAccess"),
        "workspace-write" => {
            if sandbox_type != Some("workspaceWrite") || !no_network {
                return false;
            }
            let is_commit_root = |root: &Path| {
                commit_roots
                    .iter()
                    .any(|allowed| paths_equal(root, Path::new(allowed)))
            };
            match sandbox.get("writableRoots") {
                None => commit_roots.is_empty(),
                Some(Value::Array(roots)) => {
                    let paths: Option<Vec<&Path>> = roots
                        .iter()
                        .map(|root| root.as_str().map(Path::new))
                        .collect();
                    paths.is_some_and(|paths| {
                        paths
                            .iter()
                            .all(|root| paths_equal(root, workspace) || is_commit_root(root))
                            && commit_roots.iter().all(|allowed| {
                                paths
                                    .iter()
                                    .any(|root| paths_equal(root, Path::new(allowed)))
                            })
                    })
                }
                Some(_) => false,
            }
        }
        _ => false,
    }
}

/// Recode a pre-dispatch read failure to its deterministic code after proven
/// no native effect. Only prerequisite reads ran; no thread/resume/input was
/// dispatched. Unlike `contextual_error` (which preserves unknown for uncertain
/// writes), this forcibly recodes even transport-unknown reads, because the
/// read proved no native write. Callers retain failed_start only after
/// confirmed cleanup; unconfirmed custody retains session+unknown separately.
pub(super) fn pre_dispatch_read_error(error: Error, code: ErrorCode, message: &str) -> Error {
    error.with_code(code).with_message(message)
}

/// Preserve the start failure detail when app-server cleanup is unconfirmed.
pub(super) fn unconfirmed_start_cleanup_error(error: Error, context: &str) -> Error {
    let message = format!("{}; {context}", error.message);
    error.with_code(ErrorCode::Unknown).with_message(message)
}
