use super::*;

pub(super) struct SelectedModel {
    pub(super) id: String,
    pub(super) effort: Option<String>,
    pub(super) catalogue_omits_model: bool,
}

impl ProfileFields {
    pub(super) fn thread_params(
        &self,
        route: &CodexRoute,
        cwd: &Path,
        selected: &SelectedModel,
        instructions: Option<&str>,
        thread: Option<&str>,
    ) -> (&'static str, Value) {
        let mut config = json!({});
        let settings = crate::settings::load_or_defaults();
        if let Some(effort) = &selected.effort {
            config[&settings.launch.reasoning_effort_key] = json!(effort);
        }
        if self.native_subagents.as_deref() != Some(&settings.launch.native_subagents_allow) {
            config[&settings.launch.agents_enabled_key] = json!(false);
            config[&settings.launch.multi_agent_v2_key] = json!(false);
        }
        let mut request = json!({"cwd":cwd,"model":selected.id,"modelProvider":route.provider(),
        "sandbox":self.permissions.as_str(),"approvalPolicy":self.approval_policy.as_str(),"config":config});
        if let Some(text) = instructions {
            request["developerInstructions"] = json!(text);
        }
        let settings = crate::settings::load_or_defaults();
        if let Some(id) = thread {
            request["threadId"] = json!(id);
            request["excludeTurns"] = json!(true);
            (
                Box::leak(settings.protocol.thread_resume_method.into_boxed_str()) as &str,
                request,
            )
        } else {
            (
                Box::leak(settings.protocol.thread_start_method.into_boxed_str()) as &str,
                request,
            )
        }
    }
    pub(super) fn check_thread(
        &self,
        response: &Value,
        selected: &SelectedModel,
        route: &CodexRoute,
        workspace: &Path,
        thread: Option<&str>,
    ) -> Result<ThreadStartReadback> {
        let reply: ThreadStartReadback = decode(response, "Invalid Codex thread response")?;
        if thread
            .is_some_and(|id| id != reply.thread.id || thread_state(&response["thread"]) != "idle")
        {
            return Err(Error::new(
                ErrorCode::NativeReadback,
                "Codex did not resume the requested thread idle",
            ));
        }
        if reply.model != selected.id
            || reply.model_provider != route.provider()
            || !paths_equal(Path::new(&reply.cwd), workspace)
            || reply.approval_policy != self.approval_policy.as_str()
            || (selected.effort.is_some() && reply.reasoning_effort != selected.effort)
        {
            return Err(Error::new(
                ErrorCode::ProfileError,
                "Codex thread settings differ from the profile",
            ));
        }
        let sandbox_types = crate::settings::load_or_defaults()
            .dictionaries
            .sandbox_types;
        let sandbox = match self.permissions {
            SandboxPermissions::ReadOnly => sandbox_types[0].as_str(),
            SandboxPermissions::WorkspaceWrite => sandbox_types[1].as_str(),
            SandboxPermissions::DangerFullAccess => sandbox_types[2].as_str(),
        };
        if reply.sandbox["type"] != sandbox
            || (sandbox != sandbox_types[2] && reply.sandbox["networkAccess"] == true)
        {
            return Err(Error::new(
                ErrorCode::ProfileError,
                format!(
                    "Codex returned {} instead of {sandbox}",
                    reply.sandbox["type"]
                ),
            )
            .with_where("plugin.codex.start.sandbox_readback"));
        }
        Ok(reply)
    }
}
impl Worker {
    pub(super) async fn initialize(&self, client: &NativeClient) -> Result<SelectedModel> {
        let model = self
            .fields
            .model
            .as_deref()
            .or(self.fields.daemon_model.as_deref());
        let effort = self.fields.effort.as_deref();
        let initialized = crate::discovery::initialize(client).await?;
        if !paths_equal(
            Path::new(&initialized.codex_home),
            Path::new(&self.store.home),
        ) {
            return Err(Error::new(
                ErrorCode::NativeScopeUnverified,
                "Codex opened a different home",
            ));
        }
        let direct = self.route.requires_chatgpt();
        let entries = if direct || self.cyber_access_program.is_some() {
            discover_models(client).await?
        } else {
            Vec::new()
        };
        let row = entries
            .iter()
            .find(|e| model.map_or(e.is_default, |m| e.id == m));
        let id = model
            .or_else(|| row.map(|r| r.id.as_str()))
            .ok_or_else(|| {
                eliot_plugin::start_classification::harness_unavailable_model(
                    "codex",
                    "model_list",
                    "Select an explicit Codex model",
                )
            })?;
        if let Some(program) = self.cyber_access_program {
            require_cyber_access_program(&entries, Some(id), program)?;
        }
        if direct && let (Some(entry), Some(effort)) = (row, effort) {
            verify_catalogue_effort(Some(entry), effort)?;
        }
        let effort = effort.map(str::to_owned);
        Ok(SelectedModel {
            id: id.to_owned(),
            effort,
            catalogue_omits_model: direct && row.is_none(),
        })
    }
}
impl CodexPlugin {
    pub(super) async fn read_mcp_status(
        client: &NativeClient,
        thread_id: &str,
        allow: Option<&[String]>,
        own: Option<&str>,
        required: &[&str],
        secrets: &[String],
        deadline: Option<Instant>,
    ) -> Result<Vec<String>> {
        let deadline = deadline.unwrap_or_else(|| Instant::now() + rpc_timeout());
        let mut names = Vec::new();
        let mut cursor = Value::Null;
        loop {
            let settings = crate::settings::load_or_defaults();
            let page = client
                .call(
                    &settings.protocol.mcp_status_method,
                    json!({
                        "threadId":thread_id,"detail":settings.models.status_detail,"cursor":cursor,"limit":settings.models.list_limit
                    }),
                    deadline,
                )
                .await?;
            let rows = page["data"].as_array().ok_or_else(|| {
                Error::new(ErrorCode::NativeReadback, "Invalid Codex MCP inventory")
            })?;
            for row in rows {
                if row["runtimeStatus"] == "disabled" {
                    continue;
                }
                let Some(name) = row["name"].as_str() else {
                    continue;
                };
                if Some(name) == own {
                    if !required.is_empty() {
                        if matches!(
                            row["runtimeStatus"].as_str(),
                            Some("notStarted" | "starting")
                        ) {
                            return Err(Error::new(ErrorCode::Busy, "Swarm MCP is starting"));
                        }
                        if row["runtimeStatus"] != "connected"
                            || required
                                .iter()
                                .any(|tool| row["tools"].get(*tool).is_none())
                        {
                            return Err(Error::new(
                                ErrorCode::ProfileError,
                                "Codex did not connect the managed Swarm reporting tools",
                            ));
                        }
                    }
                } else if allow.is_some_and(|a| !a.iter().any(|n| n == name)) {
                    return Err(Error::new(
                        ErrorCode::ProfileError,
                        "Unexpected MCP server in minimal Codex profile",
                    ));
                }
                names.push(name.to_owned());
            }
            cursor = page["nextCursor"].clone();
            if cursor.is_null() {
                break;
            }
        }
        if own.is_some_and(|server| !names.iter().any(|n| n == server)) {
            return Err(Error::new(
                ErrorCode::ProfileError,
                "Swarm MCP missing from Codex thread",
            ));
        }
        if SecretPolicy::new(secrets.iter()).contains_value(&json!(names)) {
            return Err(Error::new(
                ErrorCode::SecretInPayload,
                "Secret in Codex MCP inventory",
            ));
        }
        names.sort();
        Ok(names)
    }
}
pub(super) fn verify_catalogue_effort(
    entry: Option<&NativeModelEntry>,
    effort: &str,
) -> Result<()> {
    if entry.is_some_and(|entry| {
        entry
            .supported_reasoning_efforts
            .iter()
            .any(|supported| supported.reasoning_effort == effort)
    }) {
        return Ok(());
    }
    Err(Error::new(
        ErrorCode::ProfileError,
        "Codex profile effort is not supported by the exact selected model",
    ))
}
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
