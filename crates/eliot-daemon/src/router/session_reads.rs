use super::*;
use eliot_core::api::{AgentDiscoverRequest, CommandGetRequest, DiscoverPage};

struct SessionInventory {
    query: AgentDiscoverRequest,
    profile: Value,
    environment: Value,
    profiles: Vec<String>,
}

impl Router {
    pub(super) async fn turn_preview_watch(
        &self,
        params: RpcParams<'_, eliot_core::api::TurnPreviewWatchRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::TurnPreviewWatchResponse>> {
        let request = params.decode()?;
        request.validate()?;
        let response = self
            .inner
            .bus
            .previews()
            .watch(&self.inner.store, request, principal)
            .await?;
        RpcReply::encode_internal(response, "turn preview could not be encoded")
    }

    pub(super) async fn command_get(
        &self,
        params: RpcParams<'_, eliot_core::api::CommandGetRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::Command>> {
        let request: CommandGetRequest = params.decode()?;
        request.validate()?;
        let principal = principal.clone();
        let mut command = self
            .read_snapshot(move |store| {
                let id = request.id.as_str();
                let mut command = store.get_command(id)?.ok_or_else(|| {
                    Error::new(ErrorCode::NotFound, format!("command {id} was not found"))
                })?;
                hierarchy::authorize_command_read(store, &principal, &command)?;
                // Historical configuration from the command's exact retained
                // generation and revision, never the current overlay.
                command.config = store.command_config_view(&command)?;
                Ok(command)
            })
            .await?;
        self.adjust_command_for_read(&mut command);
        RpcReply::encode(command)
            .map_err(|error| Error::new(ErrorCode::Internal, format!("encode command: {error}")))
    }

    pub(super) fn adjust_command_for_read(&self, command: &mut Command) {
        if command.state == CommandState::Interrupted
            && command.verb == "send"
            && let Some(text) = eliot_store::input_before_owner_rules(command)
        {
            command.args["text"] = json!(text);
        }
        if command.verb == "send" && command.args["notice_kind"] == "mail" {
            command.args =
                json!({"notice_kind":"mail","redacted":true,"text":"[redacted: inline mail]"});
        }
    }

    pub(super) async fn agent_discover(
        &self,
        params: RpcParams<'_, eliot_core::api::AgentDiscoverRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::DiscoverPage>> {
        require_owner(principal)?;
        let (_, inventory) = self.session_inventory(params.decode()?)?;
        let (page, _) = self.discover_sessions(&inventory).await?;
        RpcReply::encode_internal(page, "discovery page could not be encoded")
    }

    fn session_inventory(&self, query: AgentDiscoverRequest) -> Result<(String, SessionInventory)> {
        query.validate()?;
        if self.inner.mode.load(Ordering::SeqCst) != MODE_OPEN {
            return Err(Error::new(
                ErrorCode::Unavailable,
                "daemon is shutting down and rejects new discovery",
            ));
        }
        let mut profile = self.resolve_profile_cached(&query.profile)?;
        crate::config::capture_native_store_inputs(
            &mut profile,
            self.inner.stand_store_root.as_deref(),
        )?;
        let harness = required_text(&profile, "harness")?;
        if query.harness.as_deref().is_some_and(|name| name != harness) {
            return Err(Error::new(
                ErrorCode::Invalid,
                "harness does not match the selected profile",
            ));
        }
        let store = HarnessCapabilities::of(harness)
            .discovery_store
            .ok_or_else(|| {
                Error::new(ErrorCode::Unsupported, "profile does not support discovery")
            })?;
        let environment = Value::Object(crate::config::build_process_environment(&profile)?);
        let key = format!("{harness}:{}", store(&profile, &environment)?);
        Ok((
            key,
            SessionInventory {
                query,
                profile,
                environment,
                profiles: Vec::new(),
            },
        ))
    }

    async fn discover_sessions(
        &self,
        inventory: &SessionInventory,
    ) -> Result<(DiscoverPage, String)> {
        let request = &inventory.query;
        let mut profile = inventory.profile.clone();
        let candidate = crate::adhoc::resolve_profile_command_until(
            &request.profile,
            required_text(&profile, "harness")?,
            profile.get("cmd").and_then(Value::as_str),
            std::time::Instant::now() + crate::adhoc::discovery_budget(),
        )
        .await?;
        let command = candidate.cmd.clone();
        crate::adhoc::write_profile_command_snapshot(&mut profile, candidate)?;
        if self.inner.mode.load(Ordering::SeqCst) != MODE_OPEN {
            return Err(Error::new(
                ErrorCode::Unavailable,
                "daemon is shutting down and rejects new discovery",
            ));
        }
        let raw = self
            .inner
            .plugin_host
            .discover(
                profile,
                inventory.environment.clone(),
                request.native_scope.clone(),
                request.cursor.clone(),
                request.archived,
                request.limit,
            )
            .await?;
        let page: DiscoverPage = serde_json::from_value(raw).map_err(|_| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "plugin returned an invalid discovery page",
            )
        })?;
        Ok((page, command))
    }

    pub(super) async fn external_session(
        &self,
        request: &eliot_core::api::TaskAdoptRequest,
    ) -> Result<(Vec<String>, String, eliot_core::api::DiscoverSubject)> {
        let profiles = match &request.profile {
            Some(name) => vec![name.clone()],
            None => crate::config::profiles_edit::list(
                &self.inner.data_root,
                &self.secret_policy_snapshot(),
            )?
            .profiles
            .into_iter()
            .filter(|p| {
                p.launchable
                    && HarnessCapabilities::of(&p.harness)
                        .discovery_store
                        .is_some()
            })
            .map(|p| p.name)
            .collect(),
        };
        let mut failure = None;
        // Read each store once, retaining all its profiles for Project routing.
        let mut stores = std::collections::BTreeMap::new();
        for name in profiles {
            match self.session_inventory(AgentDiscoverRequest::new(&name)) {
                Ok((key, inventory)) => {
                    stores.entry(key).or_insert(inventory).profiles.push(name);
                }
                Err(error) => failure = Some(error),
            }
        }
        let mut pages: std::collections::VecDeque<_> = stores.into_values().collect();
        while let Some(mut inventory) = pages.pop_front() {
            let (page, command) = match self.discover_sessions(&inventory).await {
                Ok(page) => page,
                Err(error) => {
                    failure = Some(error);
                    continue;
                }
            };
            if let Some(row) = page
                .subjects
                .into_iter()
                .find(|s| s.native_ref == request.session)
            {
                if matches!(
                    row.state.as_str(),
                    "active" | "busy" | "waiting" | "running"
                ) || crate::platform::session_open(&command, &row.native_ref)
                {
                    return Err(Error::new(
                        ErrorCode::CustodyUnproven,
                        "This session is open in another program. Close it there, then run swarm adopt again.",
                    ));
                }
                if row.ephemeral == Some(true) {
                    return Err(Error::new(
                        ErrorCode::Unsupported,
                        "An ephemeral session cannot be resumed",
                    ));
                }
                return Ok((inventory.profiles, page.native_scope, row));
            }
            if page.next_cursor.is_some() {
                inventory.query.cursor = page.next_cursor;
                inventory.query.native_scope = Some(page.native_scope);
                pages.push_back(inventory);
            }
        }
        Err(failure.unwrap_or_else(|| Error::new(ErrorCode::NotFound,
            "Session not found. Use swarm discover with a configured profile and copy the native_ref.")))
    }
}
