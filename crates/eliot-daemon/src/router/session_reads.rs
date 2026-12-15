use super::*;
use eliot_core::api::{AgentDiscoverRequest, CommandGetRequest, DiscoverPage};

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
        if command.state.is_terminal() {
            self.inner.bus.clear_unknown_id(&command.id);
        } else if command.state == CommandState::Unknown {
            command.turn_id = None;
        } else if let Some(cause) = self.inner.bus.unknown_cause(&command.id) {
            command.state = CommandState::Unknown;
            command.outcome = Some(json!({"code": "unknown", "cause": cause}));
            command.turn_id = None;
        }
        if command.verb == "send"
            && let Some(args) = command.args.as_object_mut()
            && (args.get("inline_digest").and_then(Value::as_bool) == Some(true)
                // Older inline notices lack the flag. Only the count is public.
                || (args.get("notice_kind").and_then(Value::as_str) == Some("mail")
                    && args.get("text").and_then(Value::as_str).is_some_and(|text| {
                        text.strip_suffix(" unread: mail.inbox, then mail.ack")
                            .is_none_or(|count| count.parse::<usize>().is_err())
                    })))
        {
            args.remove("inline_digest");
            args.insert(
                "text".to_owned(),
                Value::String("[redacted: inline mail]".to_owned()),
            );
            args.insert("redacted".to_owned(), Value::Bool(true));
        }
    }

    pub(super) async fn agent_discover(
        &self,
        params: RpcParams<'_, eliot_core::api::AgentDiscoverRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::DiscoverPage>> {
        require_owner(principal)?;
        let request: AgentDiscoverRequest = params.decode()?;
        request.validate()?;
        if self.inner.mode.load(Ordering::SeqCst) != MODE_OPEN {
            return Err(Error::new(
                ErrorCode::Unavailable,
                "daemon is shutting down and rejects new discovery",
            ));
        }
        let mut profile = self.resolve_profile_cached(&request.profile)?;
        let harness = profile
            .get("harness")
            .and_then(Value::as_str)
            .ok_or_else(|| {
                Error::new(ErrorCode::ProfileError, "resolved profile has no harness")
            })?;
        if request
            .harness
            .as_deref()
            .is_some_and(|name| name != harness)
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "harness does not match the selected profile",
            ));
        }
        let candidate = self
            .resolve_launch_executable(
                &request.profile,
                harness,
                profile.get("cmd").and_then(Value::as_str),
                std::time::Instant::now() + crate::adhoc::DISCOVERY_BUDGET,
            )
            .await?;
        crate::adhoc::write_profile_command_snapshot(&mut profile, candidate)?;
        crate::config::capture_native_store_inputs(
            &mut profile,
            self.inner.stand_store_root.as_deref(),
        )?;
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
        if let Some(selection) = &request.adoption_preflight {
            request.validate_response(&page)?;
            self.check_external_session_adoption(&request.profile, &page, selection)
                .await?;
        }
        RpcReply::encode_internal(page, "discovery page could not be encoded")
    }

    async fn check_external_session_adoption(
        &self,
        profile: &str,
        page: &DiscoverPage,
        selection: &eliot_core::api::ExternalSessionAdoptionPreflight,
    ) -> Result<()> {
        let subject = page
            .subjects
            .iter()
            .find(|subject| subject.native_ref == selection.native_ref)
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::NotFound,
                    "The selected session is absent from the reread page. Refresh the inventory.",
                )
            })?;
        let (project, route, qualified) = {
            let store = self.inner.store.readers().snapshot()?;
            let project = store
                .get_project_registration("owner", &selection.project_id)?
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::NotFound,
                        "The selected Project is not registered",
                    )
                })?;
            let route = store.selected_route(&selection.route_id)?;
            let qualified = if let Some(qualification) = store.route_qualification(&route.id)? {
                store.check_route_qualification(&qualification.binding)?
                    == eliot_core::api::RouteQualificationStatus::Qualified
            } else {
                false
            };
            (project, route, qualified)
        };
        if route.harness != page.harness
            || !route.has_task_model()
            || route.qualification_profile() != profile
            || eliot_core::api::HarnessCapabilities::of(&route.harness)
                .task_route_minimum
                .is_none()
            || (!project.profiles.is_empty()
                && !project.profiles.iter().any(|name| name == profile))
        {
            return Err(Error::new(
                ErrorCode::ScopeMismatch,
                "The selected Task route does not match the discovery profile and Project policy",
            ));
        }
        if !qualified {
            return Err(Error::new(
                ErrorCode::ProfileError,
                "The selected Task route needs a current Owner qualification",
            ));
        }
        let workspace = subject.workspace.as_deref().ok_or_else(|| {
            Error::new(
                ErrorCode::ScopeMismatch,
                "The selected session has no reported workspace",
            )
        })?;
        crate::project_registration::verify_project_registration(&self.inner.data_root, &project)
            .await?;
        let mut projects = [project];
        self.project_git_readbacks(&mut projects, true, true).await;
        let [project] = projects;
        let key = eliot_core::workspace_path_key(workspace);
        if key != eliot_core::workspace_path_key(&project.checkout)
            && !project
                .checkouts
                .iter()
                .any(|checkout| key == eliot_core::workspace_path_key(&checkout.path))
        {
            return Err(Error::new(
                ErrorCode::ScopeMismatch,
                "The selected session workspace is not a verified checkout of the Project",
            ));
        }
        if subject.ephemeral == Some(true) {
            return Err(Error::new(
                ErrorCode::Unsupported,
                "An ephemeral session has no durable session to adopt",
            ));
        }
        let detail = match subject.state.as_str() {
            "busy" | "waiting" => {
                "The native reader reports active work or pending input in the selected session."
            }
            _ => {
                "The native reader cannot prove that the selected session's writer has stopped. Task admission requires evidence of writer release."
            }
        };
        Err(Error::new(ErrorCode::CustodyUnproven, detail).with_where("task.adopt.custody"))
    }
}
