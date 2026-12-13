use super::*;

mod resume;

/// OpenCode can answer config readback before its provider inventory is
/// available. Its native catalogue fetch allows 10 seconds; leave time for
/// the provider reload while keeping the start cleanup reserve intact.
pub(super) const START_CATALOGUE_READY_BUDGET: std::time::Duration =
    std::time::Duration::from_secs(12);

/// Total bound for one agent.start dispatch, from admission to the ready,
/// failed, or unknown response. The daemon allows 90 s for the agent.start
/// round trip, with a reserve for daemon-owned process retirement.
pub(super) const START_ENVELOPE: std::time::Duration = std::time::Duration::from_secs(75);

/// Time left for bounded native identity readback on a lost create reply.
const START_IDENTITY_RESERVE: std::time::Duration = std::time::Duration::from_secs(1);

/// Time reserved after the envelope for the daemon's Job retirement and
/// settlement: the plugin envelope always ends this far before
/// the daemon 90 s agent.start budget, so a refusal at the edge of the
/// budget settles failed and leaves `starting` instead of racing the daemon
/// deadline (which would drop the reply, record unknown, and pin the Agent).
const START_SETTLE_RESERVE: std::time::Duration = std::time::Duration::from_secs(15);

/// Daemon agent.start round-trip budget, mirrored from
/// crates/eliot-daemon/src/plugin_host/host.rs (`START_TIMEOUT`): the start
/// envelope plus the settlement reserve must fit inside it.
const DAEMON_START_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(90);

/// Clamp one start-phase budget to the dispatch envelope: the phase gets its
/// full budget when the envelope has room, otherwise whatever is left. A
/// spent envelope fails the phase fast instead of stacking another 30 s.
pub(super) fn phase_deadline(envelope: Instant, budget: std::time::Duration) -> Instant {
    (Instant::now() + budget).min(envelope)
}

/// Duration form of the same clamp for callees that take a timeout instead
/// of a deadline. A spent envelope yields zero, so the phase fails fast.
fn phase_budget(envelope: Instant, budget: std::time::Duration) -> std::time::Duration {
    phase_deadline(envelope, budget).saturating_duration_since(Instant::now())
}

/// Cutoff for the create request and response and all checks before readiness.
fn create_cutoff(envelope: Instant) -> Instant {
    envelope
        .checked_sub(START_IDENTITY_RESERVE)
        .unwrap_or_else(Instant::now)
}

fn create_deadline(cutoff: Instant) -> Instant {
    phase_deadline(cutoff, RPC_TIMEOUT)
}

/// Where a start failure happened relative to the first native session or
/// prompt write. Everything up to (but excluding) an admitted session/create
/// proves no native session or prompt could exist yet: the owned server may
/// not even be up, and the only writes so far are credential preparation
/// under isolated roots. At or after the create write the effect is real or
/// uncertain, so those failures keep the historical error settlement.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum StartPhase {
    Admission,
    /// Selected login readback, serve spawn, or serve readiness, before
    /// native session creation.
    Spawn,
    /// Event subscription: read-only, before session create.
    Subscribe,
    /// Daemon-side native-process registration, before session create.
    Register,
    /// Native catalogue verification, before session create: the isolated
    /// server answers for the expected provider/model without creating state.
    Verify,
    /// Session/create refused or provably never dispatched.
    CreateRefused,
    /// Resume refused before the retained session was touched (wrong scope
    /// or proven absent): this generation created nothing and the retained
    /// session, if any, is untouched.
    ResumeRefused,
}

/// Describe where the failure occurred before any session effect.
fn start_point_for_phase(phase: StartPhase) -> StartPoint {
    match phase {
        StartPhase::Admission => StartPoint::BeforeSpawn,
        StartPhase::Spawn => StartPoint::SpawnRefused,
        StartPhase::Subscribe | StartPhase::Register | StartPhase::Verify => {
            StartPoint::BeforeSession
        }
        StartPhase::CreateRefused | StartPhase::ResumeRefused => {
            StartPoint::NativeRefusalBeforeDispatch
        }
    }
}

/// Failure facts from launch before the event stream is bound.
struct PhaseFailure {
    phase: StartPhase,
    point: StartPoint,
    error: Box<Error>,
    native_pid: Option<u32>,
}

/// Typed reason for one proven-no-effect failed start. Static per phase plus
/// the triggering error code (a fixed literal, never a payload): enough to
/// tell a slow cold start from a refused selector without risking secrets,
/// endpoints, or native text in the persisted outcome.
impl StartPhase {
    /// Stable pre-session location for failed-start outcome values:
    /// `plugin.opencode.start.<phase>`. Login readback shares the
    /// `spawn` phase but reports its own `auth_list` step in the reason.
    fn as_str(self) -> &'static str {
        match self {
            StartPhase::Admission => "admission",
            StartPhase::Spawn => "spawn",
            StartPhase::Subscribe => "subscribe",
            StartPhase::Register => "register",
            StartPhase::Verify => "verify",
            StartPhase::CreateRefused => "create_refused",
            StartPhase::ResumeRefused => "resume_refused",
        }
    }
}

fn presession_reason(phase: StartPhase, code: &str) -> String {
    let what = match phase {
        StartPhase::Admission => "OpenCode frozen profile was refused",
        StartPhase::Spawn => "OpenCode serve failed to start",
        StartPhase::Verify => "OpenCode native catalogue verification failed",
        StartPhase::Subscribe => "OpenCode event subscription failed",
        StartPhase::Register => "OpenCode native-process registration failed",
        StartPhase::CreateRefused => "OpenCode session/create was not admitted",
        StartPhase::ResumeRefused => "OpenCode resume did not start",
    };
    eliot_plugin::start_classification::format_start_reason(
        what,
        code,
        "no native session or prompt was dispatched by this generation",
    )
}

/// A start request that passed admission: decoded params plus the validated
/// frozen profile, workspace, child environment, optional local provider,
/// and redaction secrets.
pub(super) struct ParsedStart {
    /// Frozen per-launch native permission policy for a Goal auditor.
    pub(super) goal_audit_read_only: bool,
    params: AgentStartParams,
    /// Frozen native-subagent switch (`allow` or `deny`): `deny` stores a
    /// per-session `subagent` deny ruleset on the session (verified by
    /// readback on create and resume) and keeps the `task` deny in the
    /// isolated per-Agent config as a second layer.
    native_subagents: Option<String>,
    /// Requested `provider/model`, or `None` when the profile omitted it and
    /// the configured native default applies. Requested stays absent
    /// separately from the effective readback.
    requested_model: Option<String>,
    /// Split model ref, present exactly when a model was requested.
    model_ref: Option<ModelRef>,
    /// Inherited-overlay realignment target for a resume: the retained
    /// effective model the session already runs. `None` on launch and on
    /// resumes without an overlay; the daemon resolves it from the resume
    /// command's retained revision.
    override_model: Option<String>,
    /// Split override ref, present exactly when an override was carried.
    override_model_ref: Option<ModelRef>,
    /// Frozen profile effort (`Model.Ref.variant`), or `None` for the
    /// configured native default.
    requested_effort: Option<String>,
    /// Inherited-overlay effort for a resume, resolved like
    /// `override_model`.
    override_effort: Option<String>,
    requested_agent: Option<String>,
    /// Frozen worker MCP policy. The owned serve never sees the owner's
    /// global config (isolated per-Agent `XDG_CONFIG_HOME`/`XDG_DATA_HOME`),
    /// so both policies serve the Agent-scoped server; the policy is still
    /// read and reported so the record stays truthful.
    pub(super) requested_mcp_policy: McpPolicy,
    /// Frozen configured cloud MCP hostname for the owner-identity HTTP
    /// arm. `None` when the daemon configures no cloud endpoint (or the
    /// snapshot predates it): the HTTP arm stays inert.
    pub(super) mcp_cloud_hostname: Option<String>,
    workspace: PathBuf,
    program: OsString,
    pub(super) environment: Vec<(OsString, OsString)>,
    local_provider: Option<LocalProvider>,
    secrets: Vec<String>,
    credential: String,
    instance_dir: String,
    store_root: String,
    resume: Option<ResumeSubject>,
    pub(super) swarm_executable: PathBuf,
    pub(super) swarm_data_dir: PathBuf,
    pub(super) swarm_mcp_environment: Vec<(OsString, OsString)>,
    pub(super) remote_mcp: Option<RemoteAgentMcp>,
}

/// Outcome of start phase 4: either a created session ready for the
/// readiness publish, or a failure result. The failure can carry a definite
/// pre-effect refusal or post-effect facts for unknown settlement, including
/// the exact native session when known. The session is boxed to keep the
/// variant sizes comparable.
enum CreateOutcome {
    Created(Box<AgentSession>, SessionInfo, Value),
    Failed(Value),
}

impl OpenCodePlugin {
    pub(super) async fn start(&mut self, raw: &Value, peer: &PeerClient) -> Result<Value> {
        let _timing = crate::native::startup::Step::new("start_total");
        let params: AgentStartParams = decode(raw, "OpenCode agent.start params are invalid")?;
        validate_identity(
            &params.agent_id,
            params.generation,
            &params.command_id,
            "OpenCode",
        )?;
        self.agent_start_binding(&params)?;
        if self.binding.is_some() {
            let digest = journal::digest(raw)?;
            if let Some(original) = self.original_start {
                if original != digest {
                    return Err(Error::new(
                        ErrorCode::IdConflict,
                        "OpenCode Runtime start ID was reused with different input",
                    ));
                }
                return self.start_response.clone().ok_or_else(|| {
                    Error::new(
                        ErrorCode::Unknown,
                        "Original OpenCode Runtime start outcome is unresolved",
                    )
                });
            }
            self.original_start = Some(digest);
        }
        let parsed = match self.parse_start_request(&params) {
            Ok(parsed) => parsed,
            Err(error) if error.code == ErrorCode::BadState => return Err(error),
            Err(error) => {
                self.failed_start = Some(FailedStart);
                return start_failure(
                    &params,
                    "opencode",
                    StartPhase::Admission.as_str(),
                    StartPoint::BeforeSpawn,
                    error,
                    None,
                    None,
                );
            }
        };
        if let Some((sender, limits)) = self.deadlines.as_ref().zip(params.deadlines) {
            sender.send_replace(limits);
        }
        // One envelope for the whole dispatch: every pre-session phase
        // shares it, so a loaded cold start gets room without outliving the
        // daemon agent.start budget (which would settle the launch unknown
        // while this plugin is still working).
        let envelope = Instant::now() + START_ENVELOPE;
        debug_assert!(START_ENVELOPE + START_SETTLE_RESERVE <= DAEMON_START_TIMEOUT);
        let session = match self.launch_start_session(peer, &parsed, envelope).await {
            Ok(session) => session,
            Err(failure) => {
                self.failed_start = Some(FailedStart);
                let reason = presession_reason(failure.phase, failure.error.code.as_str());
                return start_failure(
                    &params,
                    "opencode",
                    failure.phase.as_str(),
                    failure.point,
                    (*failure.error).with_message(reason),
                    None,
                    failure.native_pid,
                );
            }
        };
        if let Err(error) = Self::register_start_session(peer, &parsed, &session, envelope).await {
            return self.fail_unstarted(&parsed.params, session, StartPhase::Register, error);
        }
        if parsed.resume.is_some() {
            return self.resume_start_session(*parsed, session, envelope).await;
        }
        match self
            .create_start_session(&parsed, session, envelope)
            .await?
        {
            CreateOutcome::Created(session, created, effective) => {
                self.ready_start_session(*parsed, *session, created, effective)
                    .await
            }
            CreateOutcome::Failed(value) => Ok(value),
        }
    }

    pub(super) fn validate_start(&self, raw: &Value) -> Result<Value> {
        let params: AgentStartParams = decode(raw, "OpenCode agent.start params are invalid")?;
        validate_identity(
            &params.agent_id,
            params.generation,
            &params.command_id,
            "OpenCode",
        )?;
        self.parse_start_request(&params)?;
        Ok(json!({"validated": true}))
    }

    /// Start phase 1, admission: the once-only guard, decode and
    /// frozen-profile validation. Failures here retain nothing: a corrected
    /// start may retry.
    fn parse_start_request(&self, params: &AgentStartParams) -> Result<Box<ParsedStart>> {
        let _timing = crate::native::startup::Step::new("frozen_admission");
        params.validate()?;
        // The daemon sends agent.start exactly once per freshly spawned
        // plugin process: a bound or settled plugin never starts again.
        if self.session.is_some() || self.failed_start.is_some() {
            return Err(Error::new(
                ErrorCode::BadState,
                "OpenCode plugin already received agent.start",
            ));
        }
        let (initialized, profile) = self.start_prereqs(params)?;
        let requested_mcp_policy = policy_from_snapshot(profile)?;
        let goal_audit_read_only = match profile.get("goal_audit_read_only") {
            None => false,
            Some(Value::Bool(value)) => *value,
            Some(_) => {
                return Err(Error::new(
                    ErrorCode::ProfileError,
                    "OpenCode goal_audit_read_only must be a boolean",
                ));
            }
        };
        let native_subagents = profile
            .get("native_subagents")
            .and_then(Value::as_str)
            .map(str::to_owned);
        if goal_audit_read_only
            && (profile.get("mcp") != Some(&Value::String("minimal".to_owned()))
                || profile.get("mcp_allow") != Some(&Value::Array(Vec::new()))
                || requested_mcp_policy.as_str() != "minimal"
                || native_subagents.as_deref() != Some("deny"))
        {
            return Err(Error::new(
                ErrorCode::ProfileError,
                "OpenCode Goal audit requires mcp=minimal, an empty mcp_allow, and native_subagents=deny",
            ));
        }
        if goal_audit_read_only
            && profile
                .get("setup")
                .is_some_and(|setup| !setup.as_array().is_some_and(Vec::is_empty))
        {
            return Err(Error::new(
                ErrorCode::ProfileError,
                "OpenCode Goal audit does not permit launch setup",
            ));
        }
        if goal_audit_read_only && params.resume_from.is_some() {
            return Err(Error::new(
                ErrorCode::ProfileError,
                "OpenCode Goal audit must start a fresh native session",
            ));
        }
        let mcp_cloud_hostname = eliot_core::parse_snapshot_cloud_hostname(profile);
        let resume = agent_resume_subject(params, "OpenCode")?;
        let (requested_model, model_ref, requested_effort) = start_model_ref(profile)?;
        // A resume that inherited a `configure` overlay carries its
        // effective model and effort as the native realignment target
        // (the effort selects the documented `Model.Ref.variant`).
        let (override_model, override_model_ref, override_effort) = start_config_override(params)?;
        let requested_agent = optional_profile_text(profile, "agent", "OpenCode")?;
        // A fragment profile always carries an explicit model: a fragment
        // without a model fails closed instead of falling back to the native
        // default.
        let local_provider = start_local_provider(profile)?;
        verify_local_effort(
            local_provider.as_ref(),
            model_ref.as_ref(),
            requested_effort.as_deref(),
        )?;
        verify_local_effort(
            local_provider.as_ref(),
            override_model_ref.as_ref().or(model_ref.as_ref()),
            override_effort.as_deref(),
        )?;
        let workspace = frozen_start_workspace(params, "OpenCode")?;
        let program = frozen_start_program(profile, "OpenCode")?;
        let TargetEnvironment {
            variables: environment,
            mut secrets,
        } = target_environment(
            params.target_environment.as_ref(),
            profile.get("pass_env"),
            "OpenCode",
        )?;
        let mcp_environment = eliot_plugin::session::agent_mcp_environment(
            params.mcp_environment.as_ref(),
            params.target_environment.as_ref(),
            params.pass_agent_identity_to_shell,
            &params.agent_id,
            params.generation,
            "OpenCode",
        )?;
        secrets.extend(mcp_environment.secrets.iter().cloned());
        secrets.push(initialized.credential.clone());
        // The native target environment carries no data root. The private
        // managed MCP config always receives its scoped root and identity.
        let swarm_data_dir = eliot_plugin::native_cli::unique_environment_value(
            &mcp_environment.variables,
            "ELIOT_HOME",
        )
        .map(PathBuf::from)
        .filter(|path| path.is_absolute() && path.is_dir())
        .ok_or_else(|| {
            Error::new(
                ErrorCode::ProfileError,
                "OpenCode Agent MCP requires an absolute owned Eliot data directory",
            )
        })?;
        let swarm_executable = std::env::current_exe().map_err(|_| {
            Error::new(
                ErrorCode::PlatformIo,
                "active Swarm executable could not be resolved for the OpenCode Agent MCP",
            )
        })?;
        let swarm_mcp_environment = mcp_environment.variables;
        let remote_mcp = eliot_plugin::native_cli::shared_agent_mcp_url(
            params
                .agent_mcp_url
                .as_deref()
                .filter(|_| params.pass_agent_identity_to_shell.unwrap_or(true)),
            &environment,
        )?
        .map(|url| RemoteAgentMcp {
            url: url.to_owned(),
            agent_id: params.agent_id.clone(),
            generation: params.generation,
        });
        Ok(Box::new(ParsedStart {
            params: params.clone(),
            goal_audit_read_only,
            native_subagents,
            requested_model,
            model_ref,
            override_model,
            override_model_ref,
            requested_effort,
            override_effort,
            requested_agent,
            requested_mcp_policy,
            mcp_cloud_hostname,
            workspace,
            program,
            environment,
            local_provider,
            secrets,
            credential: initialized.credential.clone(),
            instance_dir: initialized.instance_dir.clone(),
            store_root: initialized.store_root.clone(),
            resume,
            swarm_executable,
            swarm_data_dir,
            swarm_mcp_environment,
            remote_mcp,
        }))
    }

    /// Start prerequisites: the plugin is initialized, the start carries no
    /// input, the source plan is the installed stream plan, and the frozen
    /// profile names this harness.
    fn start_prereqs<'a, 'b>(
        &'a self,
        params: &'b AgentStartParams,
    ) -> Result<(&'a Initialized, &'b serde_json::Map<String, Value>)> {
        let initialized = self
            .initialized
            .as_ref()
            .ok_or_else(|| not_initialized("OpenCode"))?;
        if params.initial.is_some() {
            return Err(Error::new(
                ErrorCode::Unsupported,
                "OpenCode start does not accept input; send it as a separate command",
            ));
        }
        validate_source_plan(
            "OpenCode",
            &["session", "turn", "message", "tool", "request"],
            params.source_plan.as_ref(),
        )?;
        Ok((
            initialized,
            frozen_start_profile(params, "OpenCode", "opencode")?,
        ))
    }

    /// Start phase 2, launch: spawn the owned server, subscribe the event
    /// stream, and assemble the session. The caller retains typed readiness
    /// refusals and reconciles uncertain native effects through the start receipt.
    async fn launch_start_session(
        &self,
        peer: &PeerClient,
        parsed: &ParsedStart,
        envelope: Instant,
    ) -> std::result::Result<AgentSession, PhaseFailure> {
        let runtime_source = self
            .runtime_source(Path::new(&parsed.store_root))
            .await
            .map_err(|error| PhaseFailure {
                phase: StartPhase::Admission,
                point: StartPoint::BeforeSpawn,
                error: Box::new(error),
                native_pid: None,
            })?;
        let event_peer = match self.daemon.clone() {
            Some(daemon) => peer.clone().following(daemon),
            None => peer.clone(),
        };
        let mut native_pid = None;
        let server = match OwnedServer::spawn(
            ServerLaunch {
                program: parsed.program.clone(),
                workspace: parsed.workspace.clone(),
                instance_dir: PathBuf::from(&parsed.instance_dir),
                store_root: PathBuf::from(&parsed.store_root),
                agent_id: parsed.params.agent_id.clone(),
                retained_scope: parsed
                    .resume
                    .as_ref()
                    .map(|resume| resume.native_scope.clone()),
                environment: parsed.environment.clone(),
                model: parsed.requested_model.clone(),
                local_provider: parsed.local_provider.clone(),
                owner_rules: if parsed.goal_audit_read_only {
                    None
                } else {
                    parsed.params.owner_rules.clone()
                },
                frozen_pass_env: parsed
                    .params
                    .profile
                    .as_ref()
                    .and_then(|profile| profile.get("pass_env"))
                    .cloned(),
                swarm_executable: parsed.swarm_executable.clone(),
                swarm_data_dir: parsed.swarm_data_dir.clone(),
                swarm_environment: render_managed_mcp_environment(
                    parsed.remote_mcp.is_none()
                        && !parsed.goal_audit_read_only
                        && parsed.params.pass_agent_identity_to_shell == Some(true)
                        && parsed.params.mcp_environment.is_some(),
                    &parsed.environment,
                    &parsed.swarm_mcp_environment,
                ),
                remote_mcp: parsed.remote_mcp.clone(),
                native_subagents: parsed.native_subagents.clone(),
                goal_audit_read_only: parsed.goal_audit_read_only,
                task_scope: false,
            },
            &parsed.secrets,
            envelope,
            &mut native_pid,
        )
        .await
        {
            Ok(server) => server,
            Err(error) => {
                let point = StartPoint::SpawnRefused.with_transport(&error);
                return Err(PhaseFailure {
                    phase: StartPhase::Spawn,
                    point,
                    error: Box::new(error),
                    native_pid,
                });
            }
        };
        let http = server.http();
        // Subscribe before session create/input: the stream must observe the
        // session's whole durable sequence starting at `session.created`.
        let subscribe_timing = crate::native::startup::Step::new("subscribe");
        let (frames, stream) = match http.subscribe(phase_deadline(envelope, RPC_TIMEOUT)).await {
            Ok(subscribed) => subscribed,
            Err(error) => {
                return Err(PhaseFailure {
                    phase: StartPhase::Subscribe,
                    point: start_point_for_phase(StartPhase::Subscribe).with_transport(&error),
                    error: Box::new(server.diagnostic_error(error)),
                    native_pid,
                });
            }
        };
        drop(subscribe_timing);
        let events = crate::events::spawn(
            frames,
            stream,
            http.clone(),
            event_peer,
            EventConfig {
                credential: parsed.credential.clone(),
                agent_id: parsed.params.agent_id.clone(),
                generation: parsed.params.generation,
                secrets: parsed.secrets.clone(),
                runtime_source,
                task_source: None,
            },
        );
        let session = AgentSession {
            agent_id: parsed.params.agent_id.clone(),
            generation: parsed.params.generation,
            start_command_id: parsed.params.command_id.clone(),
            phase: SessionPhase::Unknown,
            session_id: None,
            server,
            events,
            stop_command_id: None,
            resources_proved_closed: false,
            stop_end_ack_proved: false,
            local_provider: parsed.local_provider.clone(),
            secret_policy: SecretPolicy::new(&parsed.secrets),
        };

        Ok(session)
    }

    /// Start phase 3, confirm the owned process belongs to this generation.
    async fn register_start_session(
        peer: &PeerClient,
        parsed: &ParsedStart,
        session: &AgentSession,
        envelope: Instant,
    ) -> Result<()> {
        let _timing = crate::native::startup::Step::new("process_registration");
        register_native_process(
            peer,
            &parsed.credential,
            &session.agent_id,
            session.generation,
            session.server.pid(),
            "OpenCode",
            "server",
            "session",
            phase_budget(envelope, RPC_TIMEOUT),
        )
        .await
    }

    /// Start phase 4, create: open the native session and verify its
    /// effective model and directory against the frozen profile. A readback
    /// failure settles only after proving deletion of the created session;
    /// otherwise the exact session and server remain available as unknown.
    ///
    /// The catalogue contributes model limits and effort variants before
    /// native session creation. The session readback proves the selected
    /// identity. Inference can still report a native refusal on the turn.
    async fn create_start_session(
        &mut self,
        parsed: &ParsedStart,
        mut session: AgentSession,
        envelope: Instant,
    ) -> Result<CreateOutcome> {
        let _timing = crate::native::startup::Step::new("session_create_verify");
        let mut model_catalogue = ModelCatalogueReadback::default();
        if let Some(requested) = parsed.requested_model.as_deref() {
            let requested_variant = parsed
                .model_ref
                .as_ref()
                .and_then(|model_ref| model_ref.variant.as_deref());
            let _timing = crate::native::startup::Step::new("model_catalogue");
            let deadline = phase_deadline(create_cutoff(envelope), START_CATALOGUE_READY_BUDGET);
            model_catalogue = match verify_start_catalogue(
                session.server.http(),
                requested,
                requested_variant,
                deadline,
            )
            .await
            {
                Ok(result) => result,
                Err(failure) => {
                    return self
                        .fail_unstarted(&parsed.params, session, StartPhase::Verify, failure)
                        .map(CreateOutcome::Failed);
                }
            };
        }
        // Workspace-inherited project MCP layers: the owned serve already
        // merged them, so an owner-identity entry there must refuse the start
        // before the native session exists. Every policy, whatever the entry
        // is named.
        if parsed.local_provider.is_none()
            && let Err(error) = refuse_owner_project_mcp(
                &parsed.workspace,
                &parsed.swarm_executable,
                parsed.mcp_cloud_hostname.as_deref(),
            )
        {
            return self
                .fail_unstarted(&parsed.params, session, StartPhase::CreateRefused, error)
                .map(CreateOutcome::Failed);
        }
        let title = format!(
            "eliot-{}-g{}",
            parsed.params.agent_id, parsed.params.generation
        );
        let directory = parsed.workspace.to_string_lossy().into_owned();
        // `deny` profiles establish the subagent denial as the session's own
        // ruleset, where it outranks every agent/project rule; `allow`
        // profiles create the session unchanged.
        let deny_native_subagents = parsed.native_subagents.as_deref() != Some("allow");
        let deny_permissions = if parsed.goal_audit_read_only {
            Some(Self::audit_read_only_permissions())
        } else if deny_native_subagents {
            Some(Self::subagent_deny_permissions())
        } else {
            None
        };
        let cutoff = create_cutoff(envelope);
        // The location default is only a preview. Look it up before create,
        // and only when there is spare time ahead of the create request's
        // full RPC budget. Do not spend verification or cleanup time on it.
        let mut native_default_model = None;
        if parsed.requested_model.is_none()
            && let Some(preview_cutoff) = cutoff.checked_sub(RPC_TIMEOUT)
            && Instant::now() < preview_cutoff
            && let Ok(Some(default)) = session
                .server
                .http()
                .default_model(phase_deadline(
                    preview_cutoff,
                    std::time::Duration::from_secs(5),
                ))
                .await
            && let (Some(provider), Some(id)) = (default.provider_id, default.id)
        {
            let label = format!("{provider}/{id}");
            if split_catalogue_model(&label) == Some((provider.as_str(), id.as_str())) {
                native_default_model = Some(label);
            }
        }
        let create_timing = crate::native::startup::Step::new("session_create");
        let created = session
            .server
            .http()
            .create_session(
                &title,
                parsed.model_ref.as_ref(),
                &directory,
                deny_permissions.as_deref(),
                create_deadline(cutoff),
                &mut session.session_id,
            )
            .await;
        drop(create_timing);
        let created = match created {
            Ok(created) => created,
            Err(failure) => {
                let (point, error) = match failure {
                    HttpOutcome::Rejected { reason, .. } => (
                        StartPoint::NativeRefusalBeforeDispatch,
                        Error::new(ErrorCode::Rejected, reason).with_origin(
                            FailureOrigin::Harness,
                            "native session/create refused without upstream evidence",
                        ),
                    ),
                    HttpOutcome::NotDispatched { reason } => (
                        StartPoint::NativeRefusalBeforeDispatch,
                        Error::new(ErrorCode::NativeNotDispatched, reason),
                    ),
                    HttpOutcome::Unknown { reason } => (
                        StartPoint::TransportLost,
                        Error::new(ErrorCode::NativeCreate, reason),
                    ),
                };
                if point == StartPoint::NativeRefusalBeforeDispatch {
                    return self
                        .fail_unstarted(&parsed.params, session, StartPhase::CreateRefused, error)
                        .map(CreateOutcome::Failed);
                }
                if session.session_id.is_none() {
                    // The owned server was subscribed before its sole create.
                    session.session_id = session
                        .events
                        .created_session_id(phase_deadline(
                            envelope,
                            std::time::Duration::from_secs(1),
                        ))
                        .await;
                }
                return self
                    .report_start_failure(&parsed.params, &session, "create", point, error)
                    .map(CreateOutcome::Failed);
            }
        };
        // Effective readback before readiness: the create response states the
        // exact model and location; a mismatch prevents `session.ready`.
        let effective_model = created
            .model
            .as_ref()
            .map(|model| format!("{}/{}", model.provider_id, model.id));
        // An omitted request accepts the configured native default as
        // effective; an explicit request must match exactly. A requested
        // effort must echo as the native variant.
        let (model_verified, effort_verified) =
            launch_model_readback(parsed.model_ref.as_ref(), created.model.as_ref());
        let model_source = if parsed.requested_model.is_some() {
            "requested"
        } else {
            "native_default"
        };
        let effective_variant = created
            .model
            .as_ref()
            .and_then(|model| model.variant.clone());
        let location_ok = launch_location_matches(&created, &parsed.workspace);
        let mut effective = json!({
            "model": effective_model.clone(),
            "model_verified": model_verified,
            "model_source": model_source,
            "model_variant": effective_variant.clone(),
            "effort": effective_variant,
            "effort_verified": effort_verified,
            "cwd": created.location.as_ref().map(|location| location.directory.clone()),
        });
        effective = model_catalogue.attach(effective);
        if created.model.is_none()
            && let Some(default) = native_default_model
        {
            effective["native_default_model"] = json!(default);
        }
        let (mcp_servers, mcp_servers_verified) =
            match Self::prove_agent_mcp(parsed, &session, cutoff).await {
                Ok(proof) => proof,
                Err(error) => {
                    return self.fail_created_start(
                        &parsed.params,
                        session,
                        Error::new(ErrorCode::ProfileError, *error.message),
                    );
                }
            };
        effective["mcp_servers"] = mcp_servers;
        effective["mcp_servers_verified"] = json!(mcp_servers_verified);
        effective["mcp_policy"] = json!(parsed.requested_mcp_policy.as_str());
        // A project `subagent` allow would beat the isolated global config
        // under last-match-wins evaluation, so `deny` profiles prove the
        // stored session carries the wildcard deny as the last rule of its
        // entire ruleset with a fresh readback on this exact session (the
        // installed evaluator matches actions with wildcard patterns). Audit
        // profiles prove the entire exact read-only ruleset instead. A failed
        // readback reports the native subject before hooks bind so the host
        // can settle custody through the ordinary startup failure path.
        let permission_deadline = phase_deadline(cutoff, RPC_TIMEOUT);
        let (readback, missing_ruleset) = if parsed.goal_audit_read_only {
            (
                Self::readback_audit_read_only(
                    session.server.http(),
                    &created.id,
                    permission_deadline,
                )
                .await,
                "OpenCode audit permission ruleset is missing or widened",
            )
        } else if deny_native_subagents {
            (
                Self::readback_subagent_deny(
                    session.server.http(),
                    &created.id,
                    permission_deadline,
                )
                .await,
                "OpenCode session deny ruleset is missing",
            )
        } else {
            (Ok(true), "")
        };
        let policy_verified = match readback {
            Ok(true) => true,
            Ok(false) => {
                return self.fail_created_start(
                    &parsed.params,
                    session,
                    Error::new(ErrorCode::ProfileError, missing_ruleset),
                );
            }
            Err(error) => {
                return self.fail_created_start(
                    &parsed.params,
                    session,
                    Error::new(ErrorCode::NativeReadback, *error.message),
                );
            }
        };
        effective["native_subagents"] = json!(if deny_native_subagents {
            "deny"
        } else {
            "allow"
        });
        effective["native_subagents_verified"] = json!(policy_verified);
        effective["goal_audit_read_only"] = json!(parsed.goal_audit_read_only);
        effective["goal_audit_read_only_verified"] =
            json!(!parsed.goal_audit_read_only || policy_verified);
        let effective = context_effective(effective, parsed.goal_audit_read_only);
        if (parsed.requested_model.is_some() && !model_verified) || !effort_verified || !location_ok
        {
            return self.fail_created_start(
                &parsed.params,
                session,
                Error::new(
                    ErrorCode::ProfileError,
                    "OpenCode effective model, effort or session directory did not match the frozen profile",
                ),
            );
        }
        Ok(CreateOutcome::Created(
            Box::new(session),
            created,
            effective,
        ))
    }

    /// The frozen `deny` switch as a per-session ruleset: one wildcard
    /// `subagent` deny as the last rule of the entire ruleset. The
    /// installed server merges session rules after every agent/project rule
    /// with wildcard action matching and last-match-wins evaluation, so this
    /// survives a project `subagent` allow that would beat the isolated
    /// global config under the same ordering. Denies are checked before
    /// saved allow rules, so a user-saved allow cannot lift it either.
    pub(super) fn subagent_deny_permissions() -> Vec<PermissionRule> {
        vec![PermissionRule {
            action: "subagent".to_owned(),
            resource: "*".to_owned(),
            effect: "deny".to_owned(),
        }]
    }

    /// Deny every native action. OpenCode v2.4.1 evaluates `read` against a
    /// location-relative resource, while `glob` and `grep` evaluate their
    /// pattern (not their search path); its path checks are lexical and file
    /// reads follow symlinks. The sole safe exception is reading `.` itself:
    /// the server's current directory and session location are both the
    /// canonical worktree root, so this can expose only the root listing.
    /// Directory reads use action `read`; v2.4.1 has no separate `list` tool
    /// action. Keep the subagent deny last as a safety pin.
    fn audit_read_only_permissions() -> Vec<PermissionRule> {
        vec![
            PermissionRule {
                action: "*".to_owned(),
                resource: "*".to_owned(),
                effect: "deny".to_owned(),
            },
            PermissionRule {
                action: "read".to_owned(),
                resource: ".".to_owned(),
                effect: "allow".to_owned(),
            },
            PermissionRule {
                action: "subagent".to_owned(),
                resource: "*".to_owned(),
                effect: "deny".to_owned(),
            },
        ]
    }

    async fn readback_audit_read_only(
        http: &OpenCodeHttp,
        session_id: &str,
        deadline: Instant,
    ) -> Result<bool> {
        let info = http
            .get_session(session_id, deadline)
            .await
            .map_err(|error| {
                Error::new(
                    ErrorCode::NativeReadback,
                    format!(
                        "OpenCode audit permission readback failed ({})",
                        error.message
                    ),
                )
            })?;
        let expected = Self::audit_read_only_permissions();
        Ok(info.permissions.as_deref() == Some(expected.as_slice()))
    }

    /// Prove the stored session carries the deny ruleset with a fresh
    /// `session.get`. A lost readback is `native_readback`, never unknown:
    /// the read itself proves nothing was written.
    async fn readback_subagent_deny(
        http: &OpenCodeHttp,
        session_id: &str,
        deadline: Instant,
    ) -> Result<bool> {
        let info = http
            .get_session(session_id, deadline)
            .await
            .map_err(|error| {
                Error::new(
                    ErrorCode::NativeReadback,
                    format!(
                        "OpenCode subagent denial readback failed ({})",
                        error.message
                    ),
                )
            })?;
        Ok(OpenCodeHttp::session_subagent_deny_verified(&info))
    }

    fn fail_unstarted(
        &mut self,
        params: &AgentStartParams,
        session: AgentSession,
        phase: StartPhase,
        error: Error,
    ) -> Result<Value> {
        self.report_start_failure(
            params,
            &session,
            phase.as_str(),
            start_point_for_phase(phase).with_transport(&error),
            error,
        )
    }

    fn report_start_failure(
        &mut self,
        params: &AgentStartParams,
        session: &AgentSession,
        phase: &str,
        point: StartPoint,
        error: Error,
    ) -> Result<Value> {
        self.failed_start = Some(FailedStart);
        start_failure(
            params,
            "opencode",
            phase,
            point,
            session.server.diagnostic_error(error),
            session
                .session_id
                .as_deref()
                .filter(|_| !is_proven_no_effect(point))
                .map(|reference| (session.server.native_scope(), reference)),
            session.server.pid(),
        )
    }

    fn fail_created_start(
        &mut self,
        params: &AgentStartParams,
        session: AgentSession,
        error: Error,
    ) -> Result<CreateOutcome> {
        self.report_start_failure(
            params,
            &session,
            "create_verify",
            StartPoint::AfterDispatch,
            error,
        )
        .map(CreateOutcome::Failed)
    }

    /// Start phase 5, readiness: publish `session.ready` and return the
    /// result. A lost acknowledgement reports the exact native subject.
    async fn ready_start_session(
        &mut self,
        parsed: ParsedStart,
        mut session: AgentSession,
        created: SessionInfo,
        effective: Value,
    ) -> Result<Value> {
        let _timing = crate::native::startup::Step::new("ready_ack");
        let readiness = session
            .events
            .ready_with_dispatch(
                session.server.native_scope().to_owned(),
                created.id.clone(),
                effective.clone(),
            )
            .await;
        let failure = match readiness {
            Ok(Ok(())) => None,
            Err(error)
                if error.code == ErrorCode::Unknown
                    && self.binding.is_some()
                    && session.session_id.as_deref() == Some(created.id.as_str())
                    && !created.id.trim().is_empty()
                    && !session.server.native_scope().trim().is_empty() =>
            {
                // The ready control was admitted, but its reply is unknown.
                // Preserve custody for the exact Stop without opening input.
                session.phase = SessionPhase::Unknown;
                self.session = Some(session);
                return Err(error.with_message("OpenCode session.ready outcome is unknown"));
            }
            Ok(Err(error)) | Err(error) => Some(error),
        };
        if let Some(error) = failure {
            let message = format!(
                "OpenCode session.ready was not acknowledged: {}",
                error.message
            );
            return self.report_start_failure(
                &parsed.params,
                &session,
                "ready",
                StartPoint::AfterDispatch,
                error.with_message(message),
            );
        }
        session.phase = SessionPhase::Ready;
        let result = json!({
            "agent_id": parsed.params.agent_id,
            "generation": parsed.params.generation,
            "command_id": parsed.params.command_id,
            "state": "ready",
            "native_scope": session.server.native_scope(),
            "native_ref": created.id,
            "requested": {
                "model": parsed.requested_model,
                "effort": parsed.requested_effort,
                "cwd": parsed.workspace.to_string_lossy(),
            },
            "effective": effective,
        });
        self.session = Some(session);
        Ok(result)
    }
}

fn context_effective(effective: Value, goal_audit_read_only: bool) -> Value {
    if goal_audit_read_only {
        with_context_points(effective, &[])
    } else {
        with_context_points(effective, &[InjectPoint::NextInput])
    }
}
