//! Existing Muse profile, transport, settings and readiness phases.

use super::{
    AgentSession, Initialized, InitializedNative, MusePlugin, RPC_TIMEOUT, RuntimeSource,
    SessionPhase, catalogue::CatalogueHost, contextual_error, muse_scope, muse_serve_args,
    new_command_id, read_effective_reasoning_effort,
};
use crate::{
    events::{self, EventConfig},
    native::{
        NativeLaunch, NativeProcess,
        types::{
            NativeModelEffortVariants, NativeModelSelection, NativeSession,
            NativeSessionSetApprovalModeParams, NativeSessionSetApprovalModeResult,
            NativeSessionSetModelParams, NativeSessionSetModelResult,
            NativeSessionSetReasoningEffortParams, NativeSessionSetReasoningEffortResult,
            is_approval_mode, is_contributor_model, is_reasoning_effort_tier,
        },
    },
};
use eliot_core::ErrorCode;
use eliot_core::{Error, Result};
use eliot_plugin::session::ModelSelection;
use eliot_plugin::{
    AgentStartParams, CommitSink, PeerClient,
    session::{
        ResumeSubject, TargetEnvironment, optional_profile_text, parse_resume_subject,
        target_environment, validate_source_plan,
    },
    skill,
};
use serde_json::Value;
use std::{ffi::OsString, path::PathBuf};
use tokio::time::Instant;

pub(super) struct PreparedStart {
    pub(super) resume_subject: Option<ResumeSubject>,
    pub(super) requested_model: Option<String>,
    pub(super) requested_effort: Option<String>,
    pub(super) requested_approval: Option<String>,
    pub(super) requested_permissions: String,
    pub(super) workspace: PathBuf,
    pub(super) launch: NativeLaunch,
    pub(super) secrets: Vec<String>,
    pub(super) model_hold_settings_path: Option<PathBuf>,
}

pub(super) fn prepare_profile(
    params: &AgentStartParams,
    initialized: &Initialized,
    uses_task_source: bool,
) -> Result<PreparedStart> {
    if params.initial.is_some() {
        return Err(Error::new(
            ErrorCode::Unsupported,
            "Muse start does not accept input; send it as a separate command",
        ));
    }
    let resume_subject = params
        .resume_from
        .as_ref()
        .map(|resume| {
            parse_resume_subject(
                resume,
                params.source_state.as_ref(),
                &params.agent_id,
                params.generation,
                "Muse",
            )
        })
        .transpose()
        .map_err(|mut error| {
            if error.code == ErrorCode::Unknown {
                error.code = ErrorCode::NativeReadback;
            }
            error
        })?;
    if !uses_task_source {
        validate_source_plan(
            "Muse",
            &["session", "turn", "message", "tool", "request"],
            params.source_plan.as_ref(),
        )?;
    }
    let frozen_profile = params.profile.as_ref().ok_or_else(|| {
        Error::new(
            ErrorCode::ProfileError,
            "Muse requires a frozen profile object",
        )
    })?;
    let profile = frozen_profile.as_object().ok_or_else(|| {
        Error::new(
            ErrorCode::ProfileError,
            "Muse requires a frozen profile object",
        )
    })?;
    if profile.get("harness").and_then(Value::as_str) != Some("muse") {
        return Err(Error::new(
            ErrorCode::ProfileError,
            "Muse plugin received a profile for another harness",
        ));
    }
    if uses_task_source
        && profile
            .get("pass_agent_identity_to_shell")
            .and_then(Value::as_bool)
            == Some(false)
    {
        return Err(Error::new(
            ErrorCode::ProfileError,
            "Muse Tasks require Attempt-scoped Swarm CLI access in the native shell",
        ));
    }
    if profile.get("native_subagents").and_then(Value::as_str) != Some("allow") {
        return Err(Error::new(
            ErrorCode::Unsupported,
            "Muse cannot disable native subagents; set native_subagents = \"allow\" explicitly to launch",
        ));
    }
    // An omitted model selects the harness native default: the catalogue
    // must still prove reachable and non-empty (an empty catalogue serves
    // no default), and the effective server-selected model is read back.
    // A resume running under an inherited `configure` overlay realigns to
    // the overlay's effective values instead of the frozen snapshot.

    // Overlay effort belongs to turn/start, including after resume.
    let eliot_plugin::session::FrozenLaunchModel {
        model: requested_model,
        effort: requested_effort,
    } = eliot_plugin::session::FrozenLaunchModel::read(
        profile,
        params.model_override.as_deref(),
        "Muse",
    )?;
    if let Some(effort) = requested_effort.as_deref()
        && !is_reasoning_effort_tier(effort)
    {
        return Err(Error::new(
            ErrorCode::ProfileError,
            "Muse profile effort is not a supported reasoning tier",
        ));
    }
    let requested_approval = optional_profile_text(profile, "approval", "Muse")?;
    if let Some(mode) = requested_approval.as_deref()
        && !is_approval_mode(mode)
    {
        return Err(Error::new(
            ErrorCode::ProfileError,
            "Muse profile approval is not a supported approval mode",
        ));
    }
    let requested_permissions = optional_profile_text(profile, "permissions", "Muse")?
        .unwrap_or_else(|| "workspace-write".to_owned());
    if requested_permissions != "workspace-write" && requested_permissions != "danger-full-access" {
        return Err(Error::new(
            ErrorCode::ProfileError,
            "Muse profile permissions must be workspace-write or danger-full-access",
        ));
    }
    let workspace = params
        .workspace
        .as_deref()
        .filter(|path| !path.trim().is_empty())
        .map(PathBuf::from)
        .ok_or_else(|| {
            Error::new(
                ErrorCode::ProfileError,
                "Muse requires an existing workspace",
            )
        })?;
    if !workspace.is_dir() {
        return Err(Error::new(
            ErrorCode::ProfileError,
            "Muse workspace must be an existing directory",
        ));
    }
    // No PATH default: resolving `muse` would land on the `muse.cmd`
    // launcher wrapper, whose PID would orphan the real `muse serve`
    // host on stop. The frozen profile must name the native binary.
    let program = profile
        .get("cmd")
        .and_then(Value::as_str)
        .filter(|program| !program.trim().is_empty())
        .map(OsString::from)
        .ok_or_else(|| {
            Error::new(
                ErrorCode::ProfileError,
                "Muse profile requires an explicit cmd naming one executable path",
            )
        })?;
    let TargetEnvironment {
        variables: environment,
        mut secrets,
    } = target_environment(
        params.target_environment.as_ref(),
        profile.get("pass_env"),
        "Muse",
    )?;
    let model_hold_settings_path = params
        .target_environment
        .as_ref()
        .and_then(Value::as_object)
        .and_then(crate::install::model_hold_settings_path);
    secrets.push(initialized.credential.clone());
    // Sandbox posture is fixed at host birth (`muse serve` flags):
    // canonical danger-full-access passes --disable-sandbox, while
    // workspace-write preserves the host-default sandbox posture.
    let launch = NativeLaunch {
        program,
        args: muse_serve_args(&requested_permissions, requested_model.as_deref()),
        cwd: workspace.clone(),
        environment,
    };

    Ok(PreparedStart {
        resume_subject,
        requested_model,
        requested_effort,
        requested_approval,
        requested_permissions,
        workspace,
        launch,
        secrets,
        model_hold_settings_path,
    })
}

pub(super) fn skill_pointer(params: &AgentStartParams) -> Result<String> {
    // Muse serves the skill on demand through a pointer in the first turn.
    // Its data root arrives through the scoped integration environment.
    let data_dir = params
        .mcp_environment
        .as_ref()
        .and_then(Value::as_object)
        .and_then(|environment| environment.get("ELIOT_HOME"))
        .and_then(Value::as_str)
        .map(PathBuf::from)
        .filter(|path| path.is_absolute() && path.is_dir())
        .ok_or_else(|| {
            Error::new(
                ErrorCode::NotAllowed,
                "Muse skill delivery requires the Agent-bound Eliot data root",
            )
        })?;
    let skill_path = skill::skill_body_path(&data_dir);
    skill::read_skill_file(&skill_path).map_err(|_| {
        Error::new(
            ErrorCode::SkillUnavailable,
            "Muse skill source is unavailable; the daemon did not materialize it",
        )
    })?;
    let skill_path = eliot_core::display_path(&skill_path.to_string_lossy());
    Ok(format!(
        "Use `swarm_search` to find coordination methods, then `swarm_run` to call them.\n\
         Read the skill for delegation, mail, claims, variables, or artifacts. Skip it for solo work.\n\
         Skill file: {skill_path}"
    ))
}

pub(super) fn bind_owned_session(
    params: &AgentStartParams,
    mut native: NativeProcess,
    event_config: EventConfig,
    skill_pointer: Option<String>,
    peer: &PeerClient,
    source: Option<RuntimeSource>,
) -> Result<AgentSession> {
    let frames = native.take_frames()?;
    let stream = native.stream_state();
    let native_client = native.client();
    let mut sink = CommitSink::new(peer.clone(), event_config.credential.clone());
    let secrets = event_config.secrets.clone();
    if let Some(source) = source {
        sink.bind_agent_journal(
            source.journal,
            source.daemon,
            eliot_core::SecretPolicy::new(secrets.iter()),
        );
    }
    let events = events::spawn(
        frames,
        stream,
        native_client.clone(),
        peer.clone(),
        sink,
        event_config,
    );
    Ok(AgentSession {
        agent_id: params.agent_id.clone(),
        generation: params.generation,
        start_command_id: params.command_id.clone(),
        phase: SessionPhase::Unknown,
        session_id: None,
        native_scope: String::new(),
        selected_effort: None,
        expected_model: None,
        contributor_mode_forced: false,
        secrets,
        native,
        native_client,
        events,
        current_turn: None,
        stop_command_id: None,
        skill_pointer,
        configure_operation_id: None,
    })
}
impl MusePlugin {
    pub(super) fn validate_catalogue(
        host: &CatalogueHost,
        requested_model: Option<&str>,
        requested_effort: Option<&str>,
    ) -> Result<InitializedNative> {
        let initialized = &host.identity;
        if !initialized
            .granted_capabilities
            .iter()
            .any(|cap| cap == "rawLog")
        {
            return Err(Error::new(
                ErrorCode::Unsupported,
                "Muse host does not expose rawLog for provider model verification",
            ));
        }
        if initialized.muse_home.trim().is_empty() {
            return Err(Error::new(
                ErrorCode::ProfileError,
                "Muse session host did not identify its data scope",
            ));
        }
        if requested_model.is_none() && !host.has_default_catalogue() {
            return Err(host.catalogue_error(Error::new(
                ErrorCode::NativeModelUnavailable,
                "Muse model/list reported no usable default; use an explicit model",
            )));
        }
        let selection = requested_model.map(|id| {
            ModelSelection::new(
                id,
                host.catalogue
                    .models
                    .iter()
                    .find(|model| model.model_id == id),
            )
        });
        if let (Some(effort), Some(selection)) = (requested_effort, &selection)
            && !is_contributor_model(selection.id)
            && !selection.allows_effort(|entry| match entry.variants.as_ref() {
                Some(NativeModelEffortVariants::Known(variants)) => {
                    variants.iter().any(|variant| variant == effort)
                }
                _ => true,
            })
        {
            return Err(Error::new(
                ErrorCode::ProfileError,
                "Muse profile effort is not supported by the exact selected model",
            ));
        }
        Ok(InitializedNative {
            effort: requested_effort.map(str::to_owned),
            scope: muse_scope(&initialized.muse_home),
            fingerprint: initialized.schema.fingerprint.clone(),
            catalogue_omits_model: selection.is_some_and(|model| model.catalogue_omits_model()),
        })
    }

    pub(super) async fn apply_start_effort(
        session: &AgentSession,
        native_session: &NativeSession,
        view_cursor: &str,
        requested_effort: Option<&str>,
    ) -> Result<Option<String>> {
        // MSP makes the default durable at the exact setter ack. Read the
        // fresh view suffix to detect a conflicting report before readiness.
        if let Some(effort) = requested_effort {
            let effort_command = new_command_id();
            let effort_params = NativeSessionSetReasoningEffortParams {
                command_id: effort_command.clone(),
                reasoning_effort: effort.to_owned(),
                session_id: native_session.session_id.clone(),
            };
            let effort_value = serde_json::to_value(effort_params).map_err(|_| {
                Error::new(
                    ErrorCode::Internal,
                    "Muse session/setReasoningEffort params could not be encoded",
                )
            })?;
            let effort_response = session
                .native_client
                .call(
                    "session/setReasoningEffort",
                    effort_value,
                    Instant::now() + RPC_TIMEOUT,
                )
                .await
                .map_err(|error| {
                    if error.code == ErrorCode::NativeRejected {
                        contextual_error(
                            error,
                            ErrorCode::ProfileError,
                            "Muse session/setReasoningEffort did not admit the profile effort",
                        )
                    } else {
                        error
                    }
                })?;
            let effort_ack: NativeSessionSetReasoningEffortResult =
                serde_json::from_value(effort_response).map_err(|_| {
                    Error::new(
                        ErrorCode::ProfileError,
                        "Muse session/setReasoningEffort ack did not match the 1.4 schema",
                    )
                })?;
            if effort_ack.command_id != effort_command || effort_ack.status != "accepted" {
                return Err(Error::new(
                    ErrorCode::ProfileError,
                    "Muse session/setReasoningEffort did not acknowledge the exact submitted command",
                ));
            }
            return read_effective_reasoning_effort(
                &session.native_client,
                &native_session.session_id,
                view_cursor,
            )
            .await;
        }

        Ok(None)
    }

    pub(super) async fn align_resume_model(
        session: &AgentSession,
        native_session: &NativeSession,
        selection: Option<NativeModelSelection>,
    ) -> Result<bool> {
        // Resume's model override resolves a change of model through the
        // retained provider. When the label already matches, resume leaves
        // its stored route alone. Repair the contributor route for sessions
        // created before #949, which can retain the ID with no profile.
        if let Some(model) = selection {
            let model_command = new_command_id();
            let model_params = NativeSessionSetModelParams {
                command_id: model_command.clone(),
                session_id: native_session.session_id.clone(),
                model,
            };
            let model_value = serde_json::to_value(model_params).map_err(|_| {
                Error::new(
                    ErrorCode::Internal,
                    "Muse session/setModel params could not be encoded",
                )
            })?;
            let model_response = session
                .native_client
                .call(
                    "session/setModel",
                    model_value,
                    Instant::now() + RPC_TIMEOUT,
                )
                .await
                .map_err(|error| {
                    if error.code == ErrorCode::NativeRejected {
                        error.with_where("plugin.muse.start.set_model")
                    } else {
                        error
                    }
                })?;
            let model_ack: NativeSessionSetModelResult = serde_json::from_value(model_response)
                .map_err(|_| {
                    Error::new(
                        ErrorCode::ProfileError,
                        "Muse session/setModel ack did not match the 1.4 schema",
                    )
                })?;
            if model_ack.command_id != model_command || model_ack.status != "accepted" {
                return Err(Error::new(
                    ErrorCode::ProfileError,
                    "Muse session/setModel did not acknowledge the exact submitted command",
                ));
            }
            return Ok(true);
        }

        Ok(false)
    }

    pub(super) async fn align_resume_approval(
        session: &AgentSession,
        native_session: &NativeSession,
        resuming: bool,
        requested_approval: Option<&str>,
    ) -> Result<bool> {
        let mut setters_ran = false;
        if let Some(approval) = requested_approval
            && resuming
            && native_session
                .approval_mode
                .as_ref()
                .is_none_or(|state| state.mode != approval)
        {
            let approval_command = new_command_id();
            let approval_params = NativeSessionSetApprovalModeParams {
                command_id: approval_command.clone(),
                session_id: native_session.session_id.clone(),
                mode: approval.to_owned(),
            };
            let approval_value = serde_json::to_value(approval_params).map_err(|_| {
                Error::new(
                    ErrorCode::Internal,
                    "Muse session/setApprovalMode params could not be encoded",
                )
            })?;
            let approval_response = session
                .native_client
                .call(
                    "session/setApprovalMode",
                    approval_value,
                    Instant::now() + RPC_TIMEOUT,
                )
                .await
                .map_err(|error| {
                    if error.code == ErrorCode::NativeRejected {
                        contextual_error(
                            error,
                            ErrorCode::ProfileError,
                            "Muse session/setApprovalMode did not admit the profile approval mode",
                        )
                    } else {
                        error
                    }
                })?;
            let approval_ack: NativeSessionSetApprovalModeResult =
                serde_json::from_value(approval_response).map_err(|_| {
                    Error::new(
                        ErrorCode::ProfileError,
                        "Muse session/setApprovalMode ack did not match the 1.4 schema",
                    )
                })?;
            if approval_ack.command_id != approval_command
                || approval_ack.status != "accepted"
                || approval_ack.effective_mode.mode != approval
            {
                return Err(Error::new(
                    ErrorCode::ProfileError,
                    "Muse session/setApprovalMode did not acknowledge the requested mode",
                ));
            }
            setters_ran = true;
        }

        Ok(setters_ran)
    }

    pub(super) async fn publish_start_ready(
        session: &mut AgentSession,
        native_session: &NativeSession,
        effective: &Value,
    ) -> Result<()> {
        session
            .events
            .ready(
                session.native_scope.clone(),
                native_session.session_id.clone(),
                effective.clone(),
                session.expected_model.clone(),
            )
            .await?;
        session.phase = SessionPhase::Ready;
        Ok(())
    }
}
