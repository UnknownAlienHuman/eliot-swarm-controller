use super::*;

pub(super) fn redact_native_error(error: Error, credentials: &[String]) -> Error {
    // The boundary behind every persisted outcome, event and log record:
    // redacted message, origin evidence and stderr tails, normalized
    // `where`, every bound re-applied.
    crate::redaction::redact_native_error(error, &SecretPolicy::new(credentials))
}

pub(super) fn diagnose_error(error: Error, stderr: &StderrView, credentials: &[String]) -> Error {
    // This view is obtained from running[AgentKey] and drains exactly one
    // owned process pipe. A disk marker from another process/generation can
    // never enter this path. Marker evidence never replaces the effect code.
    let snapshot = stderr.snapshot();
    let mut error = error;
    if let Some(marker) = plugin_crash_marker(&snapshot.text, stderr.crash_line_prefix()) {
        let summary = marker.summary();
        error.origin = Some(eliot_core::FailureOrigin::Swarm);
        if error.failure_where.is_none() {
            error.failure_where = Some(eliot_core::PLUGIN_EXIT_WHERE.into());
        }
        error.origin_evidence = Some(
            match error.origin_evidence.as_deref() {
                Some(evidence) => format!("{evidence}; {summary}"),
                None => summary,
            }
            .into(),
        );
    }
    redact_native_error(
        error.with_stderr(StderrSource::Plugin, snapshot),
        credentials,
    )
}

pub(super) fn diagnose_result(
    result: Result<Value>,
    stderr: &StderrView,
    credentials: &[String],
) -> Result<Value> {
    match result {
        Err(error) => Err(diagnose_error(error, stderr, credentials)),
        Ok(mut value) => {
            if matches!(
                value.get("state").and_then(Value::as_str),
                Some("failed" | "rejected" | "unknown")
            ) {
                crate::redaction::attach_stderr(
                    &mut value,
                    StderrSource::Plugin,
                    stderr.snapshot(),
                    credentials,
                );
            } else {
                crate::redaction::redact_outcome(&mut value, credentials);
            }
            Ok(value)
        }
    }
}

pub(super) fn record_plugin_error(
    error: &Error,
    agent: &str,
    generation: i64,
    command: &str,
    credentials: &[String],
) {
    let generation = generation.to_string();
    crate::logging::record(
        &SecretPolicy::new(credentials),
        error.code.as_str(),
        &[
            ("agent", agent),
            ("generation", &generation),
            ("command", command),
        ],
        Some(error),
    );
}

fn plugin_command_args(command: &Command, verb: &AgentCommandVerb) -> Result<Value> {
    let mut args =
        command.args.as_object().cloned().ok_or_else(|| {
            Error::new(ErrorCode::Invalid, "plugin command args must be an object")
        })?;
    match verb {
        AgentCommandVerb::Send => {
            args.remove("notice_kind");
            args.remove("inline_digest");
            args.remove(eliot_store::SEND_SOURCE_BASE_BYTES_ARG);
        }
        AgentCommandVerb::Configure => {
            // The model/effort overlay rides to the plugin verbatim: the
            // plugin performs the harness-native switch (OpenCode,
            // Antigravity) and proves it before the Router stores anything.
            // A configure carries no turn or request binding.
        }
        AgentCommandVerb::Compact => {
            if !args.is_empty() || command.turn_id.is_some() || command.request_id.is_some() {
                return Err(Error::new(
                    ErrorCode::NativeNotDispatched,
                    "compact requires an idle session binding",
                ));
            }
        }
        AgentCommandVerb::Steer | AgentCommandVerb::Interrupt => {
            if !command.is_owner_interrupt() && command.turn_id.is_none() {
                return Err(Error::new(
                    ErrorCode::StaleGeneration,
                    "turn control has no captured turn id",
                ));
            }
        }
        AgentCommandVerb::Inject => {
            args.remove("_trusted_review_labels");
            args.remove("_fallback_to_next_input");
            // Direct active_turn inject: keep the original typed payload and the
            // captured turn. Any builder failure here is known before plugin
            // I/O, so it classifies native_not_dispatched (Rejected), never
            // a generic unsupported Unknown.
            let typed = eliot_core::decode_retained_inject_args(&command.args).map_err(|_| {
                Error::new(ErrorCode::NativeNotDispatched, "inject args are malformed")
            })?;
            if typed.point != InjectPoint::ActiveTurn {
                return Err(Error::new(
                    ErrorCode::NativeNotDispatched,
                    "inject point is not a direct active_turn command",
                ));
            }
            command.turn_id.as_ref().ok_or_else(|| {
                Error::new(
                    ErrorCode::NativeNotDispatched,
                    "active_turn inject has no captured turn id",
                )
            })?;
        }
        AgentCommandVerb::Approve | AgentCommandVerb::Deny | AgentCommandVerb::Answer => {
            command.turn_id.as_ref().ok_or_else(|| {
                Error::new(ErrorCode::BadState, "request reply has no captured turn id")
            })?;
            command.request_id.as_ref().ok_or_else(|| {
                Error::new(
                    ErrorCode::BadState,
                    "request reply has no captured request id",
                )
            })?;
        }
        _ => {
            return Err(Error::new(
                ErrorCode::Unsupported,
                format!("plugin command verb {} is not implemented", command.verb),
            ));
        }
    }
    Ok(Value::Object(args))
}

/// Effective model/effort for one send command's retained configuration
/// revision, resolved from the Store before native turn construction.
/// `None` when the send runs under the frozen snapshot (revision 0); the
/// plugin then uses its session values. A resolution failure aborts before
/// any native I/O is attempted.
pub(super) async fn resolve_send_config(
    state: &Weak<HostState>,
    command: &Command,
) -> Result<Option<eliot_store::AgentConfig>> {
    if command.verb != "send" {
        return Ok(None);
    }
    let Some(state) = state.upgrade() else {
        return Err(Error::new(
            ErrorCode::Unknown,
            "plugin host stopped before command resolution",
        ));
    };
    let store = state.store.readers().snapshot()?;
    store.send_effective_config(&command.id)
}

/// An empty grant on resume can leave the native thread's old roots in
/// place. Never turn a managed branch verification failure into that request.
pub(super) async fn resolve_commit_roots(actor: &AgentActorConfig) -> Result<Vec<String>> {
    let agent = &actor.agent;
    if !crate::work_truth::needs_commit_roots(&agent.harness, &agent.profile_snapshot) {
        return Ok(Vec::new());
    }
    let Some(workspace) = agent.workspace.as_deref() else {
        return Ok(Vec::new());
    };
    let state = actor.state.upgrade().ok_or_else(|| {
        Error::new(
            ErrorCode::NativeNotDispatched,
            "plugin host stopped before workspace verification",
        )
    })?;
    let path = workspace.to_owned();
    let id = agent.id.clone();
    let generation = agent.generation;
    let branches = crate::common::read_snapshot(&state.projection_readers, move |store| {
        let workspace = &path;
        let Some((original_branch, _)) = store.worktree_branch_base(workspace)? else {
            return Ok(None);
        };
        if store
            .worktree_commit_namespace_owner(workspace, &id, generation)?
            .is_none()
        {
            return Err(Error::new(
                ErrorCode::NativeNotDispatched,
                "workspace-write refused: managed checkout custody is unverified",
            ));
        }
        let Some(branch) = store.worktree_ready_branch(workspace)? else {
            // A ready, verified detached checkout has no branch to grant.
            return Ok(None);
        };
        Ok(Some((branch, original_branch)))
    })
    .await?;
    let Some((branch, original_branch)) = branches else {
        return Ok(Vec::new());
    };
    crate::work_truth::commit_roots(workspace, &branch, &original_branch).await
}

/// Effective model/effort overrides for a `resume` running under an
/// inherited `configure` overlay on a sticky-session harness (OpenCode,
/// Antigravity, Claude, Muse): the retained native session already runs
/// the overlay's effective values, so the plugin must realign to them
/// instead of reverting to the frozen snapshot. `None` on launch, on
/// resumes without an overlay, and on harnesses that apply overlays per
/// turn at send time (Codex). A resolution failure is a typed startup
/// error: starting with the frozen values would contradict the explicit
/// overlay inheritance, so the caller fails startup before any native I/O.
pub(super) async fn resolve_resume_config(
    actor: &AgentActorConfig,
) -> Result<Option<(Option<String>, Option<String>, i64)>> {
    if actor.start_command.verb != "resume"
        || !HarnessCapabilities::of(&actor.agent.harness).resume_config
    {
        return Ok(None);
    }
    let Some(state) = actor.state.upgrade() else {
        return Err(Error::new(
            ErrorCode::Unknown,
            "plugin host stopped before command resolution",
        ));
    };
    let store = state.store.readers().snapshot()?;
    store
        .command_effective_config(
            &actor.start_command.id,
            &["launch", "resume", "send", "configure"],
        )
        .map(|config| {
            config.map(|config| {
                let effort = if HarnessCapabilities::of(&actor.agent.harness).effort {
                    config.effort
                } else {
                    None
                };
                (config.model, effort, config.revision)
            })
        })
}

pub(super) fn agent_command_params(
    agent: &Agent,
    command: &Command,
    context: Vec<ContextItem>,
    config: Option<&eliot_store::AgentConfig>,
) -> Result<Value> {
    let verb = command.kind();
    let mut args = plugin_command_args(command, &verb)?;
    if let Some(args) = args.as_object_mut() {
        args.remove("context_items");
    }
    let config = config.filter(|_| verb == AgentCommandVerb::Send);
    serde_json::to_value(AgentCommandParams {
        agent_id: agent.id.clone(),
        generation: agent.generation,
        command_id: command.id.clone(),
        verb,
        owner_control: command.is_owner_interrupt(),
        turn_id: command.turn_id.clone(),
        request_id: command.request_id.clone(),
        args,
        context,
        model_override: config.and_then(|config| config.model.clone()),
        effort_override: config.and_then(|config| config.effort.clone()),
        config_revision: config.map(|config| config.revision),
    })
    .map_err(|_| {
        Error::new(
            ErrorCode::NativeNotDispatched,
            "plugin command could not be encoded",
        )
    })
}

fn validate_agent_command_result(value: Value, harness: &str, command: &Command) -> Result<Value> {
    let verb = command.verb.as_str();
    match value.get("state").and_then(Value::as_str) {
        Some("applied") if verb == "send" => validate_send_result(value),
        // A natively queued send stays dispatched until its exact
        // turn.started associates it (see execute_send_command): dropping it
        // here strands a delivered input as unknown.
        Some("queued") if verb == "send" => {
            if value
                .get("turn_id")
                .and_then(Value::as_str)
                .is_some_and(|id| !id.trim().is_empty())
            {
                Ok(value)
            } else {
                Err(Error::new(
                    ErrorCode::Unknown,
                    "plugin send response did not include its exact turn association",
                ))
            }
        }
        Some("applied")
            if verb == "configure"
                && HarnessCapabilities::of(harness).configure_reports_accepted_model =>
        {
            let accepted = value.get("accepted_model").and_then(Value::as_str);
            if accepted.is_some() && accepted == command.args.get("model").and_then(Value::as_str) {
                Ok(value)
            } else {
                Err(Error::new(
                    ErrorCode::Unknown,
                    "Native configure reply did not prove acceptance of the requested selector",
                ))
            }
        }
        Some("applied") if verb == "configure" => {
            validate_configure_result(value, command.args.get("effort").and_then(Value::as_str))
        }
        Some("acknowledged") if verb == "interrupt" && command.turn_id.is_some() => Ok(value),
        Some("applied" | "rejected" | "failed" | "unknown") => Ok(value),
        _ => Err(Error::new(
            ErrorCode::Unknown,
            "plugin command response omitted its command outcome",
        )),
    }
}

/// An applied native `configure` proves what it switched: the effective
/// model (always, for both switching harnesses) and the effective effort
/// where the harness has that knob (Antigravity `thought_level`), each
/// with its native-echo/GET verification flag. Anything less is not an
/// application and must not reach the Store.
fn validate_configure_result(value: Value, requested_effort: Option<&str>) -> Result<Value> {
    let model = value.get("model").and_then(Value::as_str);
    let model_verified = value.get("model_verified").and_then(Value::as_bool);
    let effort_verified = value
        .get("effort_verified")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let proven = model.is_some_and(|model| !model.trim().is_empty())
        && model_verified == Some(true)
        && requested_effort.is_none_or(|expected| value["effort"].as_str() == Some(expected))
        && value.get("effort").is_none_or(|effort| {
            effort.is_null()
                || effort
                    .as_str()
                    .is_some_and(|effort| !effort.trim().is_empty())
        })
        && (value.get("effort").and_then(Value::as_str).is_none() || effort_verified);
    if proven {
        Ok(value)
    } else {
        Err(Error::new(
            ErrorCode::Unknown,
            "plugin configure response omitted its verified native proof",
        ))
    }
}

pub(super) fn complete_plugin_command(
    completion: PluginCommandCompletion,
    agent: &Agent,
    stderr: &StderrView,
    source_credentials: &[String],
    pending_failure: &mut Option<PendingFailure>,
    reader_closed: bool,
) {
    let PluginCommandCompletion {
        command,
        reply,
        result,
    } = completion;
    let result = result
        .map_err(|error| redact_native_error(error, source_credentials))
        .and_then(|mut value| {
            crate::redaction::redact_outcome(&mut value, source_credentials);
            validate_agent_command_result(value, &agent.harness, &command)
        });
    let command_id = command.id;

    match result {
        Err(error)
            if error.code == ErrorCode::Unknown && reader_closed && pending_failure.is_none() =>
        {
            // Retain one exact caller until actor cleanup finishes stderr.
            *pending_failure = Some(PendingFailure {
                reply: Some(reply),
                error,
                command_id,
            });
        }
        result => {
            let result = diagnose_result(result, stderr, source_credentials);
            if let Err(error) = &result {
                record_plugin_error(
                    error,
                    &agent.id,
                    agent.generation,
                    &command_id,
                    source_credentials,
                );
            }
            let _ = reply.send(result);
        }
    }
}

fn validate_send_result(value: Value) -> Result<Value> {
    if value.get("state").and_then(Value::as_str) != Some("applied")
        || value
            .get("turn_id")
            .and_then(Value::as_str)
            .is_none_or(str::is_empty)
    {
        return Err(Error::new(
            ErrorCode::Unknown,
            "plugin send response did not include its exact turn association",
        ));
    }
    Ok(value)
}

/// A validated failed start retires instead of entering the live actor loop.
pub(super) fn is_failed_start_result(value: &Value) -> bool {
    value.get("state").and_then(Value::as_str) == Some("failed")
}

pub(super) fn validate_start_result(value: &Value, agent: &Agent, command: &Command) -> Result<()> {
    // Both results require the exact Agent, generation and command binding.
    // A failed start with a native effect carries the exact subject pair.
    let state = value.get("state").and_then(Value::as_str);
    let failed_subject_valid = state != Some("failed")
        || match (value.get("native_scope"), value.get("native_ref")) {
            (None, None) => true,
            (Some(scope), Some(reference)) => {
                scope.as_str().is_some_and(|scope| !scope.trim().is_empty())
                    && reference
                        .as_str()
                        .is_some_and(|reference| !reference.trim().is_empty())
            }
            _ => false,
        };
    if matches!(state, Some("ready" | "failed" | "start_failure"))
        && failed_subject_valid
        && value.get("agent_id").and_then(Value::as_str) == Some(agent.id.as_str())
        && value.get("generation").and_then(Value::as_i64) == Some(agent.generation)
        && value.get("command_id").and_then(Value::as_str) == Some(command.id.as_str())
    {
        Ok(())
    } else {
        Err(Error::new(
            ErrorCode::Unknown,
            "plugin start response did not prove readiness for the requested generation",
        ))
    }
}

pub(super) fn validate_applied(value: Value) -> Result<Value> {
    if value.get("state").and_then(Value::as_str) == Some("applied") {
        Ok(value)
    } else {
        Err(Error::new(
            ErrorCode::Unknown,
            "plugin stop response did not prove the session ended",
        ))
    }
}

pub(super) fn validate_shutdown(value: Value) -> Result<Value> {
    if value.get("state").and_then(Value::as_str) == Some("shutdown") {
        Ok(value)
    } else {
        Err(Error::new(
            ErrorCode::Unknown,
            "plugin shutdown response did not confirm shutdown",
        ))
    }
}

/// Only the capabilities understood by this host can reach an effect or a
/// Store ownership grant. Optional future entries do not affect the rest.
pub(super) fn compatible_manifest(value: Value, harness: &str) -> Result<PluginManifest> {
    let mut manifest: PluginManifest =
        serde_json::from_value(value).map_err(|_| unsupported_manifest())?;
    manifest.validate_version()?;
    let capabilities =
        HarnessCapabilities::for_harness(harness).ok_or_else(unsupported_manifest)?;
    if manifest.name != harness
        || !manifest.available
        || manifest.mode != "per_agent"
        || manifest.features.start_requires_input
    {
        return Err(unsupported_manifest());
    }

    let implemented_verbs = [
        "launch",
        "send",
        "stop",
        "resume",
        "steer",
        "interrupt",
        "approve",
        "deny",
        "answer",
        "inject",
        "attach",
        "detach",
        "configure",
        "compact",
    ];
    manifest.verbs.retain(|verb| {
        (implemented_verbs.contains(&verb.as_str())
            || capabilities.manifest_extra_verbs.contains(&verb.as_str()))
            && (verb != "compact" || capabilities.compact)
    });
    let verbs: HashSet<_> = manifest.verbs.iter().map(String::as_str).collect();
    if verbs.len() != manifest.verbs.len()
        || !["launch", "send", "stop"]
            .iter()
            .all(|required| verbs.contains(required))
    {
        return Err(unsupported_manifest());
    }
    manifest.child_verbs.clear();
    manifest.features.native_children &=
        eliot_core::native_child_families_for_harness(harness).is_some();
    let mandatory_families = ["message", "session", "turn"];
    let allowed_families = ["message", "request", "session", "tool", "turn"];
    manifest.sources.retain(|mode, families| {
        let mechanism = match mode.as_str() {
            "controlled" => "stream",
            "observed" if manifest.features.observe => "native_read",
            _ => return false,
        };
        families.retain(|family, declared| {
            allowed_families.contains(&family.as_str()) && declared == mechanism
        });
        !families.is_empty()
    });
    manifest.features.observe = manifest.sources.contains_key("observed");
    let controlled = manifest
        .sources
        .get("controlled")
        .ok_or_else(unsupported_manifest)?;
    if !mandatory_families
        .iter()
        .all(|family| controlled.contains_key(*family))
    {
        return Err(unsupported_manifest());
    }
    Ok(manifest)
}

pub(super) fn unsupported_manifest() -> Error {
    Error::new(
        ErrorCode::Unsupported,
        "plugin manifest does not match the implemented per-Agent capabilities",
    )
}
