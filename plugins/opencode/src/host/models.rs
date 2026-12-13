use super::*;

impl OpenCodePlugin {
    /// One read-only `harness.models` phase: `models --standalone` ids or
    /// `api model.list --standalone` metadata. The daemon gives each phase
    /// its own reader Job and proves family closure before overlaying results.
    pub(super) async fn model_list(&self, raw: &Value) -> Result<Value> {
        let snapshot = eliot_plugin::session::model_catalogue_profile(
            raw,
            self.session.is_some() || self.failed_start.is_some(),
            "opencode",
            "OpenCode",
            true,
        )?;
        let params: ModelListParams = decode(raw, "OpenCode model.list params are invalid")?;
        let program = required_native_cmd(
            snapshot,
            "OpenCode model.list requires a discovered native cmd",
        )?;
        let initialized = self
            .initialized
            .as_ref()
            .ok_or_else(|| not_initialized("OpenCode"))?;
        let base =
            Path::new(&initialized.instance_dir).join(eliot_plugin::protocol::MODEL_READER_DIR);
        if !base.is_dir() {
            return Err(Error::new(
                ErrorCode::NativeSpawn,
                "OpenCode model reader has no host-owned directory",
            ));
        }
        let workspace = params
            .workspace
            .as_deref()
            .map_or(base.as_path(), Path::new);
        let program = OsStr::new(program);
        let TargetEnvironment {
            variables: environment,
            ..
        } = target_environment(
            params.target_environment.as_ref(),
            snapshot.get("pass_env"),
            "OpenCode",
        )?;
        let profile = snapshot
            .as_object()
            .expect("harness already proved the profile is an object");
        let model = optional_profile_text(profile, "model", "OpenCode")?;
        let fragment = start_local_provider(profile)?;
        if let Some(fragment) = fragment.as_ref() {
            validate_local_provider_environment(fragment, profile.get("pass_env"), &environment)?;
            // OpenCode 2.4's standalone model.list answers before config
            // providers load (an empty list), so a typed local provider's
            // catalogue is its own declaration: the models and efforts it
            // renders into the isolated config.
            let models: Vec<Value> = fragment
                .models
                .iter()
                .map(|entry| format!("{}/{}", fragment.id, entry.id))
                .zip(&fragment.models)
                .filter(|(id, _)| id.len() <= MAX_MODEL_ID_BYTES)
                .map(|(id, entry)| match params.part {
                    ModelListPart::Models => json!({"id": id, "default": false}),
                    ModelListPart::Variants => json!({
                        "id": id, "default": false, "efforts": entry.efforts, "display_name": Value::Null
                    }),
                })
                .collect();
            return Ok(json!({"models": models, "default": Value::Null, "provenance": "preview"}));
        }
        let until = Instant::now() + RPC_TIMEOUT;
        let config_home = base.join("config");
        let data_home = base.join("data");
        let store = if fragment.is_some() {
            SessionStore::Isolated
        } else {
            SessionStore::fresh(profile.get("pass_env"))
        };
        let scoped = fragment.is_some() || model.is_some() || store == SessionStore::Environment;
        let data_home = store.data_home(&data_home);
        if scoped {
            let config_dir = config_home.join("opencode");
            for dir in std::iter::once(config_dir.as_path()).chain(data_home) {
                std::fs::create_dir_all(dir).map_err(|_| {
                    Error::new(
                        ErrorCode::NativeSpawn,
                        "OpenCode model reader could not prepare its private stores",
                    )
                })?;
            }
            std::fs::write(
                config_dir.join("opencode.jsonc"),
                provider_config(model.as_deref(), fragment.as_ref()).to_string(),
            )
            .map_err(|_| {
                Error::new(
                    ErrorCode::NativeSpawn,
                    "OpenCode model reader could not write its provider config",
                )
            })?;
        }
        let context = ReaderContext {
            workspace,
            environment: &environment,
            config_home: scoped.then_some(config_home.as_path()),
            data_home,
            database: None,
            local_provider: fragment.is_some(),
        };
        let models: Vec<Value> = match params.part {
            ModelListPart::Models => {
                // OpenCode's `models` waits for native providers to load. The
                // standalone model.list API may answer with a cold snapshot.
                let ids = if store == SessionStore::Native {
                    run_canonical_models(program, until, &context).await?
                } else {
                    run_models(program, until, &context).await?
                };
                ids.into_iter()
                    .map(|id| json!({"id": id, "default": false}))
                    .collect()
            }
            ModelListPart::Variants => run_model_metadata(program, until, &context)
                .await?
                .into_iter()
                .map(|entry| {
                    json!({"id": entry.id, "default": false, "efforts": entry.variants, "display_name": entry.display_name})
                })
                .collect(),
        };
        let provenance = if scoped { "preview" } else { "canonical" };
        Ok(json!({"models": models, "default": Value::Null, "provenance": provenance}))
    }

    /// Re-read the session and prove it runs `target`: the single echo
    /// verification behind every verified model switch. Resume realign
    /// and mid-run configure share it, so exactly one place turns a switch
    /// into verified effective state; a lost readback or an echo that
    /// contradicts the target is `unknown` (the switch may have applied
    /// without echoing). `context` names the caller (`resume configure`,
    /// `configure`). The switch dispatch itself stays per-caller: resume
    /// preserves a definite model refusal unless an earlier setter applied;
    /// configure maps a proven no-effect refusal to its `rejected` value.
    /// The native ref preserves a provider ID that itself contains a slash.
    pub(super) async fn readback_session_model(
        http: &OpenCodeHttp,
        session_id: &str,
        target: &ModelRef,
        target_variant: Option<&str>,
        deadline: Instant,
        context: &str,
    ) -> Result<SessionInfo> {
        let echoed = http
            .get_session(session_id, deadline)
            .await
            .map_err(|error| {
                Error::new(
                    ErrorCode::Unknown,
                    format!(
                        "OpenCode {context} readback is unresolved ({})",
                        error.message
                    ),
                )
            })?;
        if echoed
            .model
            .as_ref()
            .is_none_or(|model| !session_model_is(target, model))
        {
            return Err(Error::new(
                ErrorCode::Unknown,
                format!("OpenCode {context} model contradicts the applied configuration"),
            ));
        }
        let echoed_variant = echoed
            .model
            .as_ref()
            .and_then(|model| model.variant.as_deref());
        if target_variant.is_some_and(|target| echoed_variant != Some(target)) {
            return Err(Error::new(
                ErrorCode::Unknown,
                format!("OpenCode {context} effort contradicts the applied configuration"),
            ));
        }
        Ok(echoed)
    }

    /// Read-only live model catalogue for the owned session: the exact
    /// `GET /api/model` set the start, resume and configure gates admit
    /// against, so an Agent-scoped `harness.models` read lists precisely
    /// what this session accepts. A missing or unready session is `bad_state`.
    pub(super) async fn session_models(&self, raw: &Value) -> Result<Value> {
        let params: AgentModelsParams = decode(raw, "OpenCode agent.models params are invalid")?;
        let session = self.session.as_ref().ok_or_else(|| {
            Error::new(
                ErrorCode::BadState,
                "OpenCode session catalogue needs a live Agent session",
            )
        })?;
        validate_binding(
            &session.agent_id,
            session.generation,
            &params.agent_id,
            params.generation,
            "OpenCode",
        )?;
        if self.failed_start.is_some()
            || session.phase != SessionPhase::Ready
            || native_io_blocked(session)
        {
            return Err(Error::new(
                ErrorCode::BadState,
                "OpenCode session catalogue is not ready",
            ));
        }
        let catalogue = session
            .server
            .http()
            .list_native_models(Instant::now() + std::time::Duration::from_secs(5))
            .await?;
        serde_json::to_value(AgentModelCatalogue {
            binding: params,
            models: session_catalogue_entries(&catalogue),
        })
        .map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "OpenCode session catalogue encoding failed",
            )
        })
    }
}

/// Older local-provider snapshots need a new profile before they can run.
fn retained_eliot_local_migration(profile: &serde_json::Map<String, Value>) -> Option<Error> {
    let has_old_fields = [
        "provider_base_url",
        "backend",
        "api_key_env",
        "context_limit",
        "output_limit",
        "provider_package",
    ]
    .iter()
    .any(|field| profile.contains_key(*field));
    let is_eliot_local = profile
        .get("model")
        .and_then(Value::as_str)
        .is_some_and(|model| model.split('/').next().unwrap_or("") == "eliot-local");
    if has_old_fields || is_eliot_local {
        Some(Error::new(
            ErrorCode::ProfileError,
            "OpenCode retained provider configuration must migrate to local_provider with model <provider>/<model>",
        ))
    } else {
        None
    }
}

pub(super) fn start_local_provider(
    profile: &serde_json::Map<String, Value>,
) -> Result<Option<LocalProvider>> {
    if profile.contains_key("provider") {
        return Err(Error::new(
            ErrorCode::ProfileError,
            "OpenCode retained provider configuration must migrate to local_provider",
        ));
    }
    let Some(value) = profile.get("local_provider") else {
        return match retained_eliot_local_migration(profile) {
            Some(error) => Err(error),
            None => Ok(None),
        };
    };
    let provider = LocalProvider::decode(value).map_err(|_| {
        Error::new(
            ErrorCode::ProfileError,
            "OpenCode retained local_provider has invalid fields",
        )
    })?;
    validate_local_provider(&provider, profile.get("pass_env"))?;
    if !profile
        .get("model")
        .and_then(Value::as_str)
        .is_some_and(|model| local_provider_contains(&provider, model))
    {
        return Err(Error::new(
            ErrorCode::ProfileError,
            "OpenCode local provider profile must select one of its declared models",
        ));
    }
    if profile.contains_key("auth_integration") {
        return Err(Error::new(
            ErrorCode::ProfileError,
            "OpenCode local provider profiles cannot name a canonical auth_integration",
        ));
    }
    Ok(Some(provider))
}

pub(super) fn local_provider_contains(provider: &LocalProvider, model: &str) -> bool {
    split_provider_model(model).is_some_and(|(id, model)| provider.contains_model(id, model))
}

// Native provider fragments never call the custom endpoint directly:
// readiness is the OpenCode native catalogue (`GET /api/provider`,
// `GET /api/model`), and an unreachable endpoint surfaces as the native
// turn error, never as a start failure.
/// A configure model/effort request: at least one of the two is present.
/// A requested model switches the session model; a requested effort
/// selects the documented `Model.Ref.variant` on that switch. Model and
/// effort travel together: a model switch without an effort runs the
/// server default variant.
/// The requested configure model and/or effort. Unknown fields refuse the
/// whole command; a missing or malformed member is `invalid`. A null
/// effort is absent; a null or empty model is invalid when present.
pub(super) fn parse_configure_model(args: &Value) -> Result<eliot_core::ConfigureCommandArgs> {
    let args = args.as_object().ok_or_else(|| {
        Error::new(
            ErrorCode::Invalid,
            "OpenCode configure args must be a JSON object",
        )
    })?;
    for key in args.keys() {
        if !matches!(key.as_str(), "model" | "effort") {
            return Err(Error::new(
                ErrorCode::Unsupported,
                format!("configure does not support {key}"),
            ));
        }
    }
    let model = match args.get("model") {
        None => None,
        Some(value) => {
            let model = value
                .as_str()
                .filter(|model| !model.trim().is_empty())
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::Invalid,
                        "OpenCode configure requires a non-empty model",
                    )
                })?;
            split_catalogue_model(model).ok_or_else(|| {
                Error::new(
                    ErrorCode::Invalid,
                    "OpenCode configure model must be provider/model with non-empty slash segments and no variant suffix",
                )
            })?;
            Some(model.to_owned())
        }
    };
    let effort = match args.get("effort") {
        None | Some(Value::Null) => None,
        Some(value) => {
            let text = value.as_str().ok_or_else(|| {
                Error::new(
                    ErrorCode::Invalid,
                    "OpenCode configure effort must be a string",
                )
            })?;
            if text.is_empty() {
                None
            } else {
                if !valid_catalogue_variant(text) {
                    return Err(Error::new(
                        ErrorCode::Invalid,
                        "OpenCode configure effort must be an exact variant id",
                    ));
                }
                Some(text.to_owned())
            }
        }
    };
    if model.is_none() && effort.is_none() {
        return Err(Error::new(
            ErrorCode::Invalid,
            "OpenCode configure requires a model and/or an effort",
        ));
    }
    Ok(eliot_core::ConfigureCommandArgs { model, effort })
}

/// Project live `GET /api/model` entries with a usable provider/model pair.
fn session_catalogue_entries(catalogue: &[NativeModelEntry]) -> Vec<HarnessModelEntry> {
    let mut ids = HashSet::new();
    catalogue
        .iter()
        .filter_map(|entry| {
            let provider = entry.provider_id.as_deref()?;
            let native_id = entry.id.as_deref()?;
            let id = format!("{provider}/{native_id}");
            if split_catalogue_model(&id)? != (provider, native_id)
                || !ids.insert((provider, native_id))
            {
                return None;
            }
            Some(HarnessModelEntry {
                id,
                default: false,
                efforts: catalogue_entry_variants(entry),
                display_name: entry
                    .name
                    .as_deref()
                    .and_then(eliot_core::api::harness::native_model_display_name)
                    .map(str::to_owned),
                default_effort: None,
                source: None,
            })
        })
        .collect()
}

pub(super) fn catalogue_entry_for<'a>(
    catalogue: &'a [NativeModelEntry],
    provider_id: &str,
    id: &str,
) -> Option<&'a NativeModelEntry> {
    catalogue.iter().find(
        |entry| match (entry.provider_id.as_deref(), entry.id.as_deref()) {
            (Some(entry_provider), Some(entry_id)) => {
                entry_provider == provider_id && entry_id == id
            }
            _ => false,
        },
    )
}

/// The live native catalogue row for one exact `provider/model` id, split
/// at the first slash. See [`catalogue_entry_for`]: callers holding the
/// native fields already must use that entry point instead of joining.
fn catalogue_entry<'a>(
    catalogue: &'a [NativeModelEntry],
    requested: &str,
) -> Option<&'a NativeModelEntry> {
    let (provider, id) = split_catalogue_model(requested)?;
    catalogue_entry_for(catalogue, provider, id)
}

pub(super) fn split_catalogue_model(model: &str) -> Option<(&str, &str)> {
    if model.len() > MAX_MODEL_ID_BYTES {
        return None;
    }
    split_provider_model(model)
}

/// Whether an installed `Model.Ref` names exactly the requested
/// `provider/model` pair: both fields compared independently, never
/// trimmed or joined. See [`catalogue_entry`].
pub(super) fn model_ref_is(requested: &str, model: &ModelRef) -> bool {
    split_provider_model(requested)
        .is_some_and(|(provider, id)| model.provider_id == provider && model.id == id)
}

/// Verification describes the session's selected identity. Inference
/// availability is learned only from a turn using that identity.
pub(super) fn launch_model_readback(
    requested: Option<&ModelRef>,
    selected: Option<&ModelRef>,
) -> (bool, bool) {
    let model = selected
        .is_some_and(|actual| requested.is_none_or(|wanted| session_model_is(wanted, actual)));
    let effort = requested
        .and_then(|wanted| wanted.variant.as_deref())
        .is_none_or(|wanted| selected.and_then(|actual| actual.variant.as_deref()) == Some(wanted));
    (model, effort)
}

pub(super) fn launch_location_matches(session: &SessionInfo, workspace: &Path) -> bool {
    session.location.as_ref().is_some_and(|loc| {
        !loc.directory.trim().is_empty() && paths_equal(Path::new(&loc.directory), workspace)
    })
}

/// Whether an installed `Model.Ref` is exactly the switch target: both
/// native fields compared independently, never joined or re-split. A
/// joined `provider/model` display string would re-split at the first
/// slash, so a slash in the native provider ID compares against another
/// provider here instead of matching. See [`catalogue_entry`].
fn session_model_is(target: &ModelRef, model: &ModelRef) -> bool {
    target.provider_id == model.provider_id && target.id == model.id
}

/// The configure switch target: an explicit request re-splits its
/// requested pair, while an effort-only configure reuses
/// the retained native ref verbatim (`None` when the session reports no
/// model). The retained ref never routes through a joined
/// `provider/model` string: re-splitting would change the selected model
/// when the native provider ID itself contains a slash.
pub(super) fn configure_switch_ref(
    requested: Option<&str>,
    current: Option<&ModelRef>,
) -> Result<Option<ModelRef>> {
    match requested {
        Some(wanted) => Ok(Some(split_model(wanted).ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "OpenCode configure model is not provider/model with non-empty slash segments",
            )
        })?)),
        None => Ok(current.cloned()),
    }
}

#[derive(Default)]
pub(super) struct ModelCatalogueReadback {
    context: Option<i64>,
    output: Option<i64>,
    omits_model: bool,
}

impl ModelCatalogueReadback {
    pub(super) fn from_selection(selection: &ModelSelection<'_, NativeModelEntry>) -> Self {
        let limits = selection
            .catalogue_entry
            .and_then(|entry| entry.limit.as_ref());
        Self {
            context: limits.and_then(|limit| limit.context),
            output: limits.and_then(|limit| limit.output),
            omits_model: selection.catalogue_omits_model(),
        }
    }

    pub(super) fn attach(self, mut effective: Value) -> Value {
        effective["context_limit"] = json!(self.context);
        effective["output_limit"] = json!(self.output);
        with_model_catalogue_diagnostic(effective, self.omits_model)
    }
}

pub(super) async fn verify_start_catalogue(
    http: &OpenCodeHttp,
    requested: &str,
    variant: Option<&str>,
    deadline: Instant,
) -> Result<ModelCatalogueReadback> {
    let catalogue = http.list_native_models(deadline).await.map_err(|error| {
        Error::new(
            ErrorCode::NativeReadback,
            format!(
                "OpenCode start catalogue readback failed ({})",
                error.message
            ),
        )
    })?;
    let selection = ModelSelection::new(requested, catalogue_entry(&catalogue, requested));
    validate_catalogue_effort(&selection, variant)?;
    Ok(ModelCatalogueReadback::from_selection(&selection))
}

pub(super) fn verify_local_effort(
    provider: Option<&LocalProvider>,
    model: Option<&ModelRef>,
    effort: Option<&str>,
) -> Result<()> {
    if let (Some(provider), Some(effort)) = (provider, effort)
        && !model
            .is_some_and(|model| provider.declares_effort(&model.provider_id, &model.id, effort))
    {
        return Err(Error::new(
            ErrorCode::ProfileError,
            "OpenCode local provider model does not declare the selected effort",
        ));
    }
    Ok(())
}

pub(super) fn validate_catalogue_effort(
    selection: &ModelSelection<'_, NativeModelEntry>,
    effort: Option<&str>,
) -> Result<()> {
    if let Some(effort) = effort
        && !selection.allows_effort(|entry| {
            catalogue_entry_variants(entry)
                .is_none_or(|variants| variants.iter().any(|variant| variant == effort))
        })
    {
        return Err(Error::new(
            ErrorCode::ProfileError,
            format!(
                "OpenCode effort {effort} is not a variant of model {}",
                selection.id
            ),
        ));
    }
    Ok(())
}

fn catalogue_entry_variants(entry: &NativeModelEntry) -> Option<Vec<String>> {
    entry.variants.as_ref().map(|variants| {
        let mut seen = HashSet::new();
        variants
            .iter()
            .filter_map(|variant| {
                let id = variant.id.as_deref()?;
                (valid_catalogue_variant(id) && seen.insert(id)).then(|| id.to_owned())
            })
            .collect()
    })
}

fn valid_catalogue_variant(id: &str) -> bool {
    !id.is_empty() && id.len() <= 128 && !id.chars().any(|ch| ch.is_control() || ch.is_whitespace())
}

/// A frozen effort value: the trimmed string, non-empty, at most 128
/// bytes, no controls. This checks the shape before any native I/O.
fn checked_effort(raw: Option<&str>, code: ErrorCode) -> Result<Option<String>> {
    let Some(value) = raw.map(str::trim).filter(|value| !value.is_empty()) else {
        return Ok(None);
    };
    if value.len() > 128 || value.chars().any(char::is_control) {
        return Err(Error::new(
            code,
            "OpenCode effort must be non-empty, at most 128 characters and contain no controls",
        ));
    }
    Ok(Some(value.to_owned()))
}

/// The inherited-overlay realignment target for a resume: the retained
/// effective model and effort the session already runs. `None` on launch
/// and on resumes without an overlay; the daemon resolves both from the
/// resume command's retained revision, so a value that no longer splits
/// is retained-state corruption, never a profile verdict.
pub(super) fn start_config_override(
    params: &AgentStartParams,
) -> Result<(Option<String>, Option<ModelRef>, Option<String>)> {
    let effort = checked_effort(
        params.effort_override.as_deref(),
        ErrorCode::SourceIntegrity,
    )?;
    let Some(model) = params.model_override.as_deref() else {
        return Ok((None, None, effort));
    };
    let mut model_ref = split_model(model).ok_or_else(|| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "OpenCode retained configure model is not provider/model with non-empty slash segments and no variant suffix",
        )
    })?;
    model_ref.variant = effort.clone();
    Ok((Some(model.to_owned()), Some(model_ref), effort))
}

/// The frozen profile model: an exact `provider/id` selection plus its
/// native reference, with the frozen `effort` as the documented
/// `Model.Ref.variant`. Both absent when the profile omitted them and the
/// configured native default applies.
pub(super) fn start_model_ref(
    profile: &serde_json::Map<String, Value>,
) -> Result<(Option<String>, Option<ModelRef>, Option<String>)> {
    let requested_model: Option<String> = profile
        .get("model")
        .and_then(Value::as_str)
        .filter(|value| !value.trim().is_empty())
        .map(str::to_owned);
    let effort = checked_effort(
        profile.get("effort").and_then(Value::as_str),
        ErrorCode::ProfileError,
    )?;
    let Some(requested) = requested_model else {
        if effort.is_some() {
            return Err(Error::new(
                ErrorCode::ProfileError,
                "OpenCode effort without a model has no native mapping",
            ));
        }
        return Ok((None, None, None));
    };
    let mut model_ref = split_model(&requested).ok_or_else(|| {
        Error::new(
            ErrorCode::ProfileError,
            "OpenCode profile model must be provider/model with non-empty slash segments and no variant suffix",
        )
    })?;
    model_ref.variant = effort.clone();
    Ok((Some(requested), Some(model_ref), effort))
}

/// The first slash separates `providerID`; the full remaining id stays intact.
fn split_model(model: &str) -> Option<ModelRef> {
    let (provider_id, id) = split_provider_model(model)?;
    Some(ModelRef {
        id: id.to_owned(),
        provider_id: provider_id.to_owned(),
        variant: None,
    })
}
