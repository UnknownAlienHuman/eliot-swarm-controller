use crate::{
    local_provider::LocalProvider,
    native::{
        login::SessionStore,
        models::{
            MAX_MODEL_ID_BYTES, ReaderContext, run_canonical_models, run_model_metadata, run_models,
        },
        server::{provider_config, validate_local_provider, validate_local_provider_environment},
    },
};
use eliot_core::{Error, ErrorCode, Result};
use eliot_plugin::{
    acp::ConfigOption,
    protocol::{ModelListParams, ModelListPart},
    session::{
        model_catalogue_profile, optional_profile_text, required_native_cmd, split_provider_model,
        target_environment,
    },
};
use serde_json::{Value, json};
use std::{ffi::OsStr, path::Path};
use tokio::time::Instant;

/// Read OpenCode's catalogue in an isolated host-owned model-reader directory.
pub(crate) async fn model_list(instance: &Path, raw: &Value) -> Result<Value> {
    let settings = crate::settings::load()?;
    let snapshot =
        model_catalogue_profile(raw, false, &settings.auth.integration, "OpenCode", true)?;
    let params: ModelListParams = serde_json::from_value(raw.clone())
        .map_err(|_| Error::new(ErrorCode::Invalid, "OpenCode model.list params are invalid"))?;
    let program = required_native_cmd(
        snapshot,
        "OpenCode model.list requires a discovered native cmd",
    )?;
    let base = instance.join(eliot_plugin::protocol::MODEL_READER_DIR);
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
    let environment = target_environment(
        params.target_environment.as_ref(),
        snapshot.get("pass_env"),
        "OpenCode",
    )?
    .variables;
    let profile = snapshot
        .as_object()
        .expect("harness already proved the profile is an object");
    let model = optional_profile_text(profile, "model", "OpenCode")?;
    let fragment = start_local_provider(profile)?;
    if let Some(fragment) = fragment.as_ref() {
        validate_local_provider_environment(fragment, profile.get("pass_env"), &environment)?;
        let models: Vec<Value> = fragment
            .models
            .iter()
            .map(|entry| format!("{}/{}", fragment.id, entry.id))
            .zip(&fragment.models)
            .filter(|(id, _)| id.len() <= MAX_MODEL_ID_BYTES)
            .map(|(id, entry)| match params.part {
                ModelListPart::Models => json!({"id": id, "default": false}),
                ModelListPart::Variants => json!({
                    "id": id,
                    "default": false,
                    "efforts": entry.efforts,
                    "display_name": Value::Null
                }),
            })
            .collect();
        return Ok(json!({"models": models, "default": Value::Null, "provenance": "preview"}));
    }

    let until = Instant::now() + std::time::Duration::from_secs(settings.models.read_timeout_secs);
    let config_home = base.join(&settings.files.private_config_dir);
    let data_home = base.join(&settings.archive.stable_data_dir);
    let store = SessionStore::fresh(profile.get("pass_env"));
    let scoped = model.is_some() || store == SessionStore::Environment;
    let data_home = store.data_home(&data_home);
    if scoped {
        let config_dir = config_home.join(&settings.files.config_dir_name);
        for dir in std::iter::once(config_dir.as_path()).chain(data_home) {
            std::fs::create_dir_all(dir).map_err(|_| {
                Error::new(
                    ErrorCode::NativeSpawn,
                    "OpenCode model reader could not prepare its private stores",
                )
            })?;
        }
        std::fs::write(
            config_dir.join(&settings.files.config_file),
            provider_config(model.as_deref(), None).to_string(),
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
        local_provider: false,
    };
    let program = OsStr::new(program);
    let models: Vec<Value> = match params.part {
        ModelListPart::Models => {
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
                json!({
                    "id": entry.id,
                    "default": false,
                    "efforts": entry.variants,
                    "display_name": entry.display_name
                })
            })
            .collect(),
    };
    Ok(json!({
        "models": models,
        "default": Value::Null,
        "provenance": if scoped { "preview" } else { "canonical" }
    }))
}

/// ACP supplies the model selector and efforts for the selected model only.
pub(crate) fn session_models(options: &[ConfigOption]) -> Vec<eliot_core::api::HarnessModelEntry> {
    let settings = crate::settings::load_or_defaults();
    let Some(model_option) = options
        .iter()
        .find(|option| option.id == settings.launch.model_option)
    else {
        return Vec::new();
    };
    let selected = model_option.current_value_str();
    let effort_option = options
        .iter()
        .find(|option| option.id == settings.launch.effort_option);
    let efforts = effort_option
        .map(ConfigOption::option_values)
        .map(|values| {
            values
                .into_iter()
                .map(|(value, _)| value)
                .collect::<Vec<_>>()
        });
    let default_effort = effort_option.and_then(ConfigOption::current_value_str);
    let mut seen = std::collections::HashSet::new();
    model_option
        .option_values()
        .into_iter()
        .filter(|(id, _)| valid_model_id(id) && seen.insert(id.clone()))
        .map(|(id, name)| {
            let current = selected == Some(id.as_str());
            eliot_core::api::HarnessModelEntry {
                efforts: current.then(|| efforts.clone()).flatten(),
                id,
                display_name: Some(name),
                default: current,
                default_effort: current.then(|| default_effort.map(str::to_owned)).flatten(),
                source: None,
            }
        })
        .collect()
}

fn valid_model_id(id: &str) -> bool {
    id.len() <= MAX_MODEL_ID_BYTES && split_provider_model(id).is_some()
}

/// Older local-provider snapshots need a new profile before they can run.
fn retained_eliot_local_migration(profile: &serde_json::Map<String, Value>) -> Option<Error> {
    let settings = crate::settings::load_or_defaults();
    let has_old_fields = settings
        .local_provider
        .retired_fields
        .iter()
        .any(|field| profile.contains_key(field.as_str()));
    let is_eliot_local = profile
        .get("model")
        .and_then(Value::as_str)
        .is_some_and(|model| {
            model.split('/').next().unwrap_or("") == settings.local_provider.legacy_provider_id
        });
    if has_old_fields || is_eliot_local {
        Some(Error::new(
            ErrorCode::ProfileError,
            "OpenCode retained provider configuration must migrate to local_provider with model <provider>/<model>",
        ))
    } else {
        None
    }
}

pub(crate) fn start_local_provider(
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
        .is_some_and(|model| {
            let Some((id, model)) = model.split_once('/') else {
                return false;
            };
            provider.contains_model(id, model)
        })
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
