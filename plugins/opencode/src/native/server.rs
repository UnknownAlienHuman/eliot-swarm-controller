//! Private OpenCode configuration and retained per-Agent store layout.
use crate::local_provider::LocalProvider;
use eliot_core::{Error, ErrorCode, Result};
use std::{
    ffi::OsString,
    path::{Path, PathBuf},
};

/// Use the frozen allowlist independently of the assembled environment.
pub(crate) fn validate_local_provider(
    provider: &LocalProvider,
    frozen_pass_env: Option<&serde_json::Value>,
) -> Result<()> {
    let pass_env: Vec<String> = frozen_pass_env
        .map(|value| serde_json::from_value(value.clone()))
        .transpose()
        .map_err(|_| {
            Error::new(
                ErrorCode::ProfileError,
                "OpenCode retained pass_env must be an array of names",
            )
        })?
        .unwrap_or_default();
    crate::local_provider::validate(provider, &pass_env)
        .map_err(|message| Error::new(ErrorCode::ProfileError, message))
}

pub(crate) fn validate_local_provider_environment(
    provider: &LocalProvider,
    frozen_pass_env: Option<&serde_json::Value>,
    environment: &[(OsString, OsString)],
) -> Result<()> {
    validate_local_provider(provider, frozen_pass_env)?;
    if let Some(name) = provider.api_key_env.as_deref() {
        let value = environment
            .iter()
            .find_map(|(key, value)| {
                let key = key.to_str()?;
                (key == name || (cfg!(windows) && key.eq_ignore_ascii_case(name))).then_some(value)
            })
            .and_then(|value| value.to_str());
        // OpenCode substitutes env values into JSON text before parsing,
        // then looks for file references in the result.
        if !value.is_some_and(|text| {
            !text.trim().is_empty()
                && !text.contains(['"', '\\', '{', '}'])
                && !text.chars().any(char::is_control)
        }) {
            return Err(Error::new(
                ErrorCode::ProfileError,
                "OpenCode local provider requires a non-empty API key safe for native config substitution",
            ));
        }
    }
    Ok(())
}

pub(crate) fn provider_config(
    model: Option<&str>,
    fragment: Option<&LocalProvider>,
) -> serde_json::Value {
    let settings = crate::settings::load_or_defaults();
    let lp = &settings.local_provider;
    let mut document = serde_json::Map::new();
    document.insert(
        lp.schema_key.clone(),
        serde_json::Value::String(settings.files.schema_url.clone()),
    );
    if let Some(fragment) = fragment {
        document.insert(
            lp.providers_key.clone(),
            typed_provider_json(fragment, &settings),
        );
    }
    if let Some(model) = model {
        document.insert(
            lp.model_key.clone(),
            serde_json::Value::String(model.to_owned()),
        );
    }
    serde_json::Value::Object(document)
}

fn typed_provider_json(
    provider: &LocalProvider,
    settings: &crate::settings::OpencodeSettings,
) -> serde_json::Value {
    let lp = &settings.local_provider;
    let mut models = serde_json::Map::new();
    for model in &provider.models {
        let mut entry = serde_json::Map::new();
        entry.insert(
            lp.name_key.clone(),
            serde_json::Value::String(model.id.clone()),
        );
        let mut limit = serde_json::Map::new();
        if let Some(context) = model.context_limit {
            limit.insert(lp.context_key.clone(), serde_json::json!(context));
        }
        if let Some(output) = model.output_limit {
            limit.insert(lp.output_key.clone(), serde_json::json!(output));
        }
        if !limit.is_empty() {
            entry.insert(lp.limit_key.clone(), serde_json::Value::Object(limit));
        }
        if let Some(efforts) = &model.efforts {
            let variants = efforts
                .iter()
                .map(|effort| {
                    let mut body = serde_json::Map::new();
                    body.insert(lp.reasoning_effort_key.clone(), serde_json::json!(effort));
                    let mut variant = serde_json::Map::new();
                    variant.insert(lp.variant_id_key.clone(), serde_json::json!(effort));
                    variant.insert(lp.variant_body_key.clone(), serde_json::Value::Object(body));
                    serde_json::Value::Object(variant)
                })
                .collect();
            entry.insert(lp.variants_key.clone(), serde_json::Value::Array(variants));
        }
        models.insert(model.id.clone(), serde_json::Value::Object(entry));
    }
    let mut inner = serde_json::Map::new();
    inner.insert(
        lp.base_url_key.clone(),
        serde_json::Value::String(provider.base_url.clone()),
    );
    if let Some(name) = provider.api_key_env.as_deref() {
        inner.insert(
            lp.api_key_key.clone(),
            serde_json::Value::String(lp.api_key_template.replace("{name}", name)),
        );
    }
    let mut entry = serde_json::Map::new();
    entry.insert(
        lp.package_key.clone(),
        serde_json::json!(provider.package.clone()),
    );
    entry.insert(lp.settings_key.clone(), serde_json::Value::Object(inner));
    entry.insert(lp.models_key.clone(), serde_json::Value::Object(models));
    let mut root = serde_json::Map::new();
    root.insert(provider.id.clone(), serde_json::Value::Object(entry));
    serde_json::Value::Object(root)
}

pub(crate) fn stable_store_dir(store_root: &Path, agent_id: &str) -> Result<PathBuf> {
    let settings = crate::settings::load()?;
    if !store_root.is_absolute() || store_root.as_os_str().is_empty() {
        return Err(Error::new(
            ErrorCode::Invalid,
            "OpenCode store root must be an absolute path",
        ));
    }
    if agent_id.is_empty()
        || agent_id.len() > settings.archive.max_agent_id_bytes
        || !agent_id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
    {
        return Err(Error::new(
            ErrorCode::Invalid,
            "OpenCode Agent id cannot name a stable session store",
        ));
    }
    Ok(store_root
        .join(format!("{}{agent_id}", settings.archive.stable_dir_prefix))
        .join(&settings.archive.stable_data_dir))
}
