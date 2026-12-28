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
    let mut document = match fragment {
        None => serde_json::json!({
            "$schema": "https://opencode.ai/config.json",
        }),
        Some(fragment) => serde_json::json!({
            "$schema": "https://opencode.ai/config.json",
            "providers": (typed_provider_json(fragment)),
        }),
    };
    if let Some(model) = model {
        document["model"] = serde_json::Value::String(model.to_owned());
    }
    document
}

fn typed_provider_json(provider: &LocalProvider) -> serde_json::Value {
    let mut models = serde_json::Map::new();
    for model in &provider.models {
        let mut entry = serde_json::Map::new();
        entry.insert(
            "name".to_owned(),
            serde_json::Value::String(model.id.clone()),
        );
        let mut limit = serde_json::Map::new();
        if let Some(context) = model.context_limit {
            limit.insert("context".to_owned(), serde_json::json!(context));
        }
        if let Some(output) = model.output_limit {
            limit.insert("output".to_owned(), serde_json::json!(output));
        }
        if !limit.is_empty() {
            entry.insert("limit".to_owned(), serde_json::Value::Object(limit));
        }
        if let Some(efforts) = &model.efforts {
            let variants = efforts
                .iter()
                .map(|effort| serde_json::json!({"id": effort, "body": {"reasoning_effort": effort}}))
                .collect();
            entry.insert("variants".to_owned(), serde_json::Value::Array(variants));
        }
        models.insert(model.id.clone(), serde_json::Value::Object(entry));
    }
    let mut settings = serde_json::Map::new();
    settings.insert(
        "baseURL".to_owned(),
        serde_json::Value::String(provider.base_url.clone()),
    );
    if let Some(name) = provider.api_key_env.as_deref() {
        settings.insert(
            "apiKey".to_owned(),
            serde_json::Value::String(format!("{{env:{name}}}")),
        );
    }
    serde_json::json!({
        provider.id.clone(): {
            "package": provider.package.clone(),
            "settings": settings,
            "models": models,
        }
    })
}

pub(crate) fn stable_store_dir(store_root: &Path, agent_id: &str) -> Result<PathBuf> {
    if !store_root.is_absolute() || store_root.as_os_str().is_empty() {
        return Err(Error::new(
            ErrorCode::Invalid,
            "OpenCode store root must be an absolute path",
        ));
    }
    if agent_id.is_empty()
        || agent_id.len() > 64
        || !agent_id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
    {
        return Err(Error::new(
            ErrorCode::Invalid,
            "OpenCode Agent id cannot name a stable session store",
        ));
    }
    Ok(store_root.join(format!("opencode-{agent_id}")).join("data"))
}
