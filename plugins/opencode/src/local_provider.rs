//! OpenCode local provider configuration checks shared by settings and native startup.

use eliot_core::api::{HarnessCapabilities, harness::LocalProviderProfile};
use url::Url;

use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;
use std::collections::HashSet;

/// The OpenCode provider payload as saved and frozen by Swarm.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct LocalProvider {
    pub id: String,
    pub package: String,
    pub base_url: String,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub api_key_env: Option<String>,
    pub models: Vec<LocalModel>,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct LocalModel {
    pub id: String,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub context_limit: Option<u64>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub output_limit: Option<u64>,
    /// Reasoning efforts the endpoint accepts. Each becomes an OpenCode model
    /// variant of the same id that sends `reasoning_effort`, so a profile
    /// `effort` can select it.
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub efforts: Option<Vec<String>>,
}

fn present<'de, D: Deserializer<'de>, T: Deserialize<'de>>(
    deserializer: D,
) -> Result<Option<T>, D::Error> {
    T::deserialize(deserializer).map(Some)
}

impl LocalProvider {
    pub(crate) fn decode(payload: &Value) -> Result<Self, serde_json::Error> {
        Self::deserialize(payload)
    }

    pub fn contains_model(&self, provider: &str, model: &str) -> bool {
        self.id == provider && self.models.iter().any(|entry| entry.id == model)
    }

    /// Whether the selected model declares this effort. The declaration is
    /// authoritative: OpenCode refuses any other variant at turn time.
    pub fn declares_effort(&self, provider: &str, model: &str, effort: &str) -> bool {
        self.id == provider
            && self.models.iter().any(|entry| {
                entry.id == model
                    && entry
                        .efforts
                        .as_ref()
                        .is_some_and(|efforts| efforts.iter().any(|known| known == effort))
            })
    }
}

pub(super) const PROFILE: LocalProviderProfile = LocalProviderProfile {
    check_shape: |payload| LocalProvider::decode(payload).map(drop),
    validate: |payload, pass_env| decode_and_validate(payload, pass_env).map(drop),
};

pub(super) fn decode_and_validate(
    payload: &Value,
    pass_env: &[String],
) -> Result<LocalProvider, String> {
    let provider = LocalProvider::decode(payload).map_err(|error| error.to_string())?;
    validate(&provider, pass_env)?;
    Ok(provider)
}

pub(crate) fn validate(provider: &LocalProvider, pass_env: &[String]) -> Result<(), String> {
    let lp = crate::settings::load_or_defaults().local_provider;
    if provider.id.len() > lp.max_provider_id_bytes
        || !provider
            .id
            .starts_with(|ch: char| ch.is_ascii_alphanumeric())
        || !provider
            .id
            .bytes()
            .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, b'-' | b'_'))
    {
        return Err("local provider id must be a slug of 1–64 ASCII characters".into());
    }
    if !valid_package_name(&provider.package) {
        return Err("local provider package must be an npm package name".into());
    }
    if !valid_base_url(&provider.base_url) {
        return Err("local provider base_url must be an absolute HTTP(S) URL without userinfo, a query, a fragment or substitutions".into());
    }
    if let Some(name) = provider.api_key_env.as_deref() {
        if !valid_key_env(name) {
            return Err(
                "local provider api_key_env must name a non-reserved environment variable".into(),
            );
        }
        if !pass_env
            .iter()
            .any(|allowed| allowed == name || (cfg!(windows) && allowed.eq_ignore_ascii_case(name)))
        {
            return Err("local provider api_key_env must be listed in frozen pass_env".into());
        }
    }

    if provider.models.is_empty() {
        return Err("local provider must declare at least one model".into());
    }
    let mut ids = HashSet::new();
    for model in &provider.models {
        if model.id.len() > lp.max_model_id_bytes
            || model.id.split('/').any(str::is_empty)
            || model.id.contains(['{', '}', '\\', '#'])
            || model
                .id
                .chars()
                .any(|ch| ch.is_whitespace() || ch.is_control())
        {
            return Err("local provider model ids must be single tokens of 1–256 bytes with non-empty slash segments and no substitutions".into());
        }
        if !ids.insert(&model.id) {
            return Err("local provider model ids must be distinct".into());
        }
        // The native config decodes limits as JavaScript integers.
        if [model.context_limit, model.output_limit]
            .into_iter()
            .flatten()
            .any(|limit| limit > lp.max_safe_integer)
        {
            return Err("local provider model limits must be safe JavaScript integers".into());
        }
        if let Some(efforts) = &model.efforts {
            let mut seen = HashSet::new();
            // The catalogue reader treats more variants per model as a corrupt read.
            if efforts.is_empty()
                || efforts.len() > lp.max_variants_per_model
                || efforts.iter().any(|effort| {
                    effort.is_empty()
                        || effort.len() > lp.max_effort_bytes
                        || effort
                            .chars()
                            .any(|ch| ch.is_whitespace() || ch.is_control())
                        || !seen.insert(effort)
                })
            {
                return Err("local provider model efforts must be 1–64 distinct non-empty tokens of at most 128 bytes".into());
            }
        }
    }
    Ok(())
}

fn valid_package_name(package: &str) -> bool {
    fn component(value: &str) -> bool {
        !value.is_empty()
            && !matches!(value, "." | "..")
            && value.bytes().all(|ch| {
                ch.is_ascii_lowercase() || ch.is_ascii_digit() || matches!(ch, b'-' | b'_' | b'.')
            })
    }

    if package.len()
        > crate::settings::load_or_defaults()
            .local_provider
            .max_package_bytes
    {
        return false;
    }
    if let Some(scoped) = package.strip_prefix('@') {
        return scoped.split_once('/').is_some_and(|(scope, name)| {
            !scope.starts_with(['.', '_']) && component(scope) && component(name)
        });
    }
    !package.starts_with(['.', '_']) && component(package)
}

fn valid_base_url(value: &str) -> bool {
    if value.contains(['{', '}', '\\'])
        || value
            .chars()
            .any(|ch| ch.is_whitespace() || ch.is_control())
    {
        return false;
    }
    let Some((_, location)) = value.split_once("://") else {
        return false;
    };
    let authority = location.split(['/', '?', '#']).next().unwrap_or_default();
    !authority.is_empty()
        && !authority.contains('@')
        && Url::parse(value).is_ok_and(|url| {
            matches!(url.scheme(), "http" | "https")
                && url.has_host()
                && url.query().is_none()
                && url.fragment().is_none()
        })
}

fn valid_key_env(name: &str) -> bool {
    name.len()
        <= crate::settings::load_or_defaults()
            .local_provider
            .max_key_env_bytes
        && name.starts_with(|ch: char| ch.is_ascii_alphabetic() || ch == '_')
        && name
            .bytes()
            .all(|ch| ch.is_ascii_alphanumeric() || ch == b'_')
        && !name.to_ascii_uppercase().starts_with("ELIOT_")
        && !name.eq_ignore_ascii_case("PATH")
        && !HarnessCapabilities::declarations()
            .iter()
            .flat_map(|(_, caps)| caps.profile.environment.local_provider_reserved_env)
            .any(|reserved| name.eq_ignore_ascii_case(reserved))
}
