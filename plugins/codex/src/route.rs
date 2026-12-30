//! Frozen per-process Codex provider routing.
//!
//! Route credentials are referenced by environment-variable name and captured
//! only into the runtime redaction policies.
use eliot_core::ErrorCode;
use eliot_core::{Error, Result, RouteBinding};
use serde_json::Value;
use std::{
    ffi::{OsStr, OsString},
    path::Path,
};

pub(super) enum CodexRoute {
    Direct,
    Responses(RouteBinding),
}

impl CodexRoute {
    pub(super) fn from_profile(profile: &Value) -> Result<Self> {
        let Some(raw) = profile.get("route_binding") else {
            return Ok(Self::Direct);
        };
        let binding: RouteBinding = serde_json::from_value(raw.clone())
            .map_err(|_| route_error("Codex frozen route binding is malformed"))?;
        binding
            .validate_for("codex")
            .map_err(|_| route_error("Codex frozen route binding is invalid"))?;

        Ok(Self::Responses(binding))
    }

    pub(super) fn provider(&self) -> String {
        match self {
            Self::Direct => crate::settings::load_or_defaults().route.direct_provider,
            Self::Responses(binding) => binding.name.clone(),
        }
    }

    pub(super) fn requires_chatgpt(&self) -> bool {
        matches!(self, Self::Direct)
    }

    pub(super) fn args(&self) -> Result<Vec<OsString>> {
        let settings = crate::settings::load()?;
        let mut args = Vec::new();
        push_override(
            &mut args,
            &settings.launch.model_provider_key,
            quote(&self.provider())?,
        );
        match self {
            Self::Direct => push_override(
                &mut args,
                &settings.launch.openai_base_url_key,
                quote(&settings.route.chatgpt_base_url)?,
            ),
            Self::Responses(binding) => {
                let model_catalog_url = models_catalog_url(&binding.provider_base_url);
                let mut provider = format!(
                    "{{ name = {}, base_url = {}, model_catalog_url = {}, wire_api = {}, requires_openai_auth = {}",
                    quote(&binding.name)?,
                    quote(&binding.provider_base_url)?,
                    quote(&model_catalog_url)?,
                    quote(&settings.route.wire_api)?,
                    settings.route.requires_openai_auth,
                );
                if let Some(name) = &binding.client_key_env_name {
                    provider.push_str(&format!(", env_key = {}", quote(name)?));
                }
                provider.push_str(" }");
                // Keep the dynamic provider name inside one TOML value. Codex
                // splits override paths on literal dots before decoding.
                push_override(
                    &mut args,
                    &settings.launch.model_providers_key,
                    format!("{{ {} = {provider} }}", quote(&binding.name)?),
                );
            }
        }
        args.extend(settings.launch.args.iter().map(OsString::from));
        Ok(args)
    }

    pub(super) fn capture_client_secret(
        &self,
        variables: &[(OsString, OsString)],
        diagnostic_secrets: &mut Vec<String>,
        metadata_secrets: &mut Vec<String>,
        required: bool,
    ) -> Result<()> {
        let Self::Responses(binding) = self else {
            return Ok(());
        };
        let Some(name) = &binding.client_key_env_name else {
            return Ok(());
        };
        let matches: Vec<_> = variables
            .iter()
            .filter(|(key, _)| env_name_matches(key, name))
            .collect();
        let mut captured = 0;
        for (_, value) in &matches {
            if let Some(value) = value.to_str().filter(|value| !value.is_empty()) {
                diagnostic_secrets.push(value.to_owned());
                metadata_secrets.push(value.to_owned());
                captured += 1;
            }
        }
        if required && (matches.len() != 1 || captured != 1) {
            return Err(route_error(
                "configured proxy client credential is unavailable, empty, or ambiguous",
            ));
        }
        Ok(())
    }

    /// Remove only the configured client-key variable from metadata readers.
    /// The caller captures it into both secret policies before calling this.
    pub(super) fn strip_client_key(&self, variables: &mut Vec<(OsString, OsString)>) {
        let Self::Responses(binding) = self else {
            return;
        };
        let Some(name) = &binding.client_key_env_name else {
            return;
        };
        variables.retain(|(key, _)| !env_name_matches(key, name));
    }

    pub(super) fn args_with_native_subagents(
        &self,
        native_subagents: Option<&str>,
    ) -> Result<Vec<OsString>> {
        let mut args = native_subagents_argv(native_subagents);
        args.extend(self.args()?);
        Ok(args)
    }
}

pub(super) fn worker_overrides(
    servers: &[crate::mcp::EffectiveMcpServer],
    plugins: &[String],
    limit: Option<u64>,
) -> Result<Vec<OsString>> {
    let mut args = Vec::new();
    let settings = crate::settings::load()?;
    if let Some(limit) = limit {
        push_override(
            &mut args,
            &settings.launch.project_doc_max_bytes_key,
            limit.to_string(),
        );
    }
    for id in plugins {
        push_override(
            &mut args,
            &format!("plugins.{id}{}", settings.launch.plugins_enabled_suffix),
            settings.launch.disabled_value.clone(),
        );
    }
    // Codex validates the transport even when disabling a server.
    for server in servers {
        let key = format!("{}{}", settings.launch.mcp_servers_prefix, server.name);
        if let Some(command) = &server.command {
            push_override(&mut args, &format!("{key}.command"), quote(command)?);
        }
        if let Some(url) = &server.url {
            push_override(&mut args, &format!("{key}.url"), quote(url)?);
        }
        push_override(
            &mut args,
            &format!("{key}{}", settings.launch.plugins_enabled_suffix),
            settings.launch.disabled_value.clone(),
        );
    }
    Ok(args)
}
fn env_name_matches(actual: &OsStr, expected: &str) -> bool {
    actual.to_str().is_some_and(|actual| {
        if cfg!(windows) {
            actual.eq_ignore_ascii_case(expected)
        } else {
            actual == expected
        }
    })
}

pub(super) fn push_override(args: &mut Vec<OsString>, key: &str, value: String) {
    args.push(OsString::from(
        crate::settings::load_or_defaults().launch.config_flag,
    ));
    args.push(OsString::from(format!("{key}={value}")));
}

fn models_catalog_url(provider_base_url: &str) -> String {
    format!(
        "{}{}",
        provider_base_url.trim_end_matches('/'),
        crate::settings::load_or_defaults().route.models_suffix
    )
}

pub(super) fn native_subagents_argv(native_subagents: Option<&str>) -> Vec<OsString> {
    let settings = crate::settings::load_or_defaults();
    if native_subagents == Some(&settings.launch.native_subagents_allow) {
        return Vec::new();
    }
    let mut args = Vec::with_capacity(4);
    push_override(
        &mut args,
        &settings.launch.agents_enabled_key,
        settings.launch.disabled_value.clone(),
    );
    push_override(
        &mut args,
        &settings.launch.multi_agent_v2_key,
        settings.launch.disabled_value.clone(),
    );
    args
}

fn quote(value: &str) -> Result<String> {
    if value.chars().any(char::is_control) {
        return Err(route_error(
            "Codex route contains an invalid control character",
        ));
    }
    serde_json::to_string(value).map_err(|_| route_error("Codex route could not be encoded"))
}

fn quote_path(path: &Path) -> Result<String> {
    let value = path
        .to_str()
        .ok_or_else(|| route_error("Codex Agent MCP path is not valid Unicode"))?;
    quote(value)
}

fn route_error(message: &'static str) -> Error {
    Error::new(ErrorCode::ProfileError, message)
}

pub(super) fn agent_mcp(
    server_name: &str,
    swarm_executable: &Path,
    data_dir: &Path,
    cwd: &Path,
    agent_mcp_url: Option<&str>,
    params: &eliot_plugin::AgentStartParams,
) -> Result<Vec<OsString>> {
    let mut mcp_override = Vec::new();
    let scope_dir = quote_path(data_dir)?;
    let settings = crate::settings::load()?;
    let m = &settings.agent_mcp;
    let server = if let Some(url) = agent_mcp_url {
        format!(
            "{{ enabled = true, url = {}, bearer_token_env_var = {}, http_headers = {{ {} = {}, {} = {} }}, tools = {{ {} = {{ approval_mode = {} }} }} }}",
            quote(url)?,
            quote(&m.token_env)?,
            quote(&m.id_header)?,
            quote(&params.agent_id)?,
            quote(&m.generation_header)?,
            quote(&params.generation.to_string())?,
            m.tool,
            quote(&m.approval_mode)?,
        )
    } else {
        format!(
            "{{ enabled = true, command = {}, args = [{}, {}, {}, {scope_dir}], env = {{ {} = {scope_dir} }}, env_vars = [{}, {}, {}], cwd = {}, tools = {{ {} = {{ approval_mode = {} }} }} }}",
            quote_path(swarm_executable)?,
            quote(&m.subcommand)?,
            quote(&m.require_agent_flag)?,
            quote(&m.data_dir_flag)?,
            m.data_dir_env,
            quote(&m.agent_id_env)?,
            quote(&m.generation_env)?,
            quote(&m.agent_token_env)?,
            quote_path(cwd)?,
            m.tool,
            quote(&m.approval_mode)?,
        )
    };
    push_override(
        &mut mcp_override,
        &format!("{}{server_name}", settings.launch.mcp_servers_prefix),
        server,
    );
    Ok(mcp_override)
}
