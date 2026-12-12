use super::endpoint::Endpoint;
use eliot_core::{
    Error, ErrorCode, Result,
    api::{
        REDACTION_MARKER, SettingsClientSource, SettingsReadRequest, SettingsReadResponse,
        SettingsSaveRequest, SettingsSaveResponse, SettingsSection,
    },
};
use serde_json::{Value, json};
use std::{collections::BTreeSet, path::Path};

pub struct ProfileSpec<'a> {
    pub alias: &'a str,
    pub endpoint: &'a Endpoint,
    pub context: u64,
    pub output: u64,
    pub efforts: &'a [String],
    pub profile_name: &'a str,
    pub provider_id: &'a str,
}

fn invalid(message: &'static str) -> Error {
    Error::new(ErrorCode::Invalid, message)
}

fn slug(value: &str, max: usize) -> bool {
    !value.is_empty()
        && value.len() <= max
        && value
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_'))
}

impl ProfileSpec<'_> {
    fn server_root(&self) -> Result<&str> {
        if !slug(self.profile_name, 128)
            || !slug(self.provider_id, 64)
            || !self.provider_id.as_bytes()[0].is_ascii_alphanumeric()
            || self.provider_id.len() + 1 + self.alias.len() > 256
            || self.alias.split('/').any(str::is_empty)
            || self.alias.contains(['{', '}', '\\', '#'])
            || self
                .alias
                .chars()
                .any(|c| c.is_whitespace() || c.is_control())
            || [self.context, self.output]
                .iter()
                .any(|&n| n == 0 || n > (1 << 53) - 1)
            || self.efforts.len() > 64
            || self.efforts.iter().collect::<BTreeSet<_>>().len() != self.efforts.len()
            || self.efforts.iter().any(|e| {
                e.is_empty()
                    || e.len() > 128
                    || e.chars().any(|c| c.is_whitespace() || c.is_control())
            })
        {
            return Err(invalid("invalid local model, profile, limits or efforts"));
        }
        Ok(self.endpoint.base().as_str().trim_end_matches('/'))
    }

    pub fn opencode(&self) -> Result<Value> {
        let root = self.server_root()?;
        let mut model =
            json!({"id":self.alias,"context_limit":self.context,"output_limit":self.output});
        if !self.efforts.is_empty() {
            model["efforts"] = json!(self.efforts);
        }
        Ok(json!({
            "harness":"opencode","model":format!("{}/{}", self.provider_id, self.alias),
            "local_provider":{
                "id":self.provider_id,"package":"@ai-sdk/openai-compatible",
                "base_url":format!("{root}/v1"),"models":[model],
            },
        }))
    }

    pub fn qwen(&self) -> Result<Value> {
        Ok(json!({"modelProviders":{"openai":[{
            "id":self.alias,"baseUrl":format!("{}/v1", self.server_root()?),
            "wireApi":"chat-completions",
            "generationConfig":{"contextWindowSize":self.context},
            "samplingParams":{"max_tokens":self.output},
        }]}}))
    }

    pub fn claude_env(&self) -> Result<Value> {
        Ok(json!({
            "ANTHROPIC_BASE_URL":self.server_root()?,"ANTHROPIC_AUTH_TOKEN":"local",
            "ANTHROPIC_MODEL":self.alias,"ANTHROPIC_DEFAULT_HAIKU_MODEL":self.alias,
            "CLAUDE_CODE_SUBAGENT_MODEL":self.alias,
            "CLAUDE_CODE_MAX_CONTEXT_TOKENS":self.context.to_string(),
            "CLAUDE_CODE_MAX_OUTPUT_TOKENS":self.output.to_string(),
            "ENABLE_TOOL_SEARCH":"false","CLAUDE_CODE_DISABLE_EXPERIMENTAL_BETAS":"1",
        }))
    }

    /// Use an explicit daemon root and preserve one revision across preview
    /// and apply. A lost response is never followed by a second write.
    pub async fn apply_opencode(&self, root: &Path, dry_run: bool) -> Result<SettingsSaveResponse> {
        let requested = self.opencode()?;
        if !root.is_absolute() {
            return Err(invalid(
                "profile application requires an explicit absolute --data-dir",
            ));
        }
        if !eliot_client::inherited_local_owner_context() {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "profile application requires the local Owner",
            ));
        }
        let directory = eliot_client::DataDir::open_existing(root)?;
        let root = directory.path();
        let read_request = SettingsReadRequest {
            sections: Some(vec![SettingsSection::Profiles]),
        };
        read_request.validate()?;
        let mut read: SettingsReadResponse =
            eliot_client::client_call_typed(root, "settings.read", &read_request).await?;
        read_request.validate_response(&read)?;
        if read.issues.iter().any(|issue| {
            issue.section.is_none() || issue.section == Some(SettingsSection::Profiles)
        }) {
            return Err(invalid("profiles settings are not editable"));
        }
        let profiles = read
            .sections
            .remove(&SettingsSection::Profiles)
            .ok_or_else(|| invalid("profiles settings are unavailable"))?;
        let profiles = replace_dedicated_profile(profiles, self, requested)?;
        let mut save = SettingsSaveRequest {
            expected_revision: read.revision,
            sections: [(SettingsSection::Profiles, profiles)].into(),
            dry_run: true,
            client: SettingsClientSource::Cli,
        };
        save.validate()?;
        let preview: SettingsSaveResponse =
            eliot_client::client_call_typed(root, "settings.save", &save).await?;
        save.validate_response(&preview)?;
        if dry_run || preview.changed_sections.is_empty() {
            return Ok(preview);
        }
        save.dry_run = false;
        let reply: SettingsSaveResponse =
            eliot_client::client_call_typed(root, "settings.save", &save).await?;
        save.validate_response(&reply).map_err(|_| {
            Error::new(
                ErrorCode::Unknown,
                "settings write reply is inconsistent; read settings before retrying",
            )
        })?;
        Ok(reply)
    }
}

fn replace_dedicated_profile(
    mut profiles: Value,
    spec: &ProfileSpec<'_>,
    requested: Value,
) -> Result<Value> {
    if profiles.to_string().contains(REDACTION_MARKER) {
        return Err(invalid(
            "profiles contain redacted values; use the full settings editor",
        ));
    }
    let map = profiles
        .as_object_mut()
        .ok_or_else(|| invalid("profiles settings are not an object"))?;
    if let Some(existing) = map.get(spec.profile_name)
        && (existing.get("harness").and_then(Value::as_str) != Some("opencode")
            || existing
                .pointer("/local_provider/id")
                .and_then(Value::as_str)
                != Some(spec.provider_id))
    {
        return Err(Error::new(
            ErrorCode::Conflict,
            "profile name is already used by another route; choose a dedicated profile",
        ));
    }
    map.insert(spec.profile_name.to_owned(), requested);
    Ok(profiles)
}
