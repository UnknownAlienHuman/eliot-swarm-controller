use super::{Result, Server};
use eliot_client::client_call_typed;
use eliot_core::api::{
    REDACTION_MARKER, SettingsClientSource, SettingsReadRequest, SettingsReadResponse,
    SettingsSaveRequest, SettingsSection,
};
use serde_json::{Value, json};

impl Server {
    pub(super) async fn harness(&self, target: &str, apply: bool) -> Result<()> {
        let Self {
            cfg,
            url,
            alias,
            context,
            ..
        } = self;
        if alias.trim().is_empty() || *context == 0 || cfg.output_limit == 0 {
            return Err("provide alias, max-context and a positive output limit".into());
        }
        if apply && target != "opencode" {
            return Err("--apply requires opencode".into());
        }
        let base = format!("{url}/v1");
        let preview = match target {
            "claude" => json!({"env":{
                "ANTHROPIC_BASE_URL":url,"ANTHROPIC_AUTH_TOKEN":"local","ANTHROPIC_MODEL":alias,
                "ANTHROPIC_DEFAULT_HAIKU_MODEL":alias,"CLAUDE_CODE_SUBAGENT_MODEL":alias,
                "CLAUDE_CODE_MAX_CONTEXT_TOKENS":context.to_string(),
                "CLAUDE_CODE_MAX_OUTPUT_TOKENS":cfg.output_limit.to_string(),
                "ENABLE_TOOL_SEARCH":"false","CLAUDE_CODE_DISABLE_EXPERIMENTAL_BETAS":"1"
            }}),
            "qwen-code" => json!({"id":alias, "baseUrl":base, "wireApi":"chat-completions",
                "generationConfig":{"contextWindowSize":context},"samplingParams":{"max_tokens":cfg.output_limit}}),
            "opencode" => {
                let mut model =
                    json!({"id":alias,"context_limit":context,"output_limit":cfg.output_limit});
                if !cfg.efforts.is_empty() {
                    model["efforts"] = json!(cfg.efforts);
                }
                let profile = json!({"harness":"opencode","model":format!("{}/{alias}",cfg.backend),
                    "local_provider":{"id":cfg.backend,"package":"@ai-sdk/openai-compatible",
                    "base_url":base,"models":[model]}});
                if apply {
                    return self.apply(profile).await;
                }
                println!(
                    "{}",
                    toml::to_string_pretty(
                        &json!({"profiles":{(cfg.swarm_profile.clone()):profile}})
                    )?
                );
                return Ok(());
            }
            _ => return Err("expected opencode, claude or qwen-code".into()),
        };
        println!("{}", serde_json::to_string_pretty(&preview)?);
        Ok(())
    }

    async fn apply(&self, profile: Value) -> Result<()> {
        if eliot_client::inherited_non_owner_context() {
            return Err("profile apply requires the local owner".into());
        }
        let explicit = self
            .cfg
            .swarm_data_dir
            .as_deref()
            .filter(|p| p.is_absolute())
            .ok_or("apply requires an explicit absolute swarm_data_dir")?;
        let root = eliot_client::resolve_data_dir(Some(explicit))?;
        let section = SettingsSection::Profiles;
        let read = SettingsReadRequest {
            sections: Some(vec![section]),
        };
        let mut current: SettingsReadResponse =
            client_call_typed(&root, "settings.read", &read).await?;
        read.validate_response(&current)?;
        let mut profiles = current
            .sections
            .remove(&section)
            .ok_or("profiles unavailable")?;
        if !current.issues.is_empty() || profiles.to_string().contains(REDACTION_MARKER) {
            return Err("profiles are invalid or redacted, use the full settings editor".into());
        }
        profiles
            .as_object_mut()
            .ok_or("invalid profiles")?
            .insert(self.cfg.swarm_profile.clone(), profile);
        let save = SettingsSaveRequest {
            expected_revision: current.revision,
            sections: [(section, profiles)].into(),
            dry_run: false,
            client: SettingsClientSource::Cli,
        };
        save.validate()?;
        let response = client_call_typed(&root, "settings.save", &save).await?;
        save.validate_response(&response)?;
        println!(
            "{} profile {} in {}",
            if response.saved { "saved" } else { "unchanged" },
            self.cfg.swarm_profile,
            root.display()
        );
        Ok(())
    }
}
