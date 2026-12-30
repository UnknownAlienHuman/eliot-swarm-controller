use eliot_core::canonical_json_sha256;
use serde_json::{Map, Value, json};
use std::path::Path;

/// Codex trusts a session override by its native key and canonical handler hash.
pub(crate) fn stop_hook(executable: &Path, data_dir: &Path) -> Option<Value> {
    let settings = crate::settings::load_or_defaults();
    let hooks_settings = &settings.hooks;
    if cfg!(windows)
        && !hooks_settings
            .powershell_candidates
            .iter()
            .any(|path| Path::new(path).is_file())
    {
        return None;
    }
    let exe = executable.to_str()?;
    let dir = data_dir.to_str()?;
    if [exe, dir]
        .iter()
        .any(|s| s.contains(['\'', '\u{2018}', '\u{2019}', '\u{201A}', '\u{201B}']))
    {
        return None;
    }
    let (invoke, source) = if cfg!(windows) {
        (
            hooks_settings.invoke_windows.as_str(),
            hooks_settings.source.as_str(),
        )
    } else {
        (
            hooks_settings.invoke_unix.as_str(),
            hooks_settings.source_unix.as_str(),
        )
    };
    let command = format!(
        "{invoke}'{exe}' {} '{dir}' {}",
        settings.agent_mcp.data_dir_flag, hooks_settings.stop_hook_command_suffix
    );
    let handler = json!({"type":hooks_settings.hook_type,"command":command,"timeout":hooks_settings.timeout_secs,"async":false});
    let stop = &hooks_settings.stop_event;
    let post_tool_use = &hooks_settings.post_tool_use_event;
    let mut hooks = Map::new();
    hooks.insert(stop[0].clone(), json!([{"hooks":[handler]}]));
    hooks.insert(
        post_tool_use[0].clone(),
        json!([{"matcher":post_tool_use[1], "hooks":[handler]}]),
    );
    let mut hooks = Value::Object(hooks);
    for (name, key) in [
        (stop[0].as_str(), stop[2].as_str()),
        (post_tool_use[0].as_str(), post_tool_use[2].as_str()),
    ] {
        let mut identity = hooks[name][0].clone();
        identity["event_name"] = json!(key);
        let digest = canonical_json_sha256(&identity).ok()?;
        let hash = digest
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<String>();
        hooks["state"][format!("{source}:{key}:0:0")] =
            json!({"trusted_hash":format!("sha256:{hash}")});
    }
    Some(hooks)
}
