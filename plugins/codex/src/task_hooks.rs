use eliot_core::canonical_json_sha256;
use serde_json::{Value, json};
use std::path::Path;

/// Codex trusts a session override by its native key and canonical handler hash.
pub(crate) fn stop_hook(executable: &Path, data_dir: &Path) -> Option<Value> {
    if cfg!(windows)
        && ![
            r"C:\Program Files\PowerShell\7\pwsh.exe",
            r"C:\Windows\System32\WindowsPowerShell\v1.0\powershell.exe",
        ]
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
        ("& ", r"C:\<session-flags>\config.toml")
    } else {
        ("", "/<session-flags>/config.toml")
    };
    let command = format!("{invoke}'{exe}' --data-dir '{dir}' plugin codex-stop-hook");
    let handler = json!({"type":"command","command":command,"timeout":2,"async":false});
    let mut hooks = json!({
        "Stop":[{"hooks":[handler]}],
        "PostToolUse":[{"matcher":"^Bash$", "hooks":[handler]}],
    });
    for (name, key) in [("Stop", "stop"), ("PostToolUse", "post_tool_use")] {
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
