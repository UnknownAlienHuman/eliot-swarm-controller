use std::time::Duration;

use eliot_core::canonical_json_sha256;
use serde_json::{Map, Value, json};
use tokio::time::Instant;

use crate::native::NativeClient;

const SOURCE: &str = r"C:\<session-flags>\config.toml";
const TIMEOUT: u64 = 2;
const CONTINUE: &str = "exit 0";
const EVENTS: [(&str, &str, &str); 2] = [
    ("Stop", "stop", "stop"),
    ("PostCompact", "postCompact", "post-compact"),
];

struct Declaration {
    command: String,
    hash: String,
}

pub(crate) struct HookConfig {
    declarations: [Declaration; 2],
}

fn stop_command() -> String {
    let powershell = cfg!(windows)
        && [
            r"C:\Program Files\PowerShell\7\pwsh.exe",
            r"C:\Windows\System32\WindowsPowerShell\v1.0\powershell.exe",
        ]
        .iter()
        .any(|path| std::path::Path::new(path).is_file());
    std::env::current_exe()
        .ok()
        .filter(|_| powershell)
        .and_then(|path| path.to_str().map(str::to_owned))
        .filter(|path| !path.contains(['\'', '\u{2018}', '\u{2019}', '\u{201A}', '\u{201B}']))
        .map_or_else(
            || CONTINUE.to_owned(),
            |path| format!("& '{path}' plugin codex-stop-hook"),
        )
}

fn hash(event: &str, command: &str) -> String {
    let value = json!({"event_name":event,"hooks":[{"async":false,"command":command,"timeout":TIMEOUT,"type":"command"}]});
    canonical_json_sha256(&value)
        .map(|bytes| {
            format!(
                "sha256:{}",
                bytes.iter().map(|b| format!("{b:02x}")).collect::<String>()
            )
        })
        .unwrap_or_default()
}

impl HookConfig {
    pub(crate) fn candidate() -> Self {
        let commands = [stop_command(), CONTINUE.to_owned()];
        Self {
            declarations: std::array::from_fn(|i| Declaration {
                hash: hash(EVENTS[i].2, &commands[i]),
                command: commands[i].clone(),
            }),
        }
    }
    pub(crate) fn can_block(&self) -> bool {
        self.declarations[0].command != CONTINUE
    }
    pub(crate) fn configure(&self, request: &mut Value) {
        let mut hooks = Map::new();
        let mut state = Map::new();
        for (i, (name, _, key)) in EVENTS.iter().enumerate() {
            let declaration = &self.declarations[i];
            hooks.insert((*name).to_owned(), json!([{"hooks":[{"type":"command","command":declaration.command,"timeout":TIMEOUT}]}]));
            state.insert(
                format!("{SOURCE}:{key}:0:0"),
                json!({"trusted_hash":declaration.hash}),
            );
        }
        hooks.insert("state".into(), Value::Object(state));
        request["config"]["hooks"] = Value::Object(hooks);
    }
}

pub(crate) struct TaskHooks {
    handlers: [Option<(i64, String)>; 2],
    blocking: bool,
    observed: [Vec<&'static str>; 2],
    compacted: bool,
}

impl TaskHooks {
    pub(crate) async fn read(client: &NativeClient, thread: &str, config: &HookConfig) -> Self {
        let mut result = Self {
            handlers: [None, None],
            blocking: config.can_block(),
            observed: Default::default(),
            compacted: false,
        };
        let Ok(response) = client
            .call(
                "hooks/list",
                json!({"threadId":thread}),
                Instant::now() + Duration::from_secs(TIMEOUT),
            )
            .await
        else {
            return result;
        };
        for hook in response["data"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|entry| entry["hooks"].as_array())
            .flatten()
        {
            for (i, (_, _, key)) in EVENTS.iter().enumerate() {
                if hook["key"] == format!("{SOURCE}:{key}:0:0")
                    && hook["enabled"] == true
                    && hook["trustStatus"] == "trusted"
                    && hook["currentHash"] == config.declarations[i].hash
                    && let Some(order) = hook["displayOrder"].as_i64()
                {
                    result.handlers[i] = Some((order, format!("{key}:{order}:{SOURCE}")));
                }
            }
        }
        result
    }

    pub(crate) fn observe(&mut self, params: &Value, turn: &str) {
        if params["turnId"] != turn {
            return;
        }
        let run = &params["run"];
        let Some((index, _)) = EVENTS.iter().enumerate().find(|(i, (_, event, _))| {
            run["eventName"] == *event
                && self.handlers[*i]
                    .as_ref()
                    .is_some_and(|(order, id)| run["displayOrder"] == *order && run["id"] == *id)
        }) else {
            return;
        };
        let status = match run["status"].as_str() {
            Some("completed") => "continued",
            Some("blocked") => "blocked",
            Some("failed")
                if run["entries"].as_array().is_some_and(|e| {
                    e.iter().any(|v| {
                        v["kind"] == "error"
                            && v["text"] == format!("hook timed out after {TIMEOUT}s")
                    })
                }) =>
            {
                "timed_out"
            }
            _ => "failed",
        };
        self.observed[index].push(status);
    }

    pub(crate) fn compacted(&mut self) {
        self.compacted = true;
    }

    pub(crate) fn finish_turn(&mut self, completed: bool) -> Value {
        let events: Map<_, _> = EVENTS
            .iter()
            .enumerate()
            .map(|(i, (_, name, _))| {
                let callbacks = std::mem::take(&mut self.observed[i]);
                let expected = if *name == "stop" {
                    completed
                } else {
                    self.compacted
                };
                let status = if self.handlers[i].is_none() {
                    "unqualified"
                } else if !callbacks.is_empty() {
                    "observed"
                } else if expected {
                    "not_observed"
                } else {
                    "not_expected"
                };
                (
                    (*name).to_owned(),
                    json!({"status":status,"callbacks":callbacks}),
                )
            })
            .collect();
        self.compacted = false;
        json!({"events":events,"stop_decision":if self.blocking {"swarm_hook_command"} else {"unqualified_invocation_identity"}})
    }
}
