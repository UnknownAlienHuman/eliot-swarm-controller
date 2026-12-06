//! Managed Task hooks on Codex app-server and their lifecycle observations.
//!
//! App-server owns the command deadline and applies each command's reply to
//! that one execution. The Stop command is the Swarm hook command, which asks
//! the Store for a bounded decision; PostCompact stays a continue-only command.
//! The authenticated child transport carries completed-hook metadata to the
//! Task Runtime.

use std::time::Duration;

use eliot_core::{api::TaskHookSurface, canonical_json_sha256};
use serde_json::{Map, Value, json};
use tokio::time::Instant;

use crate::native::NativeClient;

const SOURCE: &str = r"C:\<session-flags>\config.toml";
const CONTINUE_COMMAND: &str = "exit 0";
const TIMEOUT_SECS: u64 = 2;
const MAX_OBSERVATIONS: usize = 16;

struct Hook {
    config_name: &'static str,
    event_name: &'static str,
    key_event: &'static str,
    run_event: &'static str,
}

// Keys come from native hooks/list on the tagged Windows build. Trust only
// these declarations; their hashes follow the tag's hook_hash.
const HOOKS: [Hook; 2] = [
    Hook {
        config_name: "Stop",
        event_name: "stop",
        key_event: "stop",
        run_event: "stop",
    },
    Hook {
        config_name: "PostCompact",
        event_name: "postCompact",
        key_event: "post_compact",
        run_event: "post-compact",
    },
];

/// One managed command declaration and the trust hash Codex computes for it.
struct Declaration {
    command: String,
    hash: String,
}

pub(crate) struct HookConfig {
    declarations: [Declaration; HOOKS.len()],
    digest: Option<[u8; 32]>,
}

/// Codex finds these PowerShell executables without PATH. Either one makes
/// its Windows turn shell PowerShell; without both it may fall back to cmd.exe.
/// [detection](https://github.com/openai/codex/blob/rust-v0.174.0/codex-rs/shell-command/src/shell_detect.rs#L264-L292),
/// [fallback](https://github.com/openai/codex/blob/rust-v0.174.0/codex-rs/shell-command/src/shell_detect.rs#L328-L338)
const POWERSHELL_PATHS: [&str; 2] = [
    r"C:\Program Files\PowerShell\7\pwsh.exe",
    r"C:\Windows\System32\WindowsPowerShell\v1.0\powershell.exe",
];

/// The Stop command runs this Swarm executable's hook entry point. Codex runs
/// a command hook through the turn shell, which on Windows is PowerShell
/// `-NoProfile -Command` when its detection finds one, so the path is a
/// literal behind the call operator: `& '<swarm>' plugin codex-stop-hook`.
/// Any other shell, or a path PowerShell cannot quote as a literal, leaves
/// the declaration continue-only.
/// [shell](https://github.com/openai/codex/blob/rust-v0.174.0/codex-rs/core/src/session/mod.rs#L6574-L6582),
/// [PowerShell on Windows](https://github.com/openai/codex/blob/rust-v0.174.0/codex-rs/shell-command/src/shell_detect.rs#L363-L366)
fn stop_command() -> String {
    let powershell = cfg!(windows)
        && POWERSHELL_PATHS
            .iter()
            .any(|path| std::path::Path::new(path).is_file());
    std::env::current_exe()
        .ok()
        .filter(|_| powershell)
        .and_then(|path| path.to_str().map(str::to_owned))
        .filter(|path| !path.contains(['\'', '\u{2018}', '\u{2019}', '\u{201A}', '\u{201B}']))
        .map_or_else(
            || CONTINUE_COMMAND.to_owned(),
            |path| format!("& '{path}' plugin codex-stop-hook"),
        )
}

/// Codex 0.174.0 hashes the normalized group, keys sorted and compact:
/// `{"event_name":..,"hooks":[{"async":false,"command":..,"timeout":..,"type":"command"}]}`.
/// [hook_hash](https://github.com/openai/codex/blob/rust-v0.174.0/codex-rs/hooks/src/engine/discovery.rs#L1053-L1070)
fn hook_hash(key_event: &str, command: &str) -> String {
    use std::fmt::Write as _;
    let group = json!({
        "event_name": key_event,
        "hooks": [{"async": false, "command": command, "timeout": TIMEOUT_SECS, "type": "command"}],
    });
    let mut hash = String::from("sha256:");
    for byte in canonical_json_sha256(&group).unwrap_or_default() {
        let _ = write!(hash, "{byte:02x}");
    }
    hash
}

impl Hook {
    fn key(&self) -> String {
        format!("{SOURCE}:{}:0:0", self.key_event)
    }

    fn run_id(&self, display_order: i64) -> String {
        format!("{}:{display_order}:{SOURCE}", self.run_event)
    }
}

impl HookConfig {
    fn new(stop: String) -> Self {
        let declare = |hook: &Hook, command: String| Declaration {
            hash: hook_hash(hook.key_event, &command),
            command,
        };
        let declarations = [
            declare(&HOOKS[0], stop),
            declare(&HOOKS[1], CONTINUE_COMMAND.to_owned()),
        ];
        Self {
            digest: effective_configuration_digest(&declarations),
            declarations,
        }
    }

    pub(crate) fn candidate() -> Self {
        Self::new(stop_command())
    }

    pub(crate) fn for_route(
        surface: Option<TaskHookSurface>,
        expected: Option<[u8; 32]>,
    ) -> Option<Self> {
        let continue_only = || Self::new(CONTINUE_COMMAND.to_owned());
        match surface? {
            TaskHookSurface::CodexAppServer0172 | TaskHookSurface::CodexAppServer0173 => {
                Some(continue_only())
            }
            TaskHookSurface::CodexAppServer0174 => {
                let expected = Some(expected?);
                let candidate = Self::candidate();
                if candidate.digest == expected {
                    Some(candidate)
                } else {
                    let legacy = continue_only();
                    (legacy.digest == expected).then_some(legacy)
                }
            }
        }
    }

    pub(crate) fn can_block(&self) -> bool {
        self.declarations[0].command != CONTINUE_COMMAND
    }

    pub(crate) fn configure(&self, request: &mut Value) {
        let mut hooks = Map::new();
        let mut state = Map::new();
        for (hook, declared) in HOOKS.iter().zip(&self.declarations) {
            hooks.insert(
                hook.config_name.to_owned(),
                json!([{"hooks": [{"type": "command", "command": declared.command, "timeout": TIMEOUT_SECS}]}]),
            );
            state.insert(hook.key(), json!({"trusted_hash": declared.hash}));
        }
        hooks.insert("state".to_owned(), Value::Object(state));
        request["config"]["hooks"] = Value::Object(hooks);
    }
}

pub(crate) struct TaskHooks {
    handlers: [Option<HandlerBinding>; HOOKS.len()],
    config_digest: Option<[u8; 32]>,
    blocking: bool,
    observation_enabled: bool,
    observations: Vec<Observation>,
    compacted: bool,
    incomplete: bool,
}

struct HandlerBinding {
    display_order: i64,
    run_id: String,
}

struct Observation {
    event: usize,
    turn: String,
    summary: [u8; 32],
    status: &'static str,
}

impl TaskHooks {
    pub(crate) async fn read(client: &NativeClient, thread_id: &str, config: &HookConfig) -> Self {
        let mut result = Self {
            handlers: [const { None }; HOOKS.len()],
            config_digest: None,
            blocking: config.can_block(),
            observation_enabled: true,
            observations: Vec::new(),
            compacted: false,
            incomplete: false,
        };
        let Ok(response) = client
            .call(
                "hooks/list",
                json!({"threadId": thread_id}),
                Instant::now() + Duration::from_secs(TIMEOUT_SECS),
            )
            .await
        else {
            return result;
        };
        let Some(data) = response["data"].as_array() else {
            return result;
        };
        let declared = &config.declarations;
        for (index, expected) in HOOKS.iter().enumerate() {
            let key = expected.key();
            let mut entries = data
                .iter()
                .filter_map(|entry| entry["hooks"].as_array())
                .flatten()
                .filter(|hook| hook["key"] == key);
            if let Some(hook) = entries.next()
                && entries.next().is_none()
                && hook["eventName"] == expected.event_name
                && hook["source"] == "sessionFlags"
                && hook["sourcePath"] == SOURCE
                && hook["handlerType"] == "command"
                && hook["command"] == declared[index].command.as_str()
                && hook["enabled"] == true
                && hook["async"] == false
                && hook["matcher"].is_null()
                && hook["trustStatus"] == "trusted"
                && hook["currentHash"] == declared[index].hash.as_str()
                && hook["timeoutSec"].as_u64() == Some(TIMEOUT_SECS)
                && let Some(display_order) = hook["displayOrder"].as_i64()
            {
                result.handlers[index] = Some(HandlerBinding {
                    display_order,
                    run_id: expected.run_id(display_order),
                });
            }
        }
        if result.handlers.iter().all(Option::is_some) {
            result.config_digest = config.digest;
        }
        result
    }

    /// Returns a stable proof of the managed declarations that hooks/list
    /// verified as effective for this thread. Native display order is omitted
    /// because it can change independently of the configured declaration.
    pub(crate) fn configuration_digest(&self) -> Option<[u8; 32]> {
        self.config_digest
    }

    /// Keep observations enabled only when this session's verified hooks match
    /// the configuration qualified by the Runtime.
    pub(crate) fn restrict_to_config(&mut self, expected: [u8; 32]) {
        self.observation_enabled &= self.config_digest == Some(expected);
    }

    pub(crate) fn observe(&mut self, params: &Value, thread_id: &str, bound_turn: Option<&str>) {
        if !self.observation_enabled {
            return;
        }
        if params["threadId"] != thread_id {
            return;
        }
        let Some(turn) = params["turnId"].as_str().filter(|turn| {
            !turn.is_empty() && turn.len() <= 128 && bound_turn.is_none_or(|id| id == *turn)
        }) else {
            return;
        };
        let run = &params["run"];
        if run["source"] != "sessionFlags"
            || run["sourcePath"] != SOURCE
            || run["handlerType"] != "command"
            || run["executionMode"] != "sync"
            || run["scope"] != "turn"
        {
            return;
        }
        let Some(event) = HOOKS.iter().enumerate().position(|(index, hook)| {
            run["eventName"] == hook.event_name
                && self.handlers[index].as_ref().is_some_and(|handler| {
                    run["displayOrder"].as_i64() == Some(handler.display_order)
                        && run["id"] == handler.run_id
                })
        }) else {
            return;
        };
        if run["startedAt"].as_i64().is_none_or(|at| at < 0) {
            return;
        }
        if self.observations.len() == MAX_OBSERVATIONS {
            self.incomplete = true;
            return;
        }
        let Ok(summary) = canonical_json_sha256(run) else {
            self.incomplete = true;
            return;
        };
        // The handler ID repeats and native timestamps have second precision.
        // Equal summaries leave the invocation count ambiguous, while a
        // different summary can still supply an observation for this turn.
        if self
            .observations
            .iter()
            .any(|prior| prior.event == event && prior.turn == turn && prior.summary == summary)
        {
            self.incomplete = true;
            return;
        }
        let status = match run["status"].as_str() {
            Some("completed") => "continued",
            Some("blocked") => "blocked",
            Some("failed") if timed_out(run) => "timed_out",
            _ => "failed",
        };
        self.observations.push(Observation {
            event,
            turn: turn.to_owned(),
            summary,
            status,
        });
    }

    pub(crate) fn compacted(&mut self) {
        self.compacted = true;
    }

    pub(crate) fn finish_turn(&mut self, turn_id: &str, completed: bool) -> Value {
        let results: Map<_, _> = HOOKS
            .iter()
            .enumerate()
            .map(|(index, hook)| {
                let callbacks: Vec<_> = self
                    .observations
                    .iter()
                    .filter(|prior| prior.event == index && prior.turn == turn_id)
                    .map(|prior| prior.status)
                    .collect();
                let expected = if hook.event_name == "stop" {
                    completed
                } else {
                    self.compacted
                };
                let status = if !self.observation_enabled || self.handlers[index].is_none() {
                    "unqualified"
                } else if !callbacks.is_empty() {
                    "observed"
                } else if expected {
                    "not_observed"
                } else {
                    "not_expected"
                };
                (
                    hook.event_name.to_owned(),
                    json!({"status": status, "callbacks": callbacks}),
                )
            })
            .collect();
        self.observations.clear();
        self.compacted = false;
        // Lifecycle notifications carry only a handler ID. The Stop command
        // asks Store for its decision under an invocation ID it mints itself.
        json!({
            "events": results,
            "configuration_digest": self.config_digest.filter(|_| self.observation_enabled),
            "stop_decision": if self.blocking { "swarm_hook_command" } else { "unqualified_invocation_identity" },
            "incomplete": std::mem::take(&mut self.incomplete)
        })
    }
}

fn timed_out(run: &Value) -> bool {
    let timeout = format!("hook timed out after {TIMEOUT_SECS}s");
    run["entries"].as_array().is_some_and(|entries| {
        entries
            .iter()
            .any(|entry| entry["kind"] == "error" && entry["text"] == timeout)
    })
}

fn effective_configuration_digest(declarations: &[Declaration; HOOKS.len()]) -> Option<[u8; 32]> {
    let declarations: Vec<_> = HOOKS
        .iter()
        .zip(declarations)
        .map(|(hook, declared)| {
            json!({
                "config_name": hook.config_name,
                "event_name": hook.event_name,
                "key_event": hook.key_event,
                "source": "sessionFlags",
                "source_path": SOURCE,
                "handler_type": "command",
                "command": declared.command,
                "enabled": true,
                "async": false,
                "matcher": Value::Null,
                "timeout_sec": TIMEOUT_SECS,
                "trusted_hash": declared.hash,
            })
        })
        .collect();
    canonical_json_sha256(&json!({"managed_hooks": declarations})).ok()
}
