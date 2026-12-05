//! Observations from the bounded, continue-only Task hooks on Codex app-server.
//!
//! App-server owns the command deadline and the native reply. Its authenticated
//! child transport carries completed-hook metadata to the Task Runtime.

use std::time::Duration;

use eliot_core::canonical_json_sha256;
use serde_json::{Map, Value, json};
use tokio::time::Instant;

use crate::native::NativeClient;

const SOURCE: &str = r"C:\<session-flags>\config.toml";
const COMMAND: &str = "exit 0";
const TIMEOUT_SECS: u64 = 2;
const MAX_OBSERVATIONS: usize = 16;

struct Hook {
    config_name: &'static str,
    event_name: &'static str,
    key_event: &'static str,
    run_event: &'static str,
    hash: &'static str,
}

// hashes and keys come from native hooks/list on the tagged Windows build.
// Trust only these fixed declarations. See the tag's hook_hash and hook_key.
const HOOKS: [Hook; 2] = [
    Hook {
        config_name: "Stop",
        event_name: "stop",
        key_event: "stop",
        run_event: "stop",
        hash: "sha256:e4c87bd00ce738f9ad5438a1fe6b3311e72dd1c86bd81d786cb6b01ef0f7a91d",
    },
    Hook {
        config_name: "PostCompact",
        event_name: "postCompact",
        key_event: "post_compact",
        run_event: "post-compact",
        hash: "sha256:5e1a294627ded5dc5934e72355a7ded953597c0e4abf2b2435f049a80ac3dd98",
    },
];

impl Hook {
    fn key(&self) -> String {
        format!("{SOURCE}:{}:0:0", self.key_event)
    }

    fn run_id(&self, display_order: i64) -> String {
        format!("{}:{display_order}:{SOURCE}", self.run_event)
    }
}

pub(crate) fn configure(request: &mut Value) {
    let mut hooks = Map::new();
    let mut state = Map::new();
    for hook in &HOOKS {
        hooks.insert(
            hook.config_name.to_owned(),
            json!([{"hooks": [{"type": "command", "command": COMMAND, "timeout": TIMEOUT_SECS}]}]),
        );
        state.insert(hook.key(), json!({"trusted_hash": hook.hash}));
    }
    hooks.insert("state".to_owned(), Value::Object(state));
    request["config"]["hooks"] = Value::Object(hooks);
}

pub(crate) struct TaskHooks {
    handlers: [Option<HandlerBinding>; HOOKS.len()],
    config_digest: Option<[u8; 32]>,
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
    pub(crate) async fn read(client: &NativeClient, thread_id: &str) -> Self {
        let mut result = Self {
            handlers: [const { None }; HOOKS.len()],
            config_digest: None,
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
                && hook["command"] == COMMAND
                && hook["enabled"] == true
                && hook["async"] == false
                && hook["matcher"].is_null()
                && hook["trustStatus"] == "trusted"
                && hook["currentHash"] == expected.hash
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
            result.config_digest = effective_configuration_digest();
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
        // App-server lifecycle notifications carry a handler ID. The native
        // command continues without asking Store for a per-invocation decision.
        json!({
            "events": results,
            "configuration_digest": self.config_digest.filter(|_| self.observation_enabled),
            "stop_decision": "unqualified_invocation_identity",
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

fn effective_configuration_digest() -> Option<[u8; 32]> {
    let declarations: Vec<_> = HOOKS
        .iter()
        .map(|hook| {
            json!({
                "config_name": hook.config_name,
                "event_name": hook.event_name,
                "key_event": hook.key_event,
                "source": "sessionFlags",
                "source_path": SOURCE,
                "handler_type": "command",
                "command": COMMAND,
                "enabled": true,
                "async": false,
                "matcher": Value::Null,
                "timeout_sec": TIMEOUT_SECS,
                "trusted_hash": hook.hash,
            })
        })
        .collect();
    canonical_json_sha256(&json!({"managed_hooks": declarations})).ok()
}
