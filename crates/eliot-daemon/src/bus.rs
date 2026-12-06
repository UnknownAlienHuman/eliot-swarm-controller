//! In-process committed-event broadcast for L1 (`docs/spec/api.md`, `docs/spec/core.md`).
//!
//! The bus carries only Store-committed `eliot_core::Event` values in seq order.
//! The caller orders publication after COMMIT. Subscription replay and lag
//! accounting live in the router. No Store or I/O in this module.
use eliot_core::Event;
use eliot_plugin::sync::LockExt;
use serde_json::Value;
use std::{
    collections::{HashMap, HashSet},
    sync::Mutex,
};
use tokio::sync::broadcast;
/// Bounded live-event broadcast. Clone to share; receivers lag explicitly.
#[derive(Clone)]
pub struct Bus {
    events: broadcast::Sender<eliot_core::Event>,
    pub(crate) previews: crate::turn_preview::TurnPreviews,
}
impl Bus {
    /// Create a bounded broadcast channel. Capacity is forced nonzero.
    pub fn new(capacity: usize) -> Self {
        let capacity = capacity.max(1);
        let (sender, _) = broadcast::channel(capacity);
        Self {
            events: sender,
            previews: crate::turn_preview::TurnPreviews::new(),
        }
    }
    /// Register a live receiver. Daemon calls this before capturing high-water.
    pub fn subscribe(&self) -> broadcast::Receiver<eliot_core::Event> {
        self.events.subscribe()
    }
    /// Publish committed events in supplied seq order. Ignores zero-subscriber sends.
    pub fn publish(&self, events: &[eliot_core::Event]) {
        for event in events {
            self.previews.committed(event);
            let _ = self.events.send(event.clone());
        }
    }
}

pub(crate) fn note_unknown_commands(
    events: &[Event],
    unknown: &Mutex<HashSet<String>>,
    causes: &Mutex<HashMap<String, String>>,
) {
    let mut unknown = unknown.lock_recover();
    let mut causes = causes.lock_recover();
    for event in events {
        let Some(id) = event.data.get("command_id").and_then(Value::as_str) else {
            continue;
        };
        if event.kind == "command.unknown" {
            unknown.insert(id.to_owned());
        } else if matches!(
            event.kind.as_str(),
            "command.applied"
                | "command.failed"
                | "command.rejected"
                | "command.cancelled"
                | "command.resolved"
        ) {
            unknown.remove(id);
            causes.remove(id);
        }
    }
}
