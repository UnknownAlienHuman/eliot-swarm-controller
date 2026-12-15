//! In-process committed-event broadcast for L1 (`docs/spec/api.md`, `docs/spec/core.md`).
//!
//! The bus carries only Store-committed `eliot_core::Event` values in seq order.
//! The caller orders publication after COMMIT. Subscription replay and lag
//! accounting live in the router. No Store or I/O in this module.
use crate::turn_preview::TurnPreviews;
use eliot_core::{Command, CommandState, Event};
use eliot_plugin::sync::LockExt;
use serde_json::Value;
use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex},
};
use tokio::sync::broadcast;
/// Bounded live-event broadcast. Clone to share; receivers lag explicitly.
#[derive(Clone)]
pub struct Bus {
    inner: Arc<Publisher>,
    // Private post-commit hints for drains without a capacity event.
    pub(crate) reader_drained: broadcast::Sender<(String, i64)>,
}

struct Publisher {
    events: broadcast::Sender<Event>,
    previews: TurnPreviews,
    unknown: Mutex<HashSet<String>>,
    causes: Mutex<HashMap<String, String>>,
}

impl Bus {
    /// Create a bounded broadcast channel. Capacity is forced nonzero.
    pub fn new(capacity: usize) -> Self {
        let capacity = capacity.max(1);
        let (sender, _) = broadcast::channel(capacity);
        Self {
            reader_drained: broadcast::channel(capacity).0,
            inner: Arc::new(Publisher {
                events: sender,
                previews: TurnPreviews::new(),
                unknown: Mutex::default(),
                causes: Mutex::default(),
            }),
        }
    }
    /// Register a live receiver. Daemon calls this before capturing high-water.
    pub fn subscribe(&self) -> broadcast::Receiver<Event> {
        self.inner.events.subscribe()
    }

    pub(crate) fn previews(&self) -> &TurnPreviews {
        &self.inner.previews
    }
    /// Publish committed events in supplied seq order. Ignores zero-subscriber sends.
    pub fn publish(&self, events: &[eliot_core::Event]) {
        for event in events {
            self.inner.previews.committed(event);
            let _ = self.inner.events.send(event.clone());
        }
    }

    pub(crate) fn publish_commands(&self, events: &[Event]) {
        self.publish(events);
        self.note_command_events(events);
    }

    pub(crate) fn note_command_events(&self, events: &[Event]) {
        let mut unknown = self.inner.unknown.lock_recover();
        let mut causes = self.inner.causes.lock_recover();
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

    pub(crate) fn note_lost_commands(&self, events: &[Event]) {
        let mut unknown = self.inner.unknown.lock_recover();
        unknown.extend(
            events
                .iter()
                .filter(|event| event.kind == "command.unknown")
                .filter_map(|event| event.data.get("command_id").and_then(Value::as_str))
                .map(str::to_owned),
        );
    }

    /// Remember a durable Unknown observed during admission or readback.
    pub(crate) fn note_unknown_command(&self, command: &Command) {
        if command.state == CommandState::Unknown {
            self.inner.unknown.lock_recover().insert(command.id.clone());
        }
    }

    pub(crate) fn note_unknown_id(&self, id: &str, cause: &str) {
        let mut unknown = self.inner.unknown.lock_recover();
        let mut causes = self.inner.causes.lock_recover();
        unknown.insert(id.to_owned());
        causes.insert(id.to_owned(), cause.to_owned());
    }

    pub(crate) fn clear_unknown_id(&self, id: &str) {
        let mut unknown = self.inner.unknown.lock_recover();
        let mut causes = self.inner.causes.lock_recover();
        unknown.remove(id);
        causes.remove(id);
    }

    pub(crate) fn unknown_cause(&self, id: &str) -> Option<String> {
        self.inner.causes.lock_recover().get(id).cloned()
    }

    pub(crate) fn unknown_causes(&self) -> HashMap<String, String> {
        self.inner.causes.lock_recover().clone()
    }

    pub(crate) fn unknown_ids(&self) -> Vec<String> {
        let mut ids: Vec<_> = self.inner.unknown.lock_recover().iter().cloned().collect();
        ids.sort();
        ids
    }
}
