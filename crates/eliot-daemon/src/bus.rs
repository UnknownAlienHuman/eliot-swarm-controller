//! In-process committed-event broadcast for L1 (`docs/spec/api.md`, `docs/spec/core.md`).
//!
//! The bus carries only Store-committed `eliot_core::Event` values in seq order.
//! The caller orders publication after COMMIT. Subscription replay and lag
//! accounting live in the router. No Store or I/O in this module.
use crate::turn_preview::TurnPreviews;
use eliot_core::Event;
use std::sync::Arc;
use tokio::sync::broadcast;
/// Bounded live-event broadcast. Clone to share; receivers lag explicitly.
#[derive(Clone)]
pub struct Bus {
    inner: Arc<Publisher>,
    // Private post-commit hints for drains without a capacity event.
    pub(crate) reader_drained: broadcast::Sender<(String, i64)>,
    pub(crate) task_exports: Arc<tokio::sync::Notify>,
}

struct Publisher {
    events: broadcast::Sender<Event>,
    previews: TurnPreviews,
}

impl Bus {
    /// Create a bounded broadcast channel. Capacity is forced nonzero.
    pub fn new(capacity: usize) -> Self {
        let capacity = capacity.max(1);
        let (sender, _) = broadcast::channel(capacity);
        Self {
            reader_drained: broadcast::channel(capacity).0,
            task_exports: Arc::default(),
            inner: Arc::new(Publisher {
                events: sender,
                previews: TurnPreviews::new(),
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
            if matches!(
                event.kind.as_str(),
                "task.created"
                    | "task.adopted"
                    | "task.adoption_pending"
                    | "task.edited"
                    | "task.plan_settled"
                    | "task.gate_approved"
                    | "task.integration_edit_applied"
                    | "task.integration_follow_up_created"
                    | "task.done"
                    | "task.step_merged"
                    | "task.step_empty_squash"
                    | "task.cancelled"
                    | "task.integration_cancel_applied"
            ) {
                self.task_exports.notify_one();
            }
            self.inner.previews.committed(event);
            let _ = self.inner.events.send(event.clone());
        }
    }

    pub(crate) fn publish_commands(&self, events: &[Event]) {
        self.publish(events);
    }
}
