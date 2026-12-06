//! Store-owned FIFO dispatch for commands whose effect is a local event.
use super::StoreLock;
use crate::{bus::Bus, common::now_ms};
use eliot_core::{Error, ErrorCode, Event};
use eliot_plugin::sync::LockExt;
use eliot_store::{GroupedUserEventOutcome, MAX_DISPATCH_GROUP, UserEventDispatch};
use std::{
    collections::{HashMap, HashSet, VecDeque},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU8, Ordering},
    },
};
use tokio::sync::{Mutex as AsyncMutex, oneshot};

pub(crate) struct UserEventDispatchContext {
    pub mode: Arc<AtomicU8>,
    pub force_mode: u8,
    pub secrets: Arc<Mutex<HashSet<String>>>,
    pub bus: Bus,
    pub unknown_commands: Arc<Mutex<HashSet<String>>>,
    pub unknown_causes: Arc<Mutex<HashMap<String, String>>>,
}

impl UserEventDispatchContext {
    fn publish(&self, events: &[Event]) {
        self.bus.publish(events);
        crate::bus::note_unknown_commands(events, &self.unknown_commands, &self.unknown_causes);
    }
}

/// One live waiter leads each group, so shutdown has no worker to join.
/// Admission through the same writer limits the rate of new arrivals.
#[derive(Default)]
pub(super) struct UserEventQueue {
    pending: Mutex<VecDeque<PendingDispatch>>,
    flush: AsyncMutex<()>,
}

struct PendingDispatch {
    id: String,
    reply: oneshot::Sender<UserEventDispatchReceipt>,
}

pub(crate) struct UserEventDispatchReceipt {
    pub outcome: GroupedUserEventOutcome,
    pub write_faulted: bool,
}

impl StoreLock {
    /// A contention hint. A race between this check and dispatch can
    /// still take either valid path.
    pub(crate) fn user_event_dispatch_idle(&self) -> bool {
        let pending = self.user_events.pending.lock_recover();
        pending.is_empty() && self.user_events.flush.try_lock().is_ok() && self.try_lock().is_ok()
    }

    pub(crate) async fn dispatch_queued_user_event(
        &self,
        id: String,
        context: UserEventDispatchContext,
    ) -> Option<UserEventDispatchReceipt> {
        let (reply, mut received) = oneshot::channel();
        {
            let mut pending = self.user_events.pending.lock_recover();
            pending.retain(|write| !write.reply.is_closed());
            pending.push_back(PendingDispatch { id, reply });
        }
        loop {
            // A cancelled leader leaves the FIFO intact while waiting for
            // the writer. The next live waiter can take over.
            let _flush = tokio::select! {
                biased;
                receipt = &mut received => return receipt.ok(),
                guard = self.user_events.flush.lock() => guard,
            };
            self.flush_user_event_dispatch(&context).await;
        }
    }

    async fn flush_user_event_dispatch(&self, context: &UserEventDispatchContext) {
        let mut store = self.lock_for_group().await;
        let batch: Vec<_> = {
            let mut pending = self.user_events.pending.lock_recover();
            let count = pending.len().min(MAX_DISPATCH_GROUP);
            pending.drain(..count).collect()
        };
        if batch.is_empty() {
            return;
        }
        let outcomes = if context.mode.load(Ordering::SeqCst) == context.force_mode {
            batch
                .iter()
                .map(|_| GroupedUserEventOutcome {
                    dispatch: Err(Error::new(
                        ErrorCode::BadState,
                        "force shutdown prevents local event dispatch",
                    )),
                    effect: None,
                })
                .collect()
        } else {
            let ids: Vec<_> = batch.iter().map(|item| item.id.clone()).collect();
            store.dispatch_user_event_group(
                &ids,
                |data| crate::redaction::redact_registered_outcome(data, &context.secrets),
                now_ms(),
            )
        };
        // Publish after COMMIT, in dispatch/effect order, before another
        // writer can publish a later sequence.
        for outcome in &outcomes {
            if let Ok(change) = &outcome.dispatch {
                context.publish(&change.events);
                if let Some(Ok(UserEventDispatch::Applied(events))) = &outcome.effect
                    && !events.is_empty()
                {
                    context.publish(events);
                }
            }
        }
        let write_faulted = store.is_write_faulted();
        drop(store);
        for (item, outcome) in batch.into_iter().zip(outcomes) {
            let _ = item.reply.send(UserEventDispatchReceipt {
                outcome,
                write_faulted,
            });
        }
    }
}
