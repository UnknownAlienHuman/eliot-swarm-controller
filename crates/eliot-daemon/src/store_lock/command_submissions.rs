//! Writer operation for a ready FIFO of command admissions.
use super::StoreLock;
use crate::{bus::Bus, common::now_ms};
use eliot_core::{Error, ErrorCode, Result, api::OwnerInboxItemRef};
use eliot_plugin::sync::LockExt;
use eliot_store::Admission;
use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicU8, Ordering},
    },
};
use tokio::sync::{Mutex as AsyncMutex, oneshot};

pub(crate) const MODE_OPEN: u8 = 0;
pub(crate) const MODE_DRAIN: u8 = 1;
pub(crate) const MODE_FORCE: u8 = 2;

/// Only live RPCs own prepared inputs. The FIFO indexes them until the
/// writer takes a group, without holding payloads after cancellation.
#[derive(Default)]
pub(crate) struct CommandSubmissionQueue {
    ready: Mutex<ReadyCommands>,
    pub(crate) flush: AsyncMutex<()>,
}

type CommandSlot = Mutex<Option<PendingCommandSubmission>>;

#[derive(Default)]
struct ReadyCommands {
    next: u64,
    callers: BTreeMap<u64, Weak<CommandSlot>>,
}

pub(crate) struct CommandWaiter<'a> {
    queue: &'a CommandSubmissionQueue,
    ticket: u64,
    input: Arc<CommandSlot>,
}

impl Drop for CommandWaiter<'_> {
    fn drop(&mut self) {
        // A claimed input is already detached. Cancellation before claim
        // removes the ticket even when no other caller is left to lead.
        let cancelled = self.input.lock_recover().take();
        if cancelled.is_some() {
            self.queue.ready.lock_recover().callers.remove(&self.ticket);
        }
    }
}

impl CommandSubmissionQueue {
    pub(crate) fn try_immediate<'a>(
        &'a self,
        store: &'a StoreLock,
    ) -> Option<(super::StoreAdmission<'a>, tokio::sync::MutexGuard<'a, ()>)> {
        let flush = self.flush.try_lock().ok()?;
        let ready = self.ready.lock_recover();
        if ready.callers.is_empty() {
            Some((store.try_admission().ok()?, flush))
        } else {
            None
        }
    }

    pub(crate) fn register(&self, pending: PendingCommandSubmission) -> CommandWaiter<'_> {
        let input = Arc::new(Mutex::new(Some(pending)));
        let mut ready = self.ready.lock_recover();
        let ticket = ready.next;
        ready.next += 1;
        ready.callers.insert(ticket, Arc::downgrade(&input));
        CommandWaiter {
            queue: self,
            ticket,
            input,
        }
    }

    fn take_group(&self) -> Vec<PendingCommandSubmission> {
        let mut ready = self.ready.lock_recover();
        std::iter::from_fn(|| ready.callers.pop_first())
            .filter_map(|(_, input)| input.upgrade()?.lock_recover().take())
            .take(eliot_store::MAX_COMMAND_SUBMIT_GROUP)
            .collect()
    }
}

pub(crate) struct PendingCommandSubmission {
    pub(crate) item: eliot_store::CommandSubmitGroupItem,
    pub(crate) owner_decision: Option<OwnerDecisionBinding>,
    pub(crate) queued_at: Option<std::time::Instant>,
    pub(crate) reply: oneshot::Sender<Result<CommandSubmitReceipt>>,
}

pub(crate) struct CommandSubmitReceipt {
    pub(crate) admission: Admission,
    pub(crate) commit: Option<(std::time::Instant, std::time::Duration)>,
    pub(crate) writer_wait: std::time::Duration,
}

#[derive(Clone)]
pub(crate) struct OwnerDecisionBinding {
    pub(crate) item: OwnerInboxItemRef,
    pub(crate) action_id: String,
}

impl OwnerDecisionBinding {
    pub(crate) fn check(&self, store: &eliot_store::Store) -> Result<()> {
        store.check_owner_decision(&self.item, &self.action_id, now_ms())
    }
}

tokio::task_local! {
    pub(crate) static OWNER_DECISION: OwnerDecisionBinding;
}

/// An inbox choice adds a snapshot check fenced by the admission epoch.
/// Direct calls continue to use their normal admission rules.
pub(crate) fn check_binding(store: &eliot_store::Store) -> Result<()> {
    OWNER_DECISION
        .try_with(|binding| binding.check(store))
        .unwrap_or(Ok(()))
}

pub(crate) fn current_binding() -> Option<OwnerDecisionBinding> {
    OWNER_DECISION.try_with(Clone::clone).ok()
}

pub(crate) struct CommandBatchContext {
    pub(crate) mode: Arc<AtomicU8>,
    pub(crate) bus: Bus,
}

pub(crate) struct CommandSubmitDelivery {
    pub(crate) reply: oneshot::Sender<Result<CommandSubmitReceipt>>,
    pub(crate) outcome: Result<CommandSubmitReceipt>,
}

pub(crate) fn check_command_admission_mode(mode: &AtomicU8, verb: &str) -> Result<()> {
    let current = mode.load(Ordering::SeqCst);
    if current == MODE_FORCE {
        return Err(Error::new(
            ErrorCode::Unavailable,
            "daemon is shutting down",
        ));
    }
    if matches!(verb, "launch" | "resume" | "send" | "attach") && current != MODE_OPEN {
        return Err(Error::new(
            ErrorCode::Unavailable,
            "daemon is draining and rejects new launch, resume, send, or attach commands",
        ));
    }
    Ok(())
}

impl StoreLock {
    /// Drain the ready FIFO. Only daemon mode and the optional Inbox choice
    /// belong here; Store admits each command under its own savepoint.
    pub(crate) async fn flush_command_submissions(
        &self,
        queue: &CommandSubmissionQueue,
        context: CommandBatchContext,
    ) -> Vec<CommandSubmitDelivery> {
        // Group acquisition on behalf of the batch: outside the leader's
        // own timing scope, since every item reports its own wait.
        let mut store = self.group_admission().await;
        let acquired_at = std::time::Instant::now();
        let batch = queue.take_group();
        if batch.is_empty() {
            return Vec::new();
        }
        let mut replies = Vec::with_capacity(batch.len());
        let mut group = Vec::new();
        let mut positions = Vec::new();
        let mut senders = Vec::with_capacity(batch.len());
        let mut queued = Vec::with_capacity(batch.len());
        for (position, pending) in batch.into_iter().enumerate() {
            queued.push(pending.queued_at);
            senders.push(pending.reply);
            let allowed = check_command_admission_mode(
                &context.mode,
                &pending.item.submission.request().verb,
            )
            .and_then(|()| match pending.owner_decision {
                Some(binding) => binding.check(store.read()?),
                None => Ok(()),
            });
            match allowed {
                Ok(()) => {
                    positions.push(position);
                    group.push(pending.item);
                    replies.push(None);
                }
                Err(error) => replies.push(Some(Err(error))),
            }
        }
        if !group.is_empty() {
            let measured = positions.iter().any(|position| queued[*position].is_some());
            let submit = || store.write(|s, now| Ok(s.submit_command_group(group, now)));
            let (results, commit) = if measured {
                eliot_store::observe_commit(submit)
            } else {
                (submit(), None)
            };
            let results = results
                .unwrap_or_else(|error| positions.iter().map(|_| Err(error.clone())).collect());
            for (position, result) in positions.into_iter().zip(results) {
                replies[position] = Some(result.map(|admission| {
                    let commit = commit.filter(|_| queued[position].is_some() && admission.is_new);
                    CommandSubmitReceipt {
                        admission,
                        commit,
                        writer_wait: queued[position]
                            .map_or(std::time::Duration::ZERO, |queued_at| {
                                acquired_at.saturating_duration_since(queued_at)
                            }),
                    }
                }));
            }
        }
        // The flush gate orders publication against the next command batch
        // and the immediate path. Deliver individual outcomes afterwards.
        for reply in replies.iter().flatten() {
            if let Ok(receipt) = reply
                && !receipt.admission.events.is_empty()
            {
                context.bus.publish_commands(&receipt.admission.events);
            }
        }
        drop(store);
        senders
            .into_iter()
            .zip(replies)
            .map(|(reply, outcome)| CommandSubmitDelivery {
                reply,
                outcome: outcome.expect("every grouped submission has an outcome"),
            })
            .collect()
    }
}
