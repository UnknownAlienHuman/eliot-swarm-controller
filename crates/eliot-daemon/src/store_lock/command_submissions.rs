//! Writer operation for a ready FIFO of command admissions.
use super::StoreLock;
use crate::{bus::Bus, common::now_ms};
use eliot_core::{Error, ErrorCode, Result, SubmitCommand, api::OwnerInboxItemRef};
use eliot_plugin::sync::LockExt;
use eliot_store::Admission;
use serde_json::Value;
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

/// Run every check that precedes the admission transaction: retained
/// readback, owner binding, the shutdown gate, and the
/// answer-target read. Single and grouped admission share it so both
/// refuse the same submissions before any COMMIT.
pub(crate) fn preflight_command_submission(
    store: &eliot_store::Store,
    principal: &str,
    request: &SubmitCommand,
    remote: Option<&eliot_core::RemoteCallContext>,
    mode: &AtomicU8,
    owner_decision: Option<&OwnerDecisionBinding>,
) -> Result<Option<Admission>> {
    if let Some(admission) = store.replay_command_submission(principal, request, remote)? {
        return Ok(Some(admission));
    }
    if let Some(binding) = owner_decision {
        binding.check(store)?;
    }
    check_command_admission_mode(mode, &request.verb)?;
    if request.verb == "answer" {
        validate_answer_request(store, request)?;
    }
    Ok(None)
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

fn validate_answer_request(store: &eliot_store::Store, request: &SubmitCommand) -> Result<()> {
    if store.get_command(&request.id)?.is_some() {
        // Store enforces the retained principal/payload binding on this retry.
        return Ok(());
    }
    let Some(target) = request.target.as_deref() else {
        return Ok(());
    };
    let agent = match store.get_agent(target) {
        Ok(Some(agent)) => agent,
        Ok(None) => return Ok(()),
        Err(error) if matches!(error.code.as_str(), "invalid" | "not_found") => return Ok(()),
        Err(_) => {
            return Err(Error::new(
                ErrorCode::Unavailable,
                "pending request details are unavailable before answer admission",
            ));
        }
    };
    if request
        .expected_generation
        .is_some_and(|expected| expected != agent.generation)
    {
        return Ok(());
    }
    let pending = match request.request_id.as_deref() {
        Some(request_id) => agent
            .pending
            .iter()
            .find(|pending| pending.id == request_id)
            .cloned(),
        None if agent.pending.len() == 1 => agent.pending.first().cloned(),
        None => None,
    };
    let Some(pending) = pending else {
        return Ok(());
    };
    if request
        .expected_turn_id
        .as_deref()
        .is_some_and(|turn_id| turn_id != pending.turn_id)
    {
        return Ok(());
    }
    if contains_secret_question(&pending.details) {
        return Err(Error::new(
            ErrorCode::Unsupported,
            "secret native request answers are not supported",
        ));
    }
    Ok(())
}

fn contains_secret_question(value: &Value) -> bool {
    match value {
        Value::Array(items) => items.iter().any(contains_secret_question),
        Value::Object(object) => {
            object.get("is_secret").and_then(Value::as_bool) == Some(true)
                || object.get("isSecret").and_then(Value::as_bool) == Some(true)
                || object.values().any(contains_secret_question)
        }
        _ => false,
    }
}

impl StoreLock {
    /// Drain one ready FIFO of command submissions into a single COMMIT.
    /// Call with the queue flush held; every outcome is delivered to its own
    /// caller only. Preflight refusals keep their own error, retained retries
    /// keep their retained admission, and an unconfirmed COMMIT resolves every
    /// item by its original id through the caller's existing readback.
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
        // Preflight every item on the same snapshot, mirroring the single
        // admission order: retained readback first, then the shared checks.
        let mut replies: Vec<Option<Result<CommandSubmitReceipt>>> =
            Vec::with_capacity(batch.len());
        let mut admittable = Vec::with_capacity(batch.len());
        for pending in &batch {
            let writer_wait = pending
                .queued_at
                .map_or(std::time::Duration::ZERO, |queued| {
                    acquired_at.saturating_duration_since(queued)
                });
            match store.read().and_then(|s| {
                preflight_command_submission(
                    s,
                    &pending.item.principal,
                    pending.item.submission.request(),
                    pending.item.remote.as_ref(),
                    &context.mode,
                    pending.owner_decision.as_ref(),
                )
            }) {
                Ok(Some(admission)) => {
                    replies.push(Some(Ok(CommandSubmitReceipt {
                        admission,
                        commit: None,
                        writer_wait,
                    })));
                    admittable.push(false);
                }
                Ok(None) => {
                    replies.push(None);
                    admittable.push(true);
                }
                Err(error) => {
                    replies.push(Some(Err(error)));
                    admittable.push(false);
                }
            }
        }
        let mut group = Vec::new();
        let mut positions = Vec::new();
        let mut senders = Vec::with_capacity(batch.len());
        let mut queued = Vec::with_capacity(batch.len());
        for (position, pending) in batch.into_iter().enumerate() {
            queued.push(pending.queued_at);
            senders.push(pending.reply);
            if admittable[position] {
                positions.push(position);
                group.push(pending.item);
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
