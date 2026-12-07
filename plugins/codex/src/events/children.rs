//! Codex child-event registration, buffering and settlement.
//!
//! Parent turns own their facts; this module owns child-thread tracking,
//! usage attribution, frame buffering and gap settlement for child threads.
//! The shared runtime owns child registration and turn state.
use super::*;
use crate::native::types::ThreadReadback;
use eliot_core::{ErrorCode, api::TurnResolveStatus};
use eliot_plugin::native_child::ChildLifecycle;
/// Bound on tracked child threads, unconfirmed threads and in-flight spawns per
/// generation; overflow is a source gap.
pub(super) const MAX_CHILD_THREADS: usize = 256;
const MAX_EARLY_FRAMES_PER_CHILD: usize = 128;
const MAX_CHILD_BUFFER_BYTES: usize = 256 * 1024;

pub(super) enum UnavailableChild {
    Unresolved,
    Retired,
}

/// A bounded native observation completed outside the event actor.
pub(super) enum ChildReadback {
    OwnedLateItem {
        thread_id: String,
        site: &'static str,
        native_tag: String,
        terminal: bool,
        gap_reason: &'static str,
    },
    LateActivity(LateChildActivity),
    UnannouncedParents {
        owned: String,
        candidates: Vec<(String, String)>,
    },
    TurnModel {
        child: String,
        terminal: ChildTerminal,
        model: Option<String>,
    },
}

pub(super) struct ChildTerminal {
    turn_id: String,
    status: NativeTurnStatus,
    native_status: String,
    data: Value,
}

pub(super) struct LateChildActivity {
    sequence: u64,
    producer: String,
    turn: String,
    site: &'static str,
    activity: OwnedSubAgentActivity,
    terminal: bool,
    method: String,
    params: Value,
    bytes: usize,
}

struct OwnedSubAgentActivity {
    thread: String,
    kind: String,
    item_id: String,
}

pub(super) struct ChildState {
    binding: ChildBinding,
    writes_blocked: bool,
    gap_reported: bool,
    gap_number: u64,
    source_unknown: bool,
    batch_unknown: bool,
    failure: Option<String>,
    final_text: Option<String>,
    effective_model: Option<(String, String)>,
    lifecycle: ChildLifecycle,
    unclassified_seq: u64,
    warnings: warnings::Warnings,
    turn_usage: Option<TurnUsageSnapshots>,
    late_turn_usage: Option<(String, Option<TurnUsageSnapshots>)>,
    ready_committed: bool,
}

impl ChildState {
    fn new(binding: ChildBinding) -> Self {
        Self {
            binding,
            writes_blocked: false,
            gap_reported: false,
            gap_number: 0,
            source_unknown: false,
            batch_unknown: false,
            failure: None,
            final_text: None,
            effective_model: None,
            lifecycle: ChildLifecycle::default(),
            unclassified_seq: 0,
            warnings: warnings::Warnings::default(),
            turn_usage: None,
            late_turn_usage: None,
            ready_committed: false,
        }
    }

    async fn commit_event(
        &mut self,
        sink: &mut CommitSink,
        host: &PeerClient,
        credential: &str,
        kind: &str,
        native_id: String,
        data: Value,
    ) -> Result<()> {
        let mut source = StreamSource {
            sink,
            host,
            credential,
            agent_id: &self.binding.agent_id,
            generation: self.binding.agent_generation,
            harness: "Codex",
            id_prefix: "codex",
            families: crate::capabilities::NATIVE_CHILD_FAMILIES,
            writes_blocked: &mut self.writes_blocked,
            gap_reported: &mut self.gap_reported,
            gap_number: &mut self.gap_number,
            source_unknown: &mut self.source_unknown,
            batch_unknown: &mut self.batch_unknown,
            failure: &mut self.failure,
        };
        source.commit_event(kind, native_id, data).await
    }

    async fn commit_warning(
        &mut self,
        sink: &mut CommitSink,
        host: &PeerClient,
        credential: &str,
        batch: warnings::WarningBatch,
    ) -> Result<()> {
        let mut source = StreamSource {
            sink,
            host,
            credential,
            agent_id: &self.binding.agent_id,
            generation: self.binding.agent_generation,
            harness: "Codex",
            id_prefix: "codex",
            families: crate::capabilities::NATIVE_CHILD_FAMILIES,
            writes_blocked: &mut self.writes_blocked,
            gap_reported: &mut self.gap_reported,
            gap_number: &mut self.gap_number,
            source_unknown: &mut self.source_unknown,
            batch_unknown: &mut self.batch_unknown,
            failure: &mut self.failure,
        };
        source
            .commit_singleton_batch(NATIVE_WARNING_EVENT, batch.id, batch.data, &batch.nonce)
            .await
            .map(|_| ())
    }

    async fn commit_message(
        &mut self,
        sink: &mut CommitSink,
        host: &PeerClient,
        credential: &str,
        native_id: String,
        data: Value,
    ) -> Result<MessageCommit> {
        let mut source = StreamSource {
            sink,
            host,
            credential,
            agent_id: &self.binding.agent_id,
            generation: self.binding.agent_generation,
            harness: "Codex",
            id_prefix: "codex",
            families: crate::capabilities::NATIVE_CHILD_FAMILIES,
            writes_blocked: &mut self.writes_blocked,
            gap_reported: &mut self.gap_reported,
            gap_number: &mut self.gap_number,
            source_unknown: &mut self.source_unknown,
            batch_unknown: &mut self.batch_unknown,
            failure: &mut self.failure,
        };
        source.commit_message(native_id, data).await
    }

    async fn record_gap(
        &mut self,
        sink: &mut CommitSink,
        host: &PeerClient,
        credential: &str,
        reason: &str,
    ) -> Result<()> {
        let mut source = StreamSource {
            sink,
            host,
            credential,
            agent_id: &self.binding.agent_id,
            generation: self.binding.agent_generation,
            harness: "Codex",
            id_prefix: "codex",
            families: crate::capabilities::NATIVE_CHILD_FAMILIES,
            writes_blocked: &mut self.writes_blocked,
            gap_reported: &mut self.gap_reported,
            gap_number: &mut self.gap_number,
            source_unknown: &mut self.source_unknown,
            batch_unknown: &mut self.batch_unknown,
            failure: &mut self.failure,
        };
        source.record_gap(reason).await
    }

    async fn record_unclassified(
        &mut self,
        child_thread: &str,
        sink: &mut CommitSink,
        host: &PeerClient,
        credential: &str,
        site: &'static str,
        native_tag: &str,
    ) -> Result<()> {
        self.unclassified_seq = self.unclassified_seq.wrapping_add(1);
        let item_id = format!("unclassified-{}", self.unclassified_seq);
        let native_id = event_id(child_thread, "session", &item_id, UNCLASSIFIED_NATIVE_EVENT)?;
        self.commit_event(
            sink,
            host,
            credential,
            UNCLASSIFIED_NATIVE_EVENT,
            native_id,
            unclassified(site, native_tag),
        )
        .await
    }
}

/// Native subagent threads of the owned thread. Early frames stay in the
/// bounded child buffer until a spawn announcement or native thread metadata
/// proves their parent. Only the owned thread enters the parent turn path.
#[derive(Default)]
pub(super) struct ChildThreads {
    confirmed: HashSet<String>,
    pending_spawns: HashMap<String, HashMap<String, Option<String>>>,
    unconfirmed: HashSet<String>,
    bound: HashSet<String>,
    settlement: ChildSettlement,
    pub(super) parents: HashMap<String, String>,
    pub(super) spawn_items: HashMap<String, String>,
    pub(super) spawn_turns: HashMap<String, String>,
    unannounced_readback_pending: bool,
    late_activity_sequence: u64,
    late_activity_next: u64,
    late_activity_results: BTreeMap<u64, LateChildActivity>,
    late_activity_bytes: usize,
}

#[derive(Default, PartialEq, Eq)]
enum ChildSettlement {
    #[default]
    Open,
    ReadbackPending,
    Draining,
}

impl ChildThreads {
    fn take_frame(&mut self, thread: &str) -> std::result::Result<bool, &'static str> {
        if self.confirmed.contains(thread) || self.bound.contains(thread) {
            return Ok(true);
        }
        if self.unconfirmed.contains(thread) {
            return Ok(true);
        }
        // A child can emit frames before the parent publishes a spawn item.
        if self.unconfirmed.len() >= MAX_CHILD_THREADS {
            return Err("Codex sent frames from more unannounced threads than are tracked");
        }
        self.unconfirmed.insert(thread.to_owned());
        Ok(true)
    }
    fn has_pending(&self) -> bool {
        self.pending_spawns.values().any(|items| !items.is_empty())
    }
    fn pending_count(&self) -> usize {
        self.pending_spawns.values().map(HashMap::len).sum()
    }
    pub(super) fn sole_pending_item(&self, producer: &str) -> Option<&str> {
        let mut items = self.pending_spawns.get(producer)?.keys();
        let item = items.next()?;
        items.next().is_none().then_some(item.as_str())
    }
    pub(super) fn is_parent(&self, owned: &str, parent: &str) -> bool {
        parent == owned || self.confirmed.contains(parent) || self.bound.contains(parent)
    }

    pub(super) fn confirm(
        &mut self,
        owned: &str,
        thread: &str,
    ) -> std::result::Result<(), &'static str> {
        if thread == owned {
            return Err("Codex named the owned thread as a spawned child");
        }
        if self.confirmed.len() >= MAX_CHILD_THREADS && !self.confirmed.contains(thread) {
            return Err("Codex announced more native child threads than are tracked");
        }
        self.unconfirmed.remove(thread);
        self.confirmed.insert(thread.to_owned());
        self.bound.insert(thread.to_owned());
        Ok(())
    }

    fn spawn_started(
        &mut self,
        producer: &str,
        item_id: String,
        turn: Option<&str>,
    ) -> std::result::Result<(), &'static str> {
        let known = self
            .pending_spawns
            .get(producer)
            .is_some_and(|items| items.contains_key(&item_id));
        if self.pending_count() >= MAX_CHILD_THREADS && !known {
            return Err("Codex had more native spawns in flight than are tracked");
        }
        self.pending_spawns
            .entry(producer.to_owned())
            .or_default()
            .entry(item_id)
            .or_insert_with(|| turn.map(str::to_owned));
        Ok(())
    }

    fn spawn_completed(
        &mut self,
        producer: &str,
        owned: &str,
        item_id: &str,
        receivers: &[String],
        turn: Option<&str>,
    ) -> std::result::Result<(), &'static str> {
        let started_turn = self
            .pending_spawns
            .get_mut(producer)
            .and_then(|items| items.remove(item_id))
            .flatten();
        let turn = turn.or(started_turn.as_deref());
        for receiver in receivers {
            self.confirm(owned, receiver)?;
            self.spawn_items
                .insert(receiver.clone(), item_id.to_owned());
            if let Some(turn) = turn {
                self.spawn_turns
                    .entry(receiver.clone())
                    .or_insert_with(|| turn.to_owned());
            }
        }
        if self
            .pending_spawns
            .get(producer)
            .is_some_and(HashMap::is_empty)
        {
            self.pending_spawns.remove(producer);
        }
        Ok(())
    }

    fn is_bound(&self, thread: &str) -> bool {
        self.bound.contains(thread)
    }

    fn is_unconfirmed(&self, thread: &str) -> bool {
        self.unconfirmed.contains(thread)
    }

    fn parent_of(&self, thread: &str) -> Option<String> {
        self.parents.get(thread).cloned()
    }

    fn spawn_item_of(&self, thread: &str) -> Option<String> {
        self.spawn_items.get(thread).cloned()
    }

    pub(super) fn pending_spawn_turn(&self, parent: &str, item: &str) -> Option<String> {
        self.pending_spawns.get(parent)?.get(item)?.clone()
    }
}
impl EventProcessor {
    pub(super) async fn handle_child_readback(&mut self, result: ChildReadback) {
        match result {
            ChildReadback::OwnedLateItem {
                thread_id,
                site,
                native_tag,
                terminal,
                gap_reason,
            } => {
                self.status.pending_late_item_readbacks -= 1;
                let result = if terminal && self.status.thread_id.as_deref() == Some(&thread_id) {
                    self.record_unclassified_native(site, &native_tag).await
                } else {
                    self.record_gap(gap_reason).await
                };
                if let Err(error) = result {
                    self.stream_source()
                        .note_event_failure(&error, gap_reason)
                        .await;
                }
            }
            ChildReadback::LateActivity(result) => {
                // A completed lookup cannot overtake the earlier spawn announcement.
                self.children
                    .late_activity_results
                    .insert(result.sequence, result);
                while let Some(result) = self
                    .children
                    .late_activity_results
                    .remove(&self.children.late_activity_next)
                {
                    self.children.late_activity_next =
                        self.children.late_activity_next.wrapping_add(1);
                    self.apply_late_child_activity(result).await;
                }
            }
            ChildReadback::UnannouncedParents { owned, candidates } => {
                self.children.unannounced_readback_pending = false;
                if self.status.thread_id.as_deref() != Some(&owned) {
                    return;
                }
                let mut candidates: BTreeMap<String, String> = candidates.into_iter().collect();
                while let Some((child, parent)) = candidates
                    .iter()
                    .find(|(_, parent)| {
                        *parent == &owned
                            || self
                                .child_states
                                .get(*parent)
                                .is_some_and(|state| state.ready_committed)
                    })
                    .map(|(child, parent)| (child.clone(), parent.clone()))
                {
                    candidates.remove(&child);
                    if self.children.is_unconfirmed(&child)
                        && self.children.confirm(&owned, &child).is_ok()
                    {
                        self.children.parents.insert(child.clone(), parent);
                        if let Err(error) = self.ensure_child_registered(&child).await {
                            let reason = format!(
                                "Codex child readback could not be committed ({})",
                                error.code
                            );
                            self.stream_source()
                                .note_event_failure(&error, &reason)
                                .await;
                        }
                    }
                }
            }
            ChildReadback::TurnModel {
                child,
                terminal,
                model,
            } => {
                if !self.child_terminal_readbacks.remove(&child) {
                    return;
                }
                if let Err(error) = self.finish_child_turn(&child, terminal, model).await
                    && error.failure_where.as_deref() != Some("plugin.events.put")
                {
                    let reason = format!(
                        "Codex child turn/completed could not be normalized ({})",
                        error.code
                    );
                    self.record_child_gap_visible(&child, &reason).await;
                }
                if self.child_early_lost.remove(&child) {
                    self.record_child_gap_visible(
                        &child,
                        "Codex child frame buffer exceeded its bound during terminal readback",
                    )
                    .await;
                }
                let _ = self.flush_child_buffer(&child).await;
            }
        }
    }

    async fn apply_late_child_activity(&mut self, result: LateChildActivity) {
        let LateChildActivity {
            producer,
            turn,
            site,
            activity,
            terminal,
            method,
            params,
            bytes,
            ..
        } = result;
        self.children.late_activity_bytes = self.children.late_activity_bytes.saturating_sub(bytes);
        if !terminal {
            self.handle_owned_notification(method, params).await;
            return;
        }
        if !self.status.ready || self.status.thread_id.as_deref() != Some(&producer) {
            return;
        }
        if activity.kind == "started" && self.children.confirm(&producer, &activity.thread).is_ok()
        {
            let _ = self
                .bind_sub_agent_activity(&producer, &activity.thread, Some(&turn), true)
                .await;
        }
        let activity = SubAgentActivity {
            thread: &activity.thread,
            kind: &activity.kind,
            item_id: &activity.item_id,
        };
        let _ = self
            .record_sub_agent_activity(&producer, &turn, site, activity)
            .await;
    }

    pub(super) fn handle_late_sub_agent_activity(&mut self, method: &str, params: &Value) -> bool {
        let site = match method {
            "item/started" => "codex.native_rpc.late_subagent.item_started",
            "item/completed" => "codex.native_rpc.late_subagent.item_completed",
            _ => return false,
        };
        if self.child_readbacks.len() >= MAX_CHILD_THREADS {
            return false;
        }
        let (Some(producer), Some(turn)) = (params["threadId"].as_str(), params["turnId"].as_str())
        else {
            return false;
        };
        if !self.status.ready
            || self.status.thread_id.as_deref() != Some(producer)
            || self.status.active_turn_id.as_deref() == Some(turn)
            || turn.trim().is_empty()
        {
            return false;
        }
        let item = &params["item"];
        let Some(activity) = SubAgentActivity::from_item(item) else {
            return false;
        };
        if activity.thread == producer {
            return false;
        }
        let bytes = serde_json::to_vec(params)
            .map(|encoded| encoded.len())
            .unwrap_or(MAX_CHILD_BUFFER_BYTES.saturating_add(1));
        if bytes > MAX_CHILD_BUFFER_BYTES
            || self.children.late_activity_bytes.saturating_add(bytes) > MAX_CHILD_BUFFER_BYTES
        {
            return false;
        }
        let terminal = self
            .status
            .last_turn
            .as_ref()
            .is_some_and(|last| last.turn_id == turn && last.terminal);
        let activity = OwnedSubAgentActivity {
            thread: activity.thread.to_owned(),
            kind: activity.kind.to_owned(),
            item_id: activity.item_id.to_owned(),
        };
        let sequence = self.children.late_activity_sequence;
        self.children.late_activity_sequence = self.children.late_activity_sequence.wrapping_add(1);
        self.children.late_activity_bytes = self.children.late_activity_bytes.saturating_add(bytes);
        let native = self.native.clone();
        let producer = producer.to_owned();
        let turn = turn.to_owned();
        let method = method.to_owned();
        let params = params.clone();
        self.child_readbacks.spawn(async move {
            let terminal = terminal
                || crate::host::find_owned_turn(
                    &native,
                    &producer,
                    &turn,
                    Instant::now() + EVENT_DEADLINE,
                )
                .await
                .ok()
                .flatten()
                .is_some_and(|turn| {
                    matches!(
                        turn["status"].as_str(),
                        Some("completed" | "interrupted" | "failed")
                    )
                });
            ChildReadback::LateActivity(LateChildActivity {
                sequence,
                producer,
                turn,
                site,
                activity,
                terminal,
                method,
                params,
                bytes,
            })
        });
        true
    }

    pub(super) fn settle_spawn_window(&mut self) {
        self.settle_spawn_window_for(self.status.thread_id.clone().unwrap_or_default().as_str());
    }

    fn retain_unattributed_excluding(&self, excluding: &str) -> bool {
        self.child_states
            .iter()
            .any(|(thread, state)| thread != excluding && state.lifecycle.active_turn.is_some())
    }

    fn settle_spawn_window_for(&mut self, producer: &str) {
        self.children.pending_spawns.remove(producer);
        if !self.children.unconfirmed.is_empty()
            && !self.children.has_pending()
            && !self.retain_unattributed_excluding(producer)
            && self.children.settlement == ChildSettlement::Open
        {
            self.children.settlement = ChildSettlement::ReadbackPending;
        }
    }

    pub(super) fn reconcile_unannounced_children(
        &mut self,
        frames: &NativeFrameReceiver<NativeFrame>,
    ) {
        if self.children.settlement == ChildSettlement::Open || self.children.has_pending() {
            return;
        }
        if self.children.settlement == ChildSettlement::ReadbackPending {
            self.children.settlement = ChildSettlement::Draining;
            if self.loss_reason.is_none() && !self.writes_blocked && !self.gap_reported {
                self.start_unannounced_child_readback();
            } else {
                self.finish_unannounced_children();
            }
        }
        // A spawn announcement can arrive while thread/read is in flight.
        if frames.is_empty() && !self.children.unannounced_readback_pending {
            self.finish_unannounced_children();
        }
    }

    fn start_unannounced_child_readback(&mut self) {
        let Some(owned) = self.status.thread_id.clone() else {
            return;
        };
        let children: Vec<String> = self
            .children
            .unconfirmed
            .iter()
            .take(MAX_CHILD_THREADS)
            .cloned()
            .collect();
        let native = self.native.clone();
        self.children.unannounced_readback_pending = true;
        self.child_readbacks.spawn(async move {
            let deadline = Instant::now() + EVENT_DEADLINE;
            let mut candidates = Vec::new();
            for child in children {
                if Instant::now() >= deadline {
                    break;
                }
                if let Ok(value) = native
                    .call(
                        "thread/read",
                        json!({"threadId": child, "includeTurns": false}),
                        deadline,
                    )
                    .await
                    && let Ok(ThreadReadback { thread }) = serde_json::from_value(value)
                    && thread["id"].as_str() == Some(child.as_str())
                    && let Some(parent) = readback_parent(&thread)
                {
                    candidates.push((child, parent.to_owned()));
                }
            }
            ChildReadback::UnannouncedParents { owned, candidates }
        });
    }

    fn finish_unannounced_children(&mut self) {
        self.children.settlement = ChildSettlement::Open;
        if !self.children.unconfirmed.is_empty() {
            self.children.unconfirmed.clear();
            self.defer_gap("Codex sent frames from a thread no spawn announced");
        }
        self.collect_orphan_child_state();
    }

    pub(super) fn settle_child_tracking(&mut self) {
        self.children.pending_spawns.clear();
        self.finish_unannounced_children();
        if !self.child_pending.is_empty() {
            self.defer_gap("Codex child registration acknowledgement is unresolved");
            let abandoned: Vec<String> = self.child_pending.keys().cloned().collect();
            for id in abandoned {
                self.child_pending.remove(&id);
                self.release_child_buffer(&id);
                self.child_early_lost.remove(&id);
                if self.children.is_bound(&id)
                    && self.unavailable_children.len() < MAX_CHILD_THREADS
                {
                    self.unavailable_children
                        .insert(id, UnavailableChild::Unresolved);
                }
            }
            self.collect_orphan_child_state();
        }
    }

    pub(super) async fn recover_stopped_child_terminals(&mut self) {
        let Some(home) = self.codex_home.clone() else {
            return;
        };
        let active: Vec<_> = self
            .child_states
            .iter()
            .filter(|(_, state)| state.ready_committed && !state.writes_blocked)
            .filter_map(|(thread, state)| {
                let turn = state.lifecycle.active_turn.as_ref()?;
                Some((
                    thread.clone(),
                    state.binding.native_ref.clone(),
                    turn.clone(),
                ))
            })
            .collect();
        if active.is_empty() {
            return;
        }

        // Share one budget across the child lookups and leave time to commit
        // their receipts before the parent publishes session.ended.
        let started = Instant::now();
        let read_until = started + std::time::Duration::from_secs(1);
        let publish_until = started + std::time::Duration::from_secs(2);
        let scan = tokio::task::spawn_blocking(move || {
            active
                .into_iter()
                .take_while(|_| Instant::now() < read_until)
                .filter_map(|(thread, native_ref, turn)| {
                    let outcome = crate::history::read_rollout_terminal(
                        &home,
                        &native_ref,
                        &turn,
                        read_until.into(),
                    )
                    .ok()??;
                    Some((thread, turn, outcome))
                })
                .collect::<Vec<_>>()
        });
        let _ = tokio::time::timeout_at(publish_until, async {
            let Ok(terminals) = scan.await else {
                return;
            };
            for (thread, turn_id, outcome) in terminals {
                let status = match outcome {
                    TurnResolveStatus::Completed => NativeTurnStatus::Completed,
                    TurnResolveStatus::Failed => NativeTurnStatus::Failed,
                    TurnResolveStatus::Interrupted => NativeTurnStatus::Interrupted,
                };
                let model = self.child_states.get(&thread).and_then(|state| {
                    state
                        .effective_model
                        .as_ref()
                        .filter(|(turn, _)| turn == &turn_id)
                        .map(|(_, model)| model.clone())
                });
                let native_status = outcome.as_str().to_owned();
                let data = json!({"turn_id": turn_id, "status": native_status});
                let terminal = ChildTerminal {
                    turn_id,
                    status,
                    native_status,
                    data,
                };
                let _ = self.finish_child_turn(&thread, terminal, model).await;
            }
        })
        .await;
    }

    /// Whether this frame is a native-child frame (bounded/unconfirmed/confirmed).
    /// Any frame naming a present non-owned thread routes to the child path;
    /// a non-owned thread's frame is never validated as owned. Still-unknown
    /// threads are held as unconfirmed and buffered; settle points gap them
    /// only when no spawn ever announces them.
    pub(super) fn take_child_frame(&mut self, params: &Value, allow_unconfirmed: bool) -> bool {
        let Some(thread) = frame_thread_id(params) else {
            return false;
        };
        if self
            .status
            .thread_id
            .as_deref()
            .is_none_or(|owned| owned == thread)
        {
            return false;
        }
        if !allow_unconfirmed {
            return self
                .child_states
                .get(thread)
                .is_some_and(|state| state.ready_committed);
        }
        // Keep routing already-buffered threads while their parent is being resolved.
        if self.children.is_unconfirmed(thread) {
            return true;
        }
        if self.children.is_bound(thread) || self.child_states.contains_key(thread) {
            return true;
        }
        match self.children.take_frame(thread) {
            Ok(taken) => taken,
            Err(reason) => {
                self.defer_gap(reason);
                true
            }
        }
    }

    /// Track spawnAgent calls; completed receivers register before facts publish.
    pub(super) async fn observe_spawn(
        &mut self,
        item: &Value,
        completed: bool,
        turn: &str,
    ) -> Result<()> {
        let Some((item_id, receivers)) = spawn_call(item) else {
            return Ok(());
        };
        let Some(owned) = self.status.thread_id.clone() else {
            return Ok(());
        };
        if !completed {
            return match self.children.spawn_started(&owned, item_id, Some(turn)) {
                Ok(()) => Ok(()),
                Err(reason) => self.record_gap(reason).await,
            };
        }
        let outcome =
            self.children
                .spawn_completed(&owned, &owned, &item_id, &receivers, Some(turn));
        for receiver in &receivers {
            if self.children.is_bound(receiver) {
                self.children
                    .parents
                    .insert(receiver.clone(), owned.clone());
            }
        }
        self.collect_orphan_child_state();
        match outcome {
            Ok(()) => self.ensure_receivers_registered(&receivers).await,
            Err(reason) => {
                let confirmed: Vec<String> = receivers
                    .iter()
                    .filter(|receiver| self.children.is_bound(receiver))
                    .cloned()
                    .collect();
                let ensure_error = self.ensure_receivers_registered(&confirmed).await.err();
                let gap_result = self.record_gap(reason).await;
                if let Some(error) = ensure_error {
                    return Err(error);
                }
                gap_result
            }
        }
    }

    /// Route recognized v2 items before the generic item diagnostics. A start
    /// binds the named child and flushes early frames after registration.
    /// Other activity is advisory and leaves the child turn to its own frames.
    pub(super) async fn observe_sub_agent_activity(
        &mut self,
        method: &str,
        producer: &str,
        item: &Value,
        turn: Option<&str>,
    ) -> Result<bool> {
        let (Some(activity), Some(turn), Some(owned)) = (
            SubAgentActivity::from_item(item),
            turn.filter(|id| !id.trim().is_empty()),
            self.status.thread_id.as_deref(),
        ) else {
            return Ok(false);
        };
        if !self.children.is_parent(owned, producer) && !self.child_states.contains_key(producer) {
            return Ok(false);
        }
        if activity.kind == "started" {
            if activity.thread == producer {
                self.record_child_spawn_gap(producer, "Codex named the producer as its own child")
                    .await?;
            } else if let Err(reason) = self.children.confirm(owned, activity.thread) {
                self.record_child_spawn_gap(producer, reason).await?;
            } else {
                self.bind_sub_agent_activity(producer, activity.thread, Some(turn), false)
                    .await?;
            }
        } else {
            let site = if method == "item/started" {
                "codex.native_rpc.subagent.item_started"
            } else {
                "codex.native_rpc.subagent.item_completed"
            };
            self.record_sub_agent_activity(producer, turn, site, activity)
                .await?;
        }
        Ok(true)
    }

    async fn record_sub_agent_activity(
        &mut self,
        producer: &str,
        producer_turn: &str,
        site: &'static str,
        activity: SubAgentActivity<'_>,
    ) -> Result<()> {
        // The item carries the producer's turn. A child terminal still requires
        // the child's own turn/completed event.
        let native_id = event_id(activity.thread, producer_turn, activity.item_id, site)?;
        let data = unclassified(site, activity.kind);
        let subject = if self
            .child_states
            .get(activity.thread)
            .is_some_and(|state| state.ready_committed)
        {
            activity.thread
        } else {
            producer
        };
        if self.child_states.contains_key(subject) {
            let result = self
                .child_states
                .get_mut(subject)
                .expect("checked")
                .commit_event(
                    &mut self.sink,
                    &self.host,
                    &self.credential,
                    UNCLASSIFIED_NATIVE_EVENT,
                    native_id,
                    data,
                )
                .await;
            if let Err(error) = result {
                self.note_child_event_failure(subject, error, "native activity")
                    .await;
            }
            // This is advisory child state. A child publication failure must
            // not be reclassified as failure of the parent event stream.
            return Ok(());
        }
        self.commit_event(UNCLASSIFIED_NATIVE_EVENT, native_id, data)
            .await
    }

    async fn bind_sub_agent_activity(
        &mut self,
        producer: &str,
        agent_thread: &str,
        turn: Option<&str>,
        late: bool,
    ) -> Result<()> {
        self.children
            .parents
            .insert(agent_thread.to_owned(), producer.to_owned());
        if let Some(turn) = turn {
            self.children
                .spawn_turns
                .entry(agent_thread.to_owned())
                .or_insert_with(|| turn.to_owned());
        }
        self.collect_orphan_child_state();
        // Boxed: this helper runs on both the owned and the child frame
        // path, and registration flushes buffered child frames back through
        // the child path, so the future needs the same indirection the
        // nested spawn path uses.
        Box::pin(self.ensure_child_registered_inner(agent_thread, late)).await
    }

    async fn ensure_receivers_registered(&mut self, receivers: &[String]) -> Result<()> {
        let mut first_error = None;
        for receiver in receivers {
            if let Err(error) = self.ensure_child_registered(receiver).await
                && first_error.is_none()
            {
                first_error = Some(error);
            }
        }
        if let Some(error) = first_error {
            return Err(error);
        }
        Ok(())
    }

    /// A child request stays unsupported; it is never forwarded to control.
    pub(super) async fn reject_child_request(&mut self, id: Value, method: &str, params: &Value) {
        let rejected = self
            .native
            .reject_unsupported_request(id, method, params, Instant::now() + EVENT_DEADLINE)
            .await;
        if rejected.is_err() {
            self.defer_gap("Codex child-thread request could not be rejected");
        }
    }
    async fn record_child_gap_visible(&mut self, child_thread: &str, reason: &str) {
        let Some(state) = self.child_states.get_mut(child_thread) else {
            return;
        };
        let host = self.host.clone();
        let credential = self.credential.clone();
        let sink = &mut self.sink;
        // A child gap updates only the child latches.
        let _ = state.record_gap(sink, &host, &credential, reason).await;
    }

    async fn handle_thread_started_error(&mut self, child_thread: &str, error: Error) {
        if self
            .note_child_event_failure(child_thread, error.clone(), "thread/started")
            .await
        {
            return;
        }
        if self.child_pending.contains_key(child_thread)
            || self.unavailable_children.contains_key(child_thread)
        {
            return;
        }
        let reason = format!(
            "Codex child thread/started could not be normalized ({})",
            error.code
        );
        let _ = self.record_gap(&reason).await;
    }

    async fn note_child_event_failure(
        &mut self,
        child_thread: &str,
        error: Error,
        context: &str,
    ) -> bool {
        let Some(state) = self.child_states.get_mut(child_thread) else {
            return false;
        };
        let rejected = error.failure_where.as_deref() == Some("plugin.events.put");
        state.source_unknown = true;
        let reason = format!(
            "Codex child {context} could not be normalized ({})",
            error.code
        );
        if state.failure.is_none() {
            state.failure = Some(*error.message);
        }
        let should_gap = !rejected && !state.gap_reported && !state.writes_blocked;
        if should_gap {
            self.record_child_gap_visible(child_thread, &reason).await;
        }
        true
    }

    pub(super) async fn handle_child_notification(&mut self, method: &str, params: Value) {
        let Some(child_thread) = frame_thread_id(&params).map(str::to_owned) else {
            return;
        };
        if matches!(
            self.unavailable_children.get(&child_thread),
            Some(UnavailableChild::Retired)
        ) {
            return;
        }
        if self.child_terminal_readbacks.contains(&child_thread) {
            self.buffer_child_frame(
                &child_thread,
                BufferedNativeFrame::Notification {
                    method: method.to_owned(),
                    params,
                },
            );
            return;
        }
        if method == "thread/started" {
            if let Err(error) = self.observe_thread_started(&params).await {
                self.handle_thread_started_error(&child_thread, error).await;
            }
            return;
        }
        if method == "mcpServer/startupStatus/updated"
            && params.get("status").and_then(Value::as_str) != Some("failed")
        {
            return;
        }
        let warning_without_child_binding =
            method == "warning" || method == "mcpServer/startupStatus/updated";
        if warning_without_child_binding
            && !self.child_states.contains_key(&child_thread)
            && !self.child_pending.contains_key(&child_thread)
        {
            self.warnings.record_unbound_dropped();
            self.status.unbound_warnings_dropped = self.warnings.unbound_dropped();
            return;
        }
        if self
            .child_states
            .get(&child_thread)
            .is_some_and(|state| state.writes_blocked)
            || self.unavailable_children.contains_key(&child_thread)
        {
            return;
        }
        if !self.child_states.contains_key(&child_thread)
            && !self.children.is_bound(&child_thread)
            && !self.children.is_unconfirmed(&child_thread)
            && !self.child_pending.contains_key(&child_thread)
        {
            return;
        }
        if !self
            .child_states
            .get(&child_thread)
            .is_some_and(|state| state.ready_committed)
        {
            if let Some(state) = self.child_states.get(&child_thread)
                && state.writes_blocked
            {
                return;
            }
            if self.child_pending.contains_key(&child_thread) {
                let registered = self.ensure_child_registered(&child_thread).await.is_ok();
                if self.unavailable_children.contains_key(&child_thread) {
                    return;
                }
                if !registered
                    || !self
                        .child_states
                        .get(&child_thread)
                        .is_some_and(|state| state.ready_committed)
                {
                    self.buffer_child_frame(
                        &child_thread,
                        BufferedNativeFrame::Notification {
                            method: method.to_owned(),
                            params,
                        },
                    );
                    return;
                }
            } else {
                self.buffer_child_frame(
                    &child_thread,
                    BufferedNativeFrame::Notification {
                        method: method.to_owned(),
                        params,
                    },
                );
                return;
            }
        }
        if let Err(error) = self
            .process_child_notification(&child_thread, method, params)
            .await
        {
            self.note_child_event_failure(&child_thread, error, &format!("{method} notification"))
                .await;
        }
    }

    fn buffer_child_frame(&mut self, child_thread: &str, frame: BufferedNativeFrame) {
        if !self.child_buffers.contains_key(child_thread)
            && self.child_buffers.len() >= MAX_CHILD_THREADS
        {
            self.collect_orphan_child_state();
            let proven = self.children.is_bound(child_thread)
                || self.child_states.contains_key(child_thread)
                || self.child_pending.contains_key(child_thread);
            if !proven && self.child_buffers.len() >= MAX_CHILD_THREADS {
                self.defer_gap("Codex child observation exceeded its bound");
                return;
            }
        }
        let size = child_frame_size(&frame);
        let queue = self
            .child_buffers
            .entry(child_thread.to_owned())
            .or_default();
        if queue.len() >= MAX_EARLY_FRAMES_PER_CHILD
            || self.child_buffer_bytes.saturating_add(size) > MAX_CHILD_BUFFER_BYTES
        {
            if self.child_terminal_readbacks.contains(child_thread) {
                self.child_early_lost.insert(child_thread.to_owned());
                return;
            }
            let discarded: usize = queue.iter().map(child_frame_size).sum();
            queue.clear();
            self.child_buffer_bytes = self.child_buffer_bytes.saturating_sub(discarded);
            let trackable = self.children.is_bound(child_thread)
                || self.children.is_unconfirmed(child_thread)
                || self.child_states.contains_key(child_thread)
                || self.child_pending.contains_key(child_thread);
            if trackable {
                self.child_early_lost.insert(child_thread.to_owned());
            } else {
                self.defer_gap("Codex child observation exceeded its bound");
            }
            return;
        }
        self.child_buffer_bytes = self.child_buffer_bytes.saturating_add(size);
        queue.push_back(frame);
    }

    fn collect_orphan_child_state(&mut self) {
        let orphans: Vec<String> = self
            .child_buffers
            .keys()
            .chain(self.child_early_lost.iter())
            .chain(self.unavailable_children.keys())
            .chain(self.child_pending.keys())
            .filter(|id| {
                !self.child_states.contains_key(id.as_str())
                    && !self.children.is_bound(id)
                    && !self.children.is_unconfirmed(id)
                    && !self.child_pending.contains_key(id.as_str())
            })
            .cloned()
            .collect();
        for id in orphans {
            if self.child_states.contains_key(&id)
                || self.children.is_bound(&id)
                || self.children.is_unconfirmed(&id)
                || self.child_pending.contains_key(&id)
            {
                continue;
            }
            if let Some(queue) = self.child_buffers.remove(&id) {
                let discarded: usize = queue.iter().map(child_frame_size).sum();
                self.child_buffer_bytes = self.child_buffer_bytes.saturating_sub(discarded);
            }
            self.child_early_lost.remove(&id);
            if !self.children.is_bound(&id) {
                self.unavailable_children.remove(&id);
            }
        }
    }

    pub(super) async fn ensure_child_registered(&mut self, child_thread: &str) -> Result<()> {
        self.ensure_child_registered_inner(child_thread, false)
            .await
    }

    async fn ensure_child_registered_inner(
        &mut self,
        child_thread: &str,
        late: bool,
    ) -> Result<()> {
        if self.child_states.contains_key(child_thread) {
            return Ok(());
        }
        match self.unavailable_children.get(child_thread) {
            Some(UnavailableChild::Retired) => return Ok(()),
            Some(UnavailableChild::Unresolved) => {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "Codex child registration was rejected",
                ));
            }
            None => {}
        }
        if let Some(retained) = self.child_pending.get(child_thread).cloned() {
            return self
                .register_pending_child(child_thread, retained, late)
                .await;
        }
        let registration = self.child_registration_for(child_thread)?;
        if self.child_pending.len() >= MAX_CHILD_THREADS {
            if !late {
                self.record_gap("Codex pending child registrations exceeded their bound")
                    .await?;
            }
            return Err(Error::new(
                ErrorCode::Unknown,
                "Codex child registration is unresolved",
            ));
        }
        self.child_pending
            .insert(child_thread.to_owned(), registration.clone());
        self.register_pending_child(child_thread, registration, late)
            .await
    }

    fn child_registration_for(&mut self, child_thread: &str) -> Result<ChildRegistration> {
        let owned =
            self.status.thread_id.clone().ok_or_else(|| {
                Error::new(ErrorCode::BadState, "Codex producer thread is not ready")
            })?;
        let parent_thread = self
            .children
            .parent_of(child_thread)
            .unwrap_or_else(|| owned.clone());
        let (parent_id, parent_generation, parent_native_ref) = if parent_thread == owned {
            (self.agent_id.clone(), self.generation, owned)
        } else {
            let parent_state = self.child_states.get(&parent_thread).ok_or_else(|| {
                Error::new(
                    ErrorCode::BadState,
                    "Codex nested child parent is not registered yet",
                )
            })?;
            (
                parent_state.binding.agent_id.clone(),
                parent_state.binding.agent_generation,
                parent_thread,
            )
        };
        let spawn_item = self
            .children
            .spawn_item_of(child_thread)
            .unwrap_or_else(|| format!("spawn-{child_thread}"));
        let mut registration = build_registration(
            &spawn_item,
            &parent_id,
            parent_generation,
            &parent_native_ref,
            &self.native_scope,
            child_thread,
        );
        registration.parent_turn_id = self.children.spawn_turns.get(child_thread).cloned();
        Ok(registration)
    }

    async fn register_pending_child(
        &mut self,
        child_thread: &str,
        registration: ChildRegistration,
        late: bool,
    ) -> Result<()> {
        let ack = match register_child(
            &self.host,
            &self.credential,
            registration.clone(),
            "codex",
            crate::capabilities::NATIVE_CHILD_FAMILIES,
        )
        .await
        {
            Ok(ack) => ack,
            Err(error) if is_admission_rejection(&error) => {
                self.child_pending.remove(child_thread);
                self.release_child_buffer(child_thread);
                self.child_early_lost.remove(child_thread);
                if error.code == ErrorCode::IdConflict
                    && error.failure_where.as_deref()
                        == Some("store.native_child.retired_producer_generation")
                {
                    // Parent-side activity can still be recorded on the live
                    // parent. The retired child's stream cannot accept events.
                    self.unavailable_children
                        .insert(child_thread.to_owned(), UnavailableChild::Retired);
                    return Ok(());
                }
                self.unavailable_children
                    .insert(child_thread.to_owned(), UnavailableChild::Unresolved);
                if !late {
                    self.record_gap("Codex child registration was rejected")
                        .await?;
                }
                return Err(error);
            }
            Err(error) => {
                return Err(Error::new(
                    error.code.clone(),
                    format!(
                        "Codex child registration acknowledgement is unresolved: {}",
                        error.message
                    ),
                ));
            }
        };
        self.child_pending.remove(child_thread);
        let binding = binding_from_ack(registration, &ack);
        self.child_bindings
            .insert(child_thread.to_owned(), binding.clone());
        let mut child_state = ChildState::new(binding);
        let native_id = format!("codex:{child_thread}:session.ready");
        let native_scope = self.native_scope.clone();
        if let Err(error) = child_state
            .commit_event(
                &mut self.sink,
                &self.host,
                &self.credential,
                "session.ready",
                native_id,
                json!({
                    "native_scope": native_scope,
                    "native_ref": child_thread,
                }),
            )
            .await
        {
            self.child_states
                .insert(child_thread.to_owned(), child_state);
            self.release_child_buffer(child_thread);
            return Err(error);
        }
        child_state.ready_committed = true;
        self.child_states
            .insert(child_thread.to_owned(), child_state);
        let mut first_error = None;
        if self.child_early_lost.remove(child_thread) {
            let host = self.host.clone();
            let credential = self.credential.clone();
            let sink = &mut self.sink;
            if let Some(state) = self.child_states.get_mut(child_thread)
                && let Err(error) = state
                    .record_gap(
                        sink,
                        &host,
                        &credential,
                        "Codex child early events were lost before registration",
                    )
                    .await
                && first_error.is_none()
            {
                first_error = Some(error);
            }
        }
        if let Err(error) = self.flush_child_buffer(child_thread).await
            && first_error.is_none()
        {
            first_error = Some(error);
        }
        if let Some(error) = first_error {
            return Err(error);
        }
        Ok(())
    }

    fn release_child_buffer(&mut self, child_thread: &str) {
        if let Some(queue) = self.child_buffers.remove(child_thread) {
            let discarded: usize = queue.iter().map(child_frame_size).sum();
            self.child_buffer_bytes = self.child_buffer_bytes.saturating_sub(discarded);
        }
    }

    async fn flush_child_buffer(&mut self, child_thread: &str) -> Result<()> {
        if self.child_terminal_readbacks.contains(child_thread) {
            return Ok(());
        }
        let Some(mut queue) = self.child_buffers.remove(child_thread) else {
            return Ok(());
        };
        if self
            .child_states
            .get(child_thread)
            .is_some_and(|state| state.writes_blocked)
        {
            let discarded: usize = queue.iter().map(child_frame_size).sum();
            self.child_buffer_bytes = self.child_buffer_bytes.saturating_sub(discarded);
            return Err(Error::new(
                ErrorCode::Unknown,
                "Codex child acknowledgement is unresolved",
            ));
        }
        let mut first_unresolved = None;
        while let Some(frame) = queue.pop_front() {
            let size = child_frame_size(&frame);
            self.child_buffer_bytes = self.child_buffer_bytes.saturating_sub(size);
            if self
                .child_states
                .get(child_thread)
                .is_some_and(|state| state.writes_blocked)
            {
                let rest: usize = queue.iter().map(child_frame_size).sum();
                self.child_buffer_bytes = self.child_buffer_bytes.saturating_sub(rest);
                return Err(Error::new(
                    ErrorCode::Unknown,
                    "Codex child acknowledgement is unresolved",
                ));
            }
            match frame {
                BufferedNativeFrame::Notification { method, params } => {
                    let result = self
                        .process_child_notification(child_thread, &method, params)
                        .await;
                    if let Err(error) = result {
                        let rejected = error.failure_where.as_deref() == Some("plugin.events.put");
                        let (should_gap, code) = {
                            let Some(state) = self.child_states.get_mut(child_thread) else {
                                continue;
                            };
                            state.source_unknown = true;
                            let code = error.code.clone();
                            if state.failure.is_none() {
                                state.failure = Some(*error.message);
                            }
                            (
                                !rejected && !state.gap_reported && !state.writes_blocked,
                                code,
                            )
                        };
                        if should_gap {
                            let reason = format!(
                                "Codex child {method} notification could not be normalized ({code})",
                            );
                            let host = self.host.clone();
                            let credential = self.credential.clone();
                            let sink = &mut self.sink;
                            if let Some(state) = self.child_states.get_mut(child_thread)
                                && let Err(gap_error) =
                                    state.record_gap(sink, &host, &credential, &reason).await
                                && first_unresolved.is_none()
                            {
                                first_unresolved = Some(gap_error);
                            }
                        } else {
                            let still_blocked = self
                                .child_states
                                .get(child_thread)
                                .is_some_and(|state| state.writes_blocked);
                            if still_blocked && first_unresolved.is_none() {
                                first_unresolved = Some(Error::new(
                                    ErrorCode::Unknown,
                                    "Codex child acknowledgement is unresolved",
                                ));
                            }
                        }
                    }
                }
                BufferedNativeFrame::Request { id, method, params } => {
                    self.reject_child_request(id, &method, &params).await;
                }
            }
            if self.child_terminal_readbacks.contains(child_thread) {
                // The terminal is held separately. Keep the following frames in FIFO order.
                if !queue.is_empty() {
                    self.child_buffers.insert(child_thread.to_owned(), queue);
                }
                break;
            }
        }
        if let Some(error) = first_unresolved {
            return Err(error);
        }
        Ok(())
    }

    async fn process_child_notification(
        &mut self,
        child_thread: &str,
        method: &str,
        params: Value,
    ) -> Result<()> {
        match method {
            "turn/started" => {
                let turn_id = params
                    .get("turn")
                    .and_then(|turn| turn.get("id"))
                    .and_then(Value::as_str)
                    .filter(|id| !id.trim().is_empty())
                    .ok_or_else(|| {
                        Error::new(
                            ErrorCode::NativeProtocol,
                            "Codex child turn/started omitted turn id",
                        )
                    })?;
                let native_status = params
                    .pointer("/turn/status")
                    .and_then(Value::as_str)
                    .ok_or_else(|| {
                        Error::new(
                            ErrorCode::NativeProtocol,
                            "Codex child turn/started omitted status",
                        )
                    })?;
                let unknown_status = (!matches!(
                    native_status,
                    "completed" | "interrupted" | "failed" | "inProgress"
                ))
                .then(|| native_status.to_owned());
                let state = self
                    .child_states
                    .get_mut(child_thread)
                    .ok_or_else(|| Error::new(ErrorCode::BadState, "Codex child state missing"))?;
                state.lifecycle.started(turn_id);
                state.final_text = None;
                state.effective_model = None;
                state.turn_usage = None;
                if let Some(native_tag) = unknown_status.as_deref() {
                    state
                        .record_unclassified(
                            child_thread,
                            &mut self.sink,
                            &self.host,
                            &self.credential,
                            "codex.native_rpc.turn_status",
                            native_tag,
                        )
                        .await?;
                }
                let native_id = event_id(child_thread, turn_id, turn_id, "turn.started")?;
                state
                    .commit_event(
                        &mut self.sink,
                        &self.host,
                        &self.credential,
                        "turn.started",
                        native_id,
                        json!({"turn_id": turn_id}),
                    )
                    .await?;
            }
            "item/started" => {
                let raw_item = params.get("item").cloned().unwrap_or(Value::Null);
                let turn = params["turnId"].as_str();
                if self
                    .observe_sub_agent_activity(method, child_thread, &raw_item, turn)
                    .await?
                {
                    return Ok(());
                }
                if let Some((site, native_tag, _)) = unclassified_native_item(&raw_item) {
                    let host = self.host.clone();
                    let credential = self.credential.clone();
                    let state = self.child_states.get_mut(child_thread).ok_or_else(|| {
                        Error::new(ErrorCode::BadState, "Codex child state missing")
                    })?;
                    state
                        .record_unclassified(
                            child_thread,
                            &mut self.sink,
                            &host,
                            &credential,
                            site,
                            native_tag,
                        )
                        .await?;
                }
                self.observe_child_spawn(child_thread, &raw_item, false, turn)
                    .await?;
            }
            "item/completed" => {
                let raw_item = params.get("item").cloned().unwrap_or(Value::Null);
                let turn = params["turnId"].as_str();
                if self
                    .observe_sub_agent_activity(method, child_thread, &raw_item, turn)
                    .await?
                {
                    return Ok(());
                }
                if let Some((site, native_tag, _)) = unclassified_native_item(&raw_item) {
                    let host = self.host.clone();
                    let credential = self.credential.clone();
                    let state = self.child_states.get_mut(child_thread).ok_or_else(|| {
                        Error::new(ErrorCode::BadState, "Codex child state missing")
                    })?;
                    state
                        .record_unclassified(
                            child_thread,
                            &mut self.sink,
                            &host,
                            &credential,
                            site,
                            native_tag,
                        )
                        .await?;
                }
                self.observe_child_spawn(child_thread, &raw_item, true, turn)
                    .await?;
                let item_type = raw_item
                    .get("type")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                if item_type == "agentMessage" {
                    self.complete_child_message(child_thread, &raw_item, &params)
                        .await?;
                }
            }
            "turn/completed" => {
                self.complete_child_turn(child_thread, params).await?;
            }
            "model/rerouted" => {
                let thread_id = params.get("threadId").and_then(Value::as_str);
                let turn_id = params.get("turnId").and_then(Value::as_str);
                let from_model = params.get("fromModel").and_then(Value::as_str);
                let model = params.get("toModel").and_then(Value::as_str);
                let reason = params.get("reason").and_then(Value::as_str);
                if thread_id == Some(child_thread)
                    && let (Some(turn_id), Some(model)) = (turn_id, model)
                    && let Some(from_model) = from_model
                    && reason == Some("highRiskCyberActivity")
                    && crate::native::turn_model::valid_model_evidence(from_model, &self.secrets)
                    && let Some(state) = self.child_states.get_mut(child_thread)
                    && state.lifecycle.active_turn.as_deref() == Some(turn_id)
                {
                    state.effective_model =
                        crate::native::turn_model::valid_model_evidence(model, &self.secrets)
                            .then(|| (turn_id.to_owned(), model.to_owned()));
                }
            }
            "thread/tokenUsage/updated" => {
                self.note_child_token_usage(child_thread, &params).await?;
            }
            // This notification is process-account evidence, never child quota.
            "account/rateLimits/updated" => {}
            "warning" => {
                let policy = SecretPolicy::new(self.secrets.iter().cloned());
                let state = self
                    .child_states
                    .get_mut(child_thread)
                    .ok_or_else(|| Error::new(ErrorCode::BadState, "Codex child state missing"))?;
                let malformed_before = state.warnings.malformed_dropped();
                let observed = state
                    .warnings
                    .observe(Some(child_thread), params, &policy)?;
                let malformed = state.warnings.malformed_dropped() > malformed_before;
                if let Some(batch) = observed {
                    state
                        .commit_warning(&mut self.sink, &self.host, &self.credential, batch)
                        .await?;
                }
                if malformed {
                    self.warnings.record_malformed_dropped();
                }
                self.status.malformed_warnings_dropped = self.warnings.malformed_dropped();
            }
            "mcpServer/startupStatus/updated" => {
                let policy = SecretPolicy::new(self.secrets.iter().cloned());
                let state = self
                    .child_states
                    .get_mut(child_thread)
                    .ok_or_else(|| Error::new(ErrorCode::BadState, "Codex child state missing"))?;
                let malformed_before = state.warnings.malformed_dropped();
                let observed =
                    state
                        .warnings
                        .observe_startup_status(Some(child_thread), params, &policy)?;
                let malformed = state.warnings.malformed_dropped() > malformed_before;
                if let Some(batch) = observed {
                    state
                        .commit_warning(&mut self.sink, &self.host, &self.credential, batch)
                        .await?;
                }
                if malformed {
                    self.warnings.record_malformed_dropped();
                }
                self.status.malformed_warnings_dropped = self.warnings.malformed_dropped();
            }
            _ if is_advisory_notification(method) => {}
            _ => {
                let host = self.host.clone();
                let credential = self.credential.clone();
                let state = self
                    .child_states
                    .get_mut(child_thread)
                    .ok_or_else(|| Error::new(ErrorCode::BadState, "Codex child state missing"))?;
                state
                    .record_unclassified(
                        child_thread,
                        &mut self.sink,
                        &host,
                        &credential,
                        "codex.native_rpc.notification",
                        method,
                    )
                    .await?;
            }
        }
        Ok(())
    }

    async fn note_child_token_usage(&mut self, child_thread: &str, params: &Value) -> Result<()> {
        let notification: NativeThreadTokenUsageUpdatedNotification =
            serde_json::from_value(params.clone()).map_err(|_| {
                Error::new(
                    ErrorCode::NativeProtocol,
                    "Codex child thread/tokenUsage/updated did not match the 0.167 schema",
                )
            })?;
        if notification.thread_id != child_thread || notification.turn_id.trim().is_empty() {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Codex child token usage did not belong to its exact thread and turn",
            ));
        }
        let state = self
            .child_states
            .get_mut(child_thread)
            .ok_or_else(|| Error::new(ErrorCode::BadState, "Codex child state missing"))?;
        if state.lifecycle.active_turn.as_deref() == Some(notification.turn_id.as_str()) {
            observe_turn_usage(&mut state.turn_usage, &notification.token_usage);
        }
        if let Some((turn_id, snapshots)) = state.late_turn_usage.as_mut()
            && turn_id == &notification.turn_id
            && observe_turn_usage(snapshots, &notification.token_usage)
            && let Some(usage) = snapshots.as_ref().and_then(TurnUsageSnapshots::expenditure)
        {
            let (native_id, data) = late_turn_report(child_thread, &notification.turn_id, &usage)?;
            state
                .commit_event(
                    &mut self.sink,
                    &self.host,
                    &self.credential,
                    "turn.usage",
                    native_id,
                    data,
                )
                .await?;
        }
        Ok(())
    }

    async fn complete_child_message(
        &mut self,
        child_thread: &str,
        item: &Value,
        params: &Value,
    ) -> Result<()> {
        let item_id = item
            .get("id")
            .and_then(Value::as_str)
            .filter(|id| !id.is_empty())
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::NativeProtocol,
                    "Codex child agentMessage omitted item id",
                )
            })?;
        let text = item.get("text").and_then(Value::as_str).ok_or_else(|| {
            Error::new(
                ErrorCode::NativeProtocol,
                "Codex child agentMessage omitted text",
            )
        })?;
        let policy = SecretPolicy::new(self.secrets.iter().cloned());
        let text = policy.redact_text(text);
        let turn_id = child_message_turn_id(
            params,
            self.child_states
                .get(child_thread)
                .and_then(|state| state.lifecycle.active_turn.as_deref()),
        );
        let mut data = json!({
            "turn_id": turn_id.as_str(),
            "text": text,
        });
        if let Some(phase) = super::native_message_phase(item) {
            data["phase"] = Value::String(phase.to_owned());
        }
        let host = self.host.clone();
        let credential = self.credential.clone();
        let sink = &mut self.sink;
        let state = self
            .child_states
            .get_mut(child_thread)
            .ok_or_else(|| Error::new(ErrorCode::BadState, "Codex child state missing"))?;
        let native_id = event_id(child_thread, &turn_id, item_id, "message.completed")?;
        state
            .commit_message(sink, &host, &credential, native_id, data)
            .await
            .map(|_| ())
    }

    async fn complete_child_turn(&mut self, child_thread: &str, params: Value) -> Result<()> {
        let native_status = params
            .pointer("/turn/status")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned();
        let notification: NativeTurnCompletedNotification = serde_json::from_value(params)
            .map_err(|_| {
                Error::new(
                    ErrorCode::NativeProtocol,
                    "Codex child turn/completed schema mismatch",
                )
            })?;
        self.settle_spawn_window_for(child_thread);
        let turn = notification.turn;
        let mut data = json!({"turn_id": turn.id, "status": turn_status(&turn.status)});
        let policy = SecretPolicy::new(self.secrets.iter().cloned());
        attach_native_error(&mut data, turn.error.as_ref(), &policy);
        let terminal = ChildTerminal {
            turn_id: turn.id,
            status: turn.status,
            native_status,
            data,
        };
        let state = self
            .child_states
            .get(child_thread)
            .ok_or_else(|| Error::new(ErrorCode::BadState, "Codex child state missing"))?;
        let effective_model = state
            .effective_model
            .as_ref()
            .filter(|(turn_id, _)| turn_id == &terminal.turn_id)
            .map(|(_, model)| model.clone());
        if effective_model.is_none()
            && terminal.status != NativeTurnStatus::InProgress
            && self.accept_frames
            && self.child_readbacks.len() < MAX_CHILD_THREADS
            && let Some(home) = self.codex_home.clone()
        {
            let native = self.native.clone();
            let secrets = self.secrets.clone();
            let child = child_thread.to_owned();
            let native_ref = state.binding.native_ref.clone();
            self.child_terminal_readbacks.insert(child.clone());
            self.child_readbacks.spawn(async move {
                let model = super::read_child_turn_model(
                    &native,
                    &home,
                    &native_ref,
                    &child,
                    &terminal.turn_id,
                    &secrets,
                )
                .await;
                ChildReadback::TurnModel {
                    child,
                    terminal,
                    model,
                }
            });
            return Ok(());
        }
        self.finish_child_turn(child_thread, terminal, effective_model)
            .await
    }

    async fn finish_child_turn(
        &mut self,
        child_thread: &str,
        terminal: ChildTerminal,
        effective_model: Option<String>,
    ) -> Result<()> {
        let ChildTerminal {
            turn_id,
            status,
            native_status,
            mut data,
        } = terminal;
        let host = self.host.clone();
        let credential = self.credential.clone();
        let sink = &mut self.sink;
        let state = self
            .child_states
            .get_mut(child_thread)
            .ok_or_else(|| Error::new(ErrorCode::BadState, "Codex child state missing"))?;
        if status == NativeTurnStatus::InProgress {
            return state
                .record_gap(
                    sink,
                    &host,
                    &credential,
                    "Codex child turn/completed carried nonterminal inProgress status",
                )
                .await;
        }
        if matches!(&status, NativeTurnStatus::Other) {
            state
                .record_unclassified(
                    child_thread,
                    sink,
                    &host,
                    &credential,
                    "codex.native_rpc.turn_status",
                    &native_status,
                )
                .await?;
        }
        let status_text = turn_status(&status);
        if let Some(model) = effective_model {
            data["effective_model"] = Value::String(model);
        }
        if matches!(&status, NativeTurnStatus::Other) {
            data["outcome"] = json!("unknown");
        }
        let active = state.lifecycle.active_turn.as_deref() == Some(turn_id.as_str());
        let snapshots = active.then(|| state.turn_usage.take()).flatten();
        let turn_usage = snapshots.as_ref().and_then(TurnUsageSnapshots::expenditure);
        if let Some(usage) = turn_usage {
            data["usage"] = serde_json::to_value(usage).map_err(|_| {
                Error::new(
                    ErrorCode::Internal,
                    "Codex child turn usage could not be encoded",
                )
            })?;
        }
        if let Some(text) = state.final_text.as_deref() {
            attach_final_text(&mut data, text);
        }
        let native_id = event_id(child_thread, &turn_id, &turn_id, "turn.completed")?;
        state
            .commit_event(sink, &host, &credential, "turn.completed", native_id, data)
            .await?;
        if state
            .late_turn_usage
            .as_ref()
            .is_none_or(|(turn, _)| turn != &turn_id)
        {
            state.late_turn_usage = Some((turn_id, snapshots));
        }
        if active || state.lifecycle.active_turn.is_none() {
            state.final_text = None;
            state.effective_model = None;
            state.lifecycle.completed(Some(&status_text));
        }
        Ok(())
    }

    async fn observe_child_spawn(
        &mut self,
        parent_thread: &str,
        item: &Value,
        completed: bool,
        turn: Option<&str>,
    ) -> Result<()> {
        let Some((item_id, receivers)) = spawn_call(item) else {
            return Ok(());
        };
        if !completed {
            return match self.children.spawn_started(parent_thread, item_id, turn) {
                Ok(()) => Ok(()),
                Err(reason) => self.record_child_spawn_gap(parent_thread, reason).await,
            };
        }
        let owned = self.status.thread_id.as_deref().unwrap_or(parent_thread);
        let outcome =
            self.children
                .spawn_completed(parent_thread, owned, &item_id, &receivers, turn);
        for receiver in &receivers {
            if self.children.is_bound(receiver) {
                self.children
                    .parents
                    .insert(receiver.clone(), parent_thread.to_owned());
            }
        }
        self.collect_orphan_child_state();
        match outcome {
            Ok(()) => self.ensure_nested_receivers(&receivers).await,
            Err(reason) => {
                let confirmed: Vec<String> = receivers
                    .iter()
                    .filter(|receiver| self.children.is_bound(receiver))
                    .cloned()
                    .collect();
                let ensure_error = self.ensure_nested_receivers(&confirmed).await.err();
                let gap_result = self.record_child_spawn_gap(parent_thread, reason).await;
                if let Some(error) = ensure_error {
                    return Err(error);
                }
                gap_result
            }
        }
    }

    async fn ensure_nested_receivers(&mut self, receivers: &[String]) -> Result<()> {
        let mut first_error = None;
        for receiver in receivers {
            if let Err(error) = Box::pin(self.ensure_child_registered(receiver)).await
                && first_error.is_none()
            {
                first_error = Some(error);
            }
        }
        if let Some(error) = first_error {
            return Err(error);
        }
        Ok(())
    }

    async fn record_child_spawn_gap(&mut self, parent_thread: &str, reason: &str) -> Result<()> {
        if self.child_states.contains_key(parent_thread) {
            let host = self.host.clone();
            let credential = self.credential.clone();
            let sink = &mut self.sink;
            if let Some(state) = self.child_states.get_mut(parent_thread) {
                return state.record_gap(sink, &host, &credential, reason).await;
            }
        }
        self.record_gap(reason).await
    }
}
/// A `spawnAgent` collab call: its item id and the spawned thread ids
/// (`receiverThreadIds`, filled once the spawn completes).
pub(super) fn spawn_call(item: &Value) -> Option<(String, Vec<String>)> {
    if item.get("type").and_then(Value::as_str) != Some("collabAgentToolCall")
        || item.get("tool").and_then(Value::as_str) != Some("spawnAgent")
    {
        return None;
    }
    let item_id = item
        .get("id")
        .and_then(Value::as_str)
        .filter(|id| !id.trim().is_empty())?;
    let receivers = item
        .get("receiverThreadIds")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .filter(|receiver| !receiver.trim().is_empty())
        .map(str::to_owned)
        .collect();
    Some((item_id.to_owned(), receivers))
}

pub(super) fn started_child(item: &Value) -> Option<&str> {
    let activity = SubAgentActivity::from_item(item)?;
    (activity.kind == "started").then_some(activity.thread)
}

struct SubAgentActivity<'a> {
    thread: &'a str,
    kind: &'a str,
    item_id: &'a str,
}

impl<'a> SubAgentActivity<'a> {
    fn from_item(item: &'a Value) -> Option<Self> {
        if item["type"].as_str() != Some("subAgentActivity") {
            return None;
        }
        let thread = item["agentThreadId"]
            .as_str()
            .filter(|id| !id.trim().is_empty())?;
        let item_id = item["id"].as_str().filter(|id| !id.trim().is_empty())?;
        let kind = item["kind"].as_str().filter(|kind| {
            matches!(
                *kind,
                "started" | "interacted" | "interrupted" | "completed"
            )
        })?;
        Some(Self {
            thread,
            kind,
            item_id,
        })
    }
}

/// Encoded size of one buffered child frame, shared by buffering,
/// flushing, and overflow accounting so discarded bytes are released exactly.
fn child_frame_size(frame: &BufferedNativeFrame) -> usize {
    match frame {
        BufferedNativeFrame::Notification { method, params } => {
            serde_json::to_vec(&json!({"method": method, "params": params}))
                .map(|bytes| bytes.len())
                .unwrap_or(256)
        }
        BufferedNativeFrame::Request { id, method, params } => {
            serde_json::to_vec(&json!({"id": id, "method": method, "params": params}))
                .map(|bytes| bytes.len())
                .unwrap_or(256)
        }
    }
}

/// The exact already-selected native turn id for a child message: the
/// notification's `turnId`, else the child's active turn, else empty. Owned
/// so the immutable selection ends before the child state is borrowed mutably.
fn child_message_turn_id(params: &Value, active_turn_id: Option<&str>) -> String {
    params
        .get("turnId")
        .and_then(Value::as_str)
        .or(active_turn_id)
        .unwrap_or_default()
        .to_owned()
}

/// The thread a native frame belongs to: `threadId` on notifications and
/// server requests, or `thread.id` on thread notifications.
fn frame_thread_id(params: &Value) -> Option<&str> {
    params.get("threadId").and_then(Value::as_str).or_else(|| {
        params
            .get("thread")
            .and_then(|thread| thread.get("id"))
            .and_then(Value::as_str)
    })
}

fn readback_parent(thread: &Value) -> Option<&str> {
    let source_parent = spawned_parent_thread(thread);
    let thread_parent = top_level_parent_thread(thread);
    match (source_parent, thread_parent) {
        (Some(source), Some(parent)) if source != parent => None,
        _ => thread_parent.or(source_parent),
    }
}

pub(super) fn spawned_item_id(thread: &Value) -> Option<&str> {
    let spawn = thread.get("source")?.get("subAgent")?.get("thread_spawn")?;
    spawn
        .get("call_id")
        .or_else(|| spawn.get("item_id"))
        .and_then(Value::as_str)
        .filter(|id| !id.trim().is_empty())
}

/// The parent of a subagent thread, from the installed 0.167.1 v2
/// `SessionSource` subagent shape
/// `{"subAgent": {"thread_spawn": {"parent_thread_id": ...}}}`.
pub(super) fn spawned_parent_thread(thread: &Value) -> Option<&str> {
    thread
        .get("source")?
        .get("subAgent")?
        .get("thread_spawn")?
        .get("parent_thread_id")?
        .as_str()
        .filter(|parent| !parent.trim().is_empty())
}

/// The parent of a subagent thread, from the installed 0.167.1 v2 `Thread`
/// shape's new top-level `parentThreadId`, which the schema sets only when
/// the thread is a subagent. Accepted as an additional confirmation path
/// alongside [`spawned_parent_thread`].
pub(super) fn top_level_parent_thread(thread: &Value) -> Option<&str> {
    thread
        .get("parentThreadId")
        .and_then(Value::as_str)
        .filter(|parent| !parent.trim().is_empty())
}
