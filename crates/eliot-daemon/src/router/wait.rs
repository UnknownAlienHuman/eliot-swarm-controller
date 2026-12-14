use super::*;
use eliot_core::api::{
    MAX_SWARM_WAIT_MS, MAX_SWARM_WAIT_TARGETS, MAX_WAIT_FINAL_TEXT_BYTES, MAX_WAIT_FRAME_BYTES,
};

/// One locked snapshot of a frozen wait set: per-entry results plus the
/// wake filter (watched Agents and commands, and the caller's mailbox for a
/// `mailbox` wait) and that mailbox's delivery watermark. All Store reads
/// happen under a single lock so entries never mix generations across a
/// concurrent commit.
pub(super) struct WaitSnapshot {
    pub(super) results: Vec<WaitEntryResult>,
    watch_agents: HashSet<String>,
    watch_commands: HashSet<String>,
    mailbox: Option<String>,
    mail_current: Option<i64>,
    mail_arrived: bool,
}

impl WaitSnapshot {
    /// Wake only on facts that can move one of our entries (command
    /// settlement, or a watched Agent's command/turn/session/request/agent
    /// frame) or on a delivery to our own mailbox; streaming progress and
    /// every other Agent's traffic keep waiting without a re-snapshot.
    fn watches(&self, event: &Event) -> bool {
        if event.kind == "mail.delivered" {
            return event.agent.is_some() && event.agent == self.mailbox;
        }
        if event
            .data
            .get("command_id")
            .and_then(Value::as_str)
            .is_some_and(|id| self.watch_commands.contains(id))
        {
            return true;
        }
        ["command.", "turn.", "session.", "request.", "agent."]
            .iter()
            .any(|prefix| event.kind.starts_with(prefix))
            && event
                .agent
                .as_deref()
                .is_some_and(|agent| self.watch_agents.contains(agent))
    }
}

/// Subscribe-then-snapshot long-poll shared by `swarm.wait`, `mail.inbox`
/// and `var.get` (see `Router::long_poll`).
pub(crate) struct LongPoll {
    receiver: broadcast::Receiver<Event>,
    deadline: Instant,
}

impl LongPoll {
    /// Wait for the next bus event `wakes` accepts (a lag also wakes):
    /// true means snapshot again, false means the deadline passed and the
    /// last snapshot is the answer.
    pub(crate) async fn wake(&mut self, wakes: impl Fn(&Event) -> bool) -> Result<bool> {
        loop {
            if Instant::now() >= self.deadline {
                return Ok(false);
            }
            match timeout_at(self.deadline, self.receiver.recv()).await {
                Ok(Ok(event)) if !wakes(&event) => continue,
                Ok(Ok(_)) | Ok(Err(broadcast::error::RecvError::Lagged(_))) => return Ok(true),
                Ok(Err(broadcast::error::RecvError::Closed)) => {
                    return Err(Error::new(ErrorCode::Unavailable, "event bus is closed"));
                }
                Err(_) => return Ok(false),
            }
        }
    }
}

/// A resolved bound turn carried through unknown-masking to encoding.
struct BoundTurn {
    agent: String,
    generation: i64,
    turn_id: String,
    turn: Turn,
}

/// One wait entry pending its turn data: either a leaf status or an
/// index into the shared bound-turn list.
struct PendingEntry {
    kind: &'static str,
    id: String,
    leaf: String,
    bound: Option<usize>,
    command_unknown: bool,
    excerpt_allowed: bool,
    branch: Result<Option<String>>,
}

/// Digest options for one wait snapshot; the default is a plain wait.
#[derive(Clone, Copy, Default)]
pub(super) struct WaitScope<'a> {
    /// Registration-time mask: masked entries read `not_visible`.
    pub(super) hidden: Option<&'a [bool]>,
    /// Mailbox whose live scope gates each turn identity and excerpt.
    pub(super) excerpt_recipient: Option<&'a str>,
    /// Fair water-fill excerpts instead of the first-come frame budget.
    pub(super) fair_budget: bool,
}

/// In-memory unknown marks captured before a snapshot's Store guard.
pub(super) struct UnknownMarks {
    pub(super) causes: HashMap<String, String>,
    pub(super) memory: Vec<String>,
}

impl Router {
    pub(super) async fn swarm_wait(
        &self,
        params: RpcParams<'_, eliot_core::api::SwarmWaitRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::SwarmWaitResponse>> {
        let request: SwarmWaitRequest = params.decode()?;
        request.validate()?;
        match principal {
            Principal::Owner | Principal::Agent { .. } => {}
            Principal::MemoryInference { .. }
            | Principal::RemoteAccess(..)
            | Principal::Attempt(..)
            | Principal::Swarm(_) => {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "this principal cannot wait on tasks",
                ));
            }
        }
        if request.total() > MAX_SWARM_WAIT_TARGETS {
            return Err(Error::new(
                ErrorCode::Invalid,
                "wait requires 1..=256 captured entries",
            ));
        }
        // `mailbox` also ends the wait on new mail for the calling Agent; the
        // owner has no mailbox to watch.
        let mailbox = match (request.mailbox, principal) {
            (false, _) => None,
            (true, Principal::Agent { id, .. }) => Some(id.as_str()),
            (true, _) => {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "mailbox wait needs an Agent caller",
                ));
            }
        };
        let mode = request.mode.as_str();
        let mut poll = self.long_poll(request.wait_ms);
        // Only deliveries admitted after the first snapshot end a mailbox
        // wait: the watermark never drops on acknowledgement.
        let mut mail_base: Option<i64> = None;
        loop {
            let mut snapshot = self.wait_snapshot(&request, principal, mailbox).await?;
            if let Some(current) = snapshot.mail_current {
                snapshot.mail_arrived = current > *mail_base.get_or_insert(current);
            }
            if snapshot.mail_arrived
                || Self::wait_mode_completed(mode, &snapshot.results)
                || !poll.wake(|event| snapshot.watches(event)).await?
            {
                let mut results = snapshot.results;
                self.attach_wait_facts(&mut results, principal).await;
                return Self::encode_wait(
                    &request,
                    results,
                    !snapshot.mail_arrived,
                    snapshot.mail_arrived,
                );
            }
        }
    }

    /// Start a long-poll for `swarm.wait`, `mail.inbox` or `var.get`. It
    /// subscribes before the caller's first snapshot, so a commit racing
    /// that snapshot is either in it or buffered on the bus. The wait is
    /// clamped to `MAX_SWARM_WAIT_MS`, like `events.subscribe`.
    pub(super) fn long_poll(&self, wait_ms: u64) -> super::LongPoll {
        LongPoll {
            receiver: self.inner.bus.subscribe(),
            deadline: Instant::now() + Duration::from_millis(wait_ms.min(MAX_SWARM_WAIT_MS)),
        }
    }

    fn wait_mode_completed(mode: &str, results: &[WaitEntryResult]) -> bool {
        match mode {
            "all" => results.iter().all(WaitEntryResult::is_terminal),
            _ => results.iter().any(WaitEntryResult::is_terminal),
        }
    }

    fn encode_wait(
        request: &SwarmWaitRequest,
        results: Vec<WaitEntryResult>,
        timed_out: bool,
        mail_wake: bool,
    ) -> Result<RpcReply<SwarmWaitResponse>> {
        let completed = Self::wait_mode_completed(request.mode.as_str(), &results);
        let response = SwarmWaitResponse {
            mode: request.mode.clone(),
            completed,
            timed_out: timed_out && !completed,
            mail_wake,
            results,
        };
        request
            .validate_response(&response)
            .map_err(|_| Error::new(ErrorCode::Internal, "swarm.wait response is invalid"))?;
        RpcReply::encode_internal(response, "swarm.wait response could not be encoded")
    }

    /// Use one committed snapshot to authorize and read
    /// each command and bound turn, mask unknown turns, then encode bounded
    /// retained `final_text` for completed turns within the frame budget.
    /// `mailbox` names the calling Agent whose delivery watermark is read;
    /// the caller keeps the baseline across snapshots.
    async fn wait_snapshot(
        &self,
        request: &SwarmWaitRequest,
        principal: &Principal,
        mailbox: Option<&str>,
    ) -> Result<WaitSnapshot> {
        let (request, principal, mailbox) = (
            request.clone(),
            principal.clone(),
            mailbox.map(str::to_owned),
        );
        let router = self.clone();
        self.read_snapshot(move |store| {
            let causes = router.inner.bus.unknown_causes();
            let mut ids = router.inner.bus.unknown_ids();
            router.clear_terminal_unknowns_on(store, &mut ids);
            let memory = router.inner.bus.unknown_ids();
            Self::wait_snapshot_locked(
                store,
                &request,
                &principal,
                mailbox.as_deref(),
                WaitScope::default(),
                &UnknownMarks { causes, memory },
            )
        })
        .await
    }

    /// Capture the in-memory unknown marks before terminal-cache eviction:
    /// an uncertainty check must still see a marker whose command already
    /// settled, mirroring the old per-entry order (check first, evict while
    /// masking). Masking uses the post-clear ids, also like before. Taken
    /// before the snapshot's Store guard, so the guarded part never awaits.
    pub(super) async fn wait_unknown_marks(&self) -> UnknownMarks {
        let causes = self.inner.bus.unknown_causes();
        self.clear_terminal_unknown_cache().await;
        UnknownMarks {
            causes,
            memory: self.inner.bus.unknown_ids(),
        }
    }

    /// Snapshot every frozen entry inside the caller's Store guard with
    /// optional registration-time masking, delivery-time recipient scope
    /// checking and fair water-fill excerpt budgeting ([`WaitScope`]).
    /// Out-of-recipient-scope entries keep their status only, with no turn
    /// identity or `final_text` excerpt. Synchronous, so a caller can keep
    /// the same guard through a write that depends on the authorization.
    pub(super) fn wait_snapshot_locked(
        store: &impl crate::rpc_latency::StoreChecks,
        request: &SwarmWaitRequest,
        principal: &Principal,
        mailbox: Option<&str>,
        scope: WaitScope<'_>,
        marks: &UnknownMarks,
    ) -> Result<WaitSnapshot> {
        let WaitScope {
            hidden,
            excerpt_recipient,
            fair_budget,
        } = scope;
        let unknown_causes = &marks.causes;
        let recipient_principal = match excerpt_recipient {
            Some(recipient_id) => store
                .get_agent(recipient_id)?
                .map(|agent| Principal::Agent {
                    id: agent.id,
                    generation: agent.generation,
                }),
            None => None,
        };
        let mut pending: Vec<PendingEntry> = Vec::with_capacity(request.total());
        let mut bounds: Vec<BoundTurn> = Vec::new();
        let mut watch_agents: HashSet<String> = HashSet::new();
        let watch_commands: HashSet<String> = request.commands.iter().cloned().collect();
        let leaf_entry = |kind: &'static str, id: String, leaf: String| PendingEntry {
            kind,
            id,
            leaf,
            bound: None,
            command_unknown: false,
            excerpt_allowed: false,
            branch: Ok(None),
        };
        for (idx, id) in request.commands.iter().enumerate() {
            if hidden.is_some_and(|mask| mask.get(idx).copied().unwrap_or(false)) {
                pending.push(leaf_entry("command", id.clone(), "not_visible".to_owned()));
                continue;
            }
            let command = match store.get_command(id)? {
                Some(command) => command,
                None => {
                    let status = match store
                        .direct_launch_intent(&principal_name(principal), id)?
                        .map(|intent| intent.state)
                    {
                        Some(eliot_core::api::LaunchIntentState::Queued) => "still_running",
                        Some(eliot_core::api::LaunchIntentState::Rejected) => "failed",
                        _ => "not_found",
                    };
                    pending.push(leaf_entry("command", id.clone(), status.to_owned()));
                    continue;
                }
            };
            if let Err(error) =
                crate::router::hierarchy::authorize_command_read(store, principal, &command)
            {
                if error.code == ErrorCode::NotAllowed {
                    pending.push(leaf_entry("command", id.clone(), "not_visible".to_owned()));
                    continue;
                }
                return Err(error);
            }
            if let Some(target) = command.target.as_deref() {
                watch_agents.insert(target.to_owned());
            }
            let mut excerpt_allowed = match excerpt_recipient {
                None => true,
                Some(_) => recipient_principal.as_ref().is_some_and(|rp| {
                    crate::router::hierarchy::authorize_command_read(store, rp, &command).is_ok()
                }),
            };
            // Uncertain commands are terminal unknown, never still running.
            // This mirrors the command readback masking without mutating the
            // row.
            let command_unknown =
                command.state == CommandState::Unknown || unknown_causes.contains_key(&command.id);
            if let (Some(target), Some(generation), Some(turn_id)) = (
                command.target.as_deref(),
                command.generation,
                command.turn_id.as_deref(),
            ) {
                if let Err(error) = crate::router::hierarchy::authorize_agent_read(
                    store,
                    principal,
                    target,
                    Some(generation),
                ) {
                    if error.code == ErrorCode::NotAllowed {
                        pending.push(leaf_entry(
                            "command",
                            id.clone(),
                            if command_unknown {
                                "unknown".to_owned()
                            } else {
                                "not_visible".to_owned()
                            },
                        ));
                        continue;
                    }
                    return Err(error);
                }
                if excerpt_recipient.is_some() {
                    excerpt_allowed = excerpt_allowed
                        && recipient_principal.as_ref().is_some_and(|rp| {
                            crate::router::hierarchy::authorize_agent_read(
                                store,
                                rp,
                                target,
                                Some(generation),
                            )
                            .is_ok()
                        });
                }
                match store.get_turn(target, generation, turn_id)? {
                    Some(turn) => {
                        watch_agents.insert(target.to_owned());
                        bounds.push(BoundTurn {
                            agent: target.to_owned(),
                            generation,
                            turn_id: turn_id.to_owned(),
                            turn,
                        });
                        pending.push(PendingEntry {
                            kind: "command",
                            id: id.clone(),
                            leaf: String::new(),
                            bound: Some(bounds.len() - 1),
                            command_unknown,
                            excerpt_allowed,
                            branch: Ok(None),
                        });
                    }
                    // A command bound to a missing turn reads unknown, never
                    // still running.
                    None => pending.push(leaf_entry("command", id.clone(), "unknown".to_owned())),
                }
                continue;
            }
            let mut entry = leaf_entry(
                "command",
                id.clone(),
                if command_unknown {
                    "unknown".to_owned()
                } else {
                    match command.state {
                        CommandState::Applied => "succeeded",
                        CommandState::Rejected | CommandState::Failed => "failed",
                        CommandState::Cancelled => "interrupted",
                        CommandState::Unknown => "unknown",
                        CommandState::Accepted
                        | CommandState::Queued
                        | CommandState::Dispatched => "still_running",
                    }
                    .to_owned()
                },
            );
            let generation = match command.verb.as_str() {
                "launch" => Some(1),
                "send" => command.generation.or(command.expected_generation),
                _ => None,
            };
            if excerpt_allowed
                && let (Some(target), Some(generation)) = (command.target.as_deref(), generation)
                && hierarchy::authorize_agent_read(store, principal, target, Some(generation))
                    .is_ok()
                && (excerpt_recipient.is_none()
                    || recipient_principal.as_ref().is_some_and(|rp| {
                        hierarchy::authorize_agent_read(store, rp, target, Some(generation)).is_ok()
                    }))
            {
                entry.branch = store.child_worktree_branch(target, generation);
            }
            pending.push(entry);
        }
        for (t_idx, turn_ref) in request.turns.iter().enumerate() {
            let id = turn_ref.canonical_id();
            let idx = request.commands.len() + t_idx;
            if hidden.is_some_and(|mask| mask.get(idx).copied().unwrap_or(false)) {
                pending.push(leaf_entry("turn", id, "not_visible".to_owned()));
                continue;
            }
            if let Err(error) = crate::router::hierarchy::authorize_agent_read(
                store,
                principal,
                &turn_ref.agent,
                Some(turn_ref.generation),
            ) {
                if error.code == ErrorCode::NotAllowed {
                    pending.push(leaf_entry("turn", id, "not_visible".to_owned()));
                    continue;
                }
                return Err(error);
            }
            let excerpt_allowed = match excerpt_recipient {
                None => true,
                Some(_) => recipient_principal.as_ref().is_some_and(|rp| {
                    crate::router::hierarchy::authorize_agent_read(
                        store,
                        rp,
                        &turn_ref.agent,
                        Some(turn_ref.generation),
                    )
                    .is_ok()
                }),
            };
            match store.get_turn(&turn_ref.agent, turn_ref.generation, &turn_ref.turn_id)? {
                Some(turn) => {
                    watch_agents.insert(turn_ref.agent.clone());
                    bounds.push(BoundTurn {
                        agent: turn_ref.agent.clone(),
                        generation: turn_ref.generation,
                        turn_id: turn_ref.turn_id.clone(),
                        turn,
                    });
                    pending.push(PendingEntry {
                        kind: "turn",
                        id,
                        leaf: String::new(),
                        bound: Some(bounds.len() - 1),
                        command_unknown: false,
                        excerpt_allowed,
                        branch: Ok(None),
                    });
                }
                None => pending.push(leaf_entry("turn", id, "not_found".to_owned())),
            }
        }
        // Mask turns whose commands never proved native completion, in the
        // same lock as the reads above.
        let mut groups: HashMap<(String, i64), Vec<String>> = HashMap::new();
        for bound in &bounds {
            groups
                .entry((bound.agent.clone(), bound.generation))
                .or_default()
                .push(bound.turn_id.clone());
        }
        for ((agent, generation), turn_ids) in &groups {
            let masked =
                store.turns_with_unknown_commands(agent, *generation, turn_ids, &marks.memory)?;
            for bound in bounds.iter_mut() {
                if bound.agent == *agent
                    && bound.generation == *generation
                    && masked.contains(&bound.turn_id)
                {
                    bound.turn.state = TurnState::Unknown;
                    bound.turn.status = None;
                }
            }
        }
        let mail_current = match mailbox {
            Some(_) => Some(store.mail_mailbox_high_water(&principal_name(principal), None)?),
            None => None,
        };
        let fair_cap = if fair_budget {
            let text_lens: Vec<usize> = pending
                .iter()
                .filter_map(|entry| {
                    if !entry.excerpt_allowed {
                        return None;
                    }
                    let bound = &bounds[entry.bound?];
                    if bound.turn.state != TurnState::Completed {
                        return None;
                    }
                    let text = bound.turn.final_text.as_deref()?;
                    (!text.is_empty()).then_some(text.len().min(MAX_WAIT_FINAL_TEXT_BYTES))
                })
                .collect();
            if text_lens.is_empty() {
                usize::MAX
            } else {
                fair_excerpt_cap(&text_lens, MAX_WAIT_FRAME_BYTES)
            }
        } else {
            0
        };
        // Bounded retained `final_text` for completed bound turns within one
        // response frame budget. A withheld tail marks `truncated` without its
        // body. Entries outside recipient scope emit status-only results.
        let mut remaining = MAX_WAIT_FRAME_BYTES;
        let mut results = Vec::with_capacity(pending.len());
        for entry in pending {
            let Some(index) = entry.bound else {
                results.push(
                    WaitEntryResult::new(entry.kind, entry.id, entry.leaf)
                        .with_branch(entry.branch),
                );
                continue;
            };
            let bound = &bounds[index];
            let status = if entry.command_unknown {
                "unknown".to_owned()
            } else {
                Self::turn_entry_status(&bound.turn).to_owned()
            };
            if !entry.excerpt_allowed {
                results.push(WaitEntryResult::new(entry.kind, entry.id, status));
                continue;
            }
            let mut result = WaitEntryResult::new(entry.kind, entry.id, status)
                .with_turn(bound.agent.clone(), bound.generation, bound.turn_id.clone())
                .with_branch(store.child_worktree_branch(&bound.agent, bound.generation));
            result.resolution_source = bound.turn.resolution_source;
            if bound.turn.state == TurnState::Completed
                && let Some(text) = bound.turn.final_text.as_deref()
            {
                let budget = if fair_budget { fair_cap } else { remaining };
                result = result.with_final_text(text, budget);
                if !fair_budget {
                    remaining -= result.final_text.as_ref().map_or(0, String::len);
                }
            }
            results.push(result);
        }
        Ok(WaitSnapshot {
            results,
            watch_agents,
            watch_commands,
            mailbox: mailbox.map(str::to_owned),
            mail_current,
            mail_arrived: false,
        })
    }
    pub(super) fn turn_entry_status(turn: &Turn) -> &'static str {
        match turn.state {
            TurnState::Running => "still_running",
            TurnState::Unknown => "unknown",
            TurnState::Completed => {
                let outcome = turn
                    .outcome
                    .unwrap_or_else(|| TurnOutcome::classify_legacy_status(turn.status.as_deref()));
                match turn
                    .resolution_source
                    .map_or(outcome, |source| source.reported_outcome(outcome))
                {
                    TurnOutcome::Success => "succeeded",
                    TurnOutcome::Failure => "failed",
                    TurnOutcome::Interrupted => "interrupted",
                    TurnOutcome::Unknown => "unknown",
                }
            }
        }
    }
}
