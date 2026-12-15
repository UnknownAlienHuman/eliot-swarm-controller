use super::*;
use crate::rpc_latency::StoreChecks as _;
use eliot_core::api::{
    ClaimListRequest, GitView, MAX_WAIT_CHANGED_FILES, MAX_WAIT_COMMITS, MAX_WAIT_FILE_PATH_BYTES,
    WaitChangedFile, WaitChangedFiles, WaitFact, WaitFacts, WaitGoalCheck, advisory_claim_matches,
};
use std::collections::BTreeSet;

const WAIT_CHANGED_FILES_READ: usize = MAX_WAIT_CHANGED_FILES + 1;
use eliot_core::api::{MAX_SWARM_WAIT_MS, MAX_SWARM_WAIT_TARGETS, MAX_WAIT_FRAME_BYTES};

/// One locked snapshot of a frozen wait set: per-entry results plus the
/// wake filter (watched Agents and commands, and the caller's mailbox for a
/// `mailbox` wait) and that mailbox's delivery watermark. All Store reads
/// happen under a single lock so entries never mix generations across a
/// concurrent commit.
struct WaitSnapshot {
    results: Vec<WaitEntryResult>,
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
    branch: Result<Option<String>>,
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

    fn wait_snapshot_locked(
        store: &impl crate::rpc_latency::StoreChecks,
        request: &SwarmWaitRequest,
        principal: &Principal,
        mailbox: Option<&str>,
        marks: &UnknownMarks,
    ) -> Result<WaitSnapshot> {
        let unknown_causes = &marks.causes;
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
            branch: Ok(None),
        };
        for id in &request.commands {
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
            if let (Some(target), Some(generation)) = (command.target.as_deref(), generation)
                && hierarchy::authorize_agent_read(store, principal, target, Some(generation))
                    .is_ok()
            {
                entry.branch = store.child_worktree_branch(target, generation);
            }
            pending.push(entry);
        }
        for turn_ref in &request.turns {
            let id = turn_ref.canonical_id();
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
        // Bounded retained `final_text` for completed bound turns within one
        // response frame budget. A withheld tail marks `truncated` without its
        // body.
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
            let mut result = WaitEntryResult::new(entry.kind, entry.id, status)
                .with_turn(bound.agent.clone(), bound.generation, bound.turn_id.clone())
                .with_branch(store.child_worktree_branch(&bound.agent, bound.generation));
            result.resolution_source = bound.turn.resolution_source;
            if bound.turn.state == TurnState::Completed
                && let Some(text) = bound.turn.final_text.as_deref()
            {
                result = result.with_final_text(text, remaining);
                remaining -= result.final_text.as_ref().map_or(0, String::len);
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

    /// Attach one bounded fact snapshot per visible settled Agent turn.
    /// Called only after a wait's final Store snapshot, never inside its poll
    /// loop; repeated targets for the same turn share the read.
    async fn attach_wait_facts(&self, results: &mut [WaitEntryResult], principal: &Principal) {
        let mut by_turn: HashMap<(String, i64, Option<String>), WaitFacts> = HashMap::new();
        for entry in results {
            if !matches!(
                entry.status.as_str(),
                "succeeded" | "failed" | "interrupted"
            ) {
                continue;
            }
            let (Some(agent), Some(generation)) = (entry.agent.as_deref(), entry.generation) else {
                continue;
            };
            let key = (agent.to_owned(), generation, entry.turn_id.clone());
            let facts = if let Some(facts) = by_turn.get(&key) {
                facts.clone()
            } else {
                let facts = self
                    .wait_facts(agent, generation, entry.turn_id.as_deref(), principal)
                    .await;
                by_turn.insert(key, facts.clone());
                facts
            };
            entry.facts = facts;
        }
    }

    /// Read generation-bound edit and Goal facts alongside one cached Git
    /// observation and its live claims. Missing, stale or partial evidence is
    /// left explicitly unobserved.
    async fn wait_facts(
        &self,
        agent: &str,
        generation: i64,
        turn_id: Option<&str>,
        principal: &Principal,
    ) -> WaitFacts {
        let mut facts = WaitFacts::unobserved();
        let caller = principal_name(principal);
        let captured = {
            let Ok(store) = self.inner.store.readers().snapshot() else {
                return facts;
            };
            if hierarchy::authorize_agent_read(&store, principal, agent, Some(generation)).is_err()
            {
                return facts;
            }
            let Ok(Some(target)) = store.get_agent(agent) else {
                return facts;
            };
            if target.generation != generation {
                return facts;
            }
            if target.parent.is_none() {
                return facts;
            }
            let edits = store
                .list_agent_edits(agent, generation, None, WAIT_CHANGED_FILES_READ)
                .ok();
            let goal = store.goal_get(agent, "eliot").ok().flatten();
            let claims = store
                .claim_list(
                    &caller,
                    &ClaimListRequest {
                        project: None,
                        agent: Some(agent.to_owned()),
                    },
                    super::now_ms(),
                )
                .ok();
            let exclusively_bound = !target.state.is_terminal()
                && target.workspace.as_deref().is_some_and(|workspace| {
                    store
                        .workspace_owner_counts()
                        .ok()
                        .and_then(|counts| counts.get(workspace).copied())
                        == Some(1)
                });
            let commits = exclusively_bound
                .then(|| store.observed_git_commits(agent, generation, MAX_WAIT_COMMITS + 1))
                .and_then(Result::ok);
            let settled_at = turn_id
                .and_then(|turn| store.get_turn(agent, generation, turn).ok().flatten())
                .and_then(|turn| turn.completed_at);
            (
                target,
                edits,
                goal,
                claims,
                exclusively_bound,
                commits,
                settled_at,
            )
        };
        let (target, edits, goal, claims, exclusively_bound, commits, settled_at) = captured;
        if let Some(edits) = edits.as_ref().filter(|edits| !edits.is_empty()) {
            facts.changed_files = observed_changes(
                edits
                    .iter()
                    .map(|edit| (edit.path.as_str(), edit.updated_at)),
            );
        }
        if let Some(goal) = goal
            && goal.agent == agent
            && goal.generation == generation
            && let (Some(exit_code), Some(checked_at)) =
                (goal.counters.last_exit_code, goal.counters.last_check_at)
        {
            facts.last_goal_check = WaitFact::Observed(WaitGoalCheck {
                exit_code,
                checked_at,
            });
        }

        let active_claims = claims
            .as_ref()
            .filter(|claims| !claims.truncated && !claims.claims.is_empty());
        if let Some(claims) = active_claims
            && edits.as_ref().is_some_and(|edits| {
                edits.iter().any(|edit| {
                    claims
                        .claims
                        .iter()
                        .all(|claim| !advisory_claim_matches(&claim.glob, &edit.path))
                })
            })
        {
            // An attributed mismatch proves an outside edit even when the
            // shared workspace prevents a complete false/true workspace claim.
            facts.outside_claims = WaitFact::Observed(true);
        }

        if exclusively_bound
            && let Some(settled_at) = settled_at
            && let Ok(GitView::Data(view)) = self.inner.monitoring.git_view(&target).await
            && view.available
            && view
                .observed_at
                .is_some_and(|observed_at| observed_at >= settled_at)
        {
            if let Some(counts) = view.line_counts {
                facts.line_counts = WaitFact::Observed(counts);
            }
            if view.history_complete == Some(true)
                && let Some(commits) = commits
                && commits.len() <= MAX_WAIT_COMMITS
            {
                facts.commits = WaitFact::Observed(commits);
            }
            if view.complete == Some(true)
                && view.base_complete == Some(true)
                && view.base_oid.is_some()
                && let (Some(dirty), Some(committed_paths), Some(observed_at)) = (
                    view.dirty.as_ref(),
                    view.committed_paths.as_ref(),
                    view.observed_at,
                )
            {
                let mut paths: BTreeSet<&str> =
                    dirty.iter().map(|file| file.path.as_str()).collect();
                paths.extend(committed_paths.iter().map(String::as_str));
                facts.changed_files =
                    observed_changes(paths.iter().map(|path| (*path, observed_at)));
                if let Some(claims) = active_claims {
                    let outside = facts.outside_claims == WaitFact::Observed(true)
                        || paths.iter().any(|path| {
                            claims
                                .claims
                                .iter()
                                .all(|claim| !advisory_claim_matches(&claim.glob, path))
                        });
                    facts.outside_claims = WaitFact::Observed(outside);
                }
            }
        }
        facts
    }
}

fn observed_changes<'a>(
    mut paths: impl Iterator<Item = (&'a str, i64)>,
) -> WaitFact<WaitChangedFiles> {
    let mut files = Vec::new();
    let mut truncated = false;
    for (path, observed_at) in paths.by_ref().take(MAX_WAIT_CHANGED_FILES) {
        if path.trim().is_empty()
            || path.len() > MAX_WAIT_FILE_PATH_BYTES
            || path.chars().any(char::is_control)
        {
            truncated = true;
            continue;
        }
        files.push(WaitChangedFile {
            path: path.to_owned(),
            observed_at,
        });
    }
    truncated |= paths.next().is_some();
    WaitFact::Observed(WaitChangedFiles { files, truncated })
}
