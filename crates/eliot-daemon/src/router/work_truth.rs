//! Keeps each Agent's work recorded in Git from committed Store facts, and
//! moves work to a successor when its session can no longer continue it.
use super::routing::HandoffRoute;
use super::*;
use crate::work_truth::{self, TaskRecord, TaskSource};
use eliot_core::ErrorCode;
use eliot_core::api::HandoffReason;
use eliot_store::{
    AutomaticHandoff, BriefFacts, JournalTurn, TaskExportReadiness, TaskInputs, TaskInstruction,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
};
use tokio::sync::broadcast;

const JOURNAL_TEXT_BYTES: usize = 4 * 1024;
use eliot_core::api::MAX_TASK_SOURCES;
const MAX_TASK_SOURCE_BYTES: u64 = 256 * 1024;
/// A task text this short is a pointer: the file it names is the task.
const MAX_POINTER_TASK_BYTES: usize = 512;
const HANDOFF_BATCH: usize = 16;

pub(crate) async fn run_work_truth(
    router: Router,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()> {
    let mut events = router.inner.bus.subscribe();
    let mut deferred = BTreeSet::new();
    let mut retry_at = Instant::now();
    router.note_worker_task_running("work_truth");
    loop {
        if *shutdown.borrow() {
            return Ok(());
        }
        if Instant::now() >= retry_at {
            deferred.clear();
            retry_at = Instant::now() + Duration::from_secs(2);
        }
        let page = router
            .inner
            .store
            .lock()
            .await
            .work_truth_events(&deferred)?;
        if !page.is_empty() {
            for event in page {
                if *shutdown.borrow() {
                    return Ok(());
                }
                let skip = match router.record_work_fact(&event).await {
                    Ok(skip) => skip,
                    Err(error) => {
                        let agent = event.agent.as_deref().unwrap_or_default();
                        crate::logging::record(
                            &router.secret_policy_snapshot(),
                            "daemon.work_truth_failed",
                            &[
                                ("agent", agent),
                                ("seq", &event.seq.to_string()),
                                ("kind", &event.kind),
                            ],
                            Some(&error),
                        );
                        if matches!(event.kind.as_str(), "turn.completed" | "turn.resolved") {
                            deferred.insert(agent.to_owned());
                            continue;
                        }
                        None
                    }
                };
                let mut store = router.inner.store.lock().await;
                let recorded = store.advance_work_truth_cursor(&event, skip, now_ms())?;
                router.publish_locked(&recorded);
            }
            continue;
        }
        tokio::select! {
            _ = tokio::time::sleep_until(retry_at), if !deferred.is_empty() => {},
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() { return Ok(()); }
            }
            event = events.recv() => {
                if matches!(event, Err(broadcast::error::RecvError::Closed)) {
                    return Err(Error::new(ErrorCode::Unavailable, "work truth event bus is closed"));
                }
            }
        }
    }
}

pub(crate) async fn run_task_exports(
    router: Router,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()> {
    let mut events = router.inner.bus.subscribe();
    let mut journal = router.inner.store.task_control_journal.progress.subscribe();
    let mut retry = tokio::time::interval(Duration::from_secs(2));
    retry.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    router.note_worker_task_running("task_exports");
    // At startup recheck a blocked ref once, in case the Owner restored its parent.
    let mut retry_blocked = true;
    let mut after = String::new();
    let mut waiting_for_ack = false;
    loop {
        tokio::select! {
            _ = shutdown.wait_for(|stopping| *stopping) => return Ok(()),
            _ = retry.tick() => {},
            Ok(()) = journal.changed(), if waiting_for_ack => {},
            event = events.recv() => match event {
                Ok(event) if matches!(event.kind.as_str(), "task.created" | "task.edited") => {},
                Ok(_) => continue,
                Err(broadcast::error::RecvError::Lagged(_)) => {},
                Err(broadcast::error::RecvError::Closed) => return Err(Error::new(
                    ErrorCode::Unavailable, "Task export event bus is closed",
                )),
            }
        }
        waiting_for_ack = tokio::select! {
            _ = shutdown.wait_for(|stopping| *stopping) => return Ok(()),
            result = router.drain_task_exports(&mut after, retry_blocked) => result?,
        };
        if !waiting_for_ack {
            after.clear();
            retry_blocked = false;
        }
    }
}

impl Router {
    /// Return whether the current pass is waiting for the journal to be acknowledged.
    async fn drain_task_exports(&self, after: &mut String, retry_blocked: bool) -> Result<bool> {
        loop {
            let selection = self
                .inner
                .store
                .lock()
                .await
                .next_task_export(after, retry_blocked)?;
            let pending = match selection {
                TaskExportReadiness::AwaitingAck => return Ok(true),
                TaskExportReadiness::Ready(pending) => pending,
                TaskExportReadiness::Exhausted => break,
            };
            let text = work_truth::render_task_definition(
                &pending.task_id,
                pending.rev,
                &pending.definition,
            )?;
            let result = work_truth::export_task_revision(
                &self.inner.data_root,
                &pending.task_id,
                pending.rev,
                pending.parent_rev,
                pending.parent_oid.as_deref(),
                &text,
            )
            .await;
            match result {
                Ok(work_truth::TaskExportOutcome::Published(oid)) => {
                    self.inner.store.lock().await.record_task_export(
                        &pending.task_id,
                        pending.rev,
                        &oid,
                    )?;
                }
                Ok(work_truth::TaskExportOutcome::Conflict(reason)) => {
                    let id = ulid::Ulid::generate().to_string();
                    self.inner.store.lock().await.block_task_export(
                        &pending.task_id,
                        pending.rev,
                        reason,
                        &id,
                    )?;
                }
                Err(error) => {
                    crate::logging::record(
                        &self.secret_policy_snapshot(),
                        "daemon.task_export_failed",
                        &[
                            ("task_id", &pending.task_id),
                            ("rev", &pending.rev.to_string()),
                        ],
                        Some(&error),
                    );
                }
            }
            *after = pending.task_id;
        }
        self.deliver_task_export_notices().await?;
        Ok(false)
    }

    async fn deliver_task_export_notices(&self) -> Result<()> {
        let mut after = String::new();
        loop {
            let notice = self
                .inner
                .store
                .lock()
                .await
                .next_task_export_notice(&after)?;
            let Some(notice) = notice else { return Ok(()) };
            let message = format!(
                "Git export paused for Task {} revision {}. {} The committed definition is still available from the Store. Restore the expected Task ref and restart the daemon to recheck it.",
                notice.task_id, notice.rev, notice.reason,
            );
            match self
                .report_daemon_attention_with_id(&notice.id, message)
                .await
            {
                Ok(()) => self
                    .inner
                    .store
                    .lock()
                    .await
                    .acknowledge_task_export_notice(&notice)?,
                Err(error) => crate::logging::record(
                    &self.secret_policy_snapshot(),
                    "daemon.task_export_notice_failed",
                    &[("task_id", &notice.task_id)],
                    Some(&error),
                ),
            }
            after = notice.task_id;
        }
    }
}

/// A controlled Agent working in a project directory.
fn records_work(agent: &Agent) -> bool {
    !agent.observe_only
        && !agent.project.is_empty()
        && agent.workspace.is_some()
        && !agent.is_automatic_provider_probe()
        && !agent.is_goal_auditor()
}

fn journal_binding_unavailable() -> Error {
    Error::new(
        ErrorCode::Unavailable,
        "Terminal Agent turn has no proven SEND journal binding",
    )
}

fn journal_entry(
    agent: &str,
    generation: i64,
    profile: &str,
    turn_id: &str,
    turn: &JournalTurn,
    policy: &eliot_core::SecretPolicy,
) -> String {
    let at = jiff::civil::date(1970, 1, 1)
        .at(0, 0, 0, 0)
        .checked_add(jiff::SignedDuration::from_millis(turn.completed_at))
        .map_or_else(
            |_| turn.completed_at.to_string(),
            |at| {
                let precision = if at.subsec_nanosecond() == 0 { 0 } else { 3 };
                format!("{at:.precision$}+00:00")
            },
        );
    let report = eliot_core::bound_chars(
        &work_truth::redact_record(
            turn.final_text.as_deref().unwrap_or("(no final report)"),
            policy,
        ),
        JOURNAL_TEXT_BYTES,
    );
    format!(
        "## {at} {agent} generation {generation} on {profile} turn {turn_id} ({})\n{report}\n\n",
        turn.outcome
    )
}

/// Absolute text-file paths a task names.
fn referenced_files(text: &str) -> Vec<PathBuf> {
    let mut files: Vec<PathBuf> = Vec::new();
    for token in text.split_whitespace() {
        let token = token.trim_matches(|c: char| "\"'`()[]<>,;".contains(c));
        let token = token.trim_end_matches([':', '.']);
        let path = Path::new(token);
        let is_text = path
            .extension()
            .and_then(|extension| extension.to_str())
            .is_some_and(|extension| {
                extension.eq_ignore_ascii_case("md") || extension.eq_ignore_ascii_case("txt")
            });
        if is_text && path.is_absolute() && !files.iter().any(|known| known == path) {
            files.push(path.to_owned());
            if files.len() == MAX_TASK_SOURCES {
                break;
            }
        }
    }
    files
}

/// Path, size and hash of each file a task the Owner wrote names. When the
/// task is only a pointer to its file, that file is the task, so its redacted
/// text is saved too. A file holding a known secret gets neither hash nor copy.
fn read_task_files(text: &str, policy: &eliot_core::SecretPolicy) -> (Vec<Value>, Vec<TaskSource>) {
    let named = super::task_card::without_source_block(text);
    let pointer = named.trim().len() <= MAX_POINTER_TASK_BYTES;
    let (mut facts, mut sources) = (Vec::new(), Vec::new());
    for path in referenced_files(named) {
        if work_truth::is_credential_path(&path.to_string_lossy()) {
            continue;
        }
        let Ok(metadata) = std::fs::symlink_metadata(&path) else {
            continue;
        };
        if !metadata.is_file() {
            continue;
        }
        let bytes = (metadata.len() <= MAX_TASK_SOURCE_BYTES)
            .then(|| std::fs::read(&path).ok())
            .flatten()
            .filter(|bytes| {
                bytes.len() as u64 <= MAX_TASK_SOURCE_BYTES
                    && !policy.contains_text(&String::from_utf8_lossy(bytes))
            });
        let sha256 = bytes.as_deref().map(eliot_core::api::inference::sha256_hex);
        let captured = bytes
            .filter(|_| pointer)
            .and_then(|bytes| String::from_utf8(bytes).ok())
            .and_then(|content| {
                let name = source_name(&path, &sources)?;
                sources.push(TaskSource {
                    name: name.clone(),
                    text: work_truth::redact_record(&content, policy),
                });
                Some(format!("sources/{name}"))
            });
        facts.push(json!({
            "path": path.to_string_lossy(),
            "bytes": metadata.len(),
            "sha256": sha256,
            "captured": captured,
        }));
    }
    (facts, sources)
}

/// A distinct tree entry name for a saved task file.
fn source_name(path: &Path, taken: &[TaskSource]) -> Option<String> {
    let name = path.file_name()?.to_str()?;
    if name.chars().any(char::is_control) {
        return None;
    }
    let mut candidate = name.to_owned();
    let mut index = 1;
    while taken.iter().any(|source| source.name == candidate) {
        index += 1;
        candidate = format!("{index}-{name}");
    }
    Some(candidate)
}

impl Router {
    async fn record_work_fact(&self, event: &Event) -> Result<Option<&'static str>> {
        let (Some(agent), Some(generation)) = (event.agent.as_deref(), event.generation) else {
            return Ok(
                matches!(event.kind.as_str(), "turn.completed" | "turn.resolved")
                    .then_some("terminal_turn_missing_generation"),
            );
        };
        match (event.kind.as_str(), event.source.as_str()) {
            ("session.ready", "stream") => {
                self.ensure_work_task(agent, generation, None, true).await?;
            }
            ("turn.started", "stream") => {
                let task_command = match event.data["turn_id"].as_str() {
                    Some(turn) => self
                        .inner
                        .store
                        .lock()
                        .await
                        .turn_command_id(agent, generation, turn)?,
                    None => None,
                };
                self.ensure_work_task(agent, generation, task_command.as_deref(), true)
                    .await?;
            }
            ("turn.completed" | "turn.resolved", _) => {
                return self.record_completed_turn(agent, generation, event).await;
            }
            _ => {}
        }
        Ok(None)
    }

    async fn record_completed_turn(
        &self,
        agent: &str,
        generation: i64,
        event: &Event,
    ) -> Result<Option<&'static str>> {
        let Some(turn_id) = event.data["turn_id"].as_str() else {
            return Ok(Some("terminal_event_missing_turn_identity"));
        };
        let superseded = Some("superseded_generation_without_journal_binding");
        let (row, turn, command, task_ref) = {
            let store = self.inner.store.lock().await;
            let Some(row) = store.get_agent(agent)? else {
                return Ok(Some("agent_removed_before_journaling"));
            };
            let Some(turn) = store.journal_turn(agent, generation, turn_id)? else {
                return if row.generation > generation {
                    Ok(superseded)
                } else if !records_work(&row) {
                    Ok(Some("agent_without_work_journal"))
                } else {
                    Err(journal_binding_unavailable())
                };
            };
            let send = turn.command.as_deref();
            let own = if let Some(send) = send {
                if let Some((reference, _)) = store.task_record_binding(agent, generation, send)? {
                    Some((send.to_owned(), Some(reference)))
                } else if let Some(command) =
                    store.inherited_journal_command(agent, generation, send)?
                {
                    let reference = store
                        .task_record_binding(agent, generation, &command)?
                        .map(|(reference, _)| reference);
                    Some((command, reference))
                } else if store.get_command(send)?.is_some()
                    && store.work_task_send(agent, send)?.is_none()
                {
                    None
                } else {
                    Some((send.to_owned(), None))
                }
            } else {
                None
            };
            let (command, reference) = match own {
                Some((command, reference)) => (Some(command), reference),
                None => store
                    .generation_journal_binding(agent, generation)?
                    .map_or((None, None), |(command, reference)| {
                        (command, Some(reference))
                    }),
            };
            if reference.is_none() {
                if row.generation > generation {
                    return Ok(superseded);
                }
                if command.is_none() || !records_work(&row) {
                    return Ok(Some("turn_without_generation_journal"));
                }
            }
            (row, turn, command, reference)
        };
        let policy = self.secret_policy_snapshot();
        let profile = event.subject.as_ref().map_or(&row.profile, |s| &s.profile);
        let entry = journal_entry(agent, generation, profile, turn_id, &turn, &policy);
        let legacy = self.inner.store.lock().await.legacy_journal_readback(
            event,
            turn_id,
            task_ref.as_deref(),
            entry.lines().next().expect("journal entry has a heading"),
        )?;
        let mut ambiguous_legacy_reference = false;
        if let Some(legacy) = &legacy
            && !legacy.references.is_empty()
        {
            let profile = if row.generation == generation {
                &row.profile
            } else {
                profile
            };
            let entries = legacy
                .turns
                .iter()
                .map(|(id, turn)| journal_entry(agent, generation, profile, id, turn, &policy))
                .collect::<Vec<_>>();
            match work_truth::legacy_journal_contains(
                &self.inner.data_root,
                &legacy.references,
                &entries,
                &entry,
                legacy.heading_may_be_report_text,
            )
            .await?
            {
                work_truth::LegacyJournalMatch::Exact => return Ok(None),
                work_truth::LegacyJournalMatch::Ambiguous => ambiguous_legacy_reference = true,
                work_truth::LegacyJournalMatch::Absent => {}
            }
        }
        let task_ref = if let Some(task_ref) = task_ref {
            task_ref
        } else if let Some(command) = command.as_deref() {
            self.ensure_work_task(agent, generation, Some(command), false)
                .await?;
            self.inner
                .store
                .lock()
                .await
                .task_record_binding(agent, generation, command)?
                .map(|(reference, _)| reference)
                .ok_or_else(journal_binding_unavailable)?
        } else {
            return Ok(Some("turn_without_generation_journal"));
        };
        let key = eliot_core::api::inference::sha256_hex(
            format!("{agent}\0{generation}\0{turn_id}").as_bytes(),
        );
        let publication = work_truth::append_journal(
            &self.inner.data_root,
            &task_ref,
            &entry,
            &key,
            turn.legacy_covered,
            legacy.map(|readback| readback.heading_may_be_report_text),
            ambiguous_legacy_reference,
        )
        .await;
        if publication.is_err() && row.generation > generation {
            return Ok(Some("superseded_generation_journal_unconfirmed"));
        }
        publication?;
        let advanced = self.inner.store.lock().await.settle_journal_turn(
            agent,
            generation,
            command.as_deref(),
            &task_ref,
            turn.completed_at,
        )?;
        if !advanced {
            return Err(Error::new(
                ErrorCode::StaleGeneration,
                "Agent work-truth journal binding moved",
            ));
        }
        Ok(None)
    }

    /// Bind this generation to the exact original input's Git record.
    pub(super) async fn ensure_work_task(
        &self,
        agent: &str,
        generation: i64,
        task_command: Option<&str>,
        select: bool,
    ) -> Result<()> {
        let (row, command, goal) = {
            let mut store = self.inner.store.lock().await;
            let Some(row) = store
                .get_agent(agent)?
                .filter(|row| row.generation == generation && records_work(row))
            else {
                return Ok(());
            };
            let command = match task_command.filter(|id| !id.is_empty()) {
                Some(id)
                    if select
                        && store
                            .select_work_task(agent, generation, id, now_ms())?
                            .is_some() =>
                {
                    return Ok(());
                }
                Some(id) => store.work_task_send(agent, id)?,
                None if store.work_task_ref(agent, generation)?.is_none() => {
                    store.first_work_task_send(agent)?
                }
                None => None,
            };
            let goal = match store
                .goal_get(agent, "eliot")?
                .filter(|goal| goal.generation == generation)
            {
                Some(goal) => Some(goal.definition),
                None => store.launch_goal_definition(agent, generation)?,
            };
            (row, command, goal)
        };
        let Some(command) = command else {
            return Ok(());
        };
        let task_ref = work_truth::task_ref(&command);
        let workspace = row.workspace.clone().unwrap_or_default();
        let managed = self
            .inner
            .store
            .lock()
            .await
            .worktree_branch_base(&workspace)?;
        let base = managed
            .as_ref()
            .map(|(_, base)| base.clone())
            .or_else(|| row.base_oid.clone());
        let branch = match managed.map(|(branch, _)| branch).or(row.branch.clone()) {
            Some(branch) => Some(branch),
            None => work_truth::current_branch(&workspace).await,
        };
        let Some(branch) = branch else {
            return Ok(());
        };
        let policy = self.secret_policy_snapshot();
        let raw = eliot_store::input_before_owner_rules(&command).unwrap_or_default();
        let text = work_truth::redact_record(raw, &policy);
        let owner_authored = !row
            .profile_choice
            .as_ref()
            .is_some_and(|choice| choice.owner_automation)
            && self
                .inner
                .store
                .lock()
                .await
                .command_is_owner_authored(&command.id)?;
        let (referenced, sources) = if owner_authored {
            let (owned, reader) = (raw.to_owned(), Arc::clone(&policy));
            tokio::task::spawn_blocking(move || read_task_files(&owned, &reader))
                .await
                .map_err(|_| Error::new(ErrorCode::Internal, "task file reader failed"))?
        } else {
            (Vec::new(), Vec::new())
        };
        let mut card = json!({
            "task_command": command.id,
            "branch": branch,
            "base": base,
            "agent": row.id,
            "generation": row.generation,
            "profile": row.profile,
            "goal": goal.as_ref().map(|goal| &goal.text),
            "check": goal.as_ref().map(|goal| &goal.check),
            "referenced_files": referenced,
            "recorded_at": now_ms(),
        });
        work_truth::redact_record_value(&mut card, &policy);
        work_truth::ensure_task(
            &self.inner.data_root,
            &workspace,
            &TaskRecord {
                task_ref: task_ref.clone(),
                text,
                card,
                sources,
                inputs: TaskInputs {
                    original: TaskInstruction::from_command(&command, String::new()),
                    ..TaskInputs::default()
                },
            },
        )
        .await?;
        self.inner.store.lock().await.record_work_task(
            agent,
            generation,
            &task_ref,
            &command,
            select,
            now_ms(),
        )
    }

    /// Freeze the mandatory task material before a switch dispatches STOP.
    async fn prepare_handoff_task(
        &self,
        source: &Agent,
        task_command: Option<&str>,
    ) -> Result<BriefFacts> {
        if !records_work(source) {
            return Ok(BriefFacts::default());
        }
        let binding = self.inner.store.lock().await.handoff_task_command(
            &source.id,
            source.generation,
            task_command,
        )?;
        let task_command = match &binding {
            eliot_store::HandoffTaskBinding::Keep => None,
            eliot_store::HandoffTaskBinding::Select(id) => Some(id.as_str()),
            eliot_store::HandoffTaskBinding::MissingOriginal => {
                return Ok(BriefFacts {
                    original_task_missing: true,
                    ..BriefFacts::default()
                });
            }
        };
        self.ensure_work_task(&source.id, source.generation, task_command, true)
            .await?;
        let (reference, command) = {
            let store = self.inner.store.lock().await;
            (
                store.work_task_ref(&source.id, source.generation)?,
                store.work_task_command(&source.id, source.generation)?,
            )
        };
        match (reference, command) {
            (Some(reference), Some(command)) => {
                work_truth::read_handoff_task(
                    &self.inner.data_root,
                    &reference,
                    command,
                    &self.secret_policy_snapshot(),
                )
                .await
            }
            _ => Ok(BriefFacts::default()),
        }
    }

    /// Freeze task, delivery and Git facts before any switch crosses STOP.
    pub(super) async fn prepare_handoff_facts(
        &self,
        source: &Agent,
        selected_task: Option<&str>,
    ) -> Result<BriefFacts> {
        let mut facts = self.prepare_handoff_task(source, selected_task).await?;
        let Some(workspace) = source.workspace.as_deref().filter(|_| records_work(source)) else {
            return Ok(facts);
        };
        let agent = &source.id;
        let policy = self.secret_policy_snapshot();
        if let (Some(reference), Some(command)) =
            (facts.task_ref.as_deref(), facts.task_command.as_deref())
        {
            let (original, mut corrections, omitted, history_unresolved) = {
                let store = self.inner.store.lock().await;
                let original_id = facts
                    .task_inputs
                    .original
                    .as_ref()
                    .map_or(command, |input| input.command_id.as_str());
                let original = store
                    .get_command(original_id)?
                    .and_then(|row| TaskInstruction::from_command(&row, String::new()));
                let mut corrections = Vec::new();
                for saved in &facts.task_inputs.corrections {
                    if let Some(row) = store.get_command(&saved.command_id)?
                        && row.target.as_deref() == Some(&saved.source)
                        && row.generation == Some(saved.generation)
                        && row.principal == saved.principal
                        && row.verb == saved.verb
                        && row.state != saved.state
                    {
                        let mut refreshed = saved.clone();
                        refreshed.state = row.state;
                        corrections.push(refreshed);
                    }
                }
                let mut omitted = BTreeMap::new();
                if facts.task_inputs.history_incomplete
                    && let Some(origin) = facts.task_inputs.original.as_ref()
                    && origin.principal == "unverified"
                    && (origin.source != *agent || origin.generation != source.generation)
                {
                    let (prior, missing) = store.task_corrections(
                        &origin.source,
                        origin.generation,
                        &origin.command_id,
                        &policy,
                    )?;
                    corrections.extend(prior);
                    if let Some(missing) = missing {
                        omitted.insert(format!("{}/{}", origin.source, origin.generation), missing);
                    }
                }
                let (current, missing) =
                    store.task_corrections(agent, source.generation, command, &policy)?;
                corrections.extend(current);
                if let Some(missing) = missing {
                    omitted.insert(format!("{agent}/{}", source.generation), missing);
                }
                let history_unresolved = store.handoff_history_unresolved(agent)?;
                (original, corrections, omitted, history_unresolved)
            };
            for correction in &mut corrections {
                correction.text = work_truth::redact_record(&correction.text, &policy);
            }
            facts.task_inputs = work_truth::record_task_inputs(
                &self.inner.data_root,
                reference,
                original,
                corrections,
                omitted,
                history_unresolved,
            )
            .await?;
        }
        let base = self
            .inner
            .store
            .lock()
            .await
            .worktree_branch_base(workspace)
            .ok()
            .flatten()
            .map(|(_, base)| base)
            .or_else(|| source.base_oid.clone());
        match work_truth::handoff_facts(
            workspace,
            base.as_deref(),
            facts.task_ref.as_deref(),
            &policy,
        )
        .await
        {
            Ok((summary, detail)) => {
                facts.git_summary = Some(summary);
                facts.git = Some(detail);
            }
            Err(error) => {
                self.log_work_truth_error("daemon.handoff_facts_failed", &error);
            }
        }
        Ok(facts)
    }

    pub(super) async fn continuation_brief(
        &self,
        agent: &str,
        generation: i64,
        turn: Option<&str>,
        resume_id: &str,
    ) -> Result<String> {
        let source = self
            .inner
            .store
            .lock()
            .await
            .get_agent(agent)?
            .filter(|source| source.generation == generation)
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::StaleGeneration,
                    "restart source generation changed",
                )
            })?;
        let facts = self.prepare_handoff_facts(&source, None).await?;
        self.inner.store.lock().await.prepare_restart_brief(
            &source,
            turn,
            resume_id,
            &facts,
            &self.secret_policy_snapshot(),
            now_ms(),
        )
    }

    fn log_work_truth_error(&self, name: &str, error: &Error) {
        crate::logging::record(&self.secret_policy_snapshot(), name, &[], Some(error));
    }

    /// Move owed work off a held or ended session or a withheld response.
    /// Nothing is reserved until a successor is actually eligible.
    pub(crate) async fn run_automatic_handoffs(
        &self,
        held_after_id: &mut i64,
        lost_after_id: &mut i64,
    ) -> Result<()> {
        if self.inner.mode.load(Ordering::SeqCst) != MODE_OPEN {
            return Ok(());
        }
        let routing = crate::config::load_routing_config(&self.inner.data_root)?;
        let candidates = self.inner.store.lock().await.automatic_handoff_candidates(
            self.inner.started_at_ms,
            now_ms(),
            HANDOFF_BATCH,
            routing.auto_handoff(),
            held_after_id,
            lost_after_id,
        )?;
        for candidate in candidates {
            let enabled = match candidate.reason {
                HandoffReason::ProviderHold => self.inner.attention.provider_refusal.enabled,
                // Check the route even when automation is disabled so the
                // Owner sees the outstanding provider decision.
                HandoffReason::ProviderResponseWithheld | HandoffReason::CyberPolicy => true,
                _ => self.inner.attention.agent_lost.enabled,
            };
            if enabled && let Err(error) = self.admit_automatic_handoff(&candidate).await {
                self.log_work_truth_error("daemon.automatic_handoff_failed", &error);
            }
        }
        Ok(())
    }

    async fn admit_automatic_handoff(&self, candidate: &AutomaticHandoff) -> Result<()> {
        let mut route = HandoffRoute {
            reason: candidate.reason,
            kind: candidate.kind,
            withheld_fresh_session: candidate.reason == HandoffReason::ProviderResponseWithheld
                && self
                    .inner
                    .store
                    .lock()
                    .await
                    .withheld_fresh_session_available(&candidate.agent, now_ms())?,
            role: None,
            allowed: None,
        };
        let mut probe = SubmitCommand::new(String::new(), "launch");
        let mut selected = self
            .route_handoff(&mut probe, &candidate.agent, &route)
            .await;
        if route.withheld_fresh_session
            && selected
                .as_ref()
                .is_err_and(|error| error.routing.is_some())
        {
            route.withheld_fresh_session = false;
            selected = self
                .route_handoff(&mut probe, &candidate.agent, &route)
                .await;
        }
        let target = selected.as_ref().ok().map(|(name, _)| name.clone());
        if let Err(error) = selected {
            let Some((message, blocked)) =
                super::routing::handoff_waiting_message(&error, candidate.reason)
            else {
                return Err(error);
            };
            let mut store = self.inner.store.lock().await;
            let events = store.record_handoff_waiting(
                candidate,
                &message,
                blocked,
                super::routing::handoff_fallback_empty(&error),
                now_ms(),
            )?;
            self.publish_locked(&events);
            return Ok(());
        }
        let policy = self.secret_policy_snapshot();
        let reserved = {
            let mut store = self.inner.store.lock().await;
            if self.inner.mode.load(Ordering::SeqCst) != MODE_OPEN {
                return Ok(());
            }
            let change = store.reserve_automatic_handoff(
                candidate,
                route.withheld_fresh_session,
                &policy,
                now_ms(),
            )?;
            self.publish_locked(&change.events);
            if let Some(value) = &change.value {
                self.schedule_command(value.id.clone(), None);
            }
            change.value.is_some()
        };
        if reserved {
            self.signal_progress();
            self.signal_launch_arbitration();
            if candidate.reason == HandoffReason::CyberPolicy {
                self.notify_agent_cyber_policy_reroute(candidate, target.as_deref())
                    .await?;
            }
        }
        Ok(())
    }

    async fn notify_agent_cyber_policy_reroute(
        &self,
        candidate: &AutomaticHandoff,
        target: Option<&str>,
    ) -> Result<()> {
        let Some(seq) = candidate.refusal_event_seq else {
            return Ok(());
        };
        let Some((refused_at, refusal)) = self
            .inner
            .store
            .lock()
            .await
            .cyber_policy_refusal_event(seq)?
        else {
            return Ok(());
        };
        let agent = &candidate.agent;
        let message = format!(
            "Agent {} (generation {}) on route {}: the provider refused turn {} with its structured cyber_policy refusal (\"{}\"). Swarm is moving the work to {} with a handoff brief. A refusal there is final.",
            agent.id,
            agent.generation,
            refusal["route_id"].as_str().unwrap_or(&agent.profile),
            refusal["turn_id"].as_str().unwrap_or("unknown"),
            refusal["message"].as_str().unwrap_or("no message"),
            target.unwrap_or("the first eligible fallback route"),
        );
        self.notify_cyber_policy_reroute(
            &json!(["agent", agent.id, agent.generation, seq]),
            refused_at,
            &message,
        )
        .await
    }
}
