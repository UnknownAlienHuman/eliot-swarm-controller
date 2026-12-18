use super::{MODE_OPEN, Principal, Router};
use super::{RpcParams, RpcReply};
use crate::common::{OrJsonError, now_ms};
use crate::rpc_latency::StoreChecks as _;
use eliot_core::ErrorCode;
use eliot_core::{
    CommandState, ContextWaitRequest, Error, Event, GitUpstreamMoved, Result,
    api::{HandoffResponse, MailMode, MailSendRequest, SWARM_MAIL_SENDER},
};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::{sync::atomic::Ordering, time::Duration};
use tokio::{
    sync::{broadcast, watch},
    time::Instant,
};

// One short window on the original Event clock, including probes and backoff.
const GIT_NOTICE_WINDOW_MS: i64 = 45_000;
const GIT_NOTICE_PROBE_TIME: Duration = Duration::from_secs(12);

fn git_notice_event(event: &Event) -> bool {
    event.kind == "git.upstream_moved" && event.source == "git"
}

fn git_notice_id(event: &Event, agent: &str, generation: i64) -> Result<String> {
    let ts = u64::try_from(event.ts)
        .ok()
        .filter(|ts| *ts < (1u64 << 48))
        .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "invalid Git notice event time"))?;
    let digest = Sha256::digest(format!(
        "git-base-notice:{}:{agent}:{generation}",
        event.seq
    ));
    let mut entropy = [0; 16];
    entropy[6..].copy_from_slice(&digest[..10]);
    Ok(ulid::Ulid::from_parts(ts, u128::from_be_bytes(entropy)).to_string())
}

fn git_notice_deadline(event: &Event) -> Instant {
    let remaining = event
        .ts
        .saturating_add(GIT_NOTICE_WINDOW_MS)
        .saturating_sub(now_ms());
    Instant::now() + Duration::from_millis(remaining.clamp(0, GIT_NOTICE_WINDOW_MS) as u64)
}

// Git read/preview errors can clear even when their underlying parser uses
// SourceIntegrity. Only malformed retained Event data is a terminal refusal.
fn git_notice_probe_failed(_: Error) -> Error {
    Error::new(
        ErrorCode::Unavailable,
        "cannot prove the retained Git notice",
    )
}

fn matches_git_notice_binding(
    store: &impl crate::rpc_latency::StoreChecks,
    agent: &str,
    generation: i64,
    moved: &GitUpstreamMoved,
) -> Result<bool> {
    Ok(store.get_agent(agent)?.is_some_and(|current| {
        current.generation == generation
            && current.receives_git_base_notices()
            && current.workspace.as_deref().is_some_and(|path| {
                eliot_core::workspace_path_key(path)
                    == eliot_core::workspace_path_key(&moved.workspace)
            })
    }))
}

fn git_notice_refs_current(
    checkout: &crate::workspace_git::DiffCheckout,
    moved: &GitUpstreamMoved,
) -> Result<bool> {
    Ok(checkout.on_branch(&moved.branch, &moved.head)?
        && checkout.origin_default()? == moved.upstream)
}

async fn retired_git_base(
    git: &crate::git_monitor::GitProbe,
    checkout: &crate::workspace_git::DiffCheckout,
    workspace: &eliot_core::WorkspacePreparation,
    moved: &GitUpstreamMoved,
    deadline: tokio::time::Instant,
) -> Result<Option<String>> {
    use crate::workspace_git::containment::prove_containment;
    let binding = checkout.binding();
    let base = workspace.base_oid.as_str();
    if !eliot_core::api::is_git_oid(base) {
        return Ok(None);
    }
    let ancestor = git
        .workspace_command_bound(
            &checkout.root.path,
            &["merge-base", "--is-ancestor", base, &moved.head],
            binding,
            deadline,
        )
        .await?;
    match ancestor.code {
        0 => {}
        1 => return Ok(None),
        _ => {
            return Err(Error::new(
                ErrorCode::Unavailable,
                "cannot read recorded Git base ancestry",
            ));
        }
    }
    if let Some(deleted) = moved.base_deleted.as_ref()
        && deleted.valid()
        && deleted.verified
        && deleted.base_oid == base
        && deleted.tip.is_none()
        && let Some(reference) = workspace.base_ref.as_deref()
        && checkout
            .base_dependency_checked(reference, base)?
            .is_some_and(|now| now.reference == deleted.reference && now.tip.is_none())
    {
        return Ok(Some(format!(
            "Recorded base branch {} at {base} was deleted.",
            deleted.reference
        )));
    }
    if moved.previous_oid != moved.upstream.oid {
        let contained = |oid| async move {
            match prove_containment(git, binding.common_dir, base, oid, deadline).await {
                Ok(()) => Ok(true),
                Err(error) if error.code == ErrorCode::ContentNotAtTip => Ok(false),
                Err(error) => Err(error),
            }
        };
        if !contained(&moved.previous_oid).await? && contained(&moved.upstream.oid).await? {
            return Ok(Some(format!(
                "Recorded base {} at {base} is now contained in upstream.",
                workspace.base_ref.as_deref().unwrap_or("commit")
            )));
        }
    }
    Ok(None)
}

fn append_git_conflicts(text: &mut String, conflicts: &[String]) {
    if !conflicts.is_empty() {
        text.push_str("\nConflicting files from Git merge-tree:");
        for (index, path) in conflicts.iter().enumerate() {
            let path = json!(path).to_string();
            if text.len() + path.len() > 24 * 1024 {
                text.push_str(&format!(
                    "\n{} additional conflicting files.",
                    conflicts.len() - index
                ));
                break;
            }
            text.push_str("\n- ");
            text.push_str(&path);
        }
    }
}

pub(crate) async fn run_context_notes(
    router: Router,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()> {
    let mut events = router.inner.bus.subscribe();
    let mut progress = router.progress_receiver();
    let mut cursor = router
        .inner
        .store
        .read(|snapshot| snapshot.context_notes_cursor())?;
    router.note_worker_task_running("context_notes");
    'consume: loop {
        tokio::select! {
            biased;
            _ = shutdown.wait_for(|stopping| *stopping) => return Ok(()),
            mode = progress.wait_for(|_| {
                router.inner.mode.load(Ordering::SeqCst) == MODE_OPEN
                    || router.is_restart_requested() || router.is_force_requested()
            }) => {
                mode.map_err(|_| Error::new(ErrorCode::Unavailable, "context note progress channel closed"))?;
            }
        }
        let (bounds, page) = router
            .read_snapshot(move |store| {
                let bounds = store.event_bounds()?;
                let page =
                    store.read_events(cursor.max(bounds.pruned_through), 128, Some(bounds.hi))?;
                Ok((bounds, page))
            })
            .await?;
        let gap = (cursor < bounds.pruned_through).then(|| format!(
            "Context events {} through {} were pruned before processing; any Git notices in that range cannot be reconstructed.",
            cursor + 1, bounds.pruned_through
        ));
        {
            let mut store = router.inner.store.admission().await;
            // Restart seals the Store and publishes its mode under this lock.
            if router.is_restart_requested() || router.is_force_requested() {
                break;
            }
            if *shutdown.borrow() {
                return Ok(());
            }
            if router.inner.mode.load(Ordering::SeqCst) != MODE_OPEN {
                continue;
            }
            // Retention can advance while the page is being decoded. Retry
            // a stale page before recording any skip or advancing the cursor.
            if store.event_bounds()?.pruned_through != bounds.pruned_through {
                continue;
            }
            if let Some(reason) = gap {
                let skipped =
                    store.skip_context_notes(cursor, bounds.pruned_through, &reason, now_ms())?;
                router.publish_locked(&[skipped]);
                router.signal_progress();
                cursor = bounds.pruned_through;
            }
            if page.is_empty() && cursor < bounds.hi {
                cursor = bounds.hi;
                store.advance_context_notes_cursor(cursor)?;
            }
        }
        if !page.is_empty() {
            let mut page = page.into_iter().peekable();
            while let Some(event) = page.next() {
                let mut seq = event.seq;
                let failed = if git_notice_event(&event) {
                    match router
                        .retry_git_base_notice(&event, cursor, &mut shutdown)
                        .await
                    {
                        Err(error) if error.code == ErrorCode::Cancelled => break 'consume,
                        Err(error) if error.code == ErrorCode::HistoryGap => continue 'consume,
                        result => result?,
                    }
                } else if !has_context_note_subject(&event) {
                    // Facts without an Agent generation cannot produce a
                    // note, notice, or wake. Checkpoint the whole inert run.
                    while let Some(skipped) = page.next_if(|event| {
                        !git_notice_event(event) && !has_context_note_subject(event)
                    }) {
                        seq = skipped.seq;
                    }
                    None
                } else {
                    if let Err(error) = router.note_committed_fact(&event).await {
                        crate::logging::record(
                            &router.secret_policy_snapshot(),
                            "daemon.context_note_fact_failed",
                            &[("seq", &event.seq.to_string()), ("event_kind", &event.kind)],
                            Some(&error),
                        );
                    }
                    None
                };
                let failed = failed.map(|reason| {
                    format!("Git upstream notice at event {seq} was not delivered: {reason}.")
                });
                let mut store = router.inner.store.admission().await;
                if router.is_restart_requested() || router.is_force_requested() {
                    break 'consume;
                }
                if *shutdown.borrow() {
                    return Ok(());
                }
                if router.inner.mode.load(Ordering::SeqCst) != MODE_OPEN
                    || (git_notice_event(&event) && store.event_bounds()?.pruned_through > cursor)
                {
                    continue 'consume;
                }
                if let Some(reason) = failed {
                    let skipped = store.skip_context_notes(cursor, seq, &reason, now_ms())?;
                    router.publish_locked(&[skipped]);
                    router.signal_progress();
                } else {
                    store.advance_context_notes_cursor(seq)?;
                }
                cursor = seq;
            }
            continue;
        }
        tokio::select! {
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() { return Ok(()); }
            }
            _ = progress.wait_for(|_| router.is_restart_requested() || router.is_force_requested()) => break,
            event = events.recv() => {
                if matches!(event, Err(broadcast::error::RecvError::Closed)) {
                    return Err(Error::new(ErrorCode::Unavailable, "context note event bus is closed"));
                }
            }
        }
    }
    // Leave the unprocessed events for the replacement and let supervision
    // finish the worker through its regular shutdown signal.
    let _ = shutdown.wait_for(|stopping| *stopping).await;
    Ok(())
}

fn has_context_note_subject(event: &Event) -> bool {
    event.agent.is_some() && event.generation.is_some()
}

impl Router {
    pub(crate) async fn expire_next_input_contexts(&self) -> Result<()> {
        let now = now_ms();
        if !self
            .read_snapshot(move |store| store.has_due_next_input_contexts(now))
            .await?
        {
            return Ok(());
        }
        // A concurrent claim can win before admission; expiry rechecks under the writer.
        let events = self.inner.store.expire_next_input_contexts().await?;
        if !events.is_empty() {
            self.publish_locked(&events);
            self.signal_progress();
        }
        Ok(())
    }

    async fn note_committed_fact(&self, event: &Event) -> Result<()> {
        if self.inner.mode.load(Ordering::SeqCst) != MODE_OPEN {
            return Ok(());
        }
        self.note_native_auth_hold(event).await?;
        self.reconcile_launch_refusal(event).await?;
        if matches!(
            event.kind.as_str(),
            "turn.completed" | "tool.background_ended"
        ) && event.source == "stream"
        {
            // Before the fact-note early return, and without the Store lock held.
            if let Err(error) = self.maybe_arm_background_wake(event).await {
                crate::logging::record(
                    &self.secret_policy_snapshot(),
                    "daemon.background_wake_arm_failed",
                    &[("seq", &event.seq.to_string())],
                    Some(&error),
                );
            }
        }
        if matches!(
            event.kind.as_str(),
            "session.context.compacted" | "session.ready"
        ) && event.source == "stream"
            && let (Some(agent), Some(generation)) = (event.agent.as_deref(), event.generation)
        {
            let queue_task_card = {
                let store = self.inner.store.readers().snapshot()?;
                event.kind == "session.context.compacted"
                    || store
                        .generation_start_command(agent, generation)?
                        .is_some_and(|command| command.verb == "resume")
            };
            if queue_task_card {
                let selected_task = self.selected_task_text_for_card(agent, generation).await?;
                let mut store = self.inner.store.admission().await;
                self.queue_task_card_locked(&mut store, event, None, selected_task.as_deref())?;
            }
        }
        let paths = self.outside_worktree_edits(event).await?;
        if paths.is_empty() {
            return Ok(());
        }

        let change = self
            .inner
            .store
            .queue_worktree_edit_note(event, &paths)
            .await;
        self.publish_fact_note(change)
    }

    async fn retry_git_base_notice(
        &self,
        event: &Event,
        cursor: i64,
        shutdown: &mut watch::Receiver<bool>,
    ) -> Result<Option<&'static str>> {
        let (Some(agent), Some(generation)) = (event.agent.as_deref(), event.generation) else {
            return Ok(Some("the retained event has no Agent generation"));
        };
        let Ok(id) = git_notice_id(event, agent, generation) else {
            return Ok(Some("the retained event has an invalid timestamp"));
        };
        let deadline = git_notice_deadline(event);
        let mut retry_at = Instant::now();
        let mut delay = Duration::from_secs(1);
        let mut progress = self.progress_receiver();
        let mut stopping = progress.clone();
        loop {
            let paused = async {
                tokio::time::sleep_until(retry_at).await;
                progress
                    .wait_for(|_| self.inner.mode.load(Ordering::SeqCst) == MODE_OPEN)
                    .await
                    .map(|_| ())
                    .map_err(|_| {
                        Error::new(
                            ErrorCode::Unavailable,
                            "context note progress channel closed",
                        )
                    })
            };
            tokio::select! {
                biased;
                _ = shutdown.wait_for(|stopping| *stopping) => {
                    return Err(Error::new(ErrorCode::Cancelled, "context notes are stopping"));
                }
                _ = stopping.wait_for(|_| self.is_restart_requested() || self.is_force_requested()) => {
                    return Err(Error::new(ErrorCode::Cancelled, "context notes are stopping"));
                }
                ready = paused => ready?,
            }
            if self.is_restart_requested() || self.is_force_requested() {
                return Err(Error::new(
                    ErrorCode::Cancelled,
                    "context notes are stopping",
                ));
            }
            let admitted = self.inner.store.read(|snapshot| {
                snapshot.git_base_notice_admitted(cursor, event.seq, &id, agent, generation)
            });
            let expired = Instant::now() >= deadline
                || now_ms() >= event.ts.saturating_add(GIT_NOTICE_WINDOW_MS);
            let error = match admitted {
                Ok(true) => return Ok(None),
                Ok(false) if expired => return Ok(Some("the original retry window expired")),
                Ok(false) => match self
                    .deliver_git_base_notice(
                        event,
                        cursor,
                        (&id, agent, generation),
                        deadline,
                        shutdown,
                    )
                    .await
                {
                    Ok(()) => return Ok(None),
                    Err(error) => error,
                },
                Err(error)
                    if expired
                        && !matches!(
                            error.code,
                            ErrorCode::SourceIntegrity | ErrorCode::IdConflict
                        ) =>
                {
                    // Don't claim failure while the actual commit remains unreadable.
                    return Err(error);
                }
                Err(error) => error,
            };
            match error.code {
                ErrorCode::Cancelled | ErrorCode::HistoryGap => return Err(error),
                ErrorCode::SourceIntegrity | ErrorCode::Invalid | ErrorCode::Unsupported => {
                    return Ok(Some(
                        "the retained event or notice is malformed or unsupported",
                    ));
                }
                ErrorCode::IdExpired => return Ok(Some("the original retry window expired")),
                ErrorCode::IdConflict => {
                    return Ok(Some("the original mail ID cannot be safely reused"));
                }
                _ => {}
            }
            retry_at = deadline.min(Instant::now() + delay);
            delay = (delay * 2).min(Duration::from_secs(4));
            // Even at expiry the next iteration checks committed mail before
            // classifying failure; it cannot start another Git probe.
        }
    }

    async fn deliver_git_base_notice(
        &self,
        event: &Event,
        cursor: i64,
        (id, agent, generation): (&str, &str, i64),
        deadline: Instant,
        shutdown: &watch::Receiver<bool>,
    ) -> Result<()> {
        let moved: GitUpstreamMoved = serde_json::from_value(event.data.clone()).or_json_error(
            ErrorCode::SourceIntegrity,
            "invalid retained Git ref movement",
        )?;
        let Some(upstream_branch) = moved.upstream.branch() else {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "invalid retained Git upstream tip",
            ));
        };
        if !eliot_core::api::is_git_oid(&moved.previous_oid)
            || !eliot_core::api::is_git_oid(&moved.head)
            || moved.previous_oid.len() != moved.head.len()
            || moved.upstream.oid.len() != moved.head.len()
            || moved.workspace.is_empty()
            || moved
                .base_deleted
                .as_ref()
                .is_some_and(|base| !base.valid())
            || moved.branch.len() > 256
            || !eliot_core::api::valid_diff_path(&moved.branch)
        {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "invalid retained Git ref movement",
            ));
        }
        let workspace = {
            let store = self.inner.store.readers().snapshot()?;
            if !self.inner.monitoring.git_base_notice_config().enabled
                || !matches_git_notice_binding(&store, agent, generation, &moved)?
            {
                return Ok(());
            }
            store.get_workspace(agent)?.filter(|workspace| {
                workspace.requested_branch == moved.branch
                    && eliot_core::workspace_path_key(&workspace.worktree_path)
                        == eliot_core::workspace_path_key(&moved.workspace)
            })
        };
        if Instant::now() >= deadline || now_ms() >= event.ts.saturating_add(GIT_NOTICE_WINDOW_MS) {
            return Err(Error::new(
                ErrorCode::IdExpired,
                "Git notice retry window elapsed",
            ));
        }
        let probe_deadline = deadline.min(Instant::now() + GIT_NOTICE_PROBE_TIME);
        self.inner
            .store
            .read(|snapshot| snapshot.require_git_base_notice_id(id, now_ms()))?;
        let checkout = crate::workspace_git::DiffCheckout::open(
            &moved.workspace,
            workspace
                .as_ref()
                .map(|workspace| workspace.repo_common_dir.as_str()),
        )
        .map_err(git_notice_probe_failed)?;
        let binding = checkout.binding();
        let scope =
            eliot_core::workspace_path_key(&binding.common_dir.to_string_lossy()).into_owned();
        let key = eliot_core::api::inference::sha256_hex(
            &serde_json::to_vec(&[scope.as_str(), &moved.branch, &moved.upstream.oid]).map_err(
                |_| {
                    Error::new(
                        ErrorCode::Internal,
                        "Git notice identity could not be encoded",
                    )
                },
            )?,
        );
        let thread = format!("git-base:{key}");
        if self
            .inner
            .store
            .read(|snapshot| snapshot.git_base_notice_sent(&thread))?
        {
            return Ok(());
        }
        if !git_notice_refs_current(&checkout, &moved).map_err(git_notice_probe_failed)? {
            return Ok(());
        }
        let git = crate::git_monitor::GitProbe::new().map_err(git_notice_probe_failed)?;
        let base = match workspace.as_ref() {
            Some(workspace) => retired_git_base(&git, &checkout, workspace, &moved, probe_deadline)
                .await
                .map_err(git_notice_probe_failed)?,
            None => None,
        };
        let conflicts = if moved.previous_oid != moved.upstream.oid {
            crate::git_actions::preview_conflicting_paths(
                &self.inner.data_root,
                &git,
                binding.common_dir,
                &moved.upstream.oid,
                &moved.head,
                probe_deadline,
            )
            .await
            .map_err(git_notice_probe_failed)?
        } else {
            Vec::new()
        };
        if base.is_none() && conflicts.is_empty() {
            return Ok(());
        }
        let rechecked =
            crate::workspace_git::DiffCheckout::open(&moved.workspace, binding.common_dir.to_str())
                .map_err(git_notice_probe_failed)?;
        if !checkout
            .same_identity_checked(&rechecked)
            .map_err(git_notice_probe_failed)?
        {
            return Err(Error::new(
                ErrorCode::Unavailable,
                "Git notice checkout identity changed during preview",
            ));
        }
        if !git_notice_refs_current(&rechecked, &moved).map_err(git_notice_probe_failed)? {
            return Ok(());
        }
        let (request, change) = {
            let mut store = self.inner.store.admission().await;
            if self.is_restart_requested() || self.is_force_requested() || *shutdown.borrow() {
                return Err(Error::new(
                    ErrorCode::Cancelled,
                    "context notes are stopping",
                ));
            }
            let config = self.inner.monitoring.git_base_notice_config();
            if !config.enabled
                || !matches_git_notice_binding(&store, agent, generation, &moved)?
                || store.git_base_notice_admitted(cursor, event.seq, id, agent, generation)?
                || store.git_base_notice_sent(&thread)?
            {
                return Ok(());
            }
            if self.inner.mode.load(Ordering::SeqCst) != MODE_OPEN {
                return Err(Error::new(
                    ErrorCode::Unavailable,
                    "Git notice admission is paused",
                ));
            }
            if Instant::now() >= deadline
                || now_ms() >= event.ts.saturating_add(GIT_NOTICE_WINDOW_MS)
            {
                return Err(Error::new(
                    ErrorCode::IdExpired,
                    "Git notice retry window elapsed",
                ));
            }
            let mut text = format!(
                "Branch {} against origin/{} at {}.",
                moved.branch, upstream_branch, moved.upstream.oid
            );
            if let Some(base) = base {
                text.push_str(&format!("\n{base} Verify the dependency before rebasing. The recorded base may be the --onto cutoff."));
            }
            append_git_conflicts(&mut text, &conflicts);
            let request = MailSendRequest {
                id: id.to_owned(),
                to: vec![agent.to_owned()],
                mode: MailMode::Queue,
                wake: config.wake
                    && (!conflicts.is_empty()
                        || store.git_base_has_queued_input(
                            agent,
                            generation,
                            &moved.workspace,
                            &moved.branch,
                        )?),
                text: eliot_core::swarm_note(
                    &self.secret_policy_snapshot().redact_text(&text),
                    SWARM_MAIL_SENDER,
                ),
                thread: Some(thread),
                reply_to_delivery: None,
            };
            request.validate()?;
            let change = self.mail_send_locked(&mut store, SWARM_MAIL_SENDER, &request)?;
            (request, change)
        };
        self.mail_send_finish(&request, change).await?;
        Ok(())
    }

    pub(super) async fn queue_fact_note_with_id(
        &self,
        event: &Event,
        kind: &str,
        text: &str,
        id: Option<&str>,
    ) -> Result<()> {
        let mut store = self.inner.store.admission().await;
        self.queue_fact_note_locked(&mut store, event, kind, text, id)
    }

    fn queue_fact_note_locked(
        &self,
        store: &mut crate::rpc_latency::StoreAdmission<'_>,
        event: &Event,
        kind: &str,
        text: &str,
        id: Option<&str>,
    ) -> Result<()> {
        let text = self.secret_policy_snapshot().redact_text(text);
        self.publish_fact_note(store.queue_fact_note(event, kind, &text, id, now_ms()))
    }

    fn publish_fact_note(&self, change: Result<eliot_store::Change<Option<String>>>) -> Result<()> {
        match change {
            Ok(change) => {
                self.publish_locked(&change.events);
                if let Some(id) = change.value {
                    self.schedule_command(id, None);
                }
                if !change.events.is_empty() {
                    self.signal_progress();
                }
                Ok(())
            }
            Err(error)
                if matches!(
                    error.code.as_str(),
                    "bad_state" | "stale_generation" | "unsupported"
                ) =>
            {
                Ok(())
            }
            Err(error) => Err(error),
        }
    }

    fn queue_task_card_locked(
        &self,
        store: &mut crate::rpc_latency::StoreAdmission<'_>,
        event: &Event,
        brief: Option<&str>,
        selected_task: Option<&str>,
    ) -> Result<()> {
        if let (Some(agent), Some(generation)) = (event.agent.as_deref(), event.generation)
            && let Some(text) = super::task_card::read_task_card(
                store,
                agent,
                generation,
                brief,
                selected_task,
                &self.secret_policy_snapshot(),
            )?
        {
            self.queue_fact_note_locked(store, event, "task_card", &text, None)?;
        }
        Ok(())
    }

    async fn selected_task_text_for_card(
        &self,
        agent: &str,
        generation: i64,
    ) -> Result<Option<String>> {
        let (workspace, task_ref) = {
            let store = self.inner.store.readers().snapshot()?;
            let Some(row) = store
                .get_agent(agent)?
                .filter(|row| row.generation == generation && !row.is_terminal())
            else {
                return Ok(None);
            };
            let Some(workspace) = row.workspace else {
                return Ok(None);
            };
            let Some(task_ref) = store.work_task_ref(agent, generation)? else {
                return Ok(None);
            };
            (workspace, task_ref)
        };
        Ok(crate::work_truth::task_record_text(&self.inner.data_root, &workspace, &task_ref).await)
    }

    pub(super) fn queue_handoff_task_card(
        &self,
        store: &mut crate::rpc_latency::StoreAdmission<'_>,
        handoff: &HandoffResponse,
        events: &[Event],
        task_text: Option<&str>,
    ) {
        if let Some(trigger) = events
            .iter()
            .find(|event| event.kind == "command.applied" && event.data["command_id"] == handoff.id)
        {
            let mut event = trigger.clone();
            event.agent = Some(handoff.to.clone());
            event.generation = Some(handoff.to_generation);
            self.log_task_card_error(self.queue_task_card_locked(
                store,
                &event,
                Some(&handoff.brief_command),
                task_text,
            ));
        }
    }

    pub(super) async fn queue_resume_task_card(&self, agent: &str, generation: i64) {
        let selected_task = match self.selected_task_text_for_card(agent, generation).await {
            Ok(selected) => selected,
            Err(error) => {
                self.log_task_card_error(Err(error));
                return;
            }
        };
        let mut store = self.inner.store.admission().await;
        let result = store
            .session_ready_event(agent, generation)
            .and_then(|ready| {
                ready.map_or(Ok(()), |event| {
                    self.queue_task_card_locked(&mut store, &event, None, selected_task.as_deref())
                })
            });
        self.log_task_card_error(result);
    }

    fn log_task_card_error(&self, result: Result<()>) {
        if let Err(error) = result {
            crate::logging::record(
                &self.secret_policy_snapshot(),
                "daemon.task_card_unavailable",
                &[],
                Some(&error),
            );
        }
    }

    pub(super) async fn inject_wait(
        &self,
        params: RpcParams<'_, eliot_core::ContextWaitRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::Command>> {
        let request: ContextWaitRequest = params.decode()?;
        let read = json!({"id": request.id});
        let mut poll = self.long_poll(request.wait_ms);
        loop {
            let response = self.command_get(RpcParams::new(&read), principal).await?;
            let value = response.as_value();
            if value["verb"] != "inject" {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "inject.wait requires an inject command",
                ));
            }
            let state: CommandState = serde_json::from_value(value["state"].clone())
                .map_err(|_| Error::new(ErrorCode::Internal, "invalid retained inject state"))?;
            if state.is_terminal()
                || state == CommandState::Unknown
                || value["outcome"]["delivery"] == "moved"
                || value["outcome"]["moved"] == true
                || !poll
                    .wake(|event| {
                        event.data["command_id"] == request.id
                            || event.agent.as_deref() == value["target"].as_str()
                    })
                    .await?
            {
                return Ok(response);
            }
        }
    }
}

#[cfg(test)]
#[test]
fn context_expiry_probe_only_observes_due_unclaimed_next_input() {
    crate::register_test_harness_metadata();
    let path = std::env::temp_dir().join(format!("swarm-expiry-{}.db", ulid::Ulid::generate()));
    let writer = eliot_store::Store::open(&path).unwrap();
    let view = || eliot_store::Store::open_read_only(&path).unwrap();
    assert!(!view().has_due_next_input_contexts(100).unwrap());

    // Only exercise the indexed candidate predicate on committed rows. No
    // Task or external effect is needed to establish the read/write boundary.
    let db = rusqlite::Connection::open(&path).unwrap();
    db.execute(
        "INSERT INTO agents(id,generation,project,harness,profile,profile_snapshot,
             native_scope,native_ref,state,origin,observe_only,token,parent,root,depth,
             control,created_at,updated_at,chat,project_scope)
         VALUES (1,1,'fixture','fixture','fixture','{}','fixture','fixture',
             'unknown','native',1,NULL,NULL,NULL,0,'self',10,10,0,'fixture')",
        [],
    )
    .unwrap();
    let insert = |id: &str, state: &str, point: &str, turn: Option<&str>, deadline: i64| {
        db.execute(
            "INSERT INTO commands
               (id,principal,method,payload_digest,target,generation,turn_id,verb,
                args,state,created_at,updated_at,config_revision)
             VALUES (?1,'owner','context.inject','fixture',1,1,?2,'inject',?3,?4,10,10,0)",
            rusqlite::params![
                id, turn, serde_json::json!({"point": point, "expires_at_ms": deadline}).to_string(),
                state
            ],
        )
        .unwrap();
    };
    insert("future", "accepted", "next_input", None, 101);
    insert("claimed", "queued", "next_input", Some("claimed-turn"), 90);
    insert("closed", "applied", "next_input", None, 90);
    insert("other", "accepted", "active_turn", None, 90);
    assert!(!view().has_due_next_input_contexts(100).unwrap());
    insert("due", "queued", "next_input", None, 100);
    assert!(!view().has_due_next_input_contexts(99).unwrap());
    assert!(view().has_due_next_input_contexts(100).unwrap());
    db.execute("UPDATE commands SET turn_id='new-turn' WHERE id='due'", [])
        .unwrap();
    assert!(!view().has_due_next_input_contexts(100).unwrap());
    assert!(view().has_due_next_input_contexts(101).unwrap());
    drop(db);
    drop(writer);
    std::fs::remove_file(path).unwrap();
}
