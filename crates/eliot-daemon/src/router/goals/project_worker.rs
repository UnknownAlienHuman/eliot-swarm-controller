//! Debounced project formatting and fast checks for committed Git work facts.
//!
//! The project configuration is read from the owner's settings. Commands run
//! with the same minimal environment and owned-process custody as Goal checks.
//! Only a definite nonzero exit is delivered, bound to the exact generation
//! and the context consumer available when the check finishes.

use super::Router;
use crate::{
    common::now_ms,
    git_monitor::GitProbe,
    scripts::process::{
        retained::{CheckEnvironment, CheckOutcome, MAX_FAILURE_CONTEXT_BYTES, run_retained_check},
        wait_for_cancellation,
    },
    workspace_git::WorkspaceGit,
};
use eliot_core::ErrorCode;
use eliot_core::{
    Error, Event, Result, SecretPolicy,
    api::{DEFAULT_GOAL_CHECK_TIMEOUT_MS, GoalDefinition, GoalStatus},
};
use eliot_plugin::sync::LockExt;
use serde_json::json;
use std::{
    collections::{HashMap, HashSet},
    path::Path,
    sync::Arc,
    time::Duration,
};
use tokio::{
    sync::watch,
    task::JoinSet,
    time::{Instant, sleep_until},
};

const EDIT_DEBOUNCE: Duration = Duration::from_millis(750);
const MAX_PENDING_CHECKS: usize = 256;
const MAX_CONCURRENT_CHECKS: usize = 4;
const REAP_INTERVAL: Duration = Duration::from_secs(60);
const DISK_RESERVE_RETRY: Duration = Duration::from_secs(30);

#[derive(Clone, Debug, Hash, PartialEq, Eq)]
struct WorkKey {
    agent: String,
    generation: i64,
}

struct PendingEdit {
    seq: i64,
    deadline: Instant,
    workspace: String,
    review: Vec<Event>,
}

#[derive(Default)]
struct CheckState {
    checked_seq: i64,
    fingerprint: Option<String>,
    uncertain: bool,
    unknown_fingerprints: Vec<String>,
    passed: Option<ProjectCheckPass>,
}

struct WorkCompletion {
    key: WorkKey,
    event_seq: i64,
    uncertain: bool,
    fingerprint: Option<String>,
    passed: Option<ProjectCheckPass>,
    review_event_count: usize,
    review_events: Vec<Event>,
    unknown_fingerprints: Vec<String>,
}

struct CheckDriver {
    pending: HashMap<WorkKey, PendingEdit>,
    in_flight: HashSet<WorkKey>,
    check_states: HashMap<WorkKey, CheckState>,
    tasks: JoinSet<WorkCompletion>,
    review_event_count: usize,
}

struct CheckDisposition {
    uncertain: bool,
    fingerprint: Option<String>,
    passed: Option<ProjectCheckPass>,
}

struct ProjectWork {
    config: crate::config::ProjectRegistrationConfig,
    check: Option<ProjectWorkCheck>,
    workspace: String,
    task_base: Option<String>,
    artifact_root: Option<String>,
}

#[derive(Clone, PartialEq, Eq)]
struct ProjectWorkCheck {
    argv: Vec<String>,
    cwd: Option<String>,
    deadline_ms: i64,
}

#[derive(Clone)]
struct ProjectCheckPass {
    check: ProjectWorkCheck,
    fingerprint: String,
}

/// Consume Git file-change hints and dirty-work snapshots, debounce per Agent generation,
/// and run at most four worktree check sequences at once.
pub(crate) async fn run_project_checks(
    router: Router,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()> {
    router.note_worker_task_running("project_checks");
    let mut events = router.subscribe_rule_events();
    let mut driver = CheckDriver {
        pending: HashMap::new(),
        in_flight: HashSet::new(),
        check_states: HashMap::new(),
        tasks: JoinSet::new(),
        review_event_count: 0,
    };
    let mut recovered_through = 0;
    let mut abandon_started = true;
    recover_project_check_obligations(
        &router,
        &mut driver,
        &mut recovered_through,
        &mut abandon_started,
    )
    .await;
    let mut reap = tokio::time::interval(REAP_INTERVAL);
    reap.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    if *shutdown.borrow() {
        return Ok(());
    }
    loop {
        let deadline = if driver.tasks.len() >= MAX_CONCURRENT_CHECKS {
            Instant::now() + Duration::from_secs(24 * 60 * 60)
        } else {
            driver
                .pending
                .values()
                .map(|entry| entry.deadline)
                .min()
                .unwrap_or_else(|| Instant::now() + Duration::from_secs(24 * 60 * 60))
        };
        let timer = sleep_until(deadline);
        tokio::pin!(timer);

        tokio::select! {
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    while driver.tasks.join_next().await.is_some() {}
                    return Ok(());
                }
            }
            received = events.recv() => match received {
                Ok(event) => schedule_edit(&router, event, &mut driver).await,
                Err(tokio::sync::broadcast::error::RecvError::Lagged(skipped)) => {
                    log_worker(&router, "daemon.project_check_lagged", None, &skipped.to_string());
                }
                Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                    return Err(Error::new(ErrorCode::Unavailable, "project-check event bus is closed"));
                }
            },
            Some(joined) = driver.tasks.join_next(), if !driver.tasks.is_empty() => match joined {
                Ok(completion) => {
                    driver.in_flight.remove(&completion.key);
                    if !is_live_generation(&*router.inner.store.lock().await, &completion.key) {
                        settle_project_check_obligations(&router, &completion.review_events, "stale").await;
                        driver.review_event_count = driver
                            .review_event_count
                            .saturating_sub(completion.review_event_count);
                        if let Some(pending) = driver.pending.remove(&completion.key) {
                            driver.review_event_count = driver.review_event_count.saturating_sub(pending.review.len());
                        }
                        continue;
                    }
                    driver.review_event_count = driver.review_event_count.saturating_sub(completion.review_event_count);
                    let state = driver.check_states.entry(completion.key.clone()).or_default();
                    state.checked_seq = state.checked_seq.max(completion.event_seq);
                    state.uncertain = completion.uncertain;
                    state.unknown_fingerprints = completion.unknown_fingerprints;
                    state.fingerprint = completion.fingerprint;
                    state.passed = completion.passed;
                    if completion.uncertain
                        && let Some(pending) = driver.pending.remove(&completion.key)
                    {
                        driver.review_event_count = driver.review_event_count.saturating_sub(pending.review.len());
                    }
                }
                Err(_) => {
                    return Err(Error::new(ErrorCode::Unknown, "project-check task ended unexpectedly"));
                }
            },
            _ = reap.tick() => {
                let store = router.inner.store.lock().await;
                driver.check_states.retain(|key, _| is_live_generation(&store, key));
                drop(store);
                recover_project_check_obligations(
                    &router,
                    &mut driver,
                    &mut recovered_through,
                    &mut abandon_started,
                ).await;
            },
            _ = &mut timer, if !abandon_started && driver.tasks.len() < MAX_CONCURRENT_CHECKS => {
                if let Err(error) = start_due_checks(&router, &shutdown, &mut driver).await {
                    log_worker(
                        &router,
                        "daemon.project_check_start_failed",
                        None,
                        &error.to_string(),
                    );
                }
            }
        }
    }
}

async fn recover_project_check_obligations(
    router: &Router,
    driver: &mut CheckDriver,
    recovered_through: &mut i64,
    abandon_started: &mut bool,
) {
    let available = MAX_PENDING_CHECKS.saturating_sub(driver.review_event_count);
    if available == 0 {
        return;
    }
    if *abandon_started {
        match router
            .inner
            .store
            .lock()
            .await
            .abandon_started_project_check_obligations(now_ms())
        {
            Ok(()) => *abandon_started = false,
            Err(error) => {
                log_worker(
                    router,
                    "daemon.project_check_recovery_failed",
                    None,
                    &error.to_string(),
                );
                return;
            }
        }
    }
    let mut obligations = match router
        .inner
        .store
        .lock()
        .await
        .pending_project_check_obligations(*recovered_through, available as i64)
    {
        Ok(obligations) => obligations,
        Err(error) => {
            log_worker(
                router,
                "daemon.project_check_recovery_failed",
                None,
                &error.to_string(),
            );
            return;
        }
    };
    if obligations.is_empty() && *recovered_through != 0 {
        *recovered_through = 0;
        obligations = match router
            .inner
            .store
            .lock()
            .await
            .pending_project_check_obligations(0, available as i64)
        {
            Ok(obligations) => obligations,
            Err(error) => {
                log_worker(
                    router,
                    "daemon.project_check_recovery_failed",
                    None,
                    &error.to_string(),
                );
                return;
            }
        };
    }
    for event in obligations {
        *recovered_through = (*recovered_through).max(event.seq);
        schedule_edit(router, event, driver).await;
    }
}

async fn schedule_edit(router: &Router, event: Event, driver: &mut CheckDriver) {
    if let (Some(agent), Some(generation), Some(subject)) =
        (&event.agent, event.generation, &event.subject)
        && (subject.state.is_terminal() || event.kind == "session.ready")
    {
        let stale_reviews = driver
            .pending
            .iter()
            .filter(|(key, _)| {
                &key.agent == agent
                    && (key.generation < generation
                        || (key.generation == generation && subject.state.is_terminal()))
            })
            .flat_map(|(_, edit)| edit.review.iter().cloned())
            .collect::<Vec<_>>();
        settle_project_check_obligations(router, &stale_reviews, "stale").await;
        let retained = |key: &WorkKey| {
            &key.agent != agent
                || key.generation > generation
                || (key.generation == generation && !subject.state.is_terminal())
        };
        driver.check_states.retain(|key, _| retained(key));
        let removed = driver
            .pending
            .iter()
            .filter(|(key, _)| !retained(key))
            .map(|(_, edit)| edit.review.len())
            .sum::<usize>();
        driver.review_event_count = driver.review_event_count.saturating_sub(removed);
        driver.pending.retain(|key, _| retained(key));
    }
    let review = match wants_checked_review(router, &event).await {
        Ok(review) => review,
        Err(error) => {
            log_error(
                router,
                "daemon.project_check_rule_read_failed",
                &WorkKey {
                    agent: event.agent.clone().unwrap_or_default(),
                    generation: event.generation.unwrap_or_default(),
                },
                event.seq,
                &error,
            );
            return;
        }
    };
    if !review
        && event.kind == "turn.completed"
        && event.data["outcome"] == "success"
        && event.data["project_check"] == "required"
        && !router.rule_inventory_ready()
    {
        return;
    }
    if !review
        && event.kind == "turn.completed"
        && event.data["outcome"] == "success"
        && event.data["project_check"] == "required"
        && event.data["worktree"]["fingerprint"].is_string()
    {
        settle_project_check_obligations(router, std::slice::from_ref(&event), "stale").await;
    }
    if !review
        && (event.source != "git" || !matches!(event.kind.as_str(), "file.changed" | "git.changed"))
    {
        return;
    }
    let git_only = event.kind == "git.changed";
    if git_only
        && (!event
            .data
            .get("dirty")
            .and_then(serde_json::Value::as_array)
            .is_some_and(|dirty| !dirty.is_empty())
            || event
                .data
                .get("view_digest")
                .and_then(serde_json::Value::as_str)
                .is_none_or(str::is_empty))
    {
        return;
    }
    let workspace = if review {
        event
            .subject
            .as_ref()
            .and_then(|subject| subject.workspace.as_deref())
    } else {
        event.data["workspace"].as_str()
    };
    let Some(workspace) = workspace.map(str::to_owned) else {
        return;
    };
    if event
        .subject
        .as_ref()
        .and_then(|subject| subject.workspace.as_deref())
        .is_some_and(|subject_workspace| subject_workspace != workspace)
    {
        return;
    }
    let (Some(agent), Some(generation)) = (event.agent.clone(), event.generation) else {
        return;
    };
    let key = WorkKey { agent, generation };
    if let Some(state) = driver.check_states.get_mut(&key)
        && state.uncertain
    {
        let captured = event.data["worktree"]["fingerprint"].as_str();
        if captured.is_some_and(|fingerprint| {
            !state.unknown_fingerprints.is_empty()
                && !state
                    .unknown_fingerprints
                    .iter()
                    .any(|unknown| unknown == fingerprint)
        }) {
            state.uncertain = false;
        } else if captured.is_some_and(|fingerprint| {
            state
                .unknown_fingerprints
                .iter()
                .any(|unknown| unknown == fingerprint)
        }) {
            settle_project_check_obligations(router, std::slice::from_ref(&event), "stale").await;
            return;
        } else if state.unknown_fingerprints.is_empty()
            || event.source != "git"
            || !matches!(event.kind.as_str(), "file.changed" | "git.changed")
        {
            return;
        }
    }
    if driver
        .check_states
        .get(&key)
        .is_some_and(|state| state.uncertain)
    {
        return;
    }
    if !driver.pending.contains_key(&key) && driver.pending.len() >= MAX_PENDING_CHECKS {
        log_worker(
            router,
            "daemon.project_check_queue_full",
            Some(&key),
            "pending edit cap reached",
        );
        return;
    }
    let already_queued = driver.pending.get(&key).is_some_and(|pending| {
        pending
            .review
            .iter()
            .any(|existing| existing.seq == event.seq)
    });
    if review && !already_queued && driver.review_event_count >= MAX_PENDING_CHECKS {
        log_worker(
            router,
            "daemon.project_check_queue_full",
            Some(&key),
            "pending completion obligation cap reached",
        );
        return;
    }
    let deadline = Instant::now() + EDIT_DEBOUNCE;
    let pending = driver.pending.entry(key).or_insert_with(|| PendingEdit {
        seq: event.seq,
        deadline,
        workspace: workspace.clone(),
        review: Vec::new(),
    });
    pending.seq = pending.seq.max(event.seq);
    pending.deadline = deadline;
    pending.workspace = workspace;
    if review
        && !pending
            .review
            .iter()
            .any(|existing| existing.seq == event.seq)
    {
        pending.review.push(event);
        driver.review_event_count += 1;
    }
}

async fn wants_checked_review(router: &Router, event: &Event) -> Result<bool> {
    if event.kind != "turn.completed"
        || event.data["outcome"] != "success"
        || event.data["project_check"] != "required"
        || !event.data["worktree"].is_object()
    {
        return Ok(false);
    }
    let Some(agent) = event.agent.as_deref() else {
        return Ok(false);
    };
    let Some(agent) = router.inner.store.lock().await.get_agent(agent)? else {
        return Ok(false);
    };
    if event.generation != Some(agent.generation) || agent.policy_opt_out_reason.is_some() {
        return Ok(false);
    }
    let project_principal = crate::router::rule_principal(Some(&agent.project));
    Ok(router.inner.rule_definitions.lock_recover().iter().any(
        |((configured_principal, _), (_, rule))| {
            let rule_principal = match configured_principal.as_str() {
                "owner" => "owner",
                scoped if scoped == project_principal => project_principal.as_str(),
                _ => return false,
            };
            rule.matches_project_review(event, &agent.project, rule_principal)
        },
    ))
}

fn is_live_generation(store: &eliot_store::Store, key: &WorkKey) -> bool {
    match store.get_agent(&key.agent) {
        Ok(agent) => {
            agent.is_some_and(|agent| agent.generation == key.generation && !agent.is_terminal())
        }
        Err(_) => true,
    }
}

async fn start_due_checks(
    router: &Router,
    shutdown: &watch::Receiver<bool>,
    driver: &mut CheckDriver,
) -> Result<()> {
    let now = Instant::now();
    let mut due = driver
        .pending
        .iter()
        .filter(|(_, entry)| entry.deadline <= now)
        .map(|(key, _)| key.clone())
        .collect::<Vec<_>>();
    due.sort_by(|left, right| {
        (&left.agent, left.generation).cmp(&(&right.agent, right.generation))
    });

    for key in due {
        if driver.tasks.len() >= MAX_CONCURRENT_CHECKS {
            break;
        }
        if driver.check_states.get(&key).is_some_and(|state| {
            let Some(edit) = driver.pending.get(&key) else {
                return state.uncertain;
            };
            let has_independent_review = edit.review.iter().any(|event| {
                event.data["worktree"]["fingerprint"]
                    .as_str()
                    .is_some_and(|fingerprint| {
                        !state
                            .unknown_fingerprints
                            .iter()
                            .any(|unknown| unknown == fingerprint)
                    })
            });
            (state.uncertain
                && if edit.review.is_empty() {
                    state.unknown_fingerprints.is_empty()
                } else {
                    !has_independent_review
                })
                || (edit.review.is_empty() && edit.seq <= state.checked_seq)
        }) {
            if let Some(edit) = driver.pending.remove(&key) {
                if !edit.review.is_empty()
                    && driver
                        .check_states
                        .get(&key)
                        .is_some_and(|state| state.uncertain)
                {
                    settle_project_check_obligations(router, &edit.review, "stale").await;
                }
                driver.review_event_count =
                    driver.review_event_count.saturating_sub(edit.review.len());
            }
            continue;
        }
        if driver.in_flight.contains(&key) {
            if let Some(edit) = driver.pending.get_mut(&key) {
                edit.deadline = now + EDIT_DEBOUNCE;
            }
            continue;
        }
        let Some(edit) = driver.pending.get(&key) else {
            continue;
        };
        let reserve_blocked = match router
            .disk_reserve_blocker(Some(Path::new(&edit.workspace)))
            .await
        {
            Ok(blocker) => blocker.is_some(),
            Err(error) => {
                log_error(
                    router,
                    "daemon.project_check_disk_reserve_unavailable",
                    &key,
                    edit.seq,
                    &error,
                );
                true
            }
        };
        if reserve_blocked {
            // Keep the edit and its review events pending so a later reserve
            // recovery retries the check without settling evidence as unknown.
            if let Some(edit) = driver.pending.get_mut(&key) {
                edit.deadline = now + DISK_RESERVE_RETRY;
            }
            continue;
        }
        let Some(edit) = driver.pending.remove(&key) else {
            continue;
        };
        let prior_fingerprint = driver
            .check_states
            .get(&key)
            .and_then(|state| state.fingerprint.clone());
        let prior_pass = driver
            .check_states
            .get(&key)
            .and_then(|state| state.passed.clone());
        let task_router = router.clone();
        let task_shutdown = shutdown.clone();
        let task_key = key.clone();
        let event_seq = edit.seq;
        let review_event_count = edit.review.len();
        let review_events = edit.review.clone();
        driver.in_flight.insert(key);
        driver.tasks.spawn(async move {
            let disposition = check_after_edit(
                &task_router,
                &task_key,
                edit,
                prior_fingerprint.as_deref(),
                prior_pass,
                task_shutdown,
            )
            .await;
            let mut unknown_fingerprints = if disposition.uncertain {
                review_events
                    .iter()
                    .filter_map(|event| event.data["worktree"]["fingerprint"].as_str())
                    .map(str::to_owned)
                    .collect::<Vec<_>>()
            } else {
                Vec::new()
            };
            if disposition.uncertain
                && let Some(fingerprint) = disposition.fingerprint.as_ref()
                && !unknown_fingerprints.contains(fingerprint)
            {
                unknown_fingerprints.push(fingerprint.clone());
            }
            WorkCompletion {
                key: task_key,
                event_seq,
                uncertain: disposition.uncertain,
                fingerprint: disposition.fingerprint,
                passed: disposition.passed,
                review_event_count,
                review_events,
                unknown_fingerprints,
            }
        });
    }
    Ok(())
}

async fn check_after_edit(
    router: &Router,
    key: &WorkKey,
    mut edit: PendingEdit,
    prior_fingerprint: Option<&str>,
    prior_pass: Option<ProjectCheckPass>,
    mut shutdown: watch::Receiver<bool>,
) -> CheckDisposition {
    let event_seq = edit.seq;
    let expected_workspace = edit.workspace.clone();
    let lock = router.workspace_check_lock(&expected_workspace);
    let _permit = tokio::select! {
        biased;
        _ = wait_for_cancellation(&mut shutdown) => {
            return CheckDisposition { uncertain: false, fingerprint: None, passed: None };
        }
        permit = lock.lock_owned() => permit,
    };
    let mut claimed = Vec::new();
    if !edit.review.is_empty() {
        let mut store = router.inner.store.lock().await;
        for event in &edit.review {
            match store.claim_project_check_obligation(event) {
                Ok(true) => claimed.push(event.clone()),
                Ok(false) => {}
                Err(error) => log_error(
                    router,
                    "daemon.project_check_claim_failed",
                    key,
                    event.seq,
                    &error,
                ),
            }
        }
        if claimed.is_empty() {
            return CheckDisposition {
                uncertain: false,
                fingerprint: None,
                passed: None,
            };
        }
        edit = PendingEdit {
            review: claimed,
            ..edit
        };
    }
    let work = match load_project_work(router, key, &expected_workspace, edit.review.first()).await
    {
        Ok(Some(work)) => work,
        Ok(None) => {
            settle_project_check_obligations(router, &edit.review, "refused").await;
            return CheckDisposition {
                uncertain: false,
                fingerprint: None,
                passed: None,
            };
        }
        Err(error) => {
            settle_project_check_obligations(router, &edit.review, "refused").await;
            log_error(
                router,
                "daemon.project_check_workspace_refused",
                key,
                event_seq,
                &error,
            );
            return CheckDisposition {
                uncertain: false,
                fingerprint: None,
                passed: None,
            };
        }
    };
    let before = match work_fingerprint(&work.workspace).await {
        Ok(fingerprint) => fingerprint,
        Err(error) => {
            settle_project_check_obligations(router, &edit.review, "refused").await;
            log_error(
                router,
                "daemon.project_check_fingerprint_failed",
                key,
                event_seq,
                &error,
            );
            return CheckDisposition {
                uncertain: false,
                fingerprint: None,
                passed: None,
            };
        }
    };
    let blocked_unknown = router
        .inner
        .store
        .lock()
        .await
        .project_check_unknown_blocks_fingerprint(&key.agent, key.generation, &before);
    match blocked_unknown {
        Ok(true) => {
            settle_project_check_obligations(router, &edit.review, "unknown").await;
            return CheckDisposition {
                uncertain: true,
                fingerprint: Some(before),
                passed: None,
            };
        }
        Err(error) => {
            settle_project_check_obligations(router, &edit.review, "unknown").await;
            log_error(
                router,
                "daemon.project_check_unknown_lookup_failed",
                key,
                event_seq,
                &error,
            );
            return CheckDisposition {
                uncertain: true,
                fingerprint: Some(before),
                passed: None,
            };
        }
        Ok(false) => {}
    }
    let review = edit
        .review
        .iter()
        .find(|event| event.data["worktree"]["fingerprint"] == before && work.check.is_some());
    if !edit.review.is_empty() && review.is_none() {
        for event in &edit.review {
            if event.data["worktree"]["fingerprint"] != before {
                record_worktree_check_outcome(router, key, event, &work.config.id, Some(&before))
                    .await;
            } else {
                settle_project_check_obligations(router, std::slice::from_ref(event), "refused")
                    .await;
            }
        }
        return CheckDisposition {
            uncertain: false,
            fingerprint: Some(before),
            passed: None,
        };
    }
    let prior_pass = prior_pass
        .filter(|pass| pass.fingerprint == before && work.check.as_ref() == Some(&pass.check));
    if prior_pass.is_some() || (review.is_none() && prior_fingerprint == Some(before.as_str())) {
        if prior_pass.is_some() {
            for event in &edit.review {
                let changed =
                    (event.data["worktree"]["fingerprint"] != before).then_some(before.as_str());
                record_worktree_check_outcome(router, key, event, &work.config.id, changed).await;
            }
        } else {
            for event in &edit.review {
                if event.data["worktree"]["fingerprint"] != before {
                    record_worktree_check_outcome(
                        router,
                        key,
                        event,
                        &work.config.id,
                        Some(before.as_str()),
                    )
                    .await;
                } else {
                    settle_project_check_obligations(
                        router,
                        std::slice::from_ref(event),
                        "refused",
                    )
                    .await;
                }
            }
        }
        return CheckDisposition {
            uncertain: false,
            fingerprint: Some(before),
            passed: prior_pass,
        };
    }

    let policy = router.secret_policy_snapshot();
    let mut failure = None;
    let mut checked_fingerprint = None;
    let mut fast_check_exit = None;
    let mut passed = None;
    let mut check_changed_worktree = false;
    if !work.config.format.is_empty() {
        if let Err(disposition) = pre_dispatch_fingerprint(
            router,
            key,
            &edit.review,
            &work.config.id,
            &work.workspace,
            &before,
        )
        .await
        {
            return disposition;
        }
        match run_retained_check(
            &work.config.format,
            &work.workspace,
            DEFAULT_GOAL_CHECK_TIMEOUT_MS,
            Arc::clone(&policy),
            shutdown.clone(),
            CheckEnvironment {
                task_base: work.task_base.as_deref(),
                artifact_root: None,
            },
            None,
        )
        .await
        {
            Ok(CheckOutcome::Passed) => {
                checked_fingerprint = work_fingerprint(&work.workspace).await.ok();
            }
            Ok(CheckOutcome::Failed { exit_code, output }) => {
                failure = Some(format_failure("formatter", exit_code, &output, &policy));
                checked_fingerprint = work_fingerprint(&work.workspace).await.ok();
            }
            Ok(CheckOutcome::Unknown(reason)) => {
                settle_project_check_obligations(router, &edit.review, "unknown").await;
                log_worker(
                    router,
                    "daemon.project_formatter_unknown",
                    Some(key),
                    &reason,
                );
                return CheckDisposition {
                    uncertain: true,
                    fingerprint: Some(before.clone()),
                    passed: None,
                };
            }
            Err(error) => {
                settle_project_check_obligations(router, &edit.review, "refused").await;
                log_error(
                    router,
                    "daemon.project_formatter_unavailable",
                    key,
                    event_seq,
                    &error,
                );
                return CheckDisposition {
                    uncertain: false,
                    fingerprint: None,
                    passed: None,
                };
            }
        }
    }
    if failure.is_none()
        && let Some(check) = &work.check
    {
        let before_check = checked_fingerprint
            .clone()
            .or_else(|| work.config.format.is_empty().then(|| before.clone()));
        let Some(before_check) = before_check else {
            settle_project_check_obligations(router, &edit.review, "unknown").await;
            return CheckDisposition {
                uncertain: true,
                fingerprint: None,
                passed: None,
            };
        };
        let dispatch_fingerprint = match pre_dispatch_fingerprint(
            router,
            key,
            &edit.review,
            &work.config.id,
            &work.workspace,
            &before_check,
        )
        .await
        {
            Ok(fingerprint) => fingerprint,
            Err(disposition) => return disposition,
        };
        match run_retained_check(
            &check.argv,
            check.cwd.as_deref().unwrap_or(&work.workspace),
            check.deadline_ms,
            Arc::clone(&policy),
            shutdown,
            CheckEnvironment {
                task_base: work.task_base.as_deref(),
                artifact_root: work.artifact_root.as_deref(),
            },
            None,
        )
        .await
        {
            Ok(outcome @ (CheckOutcome::Passed | CheckOutcome::Failed { .. })) => {
                // Remember the worktree left by this invocation, including
                // any reports the checker wrote. Its own Git hints can then
                // be suppressed just as formatter hints are.
                checked_fingerprint = work_fingerprint(&work.workspace).await.ok();
                if let CheckOutcome::Failed { exit_code, output } = outcome {
                    fast_check_exit = Some(exit_code);
                    failure = Some(format_failure("fast check", exit_code, &output, &policy));
                } else {
                    fast_check_exit = Some(0);
                    if let Some(observed) = checked_fingerprint.as_ref() {
                        check_changed_worktree = &before_check != observed;
                        if !check_changed_worktree {
                            passed = Some(ProjectCheckPass {
                                check: check.clone(),
                                fingerprint: before_check,
                            });
                        }
                    }
                }
            }
            Ok(CheckOutcome::Unknown(reason)) => {
                settle_project_check_obligations(router, &edit.review, "unknown").await;
                log_worker(router, "daemon.project_check_unknown", Some(key), &reason);
                return CheckDisposition {
                    uncertain: true,
                    fingerprint: Some(dispatch_fingerprint),
                    passed: None,
                };
            }
            Err(error) => {
                settle_project_check_obligations(router, &edit.review, "refused").await;
                log_error(
                    router,
                    "daemon.project_check_unavailable",
                    key,
                    event_seq,
                    &error,
                );
                return CheckDisposition {
                    uncertain: false,
                    fingerprint: checked_fingerprint,
                    passed: None,
                };
            }
        }
    }
    let fast_check = fast_check_exit.map(|exit_code| (event_seq, exit_code));
    if let Err(error) = update_failure_context(router, key, failure, fast_check).await {
        log_error(
            router,
            "daemon.project_check_delivery_failed",
            key,
            event_seq,
            &error,
        );
    }
    if !edit.review.is_empty()
        && fast_check_exit == Some(0)
        && let Some(observed) = checked_fingerprint.as_deref()
    {
        for event in &edit.review {
            if event.data["worktree"]["fingerprint"] != before
                || check_changed_worktree
                || event.data["worktree"]["fingerprint"] != observed
            {
                record_worktree_check_outcome(router, key, event, &work.config.id, Some(observed))
                    .await;
            } else if passed.is_some() {
                record_worktree_check_outcome(router, key, event, &work.config.id, None).await;
            }
        }
    }
    if fast_check_exit.is_some() && passed.is_none() {
        settle_project_check_obligations(router, &edit.review, "refused").await;
    }

    let uncertain = checked_fingerprint.is_none();
    if uncertain {
        log_worker(
            router,
            "daemon.project_check_fingerprint_unknown",
            Some(key),
            "the worktree after the project commands could not be verified",
        );
    }
    if !edit.review.is_empty() {
        settle_project_check_obligations(
            router,
            &edit.review,
            if uncertain { "unknown" } else { "refused" },
        )
        .await;
    }
    CheckDisposition {
        uncertain,
        fingerprint: checked_fingerprint,
        passed,
    }
}

async fn pre_dispatch_fingerprint(
    router: &Router,
    key: &WorkKey,
    review: &[Event],
    project: &str,
    workspace: &str,
    expected: &str,
) -> std::result::Result<String, CheckDisposition> {
    let dispatch_fingerprint = match work_fingerprint(workspace).await {
        Ok(fingerprint) => fingerprint,
        Err(_) => {
            settle_project_check_obligations(router, review, "refused").await;
            return Err(CheckDisposition {
                uncertain: false,
                fingerprint: None,
                passed: None,
            });
        }
    };
    if dispatch_fingerprint.as_str() != expected {
        for event in review {
            record_worktree_check_outcome(router, key, event, project, Some(&dispatch_fingerprint))
                .await;
        }
        settle_project_check_obligations(router, review, "stale").await;
        return Err(CheckDisposition {
            uncertain: false,
            fingerprint: Some(dispatch_fingerprint),
            passed: None,
        });
    }
    if router
        .inner
        .store
        .lock()
        .await
        .project_check_unknown_blocks_fingerprint(&key.agent, key.generation, &dispatch_fingerprint)
        .unwrap_or(true)
    {
        settle_project_check_obligations(router, review, "unknown").await;
        return Err(CheckDisposition {
            uncertain: true,
            fingerprint: Some(dispatch_fingerprint),
            passed: None,
        });
    }
    Ok(dispatch_fingerprint)
}

async fn work_fingerprint(workspace: &str) -> Result<String> {
    GitProbe::new()?.work_fingerprint(workspace).await
}

async fn record_worktree_check_outcome(
    router: &Router,
    key: &WorkKey,
    event: &Event,
    project: &str,
    changed_fingerprint: Option<&str>,
) {
    let mut store = router.inner.store.lock().await;
    match store.record_project_worktree_check_outcome(event, project, changed_fingerprint, now_ms())
    {
        Ok(change) => {
            let published = !change.events.is_empty()
                || store
                    .has_project_worktree_check_outcome(event)
                    .unwrap_or(false);
            router.publish_locked(&change.events);
            if !published
                && let Err(error) = store.settle_project_check_obligation(event, "stale", now_ms())
            {
                log_error(
                    router,
                    "daemon.project_worktree_obligation_settlement_failed",
                    key,
                    event.seq,
                    &error,
                );
            }
        }
        Err(error) => {
            log_error(
                router,
                "daemon.project_worktree_check_receipt_failed",
                key,
                event.seq,
                &error,
            );
            if let Err(settlement_error) =
                store.settle_project_check_obligation(event, "unknown", now_ms())
            {
                log_error(
                    router,
                    "daemon.project_worktree_obligation_settlement_failed",
                    key,
                    event.seq,
                    &settlement_error,
                );
            }
        }
    }
}

async fn settle_project_check_obligations(router: &Router, events: &[Event], outcome: &str) {
    let mut store = router.inner.store.lock().await;
    for event in events {
        if let Err(error) = store.settle_project_check_obligation(event, outcome, now_ms()) {
            log_error(
                router,
                "daemon.project_worktree_obligation_settlement_failed",
                &WorkKey {
                    agent: event.agent.clone().unwrap_or_default(),
                    generation: event.generation.unwrap_or_default(),
                },
                event.seq,
                &error,
            );
        }
    }
}

pub(super) async fn publish_goal_worktree_pass(
    router: &Router,
    seq: i64,
    fingerprint: &str,
    definition: &GoalDefinition,
) {
    let Ok(events) = router.read_rule_events(seq.saturating_sub(1), seq, 1).await else {
        return;
    };
    let Some(event) = events.first() else {
        return;
    };
    if event.data["worktree"]["fingerprint"] != fingerprint
        || !matches!(wants_checked_review(router, event).await, Ok(true))
    {
        return;
    }
    let (Some(agent), Some(generation), Some(workspace)) = (
        event.agent.as_deref(),
        event.generation,
        event
            .subject
            .as_ref()
            .and_then(|subject| subject.workspace.as_deref()),
    ) else {
        return;
    };
    let Ok(Some(agent)) = router.inner.store.lock().await.get_agent(agent) else {
        return;
    };
    let Ok(projects) = crate::config::load_project_registration_config(&router.inner.data_root)
    else {
        return;
    };
    let matches_policy = projects.into_iter().any(|project| {
        project.id == agent.project
            && project
                .policy
                .and_then(|policy| policy.check)
                .is_some_and(|check| {
                    check.at_turn_end == Some(true)
                        && check.argv == definition.check
                        && definition
                            .check_cwd
                            .as_deref()
                            .is_none_or(|cwd| cwd == workspace)
                })
    });
    if matches_policy && let Ok(observed) = work_fingerprint(workspace).await {
        let key = WorkKey {
            agent: agent.id,
            generation,
        };
        let changed = (observed != fingerprint).then_some(observed.as_str());
        let claimed = router
            .inner
            .store
            .lock()
            .await
            .claim_project_check_obligation(event);
        if !matches!(claimed, Ok(true)) {
            return;
        }
        record_worktree_check_outcome(router, &key, event, &agent.project, changed).await;
    }
}

async fn load_project_work(
    router: &Router,
    key: &WorkKey,
    expected_workspace: &str,
    review: Option<&Event>,
) -> Result<Option<ProjectWork>> {
    let (agent, registration, opted_out, launch_goal, artifact_root) = {
        let store = router.inner.store.lock().await;
        let Some(agent) = store.get_agent(&key.agent)? else {
            return Ok(None);
        };
        if agent.generation != key.generation
            || agent.is_terminal()
            || agent.observe_only
            || agent.branch.is_none()
            || agent.parent.is_some()
            || agent.workspace.as_deref() != Some(expected_workspace)
        {
            return Ok(None);
        }
        let Some(registration) = store.get_project_registration("owner", &agent.project)? else {
            return Ok(None);
        };
        let opted_out = agent.policy_opt_out_reason.is_some();
        let launch_goal = store.launch_goal_definition(&agent.id, key.generation)?;
        let artifact_root = store
            .agent_artifact_root(&agent.id, key.generation)?
            .map(|root| root.path);
        (agent, registration, opted_out, launch_goal, artifact_root)
    };
    let config = crate::config::load_project_registration_config(&router.inner.data_root)?
        .into_iter()
        .find(|project| project.id == registration.id)
        .ok_or_else(|| {
            Error::new(
                ErrorCode::NotAllowed,
                "project registration is no longer approved",
            )
        })?;
    crate::automation::verify_project_registration(&router.inner.data_root, &registration).await?;
    let project_check = config
        .policy
        .as_ref()
        .and_then(|policy| policy.check.as_ref());
    let review_after_goal = if let Some(event) = review
        && project_check.is_some_and(|check| check.at_turn_end == Some(true))
    {
        let store = router.inner.store.lock().await;
        store.goal_get(&key.agent, "eliot")?.is_some_and(|goal| {
            goal.generation == key.generation
                && goal.status == GoalStatus::Completed
                && goal.round_marker.is_none()
        }) && !store.has_project_worktree_check_outcome(event)?
    } else {
        false
    };
    let check = project_check
        .filter(|check| !opted_out && (review_after_goal || check.at_turn_end != Some(true)))
        .map(|check| match launch_goal {
            Some(goal) => ProjectWorkCheck {
                argv: goal.check,
                cwd: goal.check_cwd,
                deadline_ms: goal
                    .check_timeout_ms
                    .unwrap_or(eliot_core::api::DEFAULT_GOAL_CHECK_TIMEOUT_MS),
            },
            None => ProjectWorkCheck {
                argv: check.argv.clone(),
                cwd: None,
                deadline_ms: check.fixed_deadline_ms(),
            },
        });
    let configured_argv = json!([
        &config.format,
        check.as_ref().map(|check| (&check.argv, &check.cwd))
    ]);
    if router
        .secret_policy_snapshot()
        .contains_value(&configured_argv)
    {
        return Err(Error::new(
            ErrorCode::SecretInConfig,
            "project check argv contains a known credential",
        ));
    }
    if config.format.is_empty() && check.is_none() {
        return Ok(None);
    }
    let Some(workspace) = agent.workspace.as_deref() else {
        return Ok(None);
    };
    crate::git_monitor::reject_links(Path::new(workspace))?;
    let canonical = std::fs::canonicalize(workspace)
        .map_err(|_| Error::new(ErrorCode::Unavailable, "Agent worktree is unavailable"))?;
    let canonical = canonical
        .to_str()
        .ok_or_else(|| Error::new(ErrorCode::Invalid, "Agent worktree path is not valid UTF-8"))?
        .to_owned();
    let (checkout, common_dir) = WorkspaceGit::new()?.repository_identity(&canonical).await?;
    if checkout != canonical || common_dir != registration.repo_common_dir {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "Agent worktree does not match the registered project",
        ));
    }
    Ok(Some(ProjectWork {
        config,
        check,
        workspace: canonical,
        task_base: agent.base_oid,
        artifact_root,
    }))
}

fn format_failure(kind: &str, exit_code: i32, output: &str, policy: &SecretPolicy) -> String {
    let message = policy.redact_text(&format!(
        "Project {kind} failed with exit code {exit_code}.\n{output}"
    ));
    let (message, _) = eliot_core::api::truncate_bytes(&message, MAX_FAILURE_CONTEXT_BYTES);
    message
}

async fn update_failure_context(
    router: &Router,
    key: &WorkKey,
    failure: Option<String>,
    fast_check: Option<(i64, i32)>,
) -> Result<()> {
    router.check_command_admission_mode("inject")?;
    let mut store = router.inner.store.lock().await;
    let change =
        store.project_check_context(&key.agent, key.generation, failure, fast_check, now_ms())?;
    router.publish_locked(&change.events);
    drop(store);
    if let Some(command_id) = change.value {
        router.schedule_command(command_id, None);
    }
    Ok(())
}

fn log_worker(router: &Router, code: &str, key: Option<&WorkKey>, detail: &str) {
    let policy = router.secret_policy_snapshot();
    let agent = key.map_or("", |key| key.agent.as_str());
    let generation = key.map_or_else(String::new, |key| key.generation.to_string());
    crate::logging::record(
        &policy,
        code,
        &[("agent", agent), ("generation", generation.as_str())],
        Some(&Error::new(ErrorCode::Unavailable, detail)),
    );
}

fn log_error(router: &Router, code: &str, key: &WorkKey, event_seq: i64, error: &Error) {
    let policy = router.secret_policy_snapshot();
    let generation = key.generation.to_string();
    let event_seq = event_seq.to_string();
    crate::logging::record(
        &policy,
        code,
        &[
            ("agent", key.agent.as_str()),
            ("generation", generation.as_str()),
            ("event_seq", event_seq.as_str()),
        ],
        Some(error),
    );
}
