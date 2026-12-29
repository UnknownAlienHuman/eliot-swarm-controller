use crate::{
    bus::Bus, common::now_ms, logging, project_registration::resolve_registrations, router::Router,
};
use eliot_core::api::AutomaticCleanupPolicy;
use eliot_core::{Error, ErrorCode, Result, SecretPolicy};
use std::{
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::{
    sync::{broadcast, watch},
    task::JoinHandle,
    time::MissedTickBehavior,
};

const PROJECT_OPERATIONS_INTERVAL: Duration = Duration::from_secs(2);

pub(super) async fn run_project_operations(
    router: Router,
    bus: Bus,
    data_root: PathBuf,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()> {
    let policy = router.secret_policy_snapshot();
    let mut events = bus.subscribe();
    let mut launches = router.launch_wake_receiver();
    let mut drains = crate::router::LaunchDrains::default();
    // A persisted intent may have missed its release while this worker was down.
    launches.mark_changed();
    let mut reconcile = tokio::time::interval(PROJECT_OPERATIONS_INTERVAL);
    reconcile.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut cleanup_task: Option<JoinHandle<Result<Option<i64>>>> = None;
    let mut cleanup_due: Option<i64> = None;
    let cleanup_wake = router.cleanup_wake();
    let mut scratch_task: Option<JoinHandle<Result<()>>> = None;
    let mut scratch_requested = true;
    let mut scratch_failed = false;
    let mut runtime_task: Option<JoinHandle<Result<()>>> = None;
    // Journal retention advances one filesystem chain per turn, independently
    // of the Store's artifact inventory and its retention deadlines.
    let mut runtime_turn = tokio::time::interval(Duration::from_secs(60));
    runtime_turn.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut config_error = None;
    let mut cleanup_config = load_cleanup_config(&data_root, &policy, &mut config_error);
    let mut accepted_project_revision = None;
    let mut project_config_error = None;
    reconcile_project_configuration(
        &router,
        &data_root,
        &policy,
        &mut accepted_project_revision,
        &mut project_config_error,
    )
    .await;
    let mut cleanup_requested = cleanup_config.is_some();
    router.note_worker_task_running("project_operations");

    let result = loop {
        if *shutdown.borrow() {
            break Ok(());
        }

        tokio::select! {
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    break Ok(());
                }
            }
            _ = reconcile.tick() => {
                if let Err(error) = drains.recheck_disks(&router).await {
                    logging::record(&policy, "daemon.launch_disk_recheck_failed", &[], Some(&error));
                }
                reconcile_project_configuration(
                    &router,
                    &data_root,
                    &policy,
                    &mut accepted_project_revision,
                    &mut project_config_error,
                ).await;
                let refreshed = load_cleanup_config(&data_root, &policy, &mut config_error);
                if cleanup_config != refreshed {
                    cleanup_requested = refreshed.is_some();
                    cleanup_due = None;
                    cleanup_config = refreshed;
                }
                if cfg!(windows) && scratch_task.is_none() {
                    // An interrupted discovery needs a fresh page. A retained
                    // refusal alone is not work: poll only its OS notifications.
                    scratch_requested |= scratch_failed;
                    if !scratch_requested {
                        let changed = router.terminal_scratch_changes();
                        if !changed.is_empty() {
                            let router = router.clone();
                            scratch_task = Some(tokio::spawn(async move {
                                router.retry_terminal_scratch(&changed).await
                            }));
                        }
                    }
                }
            }
            _ = runtime_turn.tick(), if runtime_task.is_none() => {
                if cleanup_config.is_some() {
                    let router = router.clone();
                    runtime_task = Some(tokio::spawn(async move { router.sweep_runtime_retention().await }));
                }
            }
            completed = wait_for_task(&mut runtime_task) => {
                runtime_task = None;
                if let Ok(Err(error)) = completed {
                    logging::record(&policy, "daemon.runtime_retention_failed", &[], Some(&error));
                }
            }
            changed = launches.changed() => {
                if changed.is_err() {
                    break Err(Error::new(ErrorCode::Unavailable, "launch wake signal is closed"));
                }
                if let Err(error) = drains.reconcile(&router).await {
                    break Err(error);
                }
            }
            Some(completed) = drains.join_next(&router) => {
                if let Err(error) = completed {
                    break Err(error);
                }
            }
            received = events.recv() => match received {
                Ok(event) => {
                    match event.kind.as_str() {
                        "capacity.released" => {
                            if let Some(account) = event.data["account_id"].as_str()
                                .filter(|id| eliot_core::api::valid_id(id))
                            {
                                drains.wake_account(&router, account);
                            } else {
                                launches.mark_changed();
                            }
                        }
                        "provider.hold_cleared" | "project.transferred" => launches.mark_changed(),
                        _ => {}
                    }
                    bus.note_command_events(std::slice::from_ref(&event));
                    if let Err(error) = router.deliver_project_guard(&event).await {
                        logging::record(
                            &policy,
                            "daemon.project_guard_delivery_failed",
                            &[("event_seq", &event.seq.to_string())],
                            Some(&error),
                        );
                    }
                    // Coalesce bursts into a fresh inventory snapshot. A wake
                    // during a sweep survives until its final page settles.
                    if changes_cleanup_eligibility(&router, &event) {
                        cleanup_requested = cleanup_config.is_some();
                        scratch_requested = true;
                    }
                }
                Err(broadcast::error::RecvError::Lagged(_)) => {
                    // A lost release must not strand an intent until the next one.
                    launches.mark_changed();
                    cleanup_requested = cleanup_config.is_some();
                    scratch_requested = true;
                    router.clear_terminal_unknown_cache().await;
                }
                Err(broadcast::error::RecvError::Closed) => {
                    break Err(Error::new(ErrorCode::Unavailable, "event bus is closed"));
                }
            },
            _ = cleanup_wake.notified() => {
                cleanup_requested = cleanup_config.is_some();
                scratch_requested = true;
            }
            completed = wait_for_task(&mut cleanup_task) => {
                cleanup_task = None;
                cleanup_due = match completed {
                    _ if cleanup_config.is_none() => None,
                    Ok(Ok(next)) => next,
                    failure => {
                        if let Ok(Err(error)) = failure {
                            logging::record(&policy, "daemon.cleanup_sweep_failed", &[], Some(&error));
                        }
                        // An incomplete sweep has no trustworthy next deadline.
                        Some(now_ms().saturating_add(60_000))
                    }
                };
            }
            completed = wait_for_task(&mut scratch_task) => {
                scratch_task = None;
                scratch_failed = !matches!(completed, Ok(Ok(())));
                if let Ok(Err(error)) = completed {
                    logging::record(&policy, "daemon.terminal_workspace_scratch_cleanup_failed", &[], Some(&error));
                }
            }
            _ = async {
                if let Some(at) = cleanup_due {
                    let delay = Duration::from_millis(at.saturating_sub(now_ms()).max(0) as u64);
                    tokio::time::sleep_until(tokio::time::Instant::now() + delay).await;
                }
            }, if cleanup_due.is_some() => {}
        }

        // Recheck UTC on every wake as well as timer expiry (resume or clock adjustment).
        if cleanup_due.is_some_and(|at| at <= now_ms()) {
            cleanup_due = None;
            cleanup_requested = true;
        }
        if cleanup_requested && cleanup_task.is_none() && router.background_admission_open() {
            cleanup_requested = false;
            cleanup_due = None;
            let cleanup_router = router.clone();
            cleanup_task = Some(tokio::spawn(async move {
                cleanup_router.auto_cleanup_worktrees().await
            }));
        }
        if cfg!(windows) && scratch_requested && scratch_task.is_none() {
            scratch_requested = false;
            let scratch_router = router.clone();
            scratch_task = Some(tokio::spawn(async move {
                scratch_router.auto_reclaim_terminal_scratch().await
            }));
        }
    };

    join_project_cleanup(cleanup_task).await;
    join_project_cleanup(scratch_task).await;
    join_project_cleanup(runtime_task).await;
    result
}

fn changes_cleanup_eligibility(router: &Router, event: &eliot_core::Event) -> bool {
    match event.kind.as_str() {
        // A manager Stop may settle after session.ended. Its command
        // result admits the deferred child cleanup.
        "command.applied" | "command.failed" | "command.rejected" | "turn.completed" => {
            let outcome = &event.data["outcome"];
            event.agent.is_some()
                && outcome["stage"] != "removal"
                && (event.subject.as_ref().is_none_or(|s| s.state.is_terminal())
                    || outcome.get("stop_basis").is_some()
                    || outcome.get("process_custody_exit_proven").is_some())
        }
        // Failed removal can restore the previous phase. Do not immediately
        // resubmit the cleanup that produced that refusal.
        "workspace.ready" | "workspace.failed" => event.data["outcome"]["stage"] != "removal",
        // Releasing capacity does not release a Task's source checkout.
        "capacity.released" => event.agent.is_some(),
        // Task Git artifacts have their own controller. A released checkout
        // can unblock its Agent source. If the binding is unknown, wake.
        "task.workspace_checkout_removed" | "task.workspace_removed" => {
            event.data["step_id"].as_str().is_none_or(|step| {
                router
                    .projection_readers()
                    .read(|store| store.task_affects_agent_cleanup(step))
                    .unwrap_or(true)
            })
        }
        "agent.starting"
        | "agent.stopped"
        | "agent.failed"
        | "agent.lost"
        | "agent.custody_resolved"
        | "agent.handed_off"
        | "agent.reparented"
        | "session.ended"
        | "process.exited"
        | "source.closed"
        | "turn.resolved"
        | "goal.check_custody_closed"
        | "switch.checkout_released"
        | "project.transferred"
        | "command.resolved"
        | "command.cancelled"
        | "workspace.removed"
        | "artifact.custody_rebound"
        | "artifact.removed"
        // A merge can prove early reclaim even in another clone of the remote.
        | "task.step_merged"
        | "task.done"
        | "task.cancelled"
        | "task.integration_cancel_applied" => true,
        _ => false,
    }
}

async fn reconcile_project_configuration(
    router: &Router,
    data_root: &Path,
    policy: &SecretPolicy,
    accepted_revision: &mut Option<Option<String>>,
    last_error: &mut Option<String>,
) {
    let (revision, configured) = match crate::config::settings::project_configs_snapshot(data_root)
    {
        Ok(snapshot) => snapshot,
        Err(error) => {
            report_project_configuration_error(policy, last_error, error);
            return;
        }
    };
    if accepted_revision
        .as_ref()
        .is_some_and(|accepted| accepted == &revision)
    {
        *last_error = None;
        return;
    }
    let mut unavailable = Vec::new();
    let inputs = match resolve_registrations(configured, |project, error| {
        logging::record(
            policy,
            "daemon.project_registration_reconciliation_failed",
            &[("project", &project.id)],
            Some(&error),
        );
        unavailable.push(project.id);
        Ok(())
    })
    .await
    {
        Ok(inputs) => inputs,
        Err(error) => {
            report_project_configuration_error(policy, last_error, error);
            return;
        }
    };
    match router
        .reconcile_configured_projects(inputs, &unavailable, revision.as_deref())
        .await
    {
        Ok(_) => {
            *accepted_revision = Some(revision);
            *last_error = None;
        }
        Err(error) => report_project_configuration_error(policy, last_error, error),
    }
}

fn report_project_configuration_error(
    policy: &SecretPolicy,
    last_error: &mut Option<String>,
    error: Error,
) {
    let message = error.message.to_string();
    if last_error.as_ref() != Some(&message) {
        logging::record(
            policy,
            "daemon.project_registration_reconciliation_failed",
            &[("path", "config.toml")],
            Some(&error),
        );
        *last_error = Some(message);
    }
}

fn load_cleanup_config(
    data_root: &Path,
    policy: &SecretPolicy,
    last_error: &mut Option<String>,
) -> Option<(AutomaticCleanupPolicy, String)> {
    match crate::config::load_automation_config(data_root) {
        Ok(config) => {
            *last_error = None;
            let policy = config.auto_cleanup_policy();
            (policy != AutomaticCleanupPolicy::Disabled)
                .then_some((policy, config.auto_cleanup_after))
        }
        Err(error) => {
            let current_error = error.message.to_string();
            if last_error.as_ref() != Some(&current_error) {
                logging::record(
                    policy,
                    "daemon.automation_configuration_unavailable",
                    &[("path", "config.toml")],
                    Some(&error),
                );
                *last_error = Some(current_error);
            }
            None
        }
    }
}

async fn wait_for_task<T>(
    task: &mut Option<JoinHandle<T>>,
) -> std::result::Result<T, tokio::task::JoinError> {
    match task {
        Some(task) => task.await,
        None => std::future::pending().await,
    }
}

async fn join_project_cleanup<T>(task: Option<JoinHandle<T>>) {
    if let Some(task) = task {
        let _ = task.await;
    }
}
