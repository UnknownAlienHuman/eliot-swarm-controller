use crate::{bus::Bus, logging, project_registration::resolve_registrations, router::Router};
use eliot_core::{Error, ErrorCode, Result, SecretPolicy};
use std::{
    path::{Path, PathBuf},
    time::{Duration, Instant},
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
    // A persisted intent may have missed its release while this worker was down.
    launches.mark_changed();
    let mut reconcile = tokio::time::interval(PROJECT_OPERATIONS_INTERVAL);
    reconcile.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut cleanup_task: Option<JoinHandle<Option<String>>> = None;
    let mut scratch_task: Option<JoinHandle<()>> = None;
    let mut cleanup_after = None;
    let mut last_cleanup_at: Option<Instant> = None;
    let mut last_scratch_at: Option<Instant> = None;
    let mut config_error = None;
    let mut cleanup_enabled = load_cleanup_enabled(&data_root, &policy, &mut config_error);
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
    let mut cleanup_requested = false;
    router.note_worker_task_running("project_operations");

    let result = loop {
        if *shutdown.borrow() {
            break Ok(());
        }

        let mut drain_requested = false;
        tokio::select! {
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    break Ok(());
                }
            }
            _ = reconcile.tick() => {
                reconcile_project_configuration(
                    &router,
                    &data_root,
                    &policy,
                    &mut accepted_project_revision,
                    &mut project_config_error,
                ).await;
                let refreshed =
                    load_cleanup_enabled(&data_root, &policy, &mut config_error);
                if cleanup_enabled && !refreshed {
                    cleanup_requested = false;
                    cleanup_after = None;
                    last_cleanup_at = None;
                }
                cleanup_enabled = refreshed;
                if cleanup_enabled && last_cleanup_at.is_none_or(|last| last.elapsed() >= Duration::from_secs(60)) {
                    cleanup_requested = true;
                }
            }
            changed = launches.changed() => {
                if changed.is_err() {
                    break Err(Error::new(ErrorCode::Unavailable, "launch wake signal is closed"));
                }
                drain_requested = true;
            }
            received = events.recv() => match received {
                Ok(event) => {
                    drain_requested = releases_launch(&router, &event).await;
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
                    if cleanup_enabled && matches!(event.kind.as_str(),
                        "agent.stopped" | "agent.failed" | "agent.archived" | "capacity.released")
                    {
                        cleanup_requested = true;
                    }
                }
                Err(broadcast::error::RecvError::Lagged(_)) => {
                    // A lost release must not strand an intent until the next one.
                    launches.mark_changed();
                    cleanup_requested = cleanup_enabled;
                    router.clear_terminal_unknown_cache().await;
                }
                Err(broadcast::error::RecvError::Closed) => {
                    break Err(Error::new(ErrorCode::Unavailable, "event bus is closed"));
                }
            },
            completed = async {
                match cleanup_task.as_mut() {
                    Some(task) => Some(task.await),
                    None => std::future::pending::<Option<std::result::Result<Option<String>, tokio::task::JoinError>>>().await,
                }
            } => {
                cleanup_task = None;
                cleanup_after = if cleanup_enabled {
                    completed.and_then(std::result::Result::ok).unwrap_or(None)
                } else {
                    None
                };
            }
            _ = async {
                match scratch_task.as_mut() {
                    Some(task) => { let _ = task.await; }
                    None => std::future::pending::<()>().await,
                }
            } => {
                scratch_task = None;
            }
        }

        if drain_requested && let Err(error) = router.drain_launch_accounts().await {
            logging::record(&policy, "daemon.launch_drain_failed", &[], Some(&error));
        }

        if cleanup_enabled && cleanup_requested && cleanup_task.is_none() {
            cleanup_requested = false;
            last_cleanup_at = Some(Instant::now());
            let mut after = cleanup_after.take();
            let cleanup_router = router.clone();
            cleanup_task = Some(tokio::spawn(async move {
                cleanup_router.auto_cleanup_worktrees(&mut after).await;
                after
            }));
        }
        if cfg!(windows)
            && scratch_task.is_none()
            && last_scratch_at.is_none_or(|last| last.elapsed() >= PROJECT_OPERATIONS_INTERVAL)
        {
            last_scratch_at = Some(Instant::now());
            let scratch_router = router.clone();
            scratch_task = Some(tokio::spawn(async move {
                scratch_router.auto_reclaim_terminal_scratch().await;
            }));
        }
    };

    join_project_cleanup(cleanup_task).await;
    join_project_cleanup(scratch_task).await;
    result
}

async fn releases_launch(router: &Router, event: &eliot_core::Event) -> bool {
    match event.kind.as_str() {
        "capacity.released"
        | "provider.hold_cleared"
        | "project.transferred"
        | "task.route_qualified" => true,
        // An unstarted launch or resume can release its reservation without a process exit.
        "command.failed" | "command.rejected" | "command.cancelled" | "command.resolved"
            if event.agent.is_some() =>
        {
            match event.data["command_id"].as_str() {
                Some(id) => router.may_release_start_reservation(id).await,
                None => false,
            }
        }
        // Task attempts occupy the same Account slots as Agent generations.
        "task.stop_confirmed"
        | "task.launch_failed"
        | "task.provider_hold"
        | "task.route_wait"
        | "task.remote_terminal"
        | "task.custody_reaped"
        | "task.cancelled" => true,
        // Cleanup also publishes dry runs and directory measurements.
        "cleanup.automatic" => {
            event.data["reclaimed_bytes"]
                .as_u64()
                .is_some_and(|n| n > 0)
                || event.data["items"].as_array().is_some_and(|items| {
                    items.iter().any(|item| {
                        item["outcome"] == "removed" && item["reason"] != "already_absent"
                    })
                })
        }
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
    let inputs = match resolve_registrations(configured, |id, error| {
        logging::record(
            policy,
            "daemon.project_registration_reconciliation_failed",
            &[("project", &id)],
            Some(&error),
        );
        unavailable.push(id);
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

fn load_cleanup_enabled(
    data_root: &Path,
    policy: &SecretPolicy,
    last_error: &mut Option<String>,
) -> bool {
    match crate::config::load_automation_config(data_root) {
        Ok(config) => {
            *last_error = None;
            config.auto_cleanup != Some(false)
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
            false
        }
    }
}

async fn join_project_cleanup<T>(task: Option<JoinHandle<T>>) {
    if let Some(task) = task {
        let _ = task.await;
    }
}
