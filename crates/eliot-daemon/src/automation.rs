pub(crate) mod assignment;
mod projects;
pub(crate) mod schedule;

pub(crate) use schedule::parse_positive_duration_ms;

use crate::{bus::Bus, logging, router::Router};
use eliot_core::{
    Error, ErrorCode, Result, SecretPolicy,
    api::{ProjectGitView, ProjectRegistrationView},
};
use std::{
    collections::{BTreeMap, BTreeSet, HashSet},
    fs,
    io::ErrorKind,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};
use tokio::{
    sync::{broadcast, watch},
    task::JoinHandle,
    time::MissedTickBehavior,
};

pub(crate) fn git_fetch_timeout_ms(timeout: Option<&str>) -> Result<i64> {
    match timeout {
        Some(timeout) => schedule::parse_positive_duration_ms(timeout),
        None => Ok(eliot_core::api::DEFAULT_GIT_FETCH_TIMEOUT_MS),
    }
}

pub(crate) fn git_integrate_timeout_ms(timeout: Option<&str>) -> Result<i64> {
    let value = match timeout {
        Some(timeout) => schedule::parse_positive_duration_ms(timeout)?,
        None => eliot_core::api::DEFAULT_GIT_INTEGRATE_TIMEOUT_MS,
    };
    if !(1_000..=eliot_core::api::DEFAULT_GIT_INTEGRATE_TIMEOUT_MS).contains(&value) {
        return Err(Error::new(
            ErrorCode::Invalid,
            "git.integrate timeout must be between 1000 and 600000 ms",
        ));
    }
    Ok(value)
}

pub(crate) async fn check_legacy_automation_cutover(
    data_root: &Path,
    store: &eliot_store::Store,
) -> Result<()> {
    let unresolved = store.pending_legacy_automation()?;
    if !unresolved.is_empty() {
        let examples = unresolved
            .iter()
            .take(3)
            .map(|row| format!("{} ({}, {:?})", row.command_id, row.verb, row.state))
            .collect::<Vec<_>>()
            .join(", ");
        return Err(Error::new(
            ErrorCode::Busy,
            format!(
                "legacy automation cutover is blocked by {} unresolved original outcomes: {examples}. Resume a compatible prior daemon to reconcile those ids, then retry startup",
                unresolved.len()
            ),
        ));
    }

    let automation_config = crate::config::load_automation_config(data_root)?;
    if let Some((assignment, _)) = automation_config
        .assignments
        .iter()
        .find(|(_, assignment)| assignment.enabled)
    {
        return Err(Error::new(
            ErrorCode::Unsupported,
            format!(
                "legacy automation cutover is blocked by enabled assignment `{assignment}`. Move it to a supported accepted trigger before restarting"
            ),
        ));
    }
    if !automation_config.run.interpreters.is_empty() || !automation_config.run.run_env.is_empty() {
        return Err(Error::new(
            ErrorCode::Unsupported,
            "legacy automation cutover is blocked by automation Run grants in config.toml",
        ));
    }

    if let Some(file) = legacy_rule_file(&data_root.join("rules"), "owner")? {
        return Err(Error::new(
            ErrorCode::Unsupported,
            format!(
                "legacy automation cutover is blocked while owner Rule file `{file}` remains. The new daemon cannot prove its active configuration state, so migrate or remove it with a compatible prior release"
            ),
        ));
    }

    for project in crate::config::load_project_registration_config(data_root)? {
        if !project.interpreters.is_empty() || !project.run_env.is_empty() {
            return Err(Error::new(
                ErrorCode::Unsupported,
                format!(
                    "legacy automation cutover is blocked by Run grants for project `{}`",
                    project.id
                ),
            ));
        }
        let registration = projects::legacy_rule_registration(data_root, &project.id).await?;
        if let Some(file) = legacy_rule_file(
            &Path::new(&registration.checkout)
                .join(".eliot")
                .join("rules"),
            &project.id,
        )? {
            return Err(Error::new(
                ErrorCode::Unsupported,
                format!(
                    "legacy automation cutover is blocked while project `{}` Rule file `{file}` remains. The new daemon cannot prove its active configuration state, so migrate or remove it with a compatible prior release",
                    project.id
                ),
            ));
        }
    }
    Ok(())
}

fn legacy_rule_file(directory: &Path, scope: &str) -> Result<Option<String>> {
    let metadata = match fs::symlink_metadata(directory) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
        Err(_) => {
            return Err(Error::new(
                ErrorCode::Unavailable,
                format!("cannot inspect legacy {scope} Rule directory"),
            ));
        }
    };
    if !metadata.is_dir() || crate::platform::is_reparse_point(&metadata) {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            format!("legacy {scope} Rule directory is not a private regular directory"),
        ));
    }
    let entries = fs::read_dir(directory).map_err(|_| {
        Error::new(
            ErrorCode::Unavailable,
            format!("cannot enumerate legacy {scope} Rule directory"),
        )
    })?;
    for (index, entry) in entries.enumerate() {
        if index >= 256 {
            return Err(Error::new(
                ErrorCode::Unsupported,
                format!("legacy {scope} Rule directory exceeds the bounded startup inventory"),
            ));
        }
        let entry = entry.map_err(|_| {
            Error::new(
                ErrorCode::Unavailable,
                format!("cannot read an entry in the legacy {scope} Rule directory"),
            )
        })?;
        let path = entry.path();
        let metadata = fs::symlink_metadata(&path).map_err(|_| {
            Error::new(
                ErrorCode::Unavailable,
                format!("cannot inspect an entry in the legacy {scope} Rule directory"),
            )
        })?;
        if crate::platform::is_reparse_point(&metadata) {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                format!("legacy {scope} Rule directory contains a reparse point"),
            ));
        }
        if metadata.is_file()
            && path
                .extension()
                .is_some_and(|extension| extension == "toml")
        {
            return Ok(Some(
                path.file_name()
                    .and_then(|name| name.to_str())
                    .unwrap_or("<unreadable-name>")
                    .to_owned(),
            ));
        }
    }
    Ok(None)
}

fn project_registration_input(
    registration: &projects::RegistrationSnapshot,
) -> eliot_store::ProjectRegistrationInput {
    eliot_store::ProjectRegistrationInput {
        id: registration.id.clone(),
        checkout: registration.checkout.clone(),
        repo_common_dir: registration.repo_common_dir.clone(),
        git: registration.git.clone(),
        profiles: registration.profiles.clone(),
        actions: registration.actions.clone(),
    }
}

/// Load the canonical project registrations represented by `projects.*` in
/// config.toml for a settings.save reconciliation. Keep this on the same
/// resolver path used by daemon startup and automation reloads. It runs
/// before anything is written, so a candidate that cannot be resolved (a
/// missing folder, no Git) is a definite `invalid`, never `unavailable`:
/// clients read that code as an unknown outcome.
pub(crate) async fn project_registration_inputs(
    configured: Vec<crate::config::ProjectRegistrationConfig>,
) -> Result<Vec<eliot_store::ProjectRegistrationInput>> {
    let registrations =
        projects::resolve_registrations(configured)
            .await
            .map_err(|mut error| {
                if error.code == ErrorCode::Unavailable {
                    error.code = ErrorCode::Invalid;
                    *error.message = format!("project checkout cannot be used: {}", error.message);
                }
                error
            })?;
    for registration in &registrations {
        validate_project_git_endpoints(registration.git.as_ref())?;
    }
    Ok(registrations
        .iter()
        .map(project_registration_input)
        .collect())
}

fn project_registration_snapshot(
    registration: &ProjectRegistrationView,
) -> projects::RegistrationSnapshot {
    projects::RegistrationSnapshot {
        id: registration.id.clone(),
        checkout: registration.checkout.clone(),
        repo_common_dir: registration.repo_common_dir.clone(),
        git: registration.git.clone(),
        profiles: registration.profiles.clone(),
        actions: registration.actions.clone(),
    }
}

pub(crate) async fn verify_project_registration(
    data_root: &Path,
    registration: &ProjectRegistrationView,
) -> Result<()> {
    registration.validate()?;
    validate_project_git_endpoints(registration.git.as_ref())?;
    projects::verify_registration(data_root, &project_registration_snapshot(registration)).await
}

fn validate_project_git_endpoints(git: Option<&ProjectGitView>) -> Result<()> {
    if let Some(git) = git {
        for endpoint in git.fetch_remotes.values() {
            crate::git_actions::validate_approved_endpoint(endpoint)?;
        }
    }
    Ok(())
}

const PROJECT_OPERATIONS_INTERVAL: Duration = Duration::from_secs(2);
const MAX_ARBITRATION_RETRIES: usize = 8;
const PRIORITY_WAIT_LIMIT_MS: i64 = 30_000;

pub(crate) async fn run_project_operations(
    router: Router,
    bus: Bus,
    data_root: PathBuf,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()> {
    let policy = router.secret_policy_snapshot();
    let mut events = bus.subscribe();
    let mut arbitration = router.launch_arbitration_receiver();
    let mut progress = router.progress_receiver();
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
    let mut terminal_cargo = BTreeSet::new();
    router.note_worker_task_running("project_operations");

    let result = loop {
        if *shutdown.borrow() {
            break Ok(());
        }

        let mut cleanup_requested = false;
        let mut arbitration_requested = false;
        tokio::select! {
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    break Ok(());
                }
            }
            _ = reconcile.tick() => {
                cleanup_requested = true;
                arbitration_requested = true;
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
                    terminal_cargo.clear();
                    cleanup_after = None;
                    last_cleanup_at = None;
                }
                cleanup_enabled = refreshed;
            }
            changed = arbitration.changed() => {
                if changed.is_err() {
                    break Err(Error::new(ErrorCode::Unavailable, "launch arbitration signal is closed"));
                }
                arbitration_requested = true;
            }
            changed = progress.changed() => {
                if changed.is_err() {
                    break Err(Error::new(ErrorCode::Unavailable, "project progress signal is closed"));
                }
                arbitration_requested = true;
            }
            received = events.recv() => match received {
                Ok(event) => {
                    if matches!(event.kind.as_str(), "capacity.released" | "provider.hold_cleared" | "project.transferred") {
                        arbitration_requested = true;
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
                    if cleanup_enabled && terminal_cargo.len() < 64
                        && matches!(event.kind.as_str(),
                            "agent.stopped" | "agent.failed" | "agent.archived" | "capacity.released")
                        && let (Some(agent), Some(generation)) = (event.agent, event.generation)
                    {
                        terminal_cargo.insert((agent, generation));
                    }
                }
                Err(broadcast::error::RecvError::Lagged(_)) => {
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

        if arbitration_requested {
            match arbitrate_project_launches(&router).await {
                Ok(()) => {}
                Err(error) => {
                    logging::record(
                        &policy,
                        "daemon.launch_arbitration_failed",
                        &[],
                        Some(&error),
                    );
                }
            }
        }

        if cleanup_task.is_none()
            && let Some((agent, generation)) = terminal_cargo.pop_first()
        {
            let cleanup_router = router.clone();
            let after = cleanup_after.take();
            cleanup_task = Some(tokio::spawn(async move {
                cleanup_router
                    .release_terminal_cargo_targets(&agent, generation)
                    .await;
                after
            }));
        }
        if cleanup_enabled
            && cleanup_requested
            && cleanup_task.is_none()
            && last_cleanup_at.is_none_or(|last| last.elapsed() >= Duration::from_secs(60))
        {
            last_cleanup_at = Some(Instant::now());
            let mut after = cleanup_after.take();
            let cleanup_router = router.clone();
            cleanup_task = Some(tokio::spawn(async move {
                cleanup_router.auto_cleanup_worktrees(&mut after).await;
                after
            }));
        }
        if scratch_task.is_none()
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
    let inputs = match project_registration_inputs(configured).await {
        Ok(inputs) => inputs,
        Err(error) => {
            report_project_configuration_error(policy, last_error, error);
            return;
        }
    };
    match router
        .reconcile_configured_projects(&inputs, revision.as_deref())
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

async fn arbitrate_project_launches(router: &Router) -> Result<()> {
    enum Head {
        Intent(Box<eliot_store::PendingLaunch>),
        Direct(u64),
    }

    for _ in 0..MAX_ARBITRATION_RETRIES {
        let (cursor, priorities, intents) = router.launch_arbitration().await?;
        let mut heads = BTreeMap::<String, (i64, Head)>::new();
        for intent in intents {
            heads
                .entry(intent.view.project.clone())
                .or_insert_with(|| (intent.created_at, Head::Intent(Box::new(intent))));
        }
        for (project, ready_at, sequence) in router.direct_launch_heads() {
            match heads.entry(project) {
                std::collections::btree_map::Entry::Vacant(entry) => {
                    entry.insert((ready_at, Head::Direct(sequence)));
                }
                std::collections::btree_map::Entry::Occupied(mut entry)
                    if ready_at < entry.get().0 =>
                {
                    entry.insert((ready_at, Head::Direct(sequence)));
                }
                std::collections::btree_map::Entry::Occupied(entry) => {
                    router.refuse_direct_behind_queued(entry.key(), sequence)
                }
            }
        }
        if heads.is_empty() {
            return Ok(());
        }
        let now = crate::common::now_ms();
        let mut heads = heads.into_iter().collect::<Vec<_>>();
        heads.sort_by_cached_key(|(project, (ready_at, _))| {
            arbitration_order(project, *ready_at, now, cursor.as_deref(), &priorities)
        });
        let mut blocked_scopes = HashSet::new();
        let mut retry_pass = false;
        for (project, (_, head)) in heads {
            match head {
                Head::Direct(sequence) => match router
                    .try_direct_launch_in_pass(&project, sequence, &blocked_scopes)
                    .await
                {
                    crate::router::launch_queue::LaunchArbitrationAttempt::CapacityWait(scope) => {
                        blocked_scopes.insert(scope);
                    }
                    crate::router::launch_queue::LaunchArbitrationAttempt::RetryPass => {
                        retry_pass = true;
                        break;
                    }
                    crate::router::launch_queue::LaunchArbitrationAttempt::Admitted
                    | crate::router::launch_queue::LaunchArbitrationAttempt::Other => {}
                },
                Head::Intent(intent) => {
                    if intent.view.reason.as_ref().is_some_and(|reason| {
                        intent.route.is_some()
                            && reason.code == "capacity_unavailable"
                            && blocked_scopes.contains(&reason.scope)
                    }) {
                        continue;
                    }
                    match router
                        .try_launch_intent_in_pass(&intent, &blocked_scopes)
                        .await?
                    {
                        crate::router::launch_queue::LaunchArbitrationAttempt::CapacityWait(
                            scope,
                        ) => {
                            blocked_scopes.insert(scope);
                        }
                        crate::router::launch_queue::LaunchArbitrationAttempt::RetryPass => {
                            retry_pass = true;
                            break;
                        }
                        crate::router::launch_queue::LaunchArbitrationAttempt::Admitted
                        | crate::router::launch_queue::LaunchArbitrationAttempt::Other => {}
                    }
                }
            }
        }
        if !retry_pass {
            return Ok(());
        }
    }
    router.signal_launch_arbitration();
    Ok(())
}

fn arbitration_order(
    project: &str,
    ready_at: i64,
    now: i64,
    cursor: Option<&str>,
    priorities: &std::collections::HashMap<String, u8>,
) -> (bool, std::cmp::Reverse<u8>, bool, String) {
    let protected = priorities.values().any(|&priority| priority > 0)
        && now.saturating_sub(ready_at) >= PRIORITY_WAIT_LIMIT_MS;
    let priority = if protected {
        0
    } else {
        priorities.get(project).copied().unwrap_or(0)
    };
    (
        !protected,
        std::cmp::Reverse(priority),
        cursor.is_some_and(|cursor| project <= cursor),
        project.to_owned(),
    )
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
