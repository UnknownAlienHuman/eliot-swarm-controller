//! Drain the previous release, take one offline snapshot and start its replacement.
use super::daemon::shutdown_daemon;
use super::operator::{
    agents, check_same_daemon, require_running, start_owned, status, status_admission,
    wait_for_exit, wait_for_supervised_daemon,
};
use super::support::{
    Failure, command_state_result, mutation_id, print_value_or_human, submit_command,
    submit_request, wait_for_command,
};
use super::waits::WaitClient;
use eliot_client::{DaemonInfo, daemon_alive, startup::daemon_now_ms};
use eliot_core::api::{
    AgentGetRequest, AgentGetResponse, CommandGetRequest, DaemonRestartStatusRequest,
    DaemonRestartStatusResponse, DaemonShutdownRequest, ShutdownMode, TurnGetRequest,
};
use eliot_core::{
    Agent, AgentState, CommandState, ErrorCode, UPDATE_STOP_PREPARATION_ARG, UPDATE_STOP_RESUME_ARG,
};
use eliot_daemon::operator::{
    self, binary_sha256, continue_after_restart, lock_transition, replacement_data_dir,
    running_binary,
};
use futures_util::{StreamExt, stream};
use serde_json::{Value, json};
use std::{
    collections::BTreeSet,
    path::{Path, PathBuf},
    process::Stdio,
    time::Duration,
};
use tokio::time::{Instant, sleep, timeout, timeout_at};

const UPDATE_READBACK_CONCURRENCY: usize = 16;

fn print_update_value(value: &Value, json_output: bool) {
    print_value_or_human(value, json_output, || {
        outln!(
            "Daemon update: {}",
            value["state"].as_str().unwrap_or_default()
        );
        for (key, field) in value.as_object().into_iter().flatten() {
            if key != "state" && !field.is_null() {
                outln!(
                    "{}: {}",
                    key.replace('_', " "),
                    field
                        .as_str()
                        .map(str::to_owned)
                        .unwrap_or_else(|| field.to_string())
                );
            }
        }
    });
}

pub(super) async fn cancel(
    data_dir: &Path,
    restart_id: String,
    id: Option<String>,
    json_output: bool,
) -> Result<u8, Failure> {
    let mut request = DaemonShutdownRequest::new(mutation_id(id)?, ShutdownMode::CancelRestart);
    request.restart_id = Some(restart_id);
    call_shutdown(data_dir, &request).await?;
    print_update_value(
        &json!({"state": "update_cancelled", "admission": "open", "restart_id": request.restart_id}),
        json_output,
    );
    Ok(0)
}

pub(super) async fn run(
    source: PathBuf,
    data_dir: PathBuf,
    wait_seconds: u64,
    interrupt: bool,
    json_output: bool,
) -> Result<u8, Failure> {
    if !eliot_client::client_is_owner(&data_dir).map_err(Failure::for_read)? {
        return Err(Failure::new(3, "daemon update requires the local Owner"));
    }
    let mut transition = Some(lock_transition(&data_dir).map_err(Failure::for_read)?);
    let (old, _) = require_running(&data_dir).await?;
    let root = replacement_data_dir(&data_dir, &old).map_err(Failure::for_read)?;
    let data = eliot_daemon::DataDir::open_existing(&root).map_err(Failure::for_read)?;
    let scheduled = data.supervisor_installed().map_err(Failure::for_read)?;
    let running = running_binary(&old).map_err(Failure::for_read)?;
    let previous_dir = running
        .parent()
        .ok_or_else(|| Failure::new(2, "invalid previous release path"))?;
    let binary = release_binary(&source)?;
    let working_directory = binary
        .parent()
        .ok_or_else(|| Failure::new(2, "invalid release working directory"))?
        .to_owned();
    let image_directory =
        eliot_daemon::operator::update_images_directory(&data_dir).map_err(Failure::for_read)?;
    #[cfg(windows)]
    let previous_desktop_hash =
        eliot_daemon::operator::recorded_desktop_sha256(&data_dir).map_err(Failure::for_read)?;
    #[cfg(target_os = "linux")]
    let previous_desktop_hash: Option<String> = None;
    // Stage a content-addressed copy before inspecting it. The original path can
    // change while the update drains; metadata, preflight, and spawn must all use
    // the same staged bytes.
    let (launch_binary, sha256) = prepare_update_release(&binary, &image_directory)?;
    #[cfg(windows)]
    let _launch_pin = pin_update_release(&launch_binary, &sha256)?;
    let (previous_binary, previous_hash) = prepare_update_release(&running, &image_directory)?;
    #[cfg(windows)]
    let _previous_pin = pin_update_release(&previous_binary, &previous_hash)?;
    let previous = release_info(&previous_binary).await?;
    let candidate = release_info(&launch_binary).await?;
    #[cfg(windows)]
    let desktop = desktop_binary(&binary, &image_directory)?;
    #[cfg(windows)]
    let previous_desktop = super::app::installed_binary(&root)
        .map(|cli| desktop_binary(&cli, &image_directory))
        .transpose()?
        .flatten();
    #[cfg(not(windows))]
    let desktop: Option<(PathBuf, String)> = None;
    let mut before = agents(&root)
        .await?
        .into_values()
        .filter(|a| !a.state.is_terminal())
        .map(|a| json!({"agent":a.id,"generation":a.generation,"state":a.state}))
        .collect::<Vec<_>>();
    let mut prepare = DaemonShutdownRequest::new(mutation_id(None)?, ShutdownMode::PrepareRestart);
    prepare.drain_seconds = Some(wait_seconds);
    let mut commit = DaemonShutdownRequest::new(mutation_id(None)?, ShutdownMode::Restart);
    commit.restart_id = Some(prepare.id.clone());
    #[cfg(target_os = "linux")]
    let container = eliot_daemon::stage_container_update(
        &root,
        &old,
        eliot_daemon::ContainerUpdate {
            attempt: commit.id.clone(),
            binary: launch_binary.clone(),
            cwd: working_directory.clone(),
            sha256: sha256.clone(),
            protocol: candidate.container_runtime_protocol,
            store_schema: candidate.store_schema,
        },
    )
    .await
    .map_err(Failure::for_read)?;
    #[cfg(not(target_os = "linux"))]
    let container = false;
    if scheduled
        && (container
            || data
                .try_supervisor_lock()
                .map_err(Failure::for_read)?
                .is_some()
            || [&previous, &candidate].iter().any(|r| {
                r.supervisor_restart_exit != Some(eliot_daemon::crash::RestartManager::RESTART)
            }))
    {
        return Err(Failure::new(
            3,
            "daemon update requires the installed supervisor running with restart support",
        ));
    }
    let mut stopped = Vec::new();
    let mode = if interrupt {
        "interrupt_on_deadline"
    } else {
        "cancel_on_deadline"
    };
    check_same_daemon(&root, &old)?;
    let drain = Box::pin(quiesce(
        &root,
        &old,
        &prepare,
        &commit,
        Duration::from_secs(wait_seconds),
        interrupt,
        &mut DrainAgents {
            stopped: &mut stopped,
            before: &mut before,
        },
    ))
    .await;
    if let Err(error) = drain {
        let mut cancel =
            DaemonShutdownRequest::new(mutation_id(None)?, ShutdownMode::CancelRestart);
        cancel.restart_id = Some(prepare.id.clone());
        let same = check_same_daemon(&root, &old).is_ok();
        let cancelled = same && call_shutdown(&root, &cancel).await.is_ok();
        let alive = daemon_alive(&old).map_err(Failure::for_read)?;
        let admission = if !cancelled && same && alive {
            status_admission(&root).await
        } else {
            None
        };
        let cancelled = cancelled || admission.as_deref() == Some("open");
        if cancelled || (alive && admission.as_deref() != Some("restarting")) {
            let (interruptions, failed) = if cancelled {
                resume_interrupted(&root, &stopped).await
            } else {
                hold_interrupted(&stopped, "admission unconfirmed")
            };
            print_update_value(
                &json!({"state":if cancelled{"update_cancelled"}else{"update_cancel_unconfirmed"},
                "pid":old.pid,"restart_id":prepare.id,"error":error.message,"agents_before":before,
                "interrupted_agents":interruptions,"deadline_policy":mode}),
                json_output,
            );
            return Ok(if cancelled && !failed {
                error.exit_code
            } else {
                4
            });
        }
    }
    finish_committed_restart(&root, &old).await?;
    let mut copied = false;
    let next = async {
        let since = daemon_now_ms();
        #[cfg(target_os = "linux")]
        if container {
            let pid = eliot_daemon::supervised_update_pid(&root, &commit.id)
                .await
                .map_err(Failure::for_read)?;
            copied = true;
            let info = wait_for_supervised_daemon(&root, Some(pid), &old, since).await?;
            eliot_daemon::accept_container_update(&root, &commit.id)
                .await
                .map_err(Failure::for_read)?;
            return Ok(info.pid);
        }
        operator::backup_store(&root).map_err(Failure::for_read)?;
        copied = true;
        if scheduled {
            data.select_supervisor_image(&launch_binary, &sha256)
                .map_err(Failure::for_mutation)?;
            drop(transition.take());
            return wait_for_supervised_daemon(&root, None, &old, since)
                .await
                .map(|info| info.pid);
        }
        start_owned(&root, &launch_binary, &working_directory).await
    }
    .await;
    let mut reply = json!({"restart_id":prepare.id,"previous_pid":old.pid,"deadline_policy":mode,
        "agents_before":before,"backup":copied.then(||root.join(operator::BACKUP))});
    let pid = match next {
        Ok(pid) => pid,
        Err(error) => {
            let mut restored = false;
            let rollback = async {
                if scheduled && transition.is_none() {
                    transition = Some(lock_transition(&root).map_err(Failure::for_read)?);
                }
                let last = eliot_client::daemon_info(&root)
                    .map_err(Failure::for_read)?
                    .unwrap_or(old);
                if (scheduled || container) && daemon_alive(&last).map_err(Failure::for_read)? {
                    operator::stop_published_candidate(&last).map_err(Failure::for_read)?;
                    wait_for_exit(
                        &last,
                        crate::cli::local_settings::load_cli_settings(&root)?
                            .update_candidate_exit_wait(),
                    )
                    .await?;
                }
                if copied {
                    operator::restore_store(&root).map_err(Failure::for_read)?;
                    restored = true;
                }
                let since = daemon_now_ms();
                #[cfg(target_os = "linux")]
                if container {
                    let pid = eliot_daemon::rollback_container_update(
                        &root,
                        &commit.id,
                        Some(&previous_hash),
                    )
                    .await
                    .map_err(Failure::for_read)?;
                    return wait_for_supervised_daemon(&root, Some(pid), &last, since)
                        .await
                        .map(|info| info.pid);
                }
                if scheduled {
                    data.select_supervisor_image(&previous_binary, &previous_hash)
                        .map_err(Failure::for_mutation)?;
                    drop(transition.take());
                    return wait_for_supervised_daemon(&root, None, &last, since)
                        .await
                        .map(|info| info.pid);
                }
                start_owned(&root, &previous_binary, previous_dir).await
            }
            .await;
            reply["update_error"] = json!(error.message);
            reply["store_restored"] = json!(restored);
            let exit = match rollback {
                Ok(pid) => {
                    reply["state"] = json!("rolled_back");
                    reply["pid"] = json!(pid);
                    reply["binary"] = json!(previous_binary);
                    reply["sha256"] = json!(previous_hash);
                    reply["interrupted_agents"] =
                        json!(resume_interrupted(&root, &stopped).await.0);
                    reply["agents_after"] = observe_agents(&root, &before).await;
                    1
                }
                Err(error) => {
                    reply["state"] = json!("rollback_failed");
                    reply["rollback_error"] = json!(error.message);
                    4
                }
            };
            print_update_value(&reply, json_output);
            return Ok(exit);
        }
    };
    let (interruptions, resume_failed) = resume_interrupted(&root, &stopped).await;
    #[cfg(windows)]
    let (desktop_result, desktop_failed, app_report) = {
        let sync = super::app::sync(&root, &launch_binary, &sha256, desktop.as_ref());
        let mut companion = desktop.clone();
        let (report, directory) = match &sync {
            Ok(Some(dir)) => {
                if let Some((image, _)) = &mut companion {
                    *image = dir.join("swarm-desktop.exe");
                }
                (Some("synced".to_owned()), dir)
            }
            Ok(None) => (None, &working_directory),
            Err(error) => (Some(error.message.clone()), &working_directory),
        };
        let (result, failed) = start_companion(&data_dir, companion, directory).await;
        (result, failed || sync.is_err(), report)
    };
    #[cfg(not(windows))]
    let (desktop_result, desktop_failed, app_report) = (None::<Value>, false, None::<String>);
    let partial = desktop_failed || resume_failed;
    if !partial {
        let mut retained = vec![sha256.as_str(), previous_hash.as_str()];
        if let Some((_, hash)) = &desktop {
            retained.push(hash);
        }
        if let Some(hash) = previous_desktop_hash.as_deref() {
            retained.push(hash);
        }
        #[cfg(windows)]
        if let Some((_, hash)) = &previous_desktop {
            retained.push(hash);
        }
        if let Err(error) = super::cleanup::prune_update_images(
            &data_dir,
            &retained,
            previous_desktop_hash.is_none(),
        ) {
            reply["staged_image_cleanup_error"] = json!(error);
        }
    }
    reply["state"] = json!(if partial { "partial" } else { "ready" });
    reply["pid"] = json!(pid);
    reply["interrupted_agents"] = json!(interruptions);
    reply["agents_after"] = observe_agents(&root, &before).await;
    reply["binary"] = json!(eliot_core::display_path(&launch_binary.to_string_lossy()));
    reply["version"] = json!(candidate.version);
    reply["sha256"] = json!(sha256);
    reply["desktop"] = json!(desktop_result);
    reply["app"] = json!(app_report);
    print_update_value(&reply, json_output);
    Ok(u8::from(partial))
}

struct StoppedAgent {
    agent: Agent,
    turn: String,
    stop_id: String,
    resume_id: String,
}

struct DrainAgents<'a> {
    stopped: &'a mut Vec<StoppedAgent>,
    before: &'a mut Vec<Value>,
}

async fn finish_committed_restart(path: &Path, old: &DaemonInfo) -> Result<(), Failure> {
    #[cfg(not(windows))]
    let _ = path;
    let settings = crate::cli::local_settings::load_cli_settings(path)?;
    let exit = wait_for_exit(old, settings.update_restart_exit_wait()).await;
    #[cfg(windows)]
    if exit.as_ref().is_err_and(|error| error.exit_code == 5) {
        // The restart committed. Verify the exact
        // old daemon before ending its Job custody and starting a replacement.
        check_same_daemon(path, old)?;
        eliot_daemon::operator::stop_published_candidate(old).map_err(Failure::for_read)?;
        return wait_for_exit(old, settings.update_candidate_exit_wait()).await;
    }
    exit
}

async fn quiesce(
    path: &Path,
    old: &DaemonInfo,
    prepare: &DaemonShutdownRequest,
    commit: &DaemonShutdownRequest,
    wait: Duration,
    interrupt_on_deadline: bool,
    drain_agents: &mut DrainAgents<'_>,
) -> Result<(), Failure> {
    let mut signal = Box::pin(wait_for_update_cancel());
    let mut preparing = Box::pin(call_shutdown(path, prepare));
    tokio::select! {
        result = &mut preparing => result?,
        interrupted = &mut signal => {
            // The request may already be admitted. Let this bounded RPC
            // settle before the caller cancels its exact preparation.
            let _ = preparing.await;
            return Err(update_cancel_failure(interrupted));
        }
    }
    diag!(
        "Update drain {}. Cancel with Ctrl-C or daemon update --cancel {}",
        prepare.id,
        prepare.id
    );
    tokio::select! {
        result = Box::pin(drain_prepared(path, old, commit, wait, interrupt_on_deadline, drain_agents)) => result,
        interrupted = &mut signal => Err(update_cancel_failure(interrupted)),
    }
}

async fn wait_for_update_cancel() -> std::io::Result<()> {
    #[cfg(windows)]
    {
        let mut ctrl_break = tokio::signal::windows::ctrl_break()?;
        tokio::select! {
            signal = tokio::signal::ctrl_c() => signal,
            _ = ctrl_break.recv() => Ok(()),
        }
    }
    #[cfg(not(windows))]
    tokio::signal::ctrl_c().await
}

fn update_cancel_failure(signal: std::io::Result<()>) -> Failure {
    match signal {
        Ok(()) => Failure::new(130, "daemon update cancelled by console interrupt"),
        Err(error) => Failure::new(4, format!("listen for daemon update cancellation: {error}")),
    }
}

async fn drain_prepared(
    path: &Path,
    old: &DaemonInfo,
    commit: &DaemonShutdownRequest,
    wait: Duration,
    mut interrupt_on_deadline: bool,
    drain_agents: &mut DrainAgents<'_>,
) -> Result<(), Failure> {
    let mut deadline = Instant::now() + wait;
    let mut next_report = Instant::now();
    let progress_request = DaemonRestartStatusRequest {
        restart_id: commit
            .restart_id
            .clone()
            .ok_or_else(|| Failure::new(4, "restart commit is missing its preparation id"))?,
    };
    loop {
        check_same_daemon(path, old)?;
        let progress = read_restart_status(path, &progress_request).await?;
        let blocker = match progress.blocker {
            Some(message) => message,
            None => {
                inspect_unowned_turns(path, old, drain_agents).await?;
                check_same_daemon(path, old)?;
                match call_shutdown(path, commit).await {
                    Ok(()) => return Ok(()),
                    Err(error) if error.code.as_deref() == Some("restart_busy") => error.message,
                    Err(error) => return Err(error),
                }
            }
        };
        if blocker
            .lines()
            .any(|line| line.starts_with("Workspace settlement required."))
        {
            return Err(Failure::new(6, blocker));
        }
        if Instant::now() >= deadline {
            inspect_unowned_turns(path, old, drain_agents).await?;
            if !std::mem::take(&mut interrupt_on_deadline) {
                return Err(Failure::new(
                    5,
                    format!("admitted work did not finish before the update deadline. {blocker}"),
                ));
            }
            deadline = Instant::now()
                + Duration::from_secs(progress.interrupt_settle_seconds.unwrap_or(50));
            tokio::select! {
                result = Box::pin(stop_active_turns(
                    path, old, &progress_request.restart_id, deadline, drain_agents,
                )) => result?,
                error = Box::pin(refresh_restart_lease(path, &progress_request)) => return Err(error),
            }
        }
        if Instant::now() >= next_report {
            diag!("Update drain: {blocker}");
            report_restart_progress(path).await;
            next_report = Instant::now() + Duration::from_secs(5);
        }
        let interval = Duration::from_millis(200);
        #[expect(
            clippy::disallowed_methods,
            reason = "The update command polls restart settlement and reports drain progress"
        )]
        sleep(interval.min(deadline.saturating_duration_since(Instant::now()))).await;
    }
}

async fn read_restart_status(
    path: &Path,
    request: &DaemonRestartStatusRequest,
) -> Result<DaemonRestartStatusResponse, Failure> {
    timeout(
        crate::cli::local_settings::load_cli_settings(path)?.update_restart_status_timeout(),
        crate::cli::support::call_typed(path, "daemon.restart_status", request),
    )
    .await
    .map_err(|_| Failure::timeout())?
    .map_err(Failure::for_read)
}

async fn refresh_restart_lease(path: &Path, request: &DaemonRestartStatusRequest) -> Failure {
    loop {
        #[expect(
            clippy::disallowed_methods,
            reason = "Keep the bound restart lease alive while reading interrupted Stops"
        )]
        sleep(Duration::from_secs(30)).await;
        if let Err(error) = read_restart_status(path, request).await {
            return error;
        }
    }
}

async fn report_restart_progress(path: &Path) {
    let report = timeout(
        crate::cli::local_settings::load_cli_settings(path)
            .unwrap_or_default()
            .update_drain_report_timeout(),
        status(path),
    )
    .await;
    let Ok(Ok(snapshot)) = report else {
        diag!("Update drain status unavailable");
        return;
    };
    let Some(drain) = snapshot.drain else {
        return;
    };
    diag!(
        "Update drain: {} running turn(s){}",
        drain.running_turns_count,
        if drain.running_turns_truncated {
            " (status list truncated)"
        } else {
            ""
        }
    );
    let mut starts = Vec::with_capacity(drain.running_turns.len());
    let _ = timeout(
        crate::cli::local_settings::load_cli_settings(path)
            .unwrap_or_default()
            .update_drain_report_timeout(),
        async {
            for turn in &drain.running_turns {
                let request =
                    TurnGetRequest::new(turn.agent.clone(), turn.generation, turn.turn_id.clone());
                let started = crate::cli::support::call_typed::<_, eliot_core::Turn>(
                    path, "turn.get", &request,
                )
                .await
                .ok()
                .and_then(|turn| turn.started_at);
                starts.push(started);
            }
        },
    )
    .await;
    let now = daemon_now_ms() as i64;
    for (index, turn) in drain.running_turns.iter().enumerate() {
        let age = starts.get(index).copied().flatten().map_or_else(
            || "age unavailable".to_owned(),
            |started| format!("active for {}s", now.saturating_sub(started).max(0) / 1_000),
        );
        diag!(
            "  turn {} · agent {} generation {} · {}",
            turn.turn_id,
            turn.agent,
            turn.generation,
            age
        );
    }
}

async fn call_shutdown(path: &Path, request: &DaemonShutdownRequest) -> Result<(), Failure> {
    shutdown_daemon(path, request).await.map(|_| ())
}

async fn stop_active_turns(
    path: &Path,
    old: &DaemonInfo,
    restart_id: &str,
    deadline: Instant,
    drain_agents: &mut DrainAgents<'_>,
) -> Result<(), Failure> {
    let summaries = timeout_at(deadline, agents(path))
        .await
        .map_err(|_| Failure::timeout())??;
    let mut active: Vec<_> = summaries
        .into_values()
        .filter(|agent| agent.active_turn.is_some())
        .collect();
    active.sort_by_key(|agent| agent.parent.is_some());
    for summary in active {
        let request = AgentGetRequest::new(&summary.id);
        let details: AgentGetResponse = match timeout_at(
            deadline,
            crate::cli::support::call_typed(path, "agent.get", &request),
        )
        .await
        .map_err(|_| Failure::timeout())?
        {
            Ok(details) => details,
            Err(error) if is_unowned_agent_read(&error) => {
                check_same_daemon(path, old)?;
                record_unowned(
                    &summary.id,
                    summary.generation,
                    summary.active_turn.as_deref(),
                    drain_agents.before,
                );
                continue;
            }
            Err(error) => return Err(Failure::for_read(error)),
        };
        request
            .validate_response(&details)
            .map_err(Failure::invalid_response)?;
        let agent = details.agent;
        let Some(turn) = agent.active_turn.clone().filter(|turn| {
            !agent.observe_only
                && agent.generation == summary.generation
                && Some(turn) == summary.active_turn.as_ref()
        }) else {
            continue;
        };
        check_same_daemon(path, old)?;
        let resume_id = ulid::Ulid::generate().to_string();
        let mut request = submit_request(
            None,
            Some(agent.id.clone()),
            "stop",
            json!({
                "force": false,
                (UPDATE_STOP_PREPARATION_ARG): restart_id,
                (UPDATE_STOP_RESUME_ARG): resume_id,
            }),
        )?;
        request.expected_generation = Some(agent.generation);
        request.expected_turn_id = Some(turn.clone());
        // Record the ids before submit: cancellation can race the reply.
        drain_agents.stopped.push(StoppedAgent {
            agent,
            turn,
            stop_id: request.id.clone(),
            resume_id,
        });
        match timeout_at(deadline, submit_command(path, &request)).await {
            Ok(Err(error)) if error.code.as_deref() == Some("stale_generation") => {
                drain_agents.stopped.pop();
            }
            Ok(Err(error)) if error.exit_code != 4 => return Err(error),
            _ => {}
        }
    }
    let mut stops = stream::iter(drain_agents.stopped.iter())
        .map(|candidate| read_update_stop(path, candidate, deadline))
        .buffer_unordered(UPDATE_READBACK_CONCURRENCY);
    while let Some(result) = stops.next().await {
        result?;
    }
    Ok(())
}

async fn read_update_stop(
    path: &Path,
    candidate: &StoppedAgent,
    deadline: Instant,
) -> Result<bool, Failure> {
    let query = CommandGetRequest::new(&candidate.stop_id);
    let command = WaitClient::UpdateOwner(path)
        .command_readback(&query, deadline, |command| {
            Ok(command.state.is_terminal().then_some(command))
        })
        .await
        .map_err(|error| {
            Failure::new(
                error.exit_code,
                format!(
                    "stop {} for {}#{} did not settle: {}",
                    candidate.stop_id,
                    candidate.agent.id,
                    candidate.agent.generation,
                    error.message
                ),
            )
        })?;
    if command.state == CommandState::Rejected {
        return Ok(false);
    }
    command_state_result(&command)?;
    Ok(true)
}

fn is_unowned_agent_read(error: &eliot_core::Error) -> bool {
    error.code == ErrorCode::Unknown
        && error.message.as_str() == "persisted Agent state has no live source owner"
}

fn record_unowned(agent: &str, generation: i64, turn: Option<&str>, before: &mut Vec<Value>) {
    if let Some(row) = before.iter_mut().find(|row| {
        row["agent"].as_str() == Some(agent) && row["generation"].as_i64() == Some(generation)
    }) {
        row["source_owner"] = json!("unowned");
        row["turn"] = json!(turn);
    } else {
        before.push(json!({
            "agent": agent,
            "generation": generation,
            "state": "unknown",
            "source_owner": "unowned",
            "turn": turn,
        }));
    }
}

async fn inspect_unowned_turns(
    path: &Path,
    old: &DaemonInfo,
    drain_agents: &mut DrainAgents<'_>,
) -> Result<(), Failure> {
    let deadline = Instant::now() + Duration::from_secs(3);
    let Ok(Ok(summaries)) = timeout_at(deadline, agents(path)).await else {
        return Ok(());
    };
    for summary in summaries.into_values().filter(|agent| {
        agent.active_turn.is_some() || matches!(agent.state, AgentState::Busy | AgentState::Waiting)
    }) {
        let request = AgentGetRequest::new(&summary.id);
        if let Ok(Err(error)) = timeout_at(
            deadline,
            crate::cli::support::call_typed::<_, AgentGetResponse>(path, "agent.get", &request),
        )
        .await
            && is_unowned_agent_read(&error)
        {
            check_same_daemon(path, old)?;
            record_unowned(
                &summary.id,
                summary.generation,
                summary.active_turn.as_deref(),
                drain_agents.before,
            );
        }
        if Instant::now() >= deadline {
            break;
        }
    }
    Ok(())
}

fn stopped_result(stopped: &StoppedAgent, continuation: &str, error: Option<String>) -> Value {
    json!({"agent": stopped.agent.id, "generation": stopped.agent.generation,
        "turn": stopped.turn, "stop_id": stopped.stop_id, "continuation": continuation,
        "error": error})
}

fn hold_interrupted(stopped: &[StoppedAgent], reason: &str) -> (Vec<Value>, bool) {
    (
        stopped
            .iter()
            .map(|agent| stopped_result(agent, reason, None))
            .collect(),
        false,
    )
}

async fn resume_interrupted(path: &Path, stopped: &[StoppedAgent]) -> (Vec<Value>, bool) {
    if stopped.is_empty() {
        return (Vec::new(), false);
    }
    match continue_after_restart(path) {
        Ok(true) => {}
        Ok(false) => return hold_interrupted(stopped, "held by on_restart"),
        Err(error) => {
            return (
                stopped
                    .iter()
                    .map(|agent| stopped_result(agent, "hold", Some(error.to_string())))
                    .collect(),
                true,
            );
        }
    };
    // Read every original Stop concurrently. Give resumptions a separate
    // deadline so a missing Stop acknowledgement cannot consume their budget.
    let resume_wait = crate::cli::local_settings::load_cli_settings(path)
        .unwrap_or_default()
        .update_resume_wait();
    let deadline = Instant::now() + resume_wait;
    let mut stops =
        stream::iter(stopped.iter())
            .map(|candidate| async move {
                (candidate, read_update_stop(path, candidate, deadline).await)
            })
            .buffer_unordered(UPDATE_READBACK_CONCURRENCY)
            .collect::<Vec<_>>()
            .await;
    stops.sort_by_key(|(candidate, _)| candidate.agent.depth);
    let mut failed = BTreeSet::new();
    let mut results = Vec::new();
    for (candidate, stop) in stops {
        let resumed = match stop {
            Ok(false) => {
                results.push(stopped_result(candidate, "stop_refused", None));
                continue;
            }
            Err(error) => Err(error),
            Ok(true)
                if candidate
                    .agent
                    .parent
                    .as_ref()
                    .is_some_and(|parent| failed.contains(parent)) =>
            {
                Err(Failure::new(1, "the interrupted parent did not resume"))
            }
            Ok(true) => {
                let until = Instant::now() + resume_wait;
                match timeout_at(until, resume_stopped(path, candidate, until)).await {
                    Ok(result) => result,
                    Err(_) => Err(Failure::timeout()),
                }
            }
        };
        match resumed {
            Ok(()) => results.push(stopped_result(candidate, "resumed", None)),
            Err(error) => {
                failed.insert(candidate.agent.id.clone());
                results.push(stopped_result(
                    candidate,
                    "resume_unconfirmed",
                    Some(error.message),
                ));
            }
        }
    }
    (results, !failed.is_empty())
}

async fn resume_stopped(
    path: &Path,
    candidate: &StoppedAgent,
    deadline: Instant,
) -> Result<(), Failure> {
    let agent = &candidate.agent;
    // Admission revalidates the exact stopped generation and the Stop proof.
    // The same id also reads a Resume already admitted by the running daemon.
    let args = json!({(eliot_core::CONTINUE_FROM_STOP_ARG): candidate.stop_id});
    let mut resume = submit_request(
        Some(candidate.resume_id.clone()),
        Some(agent.id.clone()),
        "resume",
        args,
    )?;
    resume.expected_generation = Some(agent.generation);
    match submit_command(path, &resume).await {
        Err(error) if error.exit_code != 4 => return Err(error),
        _ => {}
    }
    wait_for_command(path, &resume.id, deadline).await?;
    Ok(())
}

async fn observe_agents(path: &Path, before: &[Value]) -> Value {
    match agents(path).await {
        Ok(current) => json!(before.iter().filter_map(|entry| {
            let observed = current.get(entry["agent"].as_str()?)?;
            Some(json!({"agent": observed.id, "generation": observed.generation,
                "state": observed.state, "last_turn": observed.last_turn_id, "last_outcome": observed.last_outcome}))
        }).collect::<Vec<_>>()),
        Err(error) => json!({"read_error": error.message}),
    }
}

fn release_binary(source: &Path) -> Result<PathBuf, Failure> {
    let source = if source.is_dir() {
        source.join(format!("swarm{}", std::env::consts::EXE_SUFFIX))
    } else {
        source.to_owned()
    };
    let path = source.canonicalize().map_err(|error| {
        Failure::new(
            2,
            format!("resolve release binary {}: {error}", source.display()),
        )
    })?;
    if !path.is_file() {
        return Err(Failure::new(
            2,
            format!("release binary is not a regular file: {}", path.display()),
        ));
    }
    Ok(path)
}

/// Create or verify a versioned launch image in the private updater directory.
/// The caller separately preserves the selected release's working directory.
fn prepare_update_release(
    source: &Path,
    directory: &eliot_daemon::operator::UpdateImagesDirectory,
) -> Result<(PathBuf, String), Failure> {
    prepare_update_image(source, directory, ".swarm-release-")
}

fn prepare_update_image(
    source: &Path,
    directory: &eliot_daemon::operator::UpdateImagesDirectory,
    prefix: &str,
) -> Result<(PathBuf, String), Failure> {
    let digest = binary_sha256(source).map_err(Failure::for_read)?;
    let artifact = directory
        .path()
        .join(format!("{prefix}{digest}{}", std::env::consts::EXE_SUFFIX));
    if artifact.exists() {
        operator::validate_update_image(&artifact).map_err(Failure::for_read)?;
        if binary_sha256(&artifact).map_err(Failure::for_read)? == digest {
            return Ok((artifact, digest));
        }
        directory
            .remove_image(&artifact, None)
            .map_err(Failure::for_read)?;
    }
    std::fs::copy(source, &artifact)
        .map_err(|e| Failure::new(2, format!("stage release image: {e}")))?;
    let mut permissions = std::fs::metadata(&artifact)
        .map_err(|e| Failure::new(2, e.to_string()))?
        .permissions();
    permissions.set_readonly(true);
    std::fs::set_permissions(&artifact, permissions).map_err(|e| Failure::new(2, e.to_string()))?;
    Ok((artifact, digest))
}

#[cfg(windows)]
pub(super) fn pin_update_release(
    path: &Path,
    expected_sha256: &str,
) -> Result<std::fs::File, Failure> {
    use std::os::windows::fs::OpenOptionsExt;

    let pin = std::fs::OpenOptions::new()
        .read(true)
        .share_mode(1) // FILE_SHARE_READ
        .open(path)
        .map_err(|error| Failure::new(2, format!("pin versioned release image: {error}")))?;
    if binary_sha256(path).map_err(Failure::for_read)? != expected_sha256 {
        return Err(Failure::new(
            2,
            "versioned release image changed before it could be pinned",
        ));
    }
    Ok(pin)
}

#[derive(serde::Deserialize)]
struct ReleaseInfo {
    version: String,
    store_schema: i64,
    supervisor_restart_exit: Option<u8>,
    #[cfg(target_os = "linux")]
    #[serde(default)]
    container_runtime_protocol: u8,
}

#[expect(
    clippy::disallowed_types,
    reason = "This helper owns the bounded release inspection subprocess."
)]
fn release_command(binary: &Path) -> tokio::process::Command {
    #[expect(
        clippy::disallowed_methods,
        reason = "This statement constructs the owned release inspection process."
    )]
    let mut command = tokio::process::Command::new(binary);
    #[cfg(windows)]
    eliot_plugin::native_cli::hide_console(&mut command);
    for (name, _) in std::env::vars_os() {
        if name.to_string_lossy().starts_with("ELIOT_") {
            command.env_remove(name);
        }
    }
    command.stdin(Stdio::null()).kill_on_drop(true);
    command
}

async fn release_info(binary: &Path) -> Result<ReleaseInfo, Failure> {
    let mut command = release_command(binary);
    command.arg("--operator-release-info");
    let output = timeout(
        crate::cli::local_settings::load_cli_settings_default_dir()?.update_release_info_timeout(),
        command.output(),
    )
    .await
    .map_err(|_| {
        Failure::new(
            2,
            "release binary did not report its update metadata within 5 seconds",
        )
    })?
    .map_err(|error| Failure::new(2, format!("read replacement binary version: {error}")))?;
    if !output.status.success() {
        return Err(Failure::new(
            2,
            format!(
                "release {} does not support reversible daemon updates",
                binary.display()
            ),
        ));
    }
    let info: ReleaseInfo = serde_json::from_slice(&output.stdout)
        .map_err(|_| Failure::new(2, "release metadata is invalid"))?;
    if info.store_schema <= 0
        || !info.version.starts_with("swarm ")
        || info.version.len() > 128
        || info.version.chars().any(char::is_control)
    {
        return Err(Failure::new(2, "release metadata is invalid"));
    }
    Ok(info)
}

#[cfg(windows)]
fn desktop_binary(
    binary: &Path,
    directory: &eliot_daemon::operator::UpdateImagesDirectory,
) -> Result<Option<(PathBuf, String)>, Failure> {
    let desktop = binary.with_file_name("swarm-desktop.exe");
    if !desktop.is_file() {
        return Ok(None);
    }
    let (staged, hash) = prepare_update_image(&desktop, directory, ".swarm-desktop-release-")?;
    Ok(Some((staged, hash)))
}

#[cfg(windows)]
async fn start_companion(
    data_dir: &Path,
    desktop: Option<(PathBuf, String)>,
    working_directory: &Path,
) -> (Option<Value>, bool) {
    match eliot_daemon::operator::recorded_desktop_running(data_dir) {
        Ok(false) => return (None, false),
        Err(error) => return (Some(json!({"reason": error.to_string()})), true),
        Ok(true) => {}
    }
    let Some((binary, sha256)) = desktop else {
        return (
            Some(json!({"reason": "release contains no desktop companion"})),
            false,
        );
    };
    match eliot_daemon::operator::start_desktop_in_directory(
        data_dir,
        &binary,
        working_directory,
        sha256.clone(),
    )
    .await
    {
        Ok(pid) => (Some(json!({"pid": pid, "sha256": sha256})), false),
        Err(error) => (Some(json!({"reason": error.to_string()})), true),
    }
}
