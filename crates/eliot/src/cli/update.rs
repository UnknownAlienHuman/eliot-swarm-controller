//! Replace a running daemon without replaying an Agent input.

use eliot_client::{DaemonInfo, daemon_alive};
use eliot_core::ErrorCode;
mod health;

use super::daemon::shutdown_daemon;
use super::operator::{
    agents, check_same_daemon, require_running, start_owned, start_update, status, wait_for_exit,
};
use super::support::{
    Failure, command_state_result, mutation_id, print_value_or_human, submit_command,
    submit_request, wait_for_command,
};
use super::waits::WaitClient;
use eliot_client::startup::{STARTUP_WAIT, daemon_now_ms, repairable_data_dir_acl};
use eliot_core::api::discovery::{IdentityRequest, IdentityResponse, MethodHelpRequest};
use eliot_core::api::{
    AgentGetRequest, AgentGetResponse, CommandGetRequest, DaemonRestartStatusRequest,
    DaemonRestartStatusResponse, DaemonShutdownRequest, ShutdownMode, TurnGetRequest,
};
use eliot_core::{
    Agent, AgentState, Command, CommandState, UPDATE_STOP_PREPARATION_ARG, UPDATE_STOP_RESUME_ARG,
};
use eliot_daemon::operator::{
    ACL_ROLLBACK_UNREADABLE, ADOPT_CONTROL_SCHEMA_VERSION, LEGACY_WORKTREE_ACL_READER_BYTES,
    RESTART_CONTINUATION_BRIEF_SCHEMA, RollbackReaderCheck, RollbackReaders,
    STORE_REPLACEMENT_PROTOCOL, UpdatePlan, archive_verified_update_backup, binary_sha256,
    check_rollback_readers, continue_after_restart, copy_rollback_store_for_update_check,
    copy_store_for_update_check, discard_update_backup, lock_offline, lock_update_transition,
    record_update_health_decision, replacement_data_dir, restore_update_backup, running_binary,
    update_backup_path, verify_update_backup, verify_update_unpublished,
};
use futures_util::{StreamExt, stream};
use serde_json::{Value, json};
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;
use tokio::time::{Instant, sleep, timeout, timeout_at};

// Leave ten seconds inside the daemon's post-drain lease for the final
// restart or cancellation. An ordinary Stop can spend ten seconds on the
// interrupt, five on its turn, and thirty on the native stop RPC alone.
const LEGACY_INTERRUPT_SETTLE_WAIT: Duration = Duration::from_secs(50);
const RESUME_WAIT: Duration = Duration::from_secs(120);
const UPDATE_READBACK_CONCURRENCY: usize = 16;

fn print_update_value(value: &Value, json_output: bool) {
    print_value_or_human(value, json_output, || {
        outln!(
            "Daemon update: {}",
            value["state"].as_str().unwrap_or("outcome unavailable")
        );
        for (key, label) in [
            ("restart_id", "Restart ID"),
            ("previous_pid", "Previous daemon PID"),
            ("pid", "Daemon PID"),
            ("candidate_pid", "Published candidate PID"),
            ("candidate_state", "Candidate process"),
            ("candidate_admission", "Candidate admission"),
            ("health_decision_error", "Health decision write error"),
            ("admission", "Admission"),
            ("deadline_policy", "Drain deadline policy"),
            ("version", "Release"),
            ("binary", "Binary"),
            ("sha256", "Binary SHA-256"),
            ("rollback_evidence", "Archived rollback evidence"),
            ("backup_cleanup_error", "Backup cleanup error"),
            ("error", "Error"),
            ("update_error", "Update error"),
            ("rollback_error", "Rollback error"),
            ("message", "Note"),
            ("continuation", "Next"),
        ] {
            if let Some(field) = value.get(key) {
                if let Some(text) = field.as_str() {
                    outln!("{label}: {text}");
                } else if let Some(number) = field.as_u64() {
                    outln!("{label}: {number}");
                }
            }
        }
        if let Some(error) = value["staged_image_cleanup_error"].as_str() {
            outln!("Replacement installed and startup health verified.");
            outln!("Warning: deferred cleanup of an old staged image: {error}");
        }
        if let Some(backup) = value.get("backup") {
            outln!("Store backup retained: {}", backup.as_str().unwrap_or("no"));
        }
        for key in [
            "commit_reply_uncertain",
            "store_restored",
            "backup_retained",
        ] {
            if let Some(flag) = value.get(key).and_then(Value::as_bool) {
                outln!("{}: {flag}", key.replace('_', " "));
            }
        }
        if let Some(agents) = value.get("agents_before").and_then(Value::as_array) {
            outln!("Agents before restart: {}", agents.len());
            print_update_agents(agents);
        }
        if let Some(state) = value["startup_health"]["state"].as_str() {
            outln!("Startup health: {state}");
            let exclusions = &value["startup_health"]["exclusions"];
            if let Some(code) = exclusions["unavailable"].as_str() {
                outln!("  Drain exclusions unavailable ({code})");
            }
            for (key, reason) in [
                ("terminal", "terminal Agent state"),
                ("workspace_removed", "workspace removal settled"),
            ] {
                if let Some(count) = exclusions[key]["count"].as_u64().filter(|n| *n > 0) {
                    outln!("  {count} excluded at drain ({reason})");
                }
            }
            if let Some(omitted) = value["startup_health"]["omitted"].as_u64()
                && omitted > 0
            {
                outln!("  {omitted} startup outcomes omitted from details");
            }
            if let Some(evidence) = value["startup_health"]["evidence"].as_array() {
                for row in evidence {
                    outln!(
                        "  {} · {} · {}{}{}",
                        row["subject"]["agent"].as_str().unwrap_or("?"),
                        row["subject"]["harness"].as_str().unwrap_or("?"),
                        row["state"].as_str().unwrap_or("unknown"),
                        row["code"]
                            .as_str()
                            .map_or(String::new(), |code| format!(" ({code})")),
                        row["message"]
                            .as_str()
                            .map_or(String::new(), |message| format!(": {message}")),
                    );
                }
            }
        }
        if let Some(interruptions) = value.get("interrupted_agents").and_then(Value::as_array) {
            for interruption in interruptions {
                outln!(
                    "  {} · turn {} · {}",
                    interruption["agent"].as_str().unwrap_or("?"),
                    interruption["turn"].as_str().unwrap_or("?"),
                    interruption["continuation"].as_str().unwrap_or("unknown"),
                );
            }
        }
        if let Some(agents) = value.get("agents_after").and_then(Value::as_array) {
            outln!("Agents observed after restart: {}", agents.len());
            print_update_agents(agents);
        } else if let Some(error) = value
            .get("agents_after")
            .and_then(|after| after.get("read_error"))
            .and_then(Value::as_str)
        {
            outln!("Agent readback unavailable: {error}");
        }
        if let Some(desktop) = value.get("desktop") {
            if let Some(pid) = desktop.get("pid").and_then(Value::as_u64) {
                outln!("Desktop companion PID: {pid}");
            }
            if let Some(hash) = desktop.get("sha256").and_then(Value::as_str) {
                outln!("Desktop companion SHA-256: {hash}");
            }
            if let Some(reason) = desktop.get("reason").and_then(Value::as_str) {
                outln!("Desktop companion: {reason}");
            }
        }
    });
}

fn print_update_agents(agents: &[Value]) {
    for agent in agents {
        let id = agent.get("agent").and_then(Value::as_str).unwrap_or("?");
        let generation = agent
            .get("generation")
            .map(Value::to_string)
            .unwrap_or_else(|| "?".to_owned());
        let state = agent
            .get("state")
            .and_then(Value::as_str)
            .unwrap_or("unknown");
        outln!("  {id} · generation {generation} · state {state}");
        if agent.get("source_owner").and_then(Value::as_str) == Some("unowned") {
            if let Some(turn) = agent.get("turn").and_then(Value::as_str) {
                outln!("    unowned active turn {turn}");
            } else {
                outln!("    unowned Agent");
            }
        }
    }
}

pub(crate) async fn run(
    source: PathBuf,
    data_dir: PathBuf,
    wait_seconds: u64,
    json_output: bool,
) -> Result<u8, Failure> {
    Box::pin(run_update(
        source,
        data_dir,
        wait_seconds,
        false,
        json_output,
    ))
    .await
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

pub(super) async fn run_interrupting(
    source: PathBuf,
    data_dir: PathBuf,
    wait_seconds: u64,
    json_output: bool,
) -> Result<u8, Failure> {
    Box::pin(run_update(
        source,
        data_dir,
        wait_seconds,
        true,
        json_output,
    ))
    .await
}

/// Wait up to two seconds for the live daemon's own ACL repair, the same
/// bound the RPC startup wait uses. While a daemon serves, it remains the
/// only repairer and the only notice writer; the CLI never repairs under it.
async fn wait_for_daemon_acl_repair(path: &Path) -> Result<(), Failure> {
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        match eliot_daemon::DataDir::open_existing(path) {
            Ok(_) => return Ok(()),
            Err(error) if repairable_data_dir_acl(&error) && Instant::now() < deadline => {
                #[expect(
                    clippy::disallowed_methods,
                    reason = "Update waits up to two seconds for the live daemon to repair a checked root, like the RPC startup wait."
                )]
                sleep(Duration::from_millis(100)).await;
            }
            Err(error) => return Err(Failure::for_read(error)),
        }
    }
}

/// Rollback usually runs while no daemon serves, so nothing else can repair
/// the root it must read: repair locally and diagnose on the console. A
/// still-running published candidate repairs itself first through the wait
/// above and files its own notice. No inbox notice here — only the daemon
/// may write the Store.
async fn repair_offline_acl_root(path: &Path) -> Result<(), Failure> {
    if wait_for_daemon_acl_repair(path).await.is_ok() {
        return Ok(());
    }
    let removed =
        eliot_daemon::operator::repair_startup_data_root(path).map_err(Failure::for_read)?;
    if !removed.is_empty() {
        diag!(
            "Repaired data directory ACL. Removed entries:\n{}",
            super::reads::format_foreign_data_dir_aces(&removed)
        );
    }
    Ok(())
}

async fn run_update(
    source: PathBuf,
    data_dir: PathBuf,
    wait_seconds: u64,
    interrupt: bool,
    json_output: bool,
) -> Result<u8, Failure> {
    // The first RPC cannot read daemon.json or owner.token through a bad ACL.
    // The live daemon repairs its own root and files the notice itself;
    // the CLI only waits for that repair here.
    if !eliot_client::client_is_owner(&data_dir).map_err(Failure::for_read)? {
        return Err(Failure::new(3, "daemon update requires the local Owner"));
    }
    wait_for_daemon_acl_repair(&data_dir).await?;
    let (old, _) = require_running(&data_dir).await?;
    let identity: IdentityResponse =
        crate::cli::support::call_typed(&data_dir, "api.identity", &IdentityRequest::default())
            .await
            .map_err(Failure::for_read)?;
    if identity.principal != "owner" {
        return Err(Failure::new(3, "daemon update requires the local Owner"));
    }
    let _transition = lock_update_transition(&data_dir)
        .await
        .map_err(Failure::for_read)?;
    check_same_daemon(&data_dir, &old)?;
    require_lossless_restart_drain(&data_dir).await?;
    let running = running_binary(&old).map_err(Failure::for_read)?;
    let running_hash = binary_sha256(&running).map_err(Failure::for_read)?;
    let previous_working_directory = running
        .parent()
        .ok_or_else(|| Failure::new(2, "invalid previous release working directory"))?;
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
    if previous_hash != running_hash {
        return Err(Failure::new(
            2,
            "previous binary changed while being retained",
        ));
    }
    #[cfg(windows)]
    let _previous_pin = pin_update_release(&previous_binary, &previous_hash)?;
    let previous = release_info(&previous_binary).await?;
    let candidate = release_info(&launch_binary).await?;
    check_same_daemon(&data_dir, &old)?;
    let startup_path = replacement_data_dir(&data_dir, &old).map_err(Failure::for_read)?;
    let plan = UpdatePlan::upgrade(&startup_path, previous.store_schema, candidate.store_schema)
        .await
        .map_err(|error| Failure::new(2, format!("Store update refused: {}", error.message)))?;
    if plan.needs_backup() {
        if !previous.backup_update || !candidate.backup_update {
            return Err(Failure::new(
                2,
                "both releases must support updates with a Store backup",
            ));
        }
        if previous.store_replacement_protocol != STORE_REPLACEMENT_PROTOCOL {
            return Err(rollback_preflight_failure(
                ErrorCode::Unsupported,
                "The previous release cannot confirm it can resume an interrupted Store replacement. Use a release that supports rollback recovery.",
            ));
        }
    }
    #[cfg(windows)]
    let desktop = desktop_binary(&binary, &image_directory)?;
    #[cfg(target_os = "linux")]
    let desktop: Option<(PathBuf, String)> = None;
    #[cfg(windows)]
    let _desktop_pin = desktop
        .as_ref()
        .map(|(path, hash)| pin_update_release(path, hash))
        .transpose()?;
    if binary_sha256(&previous_binary).map_err(Failure::for_read)? != previous_hash {
        return Err(Failure::new(2, "previous binary changed during preflight"));
    }
    if binary_sha256(&launch_binary).map_err(Failure::for_read)? != sha256 {
        return Err(Failure::new(
            2,
            "replacement binary changed during preflight",
        ));
    }
    #[cfg(windows)]
    eliot_client::platform::windows::preflight_update_daemon_executable(
        &launch_binary,
        &working_directory,
        &[],
    )
    .map_err(Failure::for_read)?;
    check_same_daemon(&data_dir, &old)?;
    let mut roster = agents(&data_dir).await?;
    roster.retain(|_, agent| !agent.state.is_terminal());
    let previous_health = Box::pin(health::capture_previous(&data_dir, &roster)).await;
    let mut before = roster.into_values()
        .map(|agent| json!({"agent": agent.id, "generation": agent.generation, "state": agent.state}))
        .collect::<Vec<_>>();
    check_same_daemon(&data_dir, &old)?;
    let mut prepare = DaemonShutdownRequest::new(mutation_id(None)?, ShutdownMode::PrepareRestart);
    prepare.drain_seconds = Some(wait_seconds);
    let mut commit = DaemonShutdownRequest::new(mutation_id(None)?, ShutdownMode::Restart);
    commit.restart_id = Some(prepare.id.clone());
    commit.backup = plan.needs_backup();
    let backup = StoreBackup {
        restart_id: &prepare.id,
        id: &commit.id,
        binary: &launch_binary,
        sha256: &sha256,
        path: update_backup_path(&startup_path, &commit.id).map_err(Failure::for_read)?,
    };
    let previous_schema = previous.store_schema;
    let mut cancel = DaemonShutdownRequest::new(mutation_id(None)?, ShutdownMode::CancelRestart);
    cancel.restart_id = Some(prepare.id.clone());
    #[cfg(target_os = "linux")]
    let container = eliot_daemon::stage_container_update(
        &startup_path,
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
    let data = eliot_daemon::DataDir::open_existing(&startup_path).map_err(Failure::for_read)?;
    let scheduled = data.supervisor_installed().map_err(Failure::for_read)?;
    // Older daemons spawn a replacement themselves on writer stall, including
    // after rollback. Refuse that mixed ownership before closing admission.
    if scheduled
        && [&previous, &candidate].iter().any(|release| {
            release.supervisor_restart_exit != Some(eliot_daemon::crash::RestartManager::RESTART)
        })
    {
        return Err(Failure::new(
            3,
            "both releases must support scheduled daemon restart handoff",
        ));
    }
    if scheduled
        && (container
            || data
                .try_supervisor_lock()
                .map_err(Failure::for_read)?
                .is_some())
    {
        return Err(Failure::new(
            3,
            "start the installed daemon supervisor before updating this data directory",
        ));
    }
    // Releases that predate the reader-version advertisement but ship a
    // schema from which every release reads adoption frames are reader 1.
    let control_reader = previous.control_reader_version.max(u8::from(
        previous.store_schema >= ADOPT_CONTROL_SCHEMA_VERSION,
    ));
    let previous = PreviousRelease {
        binary: &previous_binary,
        working_directory: previous_working_directory,
        sha256: &previous_hash,
        daemon: &old,
        store_schema: previous_schema,
        plan,
        readers: RollbackReaders {
            control: control_reader,
            worktree_acl_bytes: previous
                .worktree_acl_journal_bytes
                .unwrap_or(LEGACY_WORKTREE_ACL_READER_BYTES),
        },
        #[cfg(target_os = "linux")]
        container,
        scheduled: scheduled.then_some(&data),
    };

    let mut stopped = Vec::new();
    let mode = if interrupt {
        "interrupt_on_deadline"
    } else {
        "cancel_on_deadline"
    };
    let committed = Box::pin(quiesce(
        &data_dir,
        &old,
        &prepare,
        &commit,
        Duration::from_secs(wait_seconds),
        DrainPolicy {
            interrupt_on_deadline: interrupt,
            reader_gate: None,
        },
        &mut DrainAgents {
            stopped: &mut stopped,
            before: &mut before,
        },
    ))
    .await;
    let commit_reply_uncertain = committed.is_err();
    if let Err(error) = committed {
        match reconcile_preparation(&data_dir, &old, &cancel).await {
            result @ (Preparation::Open | Preparation::Unconfirmed) => {
                let recovered = matches!(result, Preparation::Open);
                let backup_path = backup.retained();
                let backup_cleanup_error = if recovered && backup_path.is_some() {
                    discard_update_backup(&startup_path, backup.id).err()
                } else {
                    None
                };
                let (interruptions, resume_failed) = if recovered {
                    Box::pin(resume_interrupted(
                        &data_dir,
                        &stopped,
                        previous.store_schema,
                    ))
                    .await
                } else {
                    hold_interrupted(&stopped, "daemon admission unconfirmed")
                };
                print_update_value(
                    &json!({
                        "state": if recovered { "update_cancelled" } else { "update_cancel_unconfirmed" },
                        "pid": old.pid, "error": error.message,
                        "admission": if recovered { Some("open") } else { None },
                        "deadline_policy": mode, "interrupted_agents": interruptions,
                        "agents_before": before,
                        "backup": backup_path,
                        "backup_retained": backup.retained().is_some(),
                        "backup_cleanup_error": backup_cleanup_error.as_ref().map(ToString::to_string),
                    }),
                    json_output,
                );
                return Ok(
                    if recovered && backup_cleanup_error.is_none() && !resume_failed {
                        error.exit_code
                    } else {
                        4
                    },
                );
            }
            Preparation::Exited => {
                return Ok(rollback(
                    &startup_path,
                    &previous,
                    &backup,
                    RollbackStore::Current,
                    error.message,
                    UpdateAgents {
                        before,
                        stopped,
                        mode,
                        health: None,
                    },
                    json_output,
                )
                .await);
            }
            Preparation::Restarting => {} // The old process confirmed commit despite the RPC error.
        }
    }

    if let Err(error) = finish_committed_restart(&startup_path, &old).await {
        print_update_value(
            &json!({"state":"restart_exit_unknown","previous_pid":old.pid,
            "error":error.message,"agents_before":before,"backup":backup.retained(),
            "admission":"restarting",
            "continuation":"confirm the previous daemon has exited before starting a release on this Store",
            "deadline_policy":mode,
            "interrupted_agents":hold_interrupted(&stopped, "old daemon exit unconfirmed").0}),
            json_output,
        );
        return Ok(error.exit_code);
    }
    // The supervisor starts only holder-written selections while the
    // updater owns the transition, so a lock refusal here means a foreign
    // holder, not a stale start racing this update.
    if !container {
        if let Err(error) = lock_offline(&startup_path) {
            return Ok(report_unverified_backup(
                &startup_path,
                &old,
                &previous,
                &backup,
                error,
                UpdateAgents {
                    before,
                    stopped,
                    mode,
                    health: None,
                },
                json_output,
            )
            .await);
        }
        if let Err(error) = verify_update_backup(&startup_path, backup.id) {
            return Ok(rollback(
                &startup_path,
                &previous,
                &backup,
                RollbackStore::Current,
                format!(
                    "Update deferred because the rollback backup could not be verified. {}",
                    error.message
                ),
                UpdateAgents {
                    before,
                    stopped,
                    mode,
                    health: None,
                },
                json_output,
            )
            .await);
        }
    }
    let next_release = async {
        #[cfg(target_os = "linux")]
        if container {
            let since = eliot_client::startup::daemon_now_ms();
            let pid = eliot_daemon::supervised_update_pid(&startup_path, backup.id)
                .await
                .map_err(Failure::for_read)?;
            return super::operator::wait_for_supervised_daemon(
                &startup_path,
                Some(pid),
                &old,
                true,
                since,
            )
            .await;
        }
        if scheduled {
            let since = daemon_now_ms();
            data.select_supervisor_image(
                &launch_binary,
                &sha256,
                Some((backup.restart_id, backup.id)),
            )
            .map_err(Failure::for_mutation)?;
            return super::operator::wait_for_supervised_daemon(
                &startup_path,
                None,
                &old,
                true,
                since,
            )
            .await;
        }
        start_update(&startup_path, &launch_binary, backup.id, &working_directory).await
    }
    .await;
    let replacement = match next_release {
        Ok(info) => info,
        Err(error) => {
            return Ok(rollback(
                &startup_path,
                &previous,
                &backup,
                RollbackStore::Unpublished,
                error.message,
                UpdateAgents {
                    before,
                    stopped,
                    mode,
                    health: None,
                },
                json_output,
            )
            .await);
        }
    };
    if let Err(error) = verify_running_release(&startup_path, &replacement, &sha256) {
        return Ok(retain_candidate(
            &startup_path,
            &replacement,
            &backup,
            &error,
            UpdateAgents {
                before,
                stopped,
                mode,
                health: None,
            },
            json_output,
        )
        .await);
    }
    if let Err(error) = check_health(
        &startup_path,
        &replacement,
        &sha256,
        candidate.update_readiness_v1,
    )
    .await
    {
        if update_result_decode_failed(&error)
            || error.code.as_deref() == Some("release_identity_mismatch")
        {
            return Ok(retain_candidate(
                &startup_path,
                &replacement,
                &backup,
                &error,
                UpdateAgents {
                    before,
                    stopped,
                    mode,
                    health: None,
                },
                json_output,
            )
            .await);
        }
        return Ok(rollback(
            &startup_path,
            &previous,
            &backup,
            RollbackStore::Published(&replacement),
            error.message,
            UpdateAgents {
                before,
                stopped,
                mode,
                health: None,
            },
            json_output,
        )
        .await);
    }
    let startup_health = Box::pin(health::assess_update(
        &startup_path,
        backup.id,
        previous_health,
        &stopped,
    ))
    .await;
    let matching_refusal = startup_health.matching_refusal();
    let decision = match matching_refusal {
        Some(_) if startup_health.rollback_evidence_complete() => "rollback_requested",
        Some(_) => "rollback_held",
        None if startup_health.is_ready() => "ready",
        None => "partial",
    };
    let mut health_record = json!({
        "restart_id": prepare.id, "state": decision, "candidate_pid": replacement.pid,
        "startup_health": startup_health, "backup": backup.retained(),
        "binary": launch_binary, "sha256": sha256,
    });
    let decision_failed = decision != "rollback_requested"
        && persist_health_decision(&startup_path, &prepare.id, &mut health_record);
    // Keep CLI-only agent details out of the durable health decision payload.
    health_record["agents_before"] = json!(before);
    if decision == "rollback_held" {
        print_update_value(&health_record, json_output);
        return Ok(4);
    }
    if let Some(evidence) = matching_refusal {
        let error = format!(
            "replacement refused the previously accepted {} generation {} {} startup ({})",
            evidence.subject.agent,
            evidence.subject.generation,
            evidence.subject.harness,
            evidence.code.as_deref().unwrap_or("validation"),
        );
        return Ok(rollback(
            &startup_path,
            &previous,
            &backup,
            RollbackStore::Published(&replacement),
            error,
            UpdateAgents {
                before,
                stopped,
                mode,
                health: Some(startup_health),
            },
            json_output,
        )
        .await);
    }
    let health_uncertain = !startup_health.is_ready();
    #[cfg(target_os = "linux")]
    if container && !health_uncertain && !decision_failed {
        eliot_daemon::accept_container_update(&startup_path, backup.id)
            .await
            .map_err(Failure::for_read)?;
    }
    // Read back the exact update Resume IDs. The replacement can already have
    // admitted them at boot, while older daemons still depend on the CLI.
    let (interruptions, resume_failed) = Box::pin(resume_interrupted(
        &data_dir,
        &stopped,
        candidate.store_schema,
    ))
    .await;
    #[cfg(windows)]
    let (desktop_result, desktop_failed) =
        start_companion(&data_dir, desktop.clone(), &working_directory).await;
    #[cfg(not(windows))]
    let (desktop_result, desktop_failed) = (None::<Value>, false);
    #[cfg(any(windows, target_os = "linux"))]
    let image_cleanup = {
        if desktop_failed || resume_failed || health_uncertain || decision_failed {
            None
        } else {
            let mut retained = vec![sha256.as_str(), previous_hash.as_str()];
            if let Some((_, desktop_hash)) = desktop.as_ref() {
                retained.push(desktop_hash.as_str());
            }
            if let Some(hash) = previous_desktop_hash.as_deref() {
                retained.push(hash);
            }
            super::cleanup::prune_update_images(
                &data_dir,
                &retained,
                previous_desktop_hash.is_none(),
            )
            .err()
        }
    };
    #[cfg(not(any(windows, target_os = "linux")))]
    let image_cleanup: Option<String> = None;

    // Desktop, resume, health and decision failures still produce a partial
    // update. Keep its sealed rollback evidence until those steps have
    // succeeded. A refused staged-image removal defers that file's cleanup
    // to a later update; the verified replacement still reports ready.
    let update_failed = desktop_failed || resume_failed || health_uncertain || decision_failed;
    let backup_cleanup = if update_failed {
        None
    } else {
        discard_update_backup(&startup_path, backup.id).err()
    };
    let partial = update_failed || backup_cleanup.is_some();
    let reply = json!({
            "state": if partial { "partial" } else { "ready" },
            "startup_health": startup_health, "restart_id": prepare.id,
            "health_decision_error": health_record["health_decision_error"],
            "previous_pid": old.pid, "pid": replacement.pid,
            "deadline_policy": mode, "interrupted_agents": interruptions,
            "commit_reply_uncertain": commit_reply_uncertain,
            "binary": eliot_core::display_path(&launch_binary.to_string_lossy()), "version": candidate.version,
            "sha256": sha256, "desktop": desktop_result,
            "backup": backup.retained(), "backup_cleanup_error": backup_cleanup.as_ref().map(ToString::to_string),
            "staged_image_cleanup_error": image_cleanup.as_ref(),
            "agents_before": before, "agents_after": observe_agents(&data_dir, &before).await,
            "continuation": "boot recovery applies the configured on_restart policy",
    });
    print_update_value(&reply, json_output);
    Ok(u8::from(partial))
}

struct PreviousRelease<'a> {
    binary: &'a Path,
    working_directory: &'a Path,
    sha256: &'a str,
    daemon: &'a DaemonInfo,
    store_schema: i64,
    plan: UpdatePlan,
    readers: RollbackReaders,
    #[cfg(target_os = "linux")]
    container: bool,
    scheduled: Option<&'a eliot_daemon::DataDir>,
}

enum RollbackStore<'a> {
    Current,
    Unpublished,
    Published(&'a DaemonInfo),
}

struct UpdateAgents {
    before: Vec<Value>,
    stopped: Vec<StoppedAgent>,
    mode: &'static str,
    health: Option<health::HealthReport>,
}

struct StoppedAgent {
    agent: Agent,
    turn: String,
    stop_id: String,
    resume_id: String,
    stop_confirmed: bool,
}

struct DrainAgents<'a> {
    stopped: &'a mut Vec<StoppedAgent>,
    before: &'a mut Vec<Value>,
}

struct StoreBackup<'a> {
    restart_id: &'a str,
    id: &'a str,
    binary: &'a Path,
    sha256: &'a str,
    path: PathBuf,
}

impl StoreBackup<'_> {
    fn retained(&self) -> Option<String> {
        self.path
            .exists()
            .then(|| eliot_core::display_path(&self.path.to_string_lossy()))
    }
}

async fn check_health(
    path: &Path,
    replacement: &DaemonInfo,
    expected_sha256: &str,
    versioned_readiness: bool,
) -> Result<(), Failure> {
    let readiness_deadline = Instant::now() + STARTUP_WAIT;
    let mut healthy_since = None;
    loop {
        check_same_daemon(path, replacement)?;
        if !daemon_alive(replacement).map_err(Failure::for_read)? {
            return Err(Failure::new(
                4,
                "replacement exited during the health check",
            ));
        }
        let readiness = timeout_at(readiness_deadline, async {
            if versioned_readiness {
                health::readiness(path).await
            } else {
                status(path)
                    .await
                    .map(|status| (status.admission, status.store_write_faulted))
            }
        })
        .await
        .map_err(|_| Failure::new(5, "daemon update readiness timed out"))?;
        match readiness {
            Ok((admission, false)) if admission == "open" => {
                let since = healthy_since.get_or_insert_with(Instant::now);
                if since.elapsed() >= Duration::from_secs(3) {
                    check_same_daemon(path, replacement)?;
                    verify_running_release(path, replacement, expected_sha256)?;
                    return Ok(());
                }
            }
            Ok((admission, store_write_faulted)) => {
                return Err(Failure::new(
                    4,
                    format!(
                        "replacement health check observed admission {admission} and Store write fault {store_write_faulted}"
                    ),
                ));
            }
            Err(error)
                if update_result_decode_failed(&error)
                    || (healthy_since.is_some() && error.exit_code != 5)
                    || Instant::now() >= readiness_deadline =>
            {
                return Err(error);
            }
            // A missed sample breaks the streak. Require a fresh three
            // seconds of healthy replies within the original startup budget.
            Err(_) => healthy_since = None,
        }
        #[expect(
            clippy::disallowed_methods,
            reason = "The update command polls its authenticated restart status within a deadline"
        )]
        sleep(Duration::from_millis(250)).await;
    }
}

fn update_result_decode_failed(error: &Failure) -> bool {
    error
        .wire
        .as_ref()
        .is_some_and(|error| error.failure_where.as_deref() == Some("client.rpc.decode_result"))
}

fn verify_running_release(
    path: &Path,
    candidate: &DaemonInfo,
    expected_sha256: &str,
) -> Result<(), Failure> {
    let image = {
        #[cfg(target_os = "linux")]
        {
            PathBuf::from(format!("/proc/{}/exe", candidate.pid))
        }
        #[cfg(windows)]
        {
            running_binary(candidate).map_err(|error| {
                release_identity_failure(format!("cannot read candidate process image: {error}"))
            })?
        }
        #[cfg(not(any(target_os = "linux", windows)))]
        {
            let _ = candidate;
            return Err(release_identity_failure(
                "running image verification is unsupported on this platform".to_owned(),
            ));
        }
    };
    check_same_daemon(path, candidate).map_err(|error| release_identity_failure(error.message))?;
    if !daemon_alive(candidate).map_err(|error| {
        release_identity_failure(format!("cannot verify candidate process identity: {error}"))
    })? {
        return Err(release_identity_failure(
            "candidate process exited before its running image could be verified".to_owned(),
        ));
    }
    let running_sha256 = binary_sha256(&image).map_err(|error| {
        release_identity_failure(format!("cannot hash candidate process image: {error}"))
    })?;
    check_same_daemon(path, candidate).map_err(|error| release_identity_failure(error.message))?;
    if running_sha256 != expected_sha256 {
        return Err(release_identity_failure(format!(
            "candidate process image SHA-256 {running_sha256} does not match verified release {expected_sha256}"
        )));
    }
    Ok(())
}

fn release_identity_failure(message: String) -> Failure {
    let mut failure = Failure::new(4, message);
    failure.code = Some("release_identity_mismatch".to_owned());
    failure
}

async fn finish_committed_restart(path: &Path, old: &DaemonInfo) -> Result<(), Failure> {
    #[cfg(not(windows))]
    let _ = path;
    let exit = wait_for_exit(old, Duration::from_secs(120)).await;
    #[cfg(windows)]
    if exit.as_ref().is_err_and(|error| error.exit_code == 5) {
        // The restart committed and the Store was sealed. Verify the exact
        // old daemon before ending its Job custody and starting a replacement.
        check_same_daemon(path, old)?;
        eliot_daemon::operator::stop_published_candidate(old).map_err(Failure::for_read)?;
        return wait_for_exit(old, Duration::from_secs(5)).await;
    }
    exit
}

/// Retire a failed candidate. With `reader_gate`, the Restart commit waits
/// until admission is closed and work drained, then proceeds only if that
/// previous control reader reads the journal; otherwise the preparation is
/// cancelled and the candidate keeps running.
async fn retire_failed_candidate(
    path: &Path,
    candidate: &DaemonInfo,
    reader_gate: &RollbackReaderCheck,
) -> Result<(), Failure> {
    check_same_daemon(path, candidate)?;
    if !daemon_alive(candidate).map_err(Failure::for_read)? {
        return Ok(());
    }
    let wait = Duration::from_secs(5);
    let mut prepare = DaemonShutdownRequest::new(mutation_id(None)?, ShutdownMode::PrepareRestart);
    prepare.drain_seconds = Some(wait.as_secs());
    let mut commit = DaemonShutdownRequest::new(mutation_id(None)?, ShutdownMode::Restart);
    commit.restart_id = Some(prepare.id.clone());
    let mut cancel = DaemonShutdownRequest::new(mutation_id(None)?, ShutdownMode::CancelRestart);
    cancel.restart_id = Some(prepare.id.clone());

    let mut stopped = Vec::new();
    let mut no_agent_report = Vec::new();
    if let Err(error) = Box::pin(quiesce(
        path,
        candidate,
        &prepare,
        &commit,
        wait,
        DrainPolicy {
            interrupt_on_deadline: false,
            reader_gate: Some(reader_gate),
        },
        &mut DrainAgents {
            stopped: &mut stopped,
            before: &mut no_agent_report,
        },
    ))
    .await
    {
        match reconcile_preparation(path, candidate, &cancel).await {
            Preparation::Exited | Preparation::Restarting => {}
            // A reader-gate refusal already names its cause and location.
            Preparation::Open | Preparation::Unconfirmed
                if matches!(
                    error
                        .wire
                        .as_ref()
                        .and_then(|wire| wire.failure_where.as_deref()),
                    Some("update.rollback.journal_unreadable" | ACL_ROLLBACK_UNREADABLE)
                ) =>
            {
                return Err(error);
            }
            Preparation::Open | Preparation::Unconfirmed => {
                return Err(Failure::from_core(
                    eliot_core::Error::new(ErrorCode::RollbackHeld, error.message),
                    false,
                ));
            }
        }
    }
    wait_for_exit(candidate, Duration::from_secs(120)).await
}

#[derive(Clone, Copy)]
enum Preparation {
    Open,
    Restarting,
    Exited,
    Unconfirmed,
}

async fn reconcile_status(path: &Path, old: &DaemonInfo) -> Preparation {
    match daemon_alive(old) {
        Ok(false) => return Preparation::Exited,
        Ok(true) if check_same_daemon(path, old).is_ok() => {}
        _ => return Preparation::Unconfirmed,
    }
    match status(path).await {
        Ok(status) if status.admission == "open" && !status.store_write_faulted => {
            Preparation::Open
        }
        Ok(status) if status.admission == "restarting" => Preparation::Restarting,
        _ => Preparation::Unconfirmed,
    }
}

async fn reconcile_preparation(
    path: &Path,
    old: &DaemonInfo,
    cancel: &DaemonShutdownRequest,
) -> Preparation {
    // An absent reply cannot distinguish a late restart commit from an uncommitted
    // preparation. Follow the same epoch through cancellation or actual exit.
    let deadline = Instant::now() + Duration::from_secs(125);
    loop {
        if check_same_daemon(path, old).is_ok() && call_shutdown(path, cancel).await.is_ok() {
            return Preparation::Open;
        }
        match reconcile_status(path, old).await {
            Preparation::Unconfirmed if Instant::now() < deadline => {}
            state => return state,
        }
        #[expect(
            clippy::disallowed_methods,
            reason = "The update command polls its existing restart preparation until settlement"
        )]
        sleep(Duration::from_millis(250)).await;
    }
}

#[derive(Clone, Copy)]
struct DrainPolicy<'a> {
    interrupt_on_deadline: bool,
    /// Commit only if this control reader reads the drained journal.
    reader_gate: Option<&'a RollbackReaderCheck>,
}

async fn quiesce(
    path: &Path,
    old: &DaemonInfo,
    prepare: &DaemonShutdownRequest,
    commit: &DaemonShutdownRequest,
    wait: Duration,
    policy: DrainPolicy<'_>,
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
        result = Box::pin(drain_prepared(path, old, commit, wait, policy, drain_agents)) => result,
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
    policy: DrainPolicy<'_>,
    drain_agents: &mut DrainAgents<'_>,
) -> Result<(), Failure> {
    let mut interrupt_on_deadline = policy.interrupt_on_deadline;
    let mut deadline = Instant::now() + wait;
    let mut next_report = Instant::now();
    let progress_request = DaemonRestartStatusRequest {
        restart_id: commit
            .restart_id
            .clone()
            .ok_or_else(|| Failure::new(4, "restart commit is missing its preparation id"))?,
    };
    let mut supports_progress = true;
    let mut settle_wait = LEGACY_INTERRUPT_SETTLE_WAIT;
    loop {
        check_same_daemon(path, old)?;
        let blocker = if supports_progress {
            match read_restart_status(path, &progress_request).await {
                Ok(response) => {
                    if let Some(seconds) = response.interrupt_settle_seconds {
                        settle_wait = Duration::from_secs(seconds);
                    }
                    response.blocker
                }
                Err(error) if error.code.as_deref() == Some("unsupported") => {
                    // An older daemon still needs a bound Restart attempt
                    // to extend its lease, so pace the compatibility path.
                    supports_progress = false;
                    None
                }
                Err(error) => return Err(error),
            }
        } else {
            None
        };
        let blocker = match blocker {
            Some(message) => message,
            None => {
                inspect_unowned_turns(path, old, drain_agents).await?;
                check_same_daemon(path, old)?;
                // Admission is closed and admitted work drained: no frame
                // can land between this read and the commit.
                if let Some(check) = policy.reader_gate {
                    let started = Instant::now();
                    check
                        .recheck(path, &path.join("eliot.db"))
                        .map_err(rollback_journal_failure)?;
                    diag!(
                        "Verified the rollback control journal in {:.3}s",
                        started.elapsed().as_secs_f64()
                    );
                }
                // The drain may have outlived the initial wait. Refuse
                // before committing the restart; the live daemon owns
                // any repair and its notice.
                wait_for_daemon_acl_repair(path).await?;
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
            deadline = Instant::now() + settle_wait;
            tokio::select! {
                result = Box::pin(stop_active_turns(
                    path, old, &progress_request.restart_id, deadline, drain_agents,
                )) => result?,
                error = Box::pin(refresh_restart_lease(path, &progress_request)),
                    if supports_progress =>
                {
                    return Err(error);
                }
            }
        }
        if Instant::now() >= next_report {
            diag!("Update drain: {blocker}");
            report_restart_progress(path).await;
            next_report = Instant::now() + Duration::from_secs(5);
        }
        let interval = if supports_progress {
            Duration::from_millis(200)
        } else {
            Duration::from_secs(1)
        };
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
        Duration::from_secs(5),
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

async fn require_lossless_restart_drain(path: &Path) -> Result<(), Failure> {
    let request = MethodHelpRequest {
        method: "daemon.shutdown".to_owned(),
        full: Some(true),
    };
    #[derive(serde::Deserialize)]
    struct ShutdownHelp {
        method: String,
        request_schema: Option<Value>,
    }
    let help: ShutdownHelp = crate::cli::support::call_typed(path, "api.help", &request)
        .await
        .map_err(Failure::for_read)?;
    let supports_drain = help.method == "daemon.shutdown"
        && help
            .request_schema
            .as_ref()
            .and_then(|schema| schema.get("properties"))
            .and_then(|properties| properties.get("drain_seconds"))
            .is_some();
    if !supports_drain {
        return Err(Failure::for_read(eliot_core::Error::new(
            ErrorCode::Unsupported,
            "daemon does not advertise lossless restart drains",
        )));
    }
    Ok(())
}

async fn report_restart_progress(path: &Path) {
    let report = timeout(Duration::from_secs(2), status(path)).await;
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
    let _ = timeout(Duration::from_secs(2), async {
        for turn in &drain.running_turns {
            let request =
                TurnGetRequest::new(turn.agent.clone(), turn.generation, turn.turn_id.clone());
            let started =
                crate::cli::support::call_typed::<_, eliot_core::Turn>(path, "turn.get", &request)
                    .await
                    .ok()
                    .and_then(|turn| turn.started_at);
            starts.push(started);
        }
    })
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
    let wait = Duration::from_secs(if request.backup { 155 } else { 5 });
    timeout(wait, shutdown_daemon(path, request))
        .await
        .map_err(|_| Failure::timeout())??;
    Ok(())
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
    let first = drain_agents.stopped.len();
    let mut failure = None;
    for summary in active {
        let target = async {
            let request = AgentGetRequest::new(&summary.id);
            let details: AgentGetResponse =
                match crate::cli::support::call_typed(path, "agent.get", &request).await {
                    Ok(details) => details,
                    Err(error) if is_unowned_agent_read(&error) => {
                        check_same_daemon(path, old)?;
                        record_unowned(
                            &summary.id,
                            summary.generation,
                            summary.active_turn.as_deref(),
                            drain_agents.before,
                        );
                        return Ok(None);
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
                return Ok(None);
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
            Ok(Some((
                StoppedAgent {
                    agent,
                    turn,
                    stop_id: request.id.clone(),
                    resume_id,
                    stop_confirmed: false,
                },
                request,
            )))
        };
        let (candidate, request) = match timeout_at(deadline, target).await {
            Ok(Ok(Some(target))) => target,
            Ok(Ok(None)) => continue,
            Ok(Err(error)) => {
                failure = Some(error);
                break;
            }
            Err(_) => {
                failure = Some(Failure::timeout());
                break;
            }
        };
        // Remember the id before the mutating call. Cancellation can drop
        // this future after the daemon commits but before the reply arrives.
        drain_agents.stopped.push(candidate);
        match timeout_at(deadline, submit_command(path, &request)).await {
            Ok(Err(error)) if error.code.as_deref() == Some("stale_generation") => {
                drain_agents.stopped.pop();
            }
            Ok(Err(error)) if error.exit_code != 4 => {
                failure = Some(error);
                break;
            }
            _ => {}
        }
    }
    let mut readbacks = stream::iter(&mut drain_agents.stopped[first..])
        .map(|candidate| async move {
            candidate.stop_confirmed = read_update_stop(path, candidate, deadline, false).await?;
            Ok::<(), Failure>(())
        })
        .buffer_unordered(UPDATE_READBACK_CONCURRENCY);
    while let Some(result) = readbacks.next().await {
        if let Err(error) = result {
            failure.get_or_insert(error);
        }
    }
    drop(readbacks);
    drain_agents
        .stopped
        .sort_by_key(|candidate| candidate.agent.depth);
    failure.map_or(Ok(()), Err)
}

async fn read_update_stop(
    path: &Path,
    candidate: &StoppedAgent,
    deadline: Instant,
    wait_unknown: bool,
) -> Result<bool, Failure> {
    let query = CommandGetRequest::new(&candidate.stop_id);
    let command = WaitClient::UpdateOwner(path)
        .command_readback(&query, deadline, |command| {
            validate_update_stop(candidate, &command)?;
            Ok((command.state.is_terminal()
                || (!wait_unknown && command.state == CommandState::Unknown))
                .then_some(command))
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
    if command.generation != Some(candidate.agent.generation)
        || !command.outcome.as_ref().is_some_and(|outcome| {
            outcome["process_custody_exit_proven"] == true
                && outcome["native_source_drain_proven"] == true
        })
    {
        return Err(Failure::new(
            4,
            format!(
                "stop {} did not prove exit and source drain",
                candidate.stop_id
            ),
        ));
    }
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

fn validate_update_stop(candidate: &StoppedAgent, command: &Command) -> Result<(), Failure> {
    if command.verb != "stop"
        || command.target.as_deref() != Some(candidate.agent.id.as_str())
        || command.expected_generation != Some(candidate.agent.generation)
        || command
            .generation
            .is_some_and(|generation| generation != candidate.agent.generation)
    {
        return Err(Failure::new(4, "update Stop readback binding changed"));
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

async fn resume_interrupted(
    path: &Path,
    stopped: &[StoppedAgent],
    store_schema: i64,
) -> (Vec<Value>, bool) {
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
    let continuation_brief = store_schema >= RESTART_CONTINUATION_BRIEF_SCHEMA;
    // Read every original Stop concurrently. Give resumptions a separate
    // deadline so a missing Stop acknowledgement cannot consume their budget.
    let deadline = Instant::now() + RESUME_WAIT;
    let mut stops = stream::iter(stopped.iter())
        .map(|candidate| async move {
            (
                candidate,
                read_update_stop(path, candidate, deadline, true).await,
            )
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
                let until = Instant::now() + RESUME_WAIT;
                match timeout_at(
                    until,
                    resume_stopped(path, candidate, continuation_brief, until),
                )
                .await
                {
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
    continuation_brief: bool,
    deadline: Instant,
) -> Result<(), Failure> {
    let agent = &candidate.agent;
    // Admission revalidates the exact stopped generation and the Stop proof.
    // The same id also reads a Resume already admitted by the running daemon.
    let args = if continuation_brief {
        json!({(eliot_core::CONTINUE_FROM_STOP_ARG): candidate.stop_id})
    } else {
        // An older daemon recovered after cancellation or rollback only accepts text.
        let body = eliot_core::format_restart_interrupted_turn_note_body(
            &agent.id,
            agent.generation,
            Some(&candidate.turn),
        );
        json!({"text": eliot_core::swarm_note(&body, eliot_core::RESTART_PRINCIPAL)})
    };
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

/// Failure to retain operator evidence cannot hide or stop the decision.
fn persist_health_decision(path: &Path, id: &str, report: &mut Value) -> bool {
    match record_update_health_decision(path, id, report) {
        Ok(()) => false,
        Err(error) => {
            let error = match report["health_decision_error"].as_str() {
                Some(previous) => format!("{previous}. Final decision write failed: {error}"),
                None => error.to_string(),
            };
            report["health_decision_error"] = json!(error);
            true
        }
    }
}

async fn observe_rollback_candidate(
    path: &Path,
    candidate: &DaemonInfo,
) -> (&'static str, Option<String>) {
    match daemon_alive(candidate) {
        Ok(false) => ("exited", None),
        Ok(true) => {
            let admission = if check_same_daemon(path, candidate).is_ok() {
                match timeout(Duration::from_secs(2), status(path)).await {
                    Ok(Ok(observed)) if check_same_daemon(path, candidate).is_ok() => {
                        Some(observed.admission)
                    }
                    _ => None,
                }
            } else {
                None
            };
            match daemon_alive(candidate) {
                Ok(true) => ("alive", admission),
                Ok(false) => ("exited", None),
                Err(_) => ("unconfirmed", None),
            }
        }
        Err(_) => ("unconfirmed", None),
    }
}

async fn retain_candidate(
    path: &Path,
    candidate: &DaemonInfo,
    backup: &StoreBackup<'_>,
    error: &Failure,
    agents: UpdateAgents,
    json_output: bool,
) -> u8 {
    let (process, admission) = observe_rollback_candidate(path, candidate).await;
    let current = process == "alive" && check_same_daemon(path, candidate).is_ok();
    let (interruptions, _) = hold_interrupted(&agents.stopped, "retained for continuation");
    let next = if update_result_decode_failed(error) {
        "install the new CLI, then run swarm status and resume any held interrupted Agents"
    } else if current {
        "run swarm status with the candidate CLI and resolve the reported startup issue"
    } else {
        "verify the current daemon identity and restart the candidate on the retained Store if it has exited"
    };
    let mut report = json!({
        "state": if current { "candidate_current" } else { "candidate_unconfirmed" },
        "binary": backup.binary, "sha256": backup.sha256,
        "restart_id": backup.restart_id,
        "pid": current.then_some(candidate.pid),
        "candidate_pid": candidate.pid,
        "candidate_state": process,
        "candidate_admission": admission,
        "update_error": error.message,
        "backup": backup.retained(),
        "startup_health": agents.health,
        "deadline_policy": agents.mode,
        "agents_before": agents.before,
        "interrupted_agents": interruptions,
        "continuation": next,
    });
    persist_health_decision(path, backup.restart_id, &mut report);
    print_update_value(&report, json_output);
    4
}

fn is_previous_release(
    path: &Path,
    old: &DaemonInfo,
    running: &DaemonInfo,
    previous_hash: &str,
) -> bool {
    running != old
        && daemon_alive(running).unwrap_or(false)
        && check_same_daemon(path, running).is_ok()
        && eliot_daemon::operator::running_binary(running)
            .ok()
            .and_then(|binary| eliot_daemon::operator::binary_sha256(&binary).ok())
            .is_some_and(|sha| sha == previous_hash)
}

/// The lock holder may be a just-started previous release: it takes the
/// lock at startup but publishes only after opening the Store. Wait for
/// that publication within the usual startup budget; a freed lock or the
/// deadline hands back to rollback. A record already checked keeps its
/// verdict, so only a new publication re-hashes the running image.
async fn wait_for_previous_release(
    path: &Path,
    old: &DaemonInfo,
    previous_hash: &str,
) -> Option<DaemonInfo> {
    let deadline = Instant::now() + STARTUP_WAIT;
    let mut settled: Option<(DaemonInfo, bool)> = None;
    loop {
        let current = eliot_client::data_dir::daemon_info(path).ok()??;
        let matches = match &settled {
            Some((last, verdict)) if last == &current => *verdict,
            _ => {
                let verdict = is_previous_release(path, old, &current, previous_hash);
                settled = Some((current.clone(), verdict));
                verdict
            }
        };
        if matches {
            return Some(current);
        }
        if lock_offline(path).is_ok() || Instant::now() >= deadline {
            return None;
        }
        #[expect(
            clippy::disallowed_methods,
            reason = "The update command waits for the blocking daemon to publish within the startup budget"
        )]
        sleep(Duration::from_millis(250)).await;
    }
}

/// The backup could not even be locked for verification, so the candidate
/// never started. When the running daemon is still the previous release,
/// the Store is untouched: report the deferral instead of a rollback with
/// an unknown outcome.
async fn report_unverified_backup(
    path: &Path,
    old: &DaemonInfo,
    previous: &PreviousRelease<'_>,
    backup: &StoreBackup<'_>,
    error: eliot_core::Error,
    agents: UpdateAgents,
    json_output: bool,
) -> u8 {
    if error.code == ErrorCode::DaemonAlreadyRunning
        && let Some(running) = wait_for_previous_release(path, old, previous.sha256).await
    {
        // Nothing changed and no Store replacement ran. Drop this attempt's
        // sealed backup and leave the previous release serving.
        let cleanup = discard_update_backup(path, backup.id)
            .err()
            .map(|error| error.to_string());
        let reply = json!({
            "state": "update_deferred",
            "previous_pid": old.pid, "pid": running.pid,
            "message": format!(
                "Update deferred because the rollback backup could not be verified. {}. The previous release (pid {}) still runs and the Store is unchanged; retry the update.",
                error.message, running.pid,
            ),
            "deadline_policy": agents.mode,
            "interrupted_agents": hold_interrupted(&agents.stopped, "update deferred while the previous release runs").0,
            "agents_before": agents.before,
            "backup": backup.retained(), "backup_cleanup_error": cleanup,
            "continuation": "retry swarm daemon update",
        });
        print_update_value(&reply, json_output);
        return 4;
    }
    rollback(
        path,
        previous,
        backup,
        RollbackStore::Current,
        format!(
            "Update deferred because the rollback backup could not be verified. {}",
            error.message
        ),
        agents,
        json_output,
    )
    .await
}

async fn rollback(
    path: &Path,
    previous: &PreviousRelease<'_>,
    backup: &StoreBackup<'_>,
    store: RollbackStore<'_>,
    update_error: String,
    agents_at_update: UpdateAgents,
    json_output: bool,
) -> u8 {
    let mut store_restored = false;
    let mut rollback_evidence = None;
    let published = match store {
        RollbackStore::Published(candidate) => Some(candidate),
        _ => None,
    };
    let retained_candidate = published.map(|candidate| candidate.pid);
    let mut pending = json!({
        "restart_id": backup.restart_id, "state": "rollback_requested",
        "candidate_pid": retained_candidate, "startup_health": agents_at_update.health,
        "backup": backup.retained(), "update_error": update_error,
        "binary": eliot_core::display_path(&previous.binary.to_string_lossy()),
        "sha256": previous.sha256,
        "continuation": "read the current daemon state and retain the Store backup before resolving this rollback",
    });
    let restored = async {
        repair_offline_acl_root(path).await?;
        persist_health_decision(path, backup.restart_id, &mut pending);
        if binary_sha256(previous.binary).map_err(Failure::for_read)? != previous.sha256 {
            return Err(Failure::new(
                4,
                "the previous release binary changed on disk",
            ));
        }
        let live_store = path.join("eliot.db");
        let published_check = if let RollbackStore::Published(current) = store {
            // Keep the published candidate running if the previous release
            // cannot use the current Store. The backup predates admitted writes.
            probe_rollback_release(path, previous.binary, None).await?;
            if binary_sha256(previous.binary).map_err(Failure::for_read)? != previous.sha256 {
                return Err(Failure::new(
                    4,
                    "the previous release binary changed during rollback preflight",
                ));
            }
            // Scan acknowledged history before starting the bounded restart lease.
            diag!("Checking retained journals before preparing rollback");
            let check = RollbackReaderCheck::scan(path, &live_store, previous.readers)
                .map_err(rollback_journal_failure)?;
            retire_failed_candidate(path, current, &check).await?;
            repair_offline_acl_root(path).await?;
            Some(check)
        } else {
            None
        };
        // Do not race a surviving candidate or open a second writer.
        let offline = lock_offline(path).map_err(Failure::for_read)?;
        if let Some(check) = published_check {
            // Backstop if the restart fence did not hold (an expired lease):
            // never start the previous binary on an unreadable tail.
            check.recheck(path, &live_store).map_err(rollback_journal_failure)?;
        }
        if matches!(store, RollbackStore::Unpublished) {
            verify_update_unpublished(path, previous.daemon, &offline)
                .map_err(Failure::for_read)?;
            let backup_check = probe_rollback_release(path, previous.binary, Some(backup.id)).await;
            let restore_needed = if let Err(error) = backup_check {
                // The candidate can reject the backup before touching the original Store.
                // Prove the previous release can still open a copy before restarting it.
                if !previous.plan.schema_conversion()
                    || probe_rollback_release(path, previous.binary, None).await.is_err()
                {
                    return Err(rollback_preflight_failure(
                        ErrorCode::InvalidStore,
                        format!("previous release cannot safely open the retained rollback backup: {}", error.message),
                    ));
                }
                false
            } else {
                true
            };
            #[cfg(target_os = "linux")]
            if previous.container {
                eliot_daemon::verify_container_rollback_release(path, backup.id, previous.sha256)
                    .await
                    .map_err(|error| rollback_preflight_failure(
                        error.code,
                        format!("The container supervisor could not verify the rollback executable: {}", error.message),
                    ))?;
            }
            if binary_sha256(previous.binary).map_err(Failure::for_read)? != previous.sha256 {
                return Err(rollback_preflight_failure(
                    ErrorCode::Conflict, "The previous release binary changed during rollback preflight.",
                ));
            }
            let rollback_store = if restore_needed { backup.path.as_path() } else { &live_store };
            check_rollback_readers(path, rollback_store, previous.readers).map_err(|error| {
                if error.failure_where.as_deref() == Some(ACL_ROLLBACK_UNREADABLE) {
                    rollback_journal_failure(error)
                } else {
                    rollback_preflight_failure(error.code, *error.message)
                }
            })?;
            if restore_needed {
                let evidence = restore_update_backup(
                    path, backup.id, previous.daemon, previous.sha256, &offline,
                )
                .map_err(|error| {
                    Failure::for_read(error.with_where("update.rollback.store_replacement"))
                })?;
                rollback_evidence = Some(eliot_core::display_path(&evidence.to_string_lossy()));
                store_restored = true;
            }
        } else if matches!(store, RollbackStore::Current) {
            previous.readers.check_worktree_acl(&live_store).map_err(rollback_journal_failure)?;
        }
        if let Some(data) = previous.scheduled {
            let since = daemon_now_ms();
            // The rollback handoff carries the update attempt like the
            // upgrade handoff: only a holder-written selection may start
            // while the updater owns the transition. The handoff decision
            // is recorded before the selection, so the selection stays
            // readable without the sealed backup and the previous release
            // boots without the upgrade attempt, exactly as before. Both
            // decisions store the exact selection path.
            let rollback_id = ulid::Ulid::generate().to_string();
            let mut handoff = json!({
                "restart_id": rollback_id, "state": "rollback_held",
                "binary": previous.binary,
                "sha256": previous.sha256,
                "backup": eliot_core::display_path(&backup.path.to_string_lossy()),
            });
            if persist_health_decision(path, &rollback_id, &mut handoff) {
                let error = handoff
                    .get("health_decision_error")
                    .and_then(Value::as_str)
                    .unwrap_or("could not record the rollback handoff decision")
                    .to_owned();
                pending["health_decision_error"] = json!(&error);
                return Err(Failure::new(4, error));
            }
            data.select_supervisor_image(
                previous.binary,
                previous.sha256,
                Some((rollback_id.as_str(), backup.id)),
            )
            .map_err(Failure::for_mutation)?;
            drop(offline);
            let last = published.unwrap_or(previous.daemon);
            let info =
                super::operator::wait_for_supervised_daemon(path, None, last, false, since).await?;
            verify_running_release(path, &info, previous.sha256)?;
            let mut decision = json!({
                "restart_id": rollback_id, "state": "rolled_back",
                "binary": previous.binary,
                "sha256": previous.sha256,
                "backup": eliot_core::display_path(&backup.path.to_string_lossy()),
                "pid": info.pid,
            });
            if persist_health_decision(path, &rollback_id, &mut decision)
                && let Some(error) = decision.get("health_decision_error")
            {
                pending["health_decision_error"] = error.clone();
            }
            return Ok(info.pid);
        }
        drop(offline);
        #[cfg(target_os = "linux")]
        if previous.container {
            let since = eliot_client::startup::daemon_now_ms();
            let verified_hash = matches!(store, RollbackStore::Unpublished).then_some(previous.sha256);
            let pid = eliot_daemon::rollback_container_update(path, backup.id, verified_hash)
                .await
                .map_err(Failure::for_read)?;
            let old = published.unwrap_or(previous.daemon);
            return super::operator::wait_for_supervised_daemon(path, Some(pid), old, false, since)
                .await
                .map(|info| info.pid);
        }
        start_owned(path, previous.binary, previous.working_directory).await
    }
    .await;
    let (candidate_state, candidate_admission) = match (published, &restored) {
        (Some(candidate), Err(_)) => observe_rollback_candidate(path, candidate).await,
        // A successful restore already retired the candidate and waited for its exit.
        (Some(_), Ok(_)) => ("exited", None),
        (None, _) => ("unpublished", None),
    };
    let restore_location = restored.as_ref().err().and_then(|error| {
        error
            .wire
            .as_ref()
            .and_then(|error| error.failure_where.as_deref())
    });
    let restore_pending = restore_location == Some("update.rollback.store_replacement");
    let rollback_preflight_failed = restore_location == Some("update.rollback.preflight");
    let journal_unreadable = restore_location == Some("update.rollback.journal_unreadable");
    let acl_unreadable = restore_location == Some(ACL_ROLLBACK_UNREADABLE);
    let (state, pid, rollback_error) = match restored {
        Ok(pid) => ("rolled_back", Some(pid), None),
        Err(error) => (
            if restore_pending || rollback_preflight_failed {
                "recovery_required"
            } else if candidate_state == "alive" || error.code.as_deref() == Some("rollback_held") {
                "rollback_held"
            } else {
                "rollback_failed"
            },
            None,
            Some(error.message),
        ),
    };
    let cleanup = if pid.is_some() && !store_restored {
        match archive_verified_update_backup(path, backup.id) {
            Ok(Some(evidence)) => {
                rollback_evidence = Some(eliot_core::display_path(&evidence.to_string_lossy()));
                discard_update_backup(path, backup.id)
                    .err()
                    .map(|error| error.to_string())
            }
            Ok(None) => None,
            Err(error) => Some(error.to_string()),
        }
    } else {
        None
    };
    let (interruptions, _) = if pid.is_some() {
        Box::pin(resume_interrupted(
            path,
            &agents_at_update.stopped,
            previous.store_schema,
        ))
        .await
    } else {
        hold_interrupted(&agents_at_update.stopped, "rollback unavailable")
    };
    let mut reply = json!({
        "state": state, "restart_id": backup.restart_id, "previous_pid": previous.daemon.pid, "pid": pid, "update_error": update_error,
        "rollback_error": rollback_error, "binary": eliot_core::display_path(&previous.binary.to_string_lossy()),
        "sha256": previous.sha256, "agents_before": agents_at_update.before,
        "deadline_policy": agents_at_update.mode, "interrupted_agents": interruptions,
        "startup_health": agents_at_update.health,
        "store_restored": store_restored, "backup": backup.retained(), "backup_cleanup_error": cleanup,
        "rollback_evidence": rollback_evidence,
        "candidate_pid": retained_candidate.filter(|_| pid.is_none()),
        "candidate_state": candidate_state, "candidate_admission": candidate_admission,
        "health_decision_error": pending["health_decision_error"],
        "agents_after": if pid.is_some() { observe_agents(path, &agents_at_update.before).await } else { Value::Null },
        "continuation": if restore_pending {
            "preserve the restore evidence and restart the previously verified release to reconcile a pending Store replacement"
        } else if rollback_preflight_failed {
            "preserve the retained Store backup and inspect the previous release preflight failure"
        } else if journal_unreadable {
            "the previous release cannot read the candidate's control journal; the candidate keeps the Store (start it again if it has exited)"
        } else if acl_unreadable {
            "use the release that wrote the ACL journal to recover the worktree, then retry rollback"
        } else if state == "rollback_held" {
            "unconfirmed candidate is held for settlement"
        } else if retained_candidate.is_some() && pid.is_none() {
            "run swarm daemon update with a healthy release that supports the current Store schema"
        } else { "boot recovery applies the configured on_restart policy" },
    });
    // The published candidate retains the Store even if it exited during
    // health checks. Only a successful rollback replaces its identity.
    if previous.scheduled.is_some() && retained_candidate.is_some() && pid.is_none() {
        reply["binary"] = json!(backup.binary);
        reply["sha256"] = json!(backup.sha256);
    }
    persist_health_decision(path, backup.restart_id, &mut reply);
    print_update_value(&reply, json_output);
    if pid.is_some() { 1 } else { 4 }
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
    let artifact_metadata = match std::fs::symlink_metadata(&artifact) {
        Ok(metadata) if metadata.file_type().is_file() => Some(metadata),
        Ok(metadata) if metadata.file_type().is_symlink() => {
            // This unlinks the leaf itself within the pinned directory.
            std::fs::remove_file(&artifact).map_err(|error| {
                Failure::new(
                    4,
                    format!(
                        "remove invalid staged image link {}: {error}",
                        artifact.display()
                    ),
                )
            })?;
            None
        }
        Ok(_) => {
            return Err(Failure::new(
                2,
                "versioned release image path is not a regular file",
            ));
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
        Err(error) => {
            return Err(Failure::new(
                2,
                format!("inspect versioned release image path: {error}"),
            ));
        }
    };
    let mut needs_stage = artifact_metadata.is_none();
    if artifact_metadata.is_some() {
        eliot_daemon::operator::validate_update_image(&artifact).map_err(Failure::for_read)?;
        let staged_digest = binary_sha256(&artifact).map_err(Failure::for_read)?;
        if staged_digest != digest {
            directory.remove_image(&artifact, None).map_err(|error| {
                Failure::new(
                    4,
                    format!(
                        "invalid staged release image is retained at {}: {error}",
                        artifact.display()
                    ),
                )
            })?;
            needs_stage = true;
        }
    }
    let mut created_by_attempt = false;
    let staged = (|| {
        if needs_stage {
            let mut input = std::fs::File::open(source)
                .map_err(|error| Failure::new(2, format!("open selected release: {error}")))?;
            let mut output = std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&artifact)
                .map_err(|error| {
                    if error.kind() == std::io::ErrorKind::AlreadyExists {
                        Failure::new(2, "versioned release image appeared while staging")
                    } else {
                        Failure::new(2, format!("create versioned release image: {error}"))
                    }
                })?;
            created_by_attempt = true;
            std::io::copy(&mut input, &mut output)
                .and_then(|_| output.sync_all())
                .map_err(|error| {
                    Failure::new(2, format!("stage versioned release image: {error}"))
                })?;
        }
        eliot_daemon::operator::validate_update_image(&artifact).map_err(Failure::for_read)?;
        let staged_digest = binary_sha256(&artifact).map_err(Failure::for_read)?;
        if staged_digest != digest {
            return Err(Failure::new(
                2,
                "versioned release image bytes do not match the selected release",
            ));
        }
        let mut permissions = std::fs::metadata(source)
            .map_err(|error| Failure::new(2, format!("inspect selected release: {error}")))?
            .permissions();
        permissions.set_readonly(true);
        std::fs::set_permissions(&artifact, permissions).map_err(|error| {
            Failure::new(2, format!("protect versioned release image: {error}"))
        })?;
        Ok((artifact.clone(), staged_digest))
    })();
    if created_by_attempt {
        match staged {
            Err(mut failure) => {
                if let Err(error) = directory.remove_image(&artifact, None) {
                    failure.exit_code = 4;
                    failure.message = format!(
                        "{}; incomplete release image cleanup failed for {}: {error}",
                        failure.message,
                        artifact.display()
                    );
                }
                Err(failure)
            }
            result => result,
        }
    } else {
        staged
    }
}

/// Keep a Windows handle open from before preflight through candidate health
/// validation. Allowing readers lets the image loader run; denying write/delete
/// prevents replacement of the verified path while the update is in flight.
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
    #[serde(default)]
    backup_update: bool,
    #[serde(default)]
    store_replacement_protocol: u8,
    #[serde(default)]
    control_reader_version: u8,
    #[serde(default)]
    worktree_acl_journal_bytes: Option<u32>,
    #[serde(default)]
    update_readiness_v1: bool,
    supervisor_restart_exit: Option<u8>,
    #[cfg(target_os = "linux")]
    #[serde(default)]
    container_runtime_protocol: u8,
}

fn rollback_preflight_failure(code: ErrorCode, message: impl Into<String>) -> Failure {
    Failure::for_read(eliot_core::Error::new(code, message).with_where("update.rollback.preflight"))
}

fn rollback_journal_failure(error: eliot_core::Error) -> Failure {
    let location = if error.failure_where.as_deref() == Some(ACL_ROLLBACK_UNREADABLE) {
        ACL_ROLLBACK_UNREADABLE
    } else {
        "update.rollback.journal_unreadable"
    };
    Failure::from_core(error.with_where(location), false)
}

// Only recovery needs to run an older executable's writable migration probe.
// Its input must be disposable, even when the source is a sealed backup.
async fn probe_rollback_release(
    root: &Path,
    binary: &Path,
    rollback_backup: Option<&str>,
) -> Result<(), Failure> {
    let id = mutation_id(None)?;
    let snapshot_root = root.to_owned();
    let snapshot_id = id.clone();
    let rollback_backup = rollback_backup.map(str::to_owned);
    let snapshot = tokio::task::spawn_blocking(move || match rollback_backup {
        Some(backup) => copy_rollback_store_for_update_check(&snapshot_root, &backup, &snapshot_id),
        None => copy_store_for_update_check(&snapshot_root, &snapshot_id),
    })
    .await
    .map_err(|error| Failure::new(4, format!("Store copy worker failed: {error}")))?
    .map_err(Failure::for_read)?;
    let checked = run_store_check(binary, &snapshot).await;
    match (checked, discard_update_backup(root, &id)) {
        (Ok(()), Ok(())) => Ok(()),
        (Err(error), Ok(())) => Err(error),
        (result, Err(cleanup)) => Err(Failure::new(
            4,
            format!(
                "{} temporary Store copy cleanup failed: {cleanup}",
                result
                    .err()
                    .map_or_else(String::new, |error| format!("{};", error.message)),
            ),
        )),
    }
}

async fn run_store_check(binary: &Path, snapshot: &Path) -> Result<(), Failure> {
    let mut child = release_command(binary)
        .arg("--operator-check-store")
        .arg(snapshot)
        .stdout(Stdio::null())
        .spawn()
        .map_err(|error| {
            Failure::new(2, format!("start candidate Store migration check: {error}"))
        })?;
    match timeout(Duration::from_secs(120), child.wait()).await {
        Ok(Ok(status)) if status.success() => Ok(()),
        Ok(Ok(status)) => Err(Failure::new(
            2,
            format!("candidate Store migration or readback failed ({status})"),
        )),
        Ok(Err(error)) => Err(Failure::new(
            2,
            format!("wait for candidate Store migration check: {error}"),
        )),
        Err(_) => {
            child.kill().await.map_err(|error| {
                Failure::new(
                    4,
                    format!("candidate Store check timed out and could not be stopped: {error}"),
                )
            })?;
            Err(Failure::new(
                5,
                "candidate Store migration check exceeded 120 seconds",
            ))
        }
    }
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
    let output = timeout(Duration::from_secs(5), command.output())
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

pub(super) fn read_health_decision(
    path: &Path,
    restart_id: &str,
    json_output: bool,
) -> Result<u8, Failure> {
    let decision = eliot_daemon::operator::read_update_health_decision(path, restart_id)
        .map_err(Failure::for_read)?;
    print_update_value(&decision, json_output);
    Ok(0)
}
