//! Daemon lifecycle and serving commands: daemon, status, mcp.

use super::args::{DaemonAction, DaemonArgs, MaintenanceArgs, MaintenanceCommand, McpArgs};
use super::support::{Failure, mutate_and_print, mutation_id, print_value, response_exit_code};
use crate::mcp;
use eliot_client::startup::{STARTUP_WAIT, daemon_now_ms};
use eliot_core::ErrorCode;
use eliot_core::api::{
    AutomaticCleanupPolicy, DaemonShutdownRequest, DaemonShutdownResponse, DaemonStatusRequest,
    DaemonStatusResponse, MaintenanceRunRequest, ProviderHoldsRequest, ShutdownMode, StatusBlocker,
};
use eliot_core::{ProviderHold, ProviderHoldState};
use serde_json::Value;
use serde_json::json;
use std::path::{Path, PathBuf};
use tokio::time::Instant;

pub(crate) async fn run_daemon(
    args: DaemonArgs,
    data_dir: PathBuf,
    json_output: bool,
    id: Option<String>,
) -> Result<u8, Failure> {
    if args.interrupt_on_deadline {
        let Some(DaemonAction::Update {
            release: Some(release),
            wait_seconds,
            ..
        }) = args.action
        else {
            return Err(Failure::new(
                2,
                "--interrupt-on-deadline requires daemon update",
            ));
        };
        if args.foreground || id.is_some() {
            return Err(Failure::new(
                2,
                "--foreground and --id are invalid with daemon update",
            ));
        }
        return super::update::run_interrupting(release, data_dir, wait_seconds, json_output).await;
    }
    let foreground = args.foreground;
    if matches!(
        &args.action,
        Some(DaemonAction::Install { .. } | DaemonAction::Uninstall { .. })
    ) && eliot_client::inherited_non_owner_context()
    {
        return Err(Failure::for_mutation(eliot_core::Error::new(
            ErrorCode::NotAllowed,
            "daemon autostart requires an Owner CLI outside an Agent session",
        )));
    }
    if foreground && args.action.is_some() {
        return Err(Failure::new(
            2,
            "--foreground is only valid when starting the daemon",
        ));
    }
    #[cfg(windows)]
    if matches!(
        args.action,
        Some(DaemonAction::Install { dry_run: false } | DaemonAction::Uninstall { dry_run: false })
    ) {
        // A packaged shell can see its own private HKCU writes, but Explorer cannot.
        eliot_client::platform::windows::account_local_app_data()
            .and_then(|path| eliot_client::data_dir::refuse_unverified_write(&path))
            .map_err(|error| {
                Failure::for_mutation(error.with_message(
                    "Cannot verify that Explorer will see the logon change. Run this command from an ordinary terminal outside a packaged app.",
                ))
            })?;
    }
    if args.action.is_none()
        && !eliot_client::client_is_owner(&data_dir).map_err(Failure::for_read)?
    {
        return Err(Failure::for_read(eliot_core::Error::new(
            ErrorCode::NotAllowed,
            "daemon startup requires the local Owner",
        )));
    }
    match args.action {
        Some(DaemonAction::Update {
            health_decision: Some(restart_id),
            ..
        }) => {
            if id.is_some() {
                return Err(Failure::new(2, "--id is invalid with --health-decision"));
            }
            super::update::read_health_decision(&data_dir, &restart_id, json_output)
        }

        Some(DaemonAction::Update {
            cancel: Some(restart_id),
            ..
        }) => {
            Box::pin(super::update::cancel(
                &data_dir,
                restart_id,
                id,
                json_output,
            ))
            .await
        }
        Some(DaemonAction::Update {
            release: Some(release),
            wait_seconds,
            ..
        }) => {
            if id.is_some() {
                return Err(Failure::new(2, "--id is not valid with daemon update"));
            }
            super::update::run(release, data_dir, wait_seconds, json_output).await
        }
        Some(DaemonAction::Update { .. }) => Err(Failure::new(
            2,
            "daemon update requires a release, --cancel or --health-decision",
        )),
        Some(DaemonAction::Stop(args)) => {
            if args.drain == args.force {
                return Err(Failure::new(
                    2,
                    "daemon stop requires exactly one of --drain or --force",
                ));
            }
            let mode = if args.drain {
                ShutdownMode::Drain
            } else {
                ShutdownMode::Force
            };
            let request = DaemonShutdownRequest::new(mutation_id(id)?, mode);
            let result = shutdown_daemon(&data_dir, &request).await?;
            let value = serde_json::to_value(&result)
                .map_err(|_| Failure::new(4, "daemon.shutdown response is invalid"))?;
            print_value(&value, json_output);
            Ok(response_exit_code(result.state))
        }
        Some(DaemonAction::Install { dry_run }) => {
            if foreground {
                return Err(Failure::new(
                    2,
                    "--foreground is only valid when starting the daemon",
                ));
            }
            super::autostart::install(&data_dir, json_output, dry_run).await
        }
        Some(DaemonAction::Uninstall { dry_run }) => {
            if foreground {
                return Err(Failure::new(
                    2,
                    "--foreground is only valid when starting the daemon",
                ));
            }
            super::autostart::uninstall(&data_dir, json_output, dry_run).await
        }
        #[cfg(any(windows, target_os = "linux"))]
        Some(DaemonAction::RunScheduledDaemon) => {
            super::autostart::run_scheduled_daemon(
                &data_dir,
                #[cfg(windows)]
                args.desktop,
            )
            .await
        }
        #[cfg(target_os = "linux")]
        None if args.container_supervisor => {
            let bridge = mcp::AgentMcpBridge::bind(data_dir.clone())
                .await
                .map_err(Failure::new_from_message)?;
            let url = bridge.url();
            tokio::select! {
                result = eliot_daemon::run_container_supervisor(data_dir, url) => {
                    result.map_err(Failure::for_read)?;
                }
                result = bridge.serve() => {
                    result.map_err(Failure::new_from_message)?;
                }
            }
            Ok(0)
        }
        None if foreground => {
            let bridge_root = data_dir.clone();
            let bridge = async move {
                #[cfg(target_os = "linux")]
                if let Some(port) = std::env::var("ELIOT_CONTAINER_MCP_URL")
                    .ok()
                    .and_then(|url| {
                        url.strip_prefix("http://127.0.0.1:")?
                            .strip_suffix("/mcp")?
                            .parse()
                            .ok()
                    })
                {
                    return Ok((port, None));
                }
                let bridge = mcp::AgentMcpBridge::bind(bridge_root)
                    .await
                    .map_err(|message| eliot_core::Error::new(ErrorCode::Unavailable, message))?;
                Ok((bridge.port(), Some(tokio::spawn(bridge.serve()))))
            };
            use eliot_daemon::crash::RestartManager;
            let daemon = eliot_daemon::run_with_agent_mcp(
                data_dir,
                args.upgrade_attempt.as_deref(),
                bridge,
                #[cfg(windows)]
                (args.desktop, |path, set| {
                    Box::pin(super::autostart::windows::startup(path, set))
                }),
            );
            daemon
                .await
                .map(|restart| {
                    if !restart {
                        return 0;
                    }
                    // Shutdown is complete. On Windows, dropping Tokio would wait
                    // for stderr EOF from the very Runtime we leave running.
                    #[cfg(windows)]
                    std::process::exit(RestartManager::RESTART.into());
                    #[cfg(not(windows))]
                    RestartManager::RESTART
                })
                .map_err(|error| {
                    let exit = match (error.failure_where.as_deref(), &error.code) {
                        (
                            Some(eliot_client::startup::CONFIG_STARTUP_LOCATION),
                            ErrorCode::ProfileError | ErrorCode::Invalid | ErrorCode::Unsupported,
                        ) => RestartManager::CONFIGURATION,
                        (Some("daemon.startup.store_schema"), _) => RestartManager::STORE_SCHEMA,
                        (_, ErrorCode::ProcessNestedJob) => RestartManager::NESTED_JOB,
                        _ => return Failure::for_read(error),
                    };
                    Failure {
                        exit_code: exit,
                        ..Failure::for_read(error)
                    }
                })
        }
        None => {
            let exit_code = start_daemon(&data_dir, json_output).await?;
            Ok(exit_code)
        }
    }
}

pub(crate) async fn run_mcp(
    McpArgs {
        http,
        require_agent,
        require_attempt,
        port,
        managed_child,
    }: McpArgs,
    data_dir: PathBuf,
    json_output: bool,
) -> Result<u8, Failure> {
    if (require_agent || require_attempt) && http {
        return Err(Failure::new(
            2,
            "--require-agent and --require-attempt are only valid with MCP stdio",
        ));
    }
    if require_agent && require_attempt {
        return Err(Failure::new(
            2,
            "--require-agent and --require-attempt are mutually exclusive",
        ));
    }
    if json_output {
        return Err(Failure::new(
            2,
            "--json is not valid with mcp; stdout carries protocol/ready output only",
        ));
    }
    if !http {
        if port != 0 || managed_child {
            return Err(Failure::new(2, "--port and --managed-child require --http"));
        }
        mcp::run_stdio(data_dir, require_agent, require_attempt)
            .await
            .map_err(Failure::new_from_message)?;
        return Ok(0);
    }
    if !managed_child {
        return Err(Failure::new(
            2,
            "HTTP MCP is started by the cloud_mcp supervisor",
        ));
    }
    mcp::run_http(data_dir, port, managed_child)
        .await
        .map_err(Failure::new_from_message)?;
    Ok(0)
}

pub(crate) async fn run_maintenance(
    MaintenanceArgs { command }: MaintenanceArgs,
    data_dir: PathBuf,
    json_output: bool,
) -> Result<u8, Failure> {
    match command {
        MaintenanceCommand::Compact => super::store::run_store(
            super::args::StoreArgs {
                command: super::args::StoreCommand::Compact,
            },
            data_dir,
            json_output,
        ),
        MaintenanceCommand::Run => {
            mutate_and_print!(&data_dir, json_output, MaintenanceRunRequest::default())
        }
    }
}

pub(crate) async fn run_status(data_dir: PathBuf, json_output: bool) -> Result<u8, Failure> {
    let params = DaemonStatusRequest {
        disk_usage_freshness: true,
        rpc_latency: true,
        ..Default::default()
    };
    params.validate().map_err(Failure::for_read)?;
    #[cfg(windows)]
    let acl_repair_was_pending = eliot_client::DataDir::open_existing(&data_dir)
        .is_err_and(|error| eliot_client::startup::repairable_data_dir_acl(&error));
    let status = crate::cli::support::call_typed(&data_dir, "daemon.status", &params).await;
    let response: DaemonStatusResponse = match status {
        Err(error)
            if error.code == ErrorCode::Invalid
                && error
                    .details
                    .as_ref()
                    .is_some_and(|details| details.field == "params.<unknown-field>") =>
        {
            crate::cli::support::call_typed(
                &data_dir,
                "daemon.status",
                &DaemonStatusRequest::default(),
            )
            .await
        }
        Err(error)
            if error.code == ErrorCode::Unavailable
                || (error.code == ErrorCode::PlatformIo
                    && error.failure_where.as_deref() == Some("client.rpc.before_send")) =>
        {
            print_offline_restart_failures(&data_dir, json_output)?;
            Err(error)
        }
        result => result,
    }
    .map_err(Failure::for_read)?;
    params
        .validate_response(&response)
        .map_err(Failure::invalid_response)?;
    let hold_request = ProviderHoldsRequest::default();
    let hold_page = super::support::read_checked(&data_dir, &hold_request).await?;
    let more_holds = hold_page
        .next
        .as_deref()
        .filter(|_| hold_page.holds.len() == hold_request.effective_limit());
    let status_time_ms = status_now_ms();
    #[cfg(windows)]
    if acl_repair_was_pending {
        diag!("data directory ACL repaired");
    }
    let build_line = response.build_identity.as_ref().map(|identity| {
        format!(
            "Build identity | version={} | executable_directory={} | git_sha={} | executable_sha256={}",
            identity.version,
            identity.executable_directory.as_deref().unwrap_or("unavailable"),
            identity.git_sha.as_deref().unwrap_or("unavailable"),
            identity.executable_sha256.as_deref().unwrap_or("unavailable"),
        )
    });
    let cleanup_line = response.automatic_cleanup.as_ref().map(|cleanup| {
        let policy = if let Some(code) = &cleanup.config_error {
            format!("unavailable ({code})")
        } else {
            match cleanup.policy {
                AutomaticCleanupPolicy::Disabled => "disabled".to_owned(),
                AutomaticCleanupPolicy::PlanOnly => "plan-only".to_owned(),
                AutomaticCleanupPolicy::Enabled if cleanup.startup_plan_only_pending => format!(
                    "enabled after {} (initial plan-only sweep pending)",
                    cleanup.after.as_deref().unwrap_or("the configured window")
                ),
                AutomaticCleanupPolicy::Enabled => format!(
                    "enabled after {}",
                    cleanup.after.as_deref().unwrap_or("the configured window")
                ),
            }
        };
        match &cleanup.last_sweep {
            Some(sweep) => match &sweep.error_code {
                Some(code) => format!("Automatic cleanup {policy} | last sweep failed ({code})"),
                None => format!(
                    "Automatic cleanup {policy} | last sweep would remove {}, kept {}, removed {}, unknown {}{}",
                    sweep.would_remove,
                    sweep.kept,
                    sweep.removed,
                    sweep.unknown,
                    if sweep.plan_only { " (plan-only)" } else { "" },
                ),
            },
            None => format!("Automatic cleanup {policy}"),
        }
    });
    if json_output {
        let mut value = serde_json::to_value(&response)
            .map_err(|_| Failure::new(4, "daemon.status response is invalid"))?;
        value["data_dir"] = Value::String(data_dir.to_string_lossy().into_owned());
        value["provider_holds"] = provider_hold_values(&hold_page.holds, status_time_ms)?;
        value["provider_holds_next"] = json!(more_holds);
        print_value(&value, true);
    } else {
        print_status_summary(&response, &data_dir);
        if let Some(latency) = &response.rpc_latency {
            print_store_latency(latency);
        }
        print_provider_holds(&hold_page.holds, status_time_ms);
        if let Some(after) = more_holds {
            outln!(
                "More provider holds may be available with swarm provider holds --after {after}"
            );
        }
        if let Some(line) = build_line {
            outln!("{line}");
        }
        if let Some(line) = cleanup_line {
            outln!("{line}");
        }
        if let Some(sweep) = response
            .automatic_cleanup
            .as_ref()
            .and_then(|view| view.last_sweep.as_ref())
        {
            for (class, bytes) in &sweep.bytes_by_class {
                outln!(
                    "  {class} | planned {} bytes, would remove {} bytes, removed {} bytes, kept {} bytes, {} unmeasured",
                    bytes.planned,
                    bytes.would_remove,
                    bytes.removed,
                    bytes.kept,
                    bytes.unmeasured,
                );
            }
        }
        print_disk_report(&response);
    }
    Ok(0)
}

fn print_store_latency(latency: &eliot_core::api::RpcLatencyReport) {
    if !latency.store_admission.is_empty() {
        outln!("Store admission p99 (µs, since startup)");
        for row in &latency.store_admission {
            outln!(
                "  {}  n={}  writer wait {}  ingress to commit {}",
                row.method,
                row.admission_writer_wait_us.count,
                row.admission_writer_wait_us.p99,
                row.ingress_to_commit_us.p99,
            );
        }
    }
    if !latency.store_writer_holds.is_empty() {
        outln!("Longest Store writer holds (µs, since startup)");
        for row in latency
            .store_writer_holds
            .iter()
            .take(eliot_core::api::RPC_LATENCY_SLOW_CALLS)
        {
            outln!(
                "  {}  n={}  p99 {}  max {}  {}",
                row.method,
                row.hold_us.count,
                row.hold_us.p99,
                row.max_us,
                row.site,
            );
        }
    }
}

fn print_offline_restart_failures(data_dir: &Path, json_output: bool) -> Result<(), Failure> {
    let Ok(data) = eliot_client::DataDir::open_existing(data_dir) else {
        return Ok(());
    };
    // A daemon killed before shutdown can leave its metadata and socket behind.
    // Confirm the recorded process has exited before presenting offline evidence.
    let daemon_down = match data.read_daemon_info() {
        Ok(None) => true,
        Ok(Some(info)) => eliot_client::daemon_alive(&info).is_ok_and(|alive| !alive),
        Err(_) => false,
    };
    if !daemon_down {
        return Ok(());
    }
    let failures = eliot_daemon::crash::restart_failures(data.path()).map_err(Failure::for_read)?;
    if failures.is_empty() {
        return Ok(());
    }
    if json_output {
        let evidence = failures
            .iter()
            .map(|failure| {
                json!({
                    "id": failure.id,
                    "manager": failure.manager,
                    "occurred_at": failure.occurred_at,
                    "reason": failure.reason(),
                    "recovery_action": failure.manager.recovery_action(),
                })
            })
            .collect::<Vec<_>>();
        print_value(
            &json!({"state": "unavailable", "restart_failures": evidence}),
            true,
        );
    } else {
        outln!("Daemon: unavailable");
        for failure in failures {
            outln!("{} ({})", failure.reason(), failure.id);
            outln!("{}", failure.manager.recovery_action());
        }
    }
    Ok(())
}

fn provider_hold_values(holds: &[ProviderHold], now_ms: i64) -> Result<Value, Failure> {
    let mut values = serde_json::to_value(holds)
        .map_err(|_| Failure::new(4, "provider.holds response is invalid"))?;
    let Some(rows) = values.as_array_mut() else {
        return Err(Failure::new(4, "provider.holds response is invalid"));
    };
    for (row, hold) in rows.iter_mut().zip(holds) {
        if eliot_core::is_unattributed_provider_hold(&hold.scope) {
            row["owner_clear_reason"] = json!(eliot_core::UNATTRIBUTED_PROVIDER_HOLD_REASON);
        }
        row["age_ms"] = if hold.held_since > 0 {
            json!(now_ms.saturating_sub(hold.held_since).max(0))
        } else {
            Value::Null
        };
    }
    Ok(values)
}

fn print_provider_holds(holds: &[ProviderHold], now_ms: i64) {
    if holds.is_empty() {
        outln!("Provider holds: none");
        return;
    }
    outln!("Provider holds ({}):", holds.len());
    for hold in holds {
        let age = if hold.held_since > 0 {
            let age_ms = now_ms.saturating_sub(hold.held_since).max(0);
            let age_ms = u64::try_from(age_ms).unwrap_or(u64::MAX);
            eliot_core::elapsed_milliseconds_words(age_ms)
        } else {
            "unknown".to_owned()
        };
        let source = hold.source.as_ref().map_or_else(
            || "source unknown".to_owned(),
            |source| {
                let mut label = format!("source {}", source.harness);
                if let Some(status) = source.http_status {
                    label.push_str(&format!(" HTTP {status}"));
                }
                if let Some(code) = &source.code {
                    label.push_str(&format!(" ({code})"));
                }
                label
            },
        );
        outln!(
            "  {} · {} {} · held {} · {} · {}",
            hold.scope,
            hold.kind.as_str(),
            hold.state.as_str(),
            age,
            source,
            provider_hold_schedule(hold, now_ms),
        );
    }
}

fn provider_hold_schedule(hold: &ProviderHold, now_ms: i64) -> String {
    if eliot_core::is_unattributed_provider_hold(&hold.scope) {
        return format!(
            "needs Owner clear ({})",
            eliot_core::UNATTRIBUTED_PROVIDER_HOLD_REASON
        );
    }
    match (hold.state, hold.retry_after) {
        (ProviderHoldState::Probing, Some(at)) => {
            return format!("probe settling · reset {}", provider_timestamp(at));
        }
        (ProviderHoldState::Probing, None) => return "probe settling".to_owned(),
        (ProviderHoldState::Held, _) => {}
    }
    let (action, at) = match (hold.retry_after, hold.next_probe_at) {
        (Some(at), _) => ("reset", Some(at)),
        (None, Some(at)) => ("probe", Some(at)),
        (None, None) => ("retry/probe", None),
    };
    let Some(at) = at else {
        return "no retry/probe scheduled".to_owned();
    };
    let timestamp = provider_timestamp(at);
    if at <= now_ms {
        format!("{action} due since {timestamp}")
    } else {
        format!("next {action} {timestamp}")
    }
}

pub(super) fn provider_timestamp(millis: i64) -> String {
    super::support::utc_datetime(millis).map_or_else(
        || format!("{millis} ms since Unix epoch"),
        |time| format!("{time:.3}Z"),
    )
}

fn status_now_ms() -> i64 {
    i64::try_from(daemon_now_ms()).unwrap_or(i64::MAX)
}

fn print_status_summary(response: &DaemonStatusResponse, data_dir: &Path) {
    outln!(
        "Daemon: {} · admission {}",
        response.state,
        response.admission
    );
    if let Some(boot) = &response.boot_recovery
        && (!boot.complete || boot.summary.refused > 0 || boot.summary.unknown > 0)
    {
        let custody = &boot.custody;
        outln!(
            "Boot custody | {} pending · {} closed · {} retained",
            custody.pending,
            custody.closed,
            custody.retained
        );
        for row in &custody.generations {
            outln!(
                "  {} generation {} · {:?}",
                row.agent,
                row.generation,
                row.state
            );
        }
        for row in &boot.attempts {
            outln!(
                "  {} generation {} · start {}",
                row.subject.agent,
                row.subject.generation,
                if row.pending {
                    "Pending".to_owned()
                } else {
                    format!("{:?}", row.state)
                }
            );
        }
    }
    outln!(
        "Agents: {} · owned plugins: {} · observers: {} · discovery readers: {}",
        response.agents,
        response.owned_plugins,
        response.observer_readers,
        response.discovery_readers
    );
    outln!(
        "Store writes: {}",
        if response.store_write_faulted {
            "faulted"
        } else {
            "healthy"
        }
    );
    for check in &response.harness_checks {
        outln!(
            "{} {} self-check: {}",
            check.harness,
            check.version,
            check.outcome.as_str().replace('_', " "),
        );
    }
    for worker in &response.automation_tasks {
        if worker.registration_missing || worker.restart_count > 0 || worker.failure_code.is_some()
        {
            let mut line = format!(
                "Worker {} | {:?} | restarts: {}",
                worker.name, worker.health, worker.restart_count
            );
            if worker.registration_missing {
                line.push_str(" | registration missing");
            }
            if let Some(cause) = worker
                .last_failure
                .as_deref()
                .or(worker.failure_code.as_deref())
            {
                line.push_str(" | last failure: ");
                line.push_str(cause);
            }
            outln!("{line}");
        }
    }
    if let Some(retention) = &response.retention {
        if let Some(error) = &retention.config_error {
            outln!("Store retention unavailable ({error})");
        } else if retention.unbounded {
            outln!("Store retention off");
        } else {
            let window = |value: Option<i64>, unit: &str| {
                value.map_or_else(|| "off".to_owned(), |value| format!("{value}{unit}"))
            };
            let events = retention.events_days.map_or_else(
                || window(retention.events_seconds, "s"),
                |days| window(Some(days), "d"),
            );
            outln!(
                "Store retention | events {events} | child processes {} | commands {} | mail {}",
                window(retention.processes_seconds, "s"),
                window(retention.commands_days, "d"),
                window(retention.mail_days, "d"),
            );
        }
    }
    // The unsettled count is a bounded snapshot page length, not an exact
    // total: mark it as a lower bound while the RPC reports truncation.
    let unsettled = if response.unsettled_commands_truncated {
        format!("{}+", response.unsettled_commands_count)
    } else {
        response.unsettled_commands_count.to_string()
    };
    let queued = response.queued_commands_count.map_or_else(
        || "queued count unavailable".to_owned(),
        |count| format!("{count} queued"),
    );
    outln!(
        "Commands: {queued} · {} unknown (daemon-tracked) · {} unsettled (incl. queued)",
        response.unknown_commands_count,
        unsettled
    );
    let liveness = &response.liveness;
    outln!(
        "Liveness: {} moving (incl. queued/idle/scheduled) · {} flagged for owner · {} stuck · {} long",
        liveness.moving,
        liveness.asked,
        liveness.stuck,
        liveness.long
    );
    if let Some(health) = &response.health {
        outln!(
            "Health: {} Tasks without progress",
            health.tasks_without_progress
        );
    }
    if response.unreadable_task_waits.is_empty() {
        outln!("Unreadable Task waits: none");
    } else {
        outln!(
            "Unreadable Task waits: {}",
            response.unreadable_task_waits.len()
        );
        for wait in &response.unreadable_task_waits {
            outln!(
                "  Task {}: {} | {}",
                wait.task_id,
                wait.reason,
                wait.next_step
            );
        }
    }
    match response.command_without_dispatcher.as_ref() {
        Some(status) => {
            let oldest = status
                .oldest_id
                .as_deref()
                .zip(status.oldest_age_ms)
                .map(|(id, age_ms)| {
                    format!("oldest {id} ({})", super::reads::age_cell(Some(age_ms)))
                })
                .unwrap_or_else(|| "oldest none".to_owned());
            outln!("Commands without dispatcher: {} · {oldest}", status.count);
        }
        None => outln!("Commands without dispatcher: unavailable"),
    }
    if response.blockers.is_empty() {
        outln!("Blocking work: none");
    } else {
        outln!("Blocking work:");
        for blocker in &response.blockers {
            match blocker {
                StatusBlocker::WorkspaceProcesses => outln!("  owned workspace processes"),
                StatusBlocker::DiscoveryReaders { count } => {
                    outln!("  {count} discovery reader(s)")
                }
                StatusBlocker::CleanupActive { id } => outln!("  active cleanup {id}"),
                StatusBlocker::AgentLive {
                    agent,
                    generation,
                    state,
                    active_turn,
                } => outln!(
                    "  Agent {agent} generation {generation}: {state:?}{}",
                    active_turn
                        .as_deref()
                        .map(|turn| format!(" (turn {turn})"))
                        .unwrap_or_default()
                ),
                StatusBlocker::CommandUnsettled { command_id, state } => {
                    outln!("  command {command_id}: {state:?}")
                }
                StatusBlocker::CommandUnsettledMore { count } => {
                    outln!("  {count} more unsettled command(s)")
                }
                StatusBlocker::StoreWriteFaulted => outln!("  Store writes are faulted"),
                StatusBlocker::CommandUnknown { command_id } => {
                    outln!("  command {command_id} has an unknown outcome")
                }
                StatusBlocker::CommandUnknownMore { count } => {
                    outln!("  {count} more command outcome(s) are unknown")
                }
            }
        }
    }
    if let Some(error) = response.workspace_recovery_error.as_deref() {
        outln!("Workspace recovery: {error}");
    }
    for issue in &response.profile_command_issues {
        super::reads::print_profile_command_issue(issue);
    }
    if !response.profile_command_issues.is_empty() {
        outln!("Run swarm doctor for installed executables and profile repairs.");
    }
    if let Some(crash) = response.previous_crash.as_ref() {
        outln!("Previous crash: {}", crash.summary());
        outln!(
            "Recovery action: {}",
            eliot_core::api::CrashMarker::DAEMON_RECOVERY_ACTION
        );
    }
    if !response.plugin_crashes.is_empty() {
        let suffix = if response.plugin_crashes_truncated {
            " (truncated)"
        } else {
            ""
        };
        outln!("Plugin crashes: {}{suffix}", response.plugin_crashes.len());
        for crash in &response.plugin_crashes {
            outln!("  {}", crash.summary());
        }
    }
    outln!("Data directory: {}", data_dir.display());
}

pub(super) fn print_disk_report(response: &DaemonStatusResponse) {
    if let Some(usage) = &response.disk_usage {
        outln!("{}", disk_usage_line(usage));
    }
    let sweep = response
        .automatic_cleanup
        .as_ref()
        .and_then(|cleanup| cleanup.last_sweep.as_ref());
    if let Some(report) = sweep.and_then(|sweep| sweep.disk_usage.as_ref()) {
        outln!(
            "Cleanup inventory (last sweep) | {} bytes measured · {} bytes reclaimable · {} bytes held · {} unmeasured items",
            report.measured_bytes,
            report.reclaimable_bytes,
            report.held_bytes,
            report.unmeasured_items,
        );
        for (reason, held) in &report.held_by_reason {
            outln!(
                "  {reason} | {} bytes · {} items · {} unmeasured",
                held.measured_bytes,
                held.items,
                held.unmeasured_items,
            );
        }
    }
}

fn disk_usage_line(usage: &eliot_core::api::DiskUsageView) -> String {
    fn bucket(name: &str, directory: &eliot_core::api::DiskUsageDirectory) -> String {
        match (directory.bytes, &directory.error_code) {
            (Some(bytes), None) => format!("{name} {bytes} bytes"),
            (None, Some(code)) => format!("{name} unavailable ({code})"),
            _ => format!("{name} unavailable (invalid status)"),
        }
    }
    let owner_decision = match (
        usage.owner_decision_worktrees,
        &usage.owner_decision_error_code,
    ) {
        (Some(count), None) => format!("{count} worktrees awaiting Owner decision"),
        (None, Some(code)) => format!("Owner-decision worktrees unavailable ({code})"),
        _ => "Owner-decision worktrees unavailable (invalid status)".to_owned(),
    };
    let total = [
        usage.artifacts.bytes,
        usage.worktrees.bytes,
        usage.plugins.bytes,
    ]
    .into_iter()
    .try_fold(0_u64, |total, bytes| total.checked_add(bytes?))
    .map_or_else(
        || "total unavailable".to_owned(),
        |bytes| format!("{bytes} bytes total"),
    );
    let mut line = format!(
        "Managed disk use | {total} · {} · {} · {} · {owner_decision}",
        bucket("artifacts", &usage.artifacts),
        bucket("worktrees", &usage.worktrees),
        bucket("plugins", &usage.plugins),
    );
    if let Some(age) = usage.snapshot_age_ms {
        line.push_str(&format!(" · measured {}s ago", age / 1_000));
    }
    if usage.refreshing {
        line.push_str(" · refreshing");
    }
    line
}

pub(crate) async fn start_daemon(data_dir: &Path, json_output: bool) -> Result<u8, Failure> {
    #[cfg(windows)]
    let acl_problem = eliot_client::DataDir::open_existing(data_dir)
        .err()
        .filter(eliot_client::startup::repairable_data_dir_acl);
    #[cfg(windows)]
    if let Some(error) = acl_problem.as_ref() {
        eliot_client::startup::check_acl_repair_target(data_dir, error.clone())
            .map_err(Failure::for_read)?;
    }
    let executable = std::env::current_exe()
        .map_err(|error| Failure::new(1, format!("cannot locate Eliot executable: {error}")))?;
    let (start_ms, _) = eliot_client::startup::start_daemon_process(&executable, data_dir, false)
        .await
        .map_err(Failure::for_read)?;
    let log_path = data_dir.join("logs").join("daemon.log");
    if json_output {
        diag!("daemon starting");
    } else {
        outln!(
            "daemon starting; data_dir: {}; diagnostics: {}",
            data_dir.display(),
            log_path.display()
        );
    }
    let outcome = wait_for_daemon_ready(data_dir, &log_path, start_ms, json_output).await?;
    #[cfg(windows)]
    if acl_problem.is_some() && outcome == 0 {
        diag!("data directory ACL repaired");
    }
    Ok(outcome)
}

/// Route the human previous-crash note for a ready daemon: the note plus a
/// flag that is true when it belongs on stderr. JSON stdout must stay pure
/// machine-readable output (the structured `previous_crash` field already
/// carries the fact), so JSON mode returns true; human mode keeps the note on
/// stdout. `None` means there is no crash to report.
pub(crate) fn crash_note_stream(
    json_output: bool,
    crash_note: Option<&str>,
) -> Option<(&str, bool)> {
    crash_note.map(|note| (note, json_output))
}
pub(crate) async fn wait_for_daemon_ready(
    data_dir: &Path,
    log_path: &Path,
    start_ms: u128,
    json_output: bool,
) -> Result<u8, Failure> {
    let deadline = Instant::now() + STARTUP_WAIT;
    let mut last_probe: Option<String>;
    loop {
        if let Some(failure) = eliot_client::daemon_failure_since(data_dir, start_ms)
            .filter(|failure| failure.error_code != eliot_client::startup::ALREADY_RUNNING)
        {
            return Err(startup_failure(failure, data_dir, log_path));
        }
        let status = eliot_client::startup::probe_status(data_dir).await;
        match status {
            Ok(Ok(status)) => {
                let boot_id = read_daemon_boot_id(data_dir);
                let crash_note = status
                    .previous_crash
                    .as_ref()
                    .map(|crash| format!("previous run crashed: {}", crash.summary()));
                if json_output {
                    print_value(
                        &json!({
                            "state": "ready",
                            "data_dir": data_dir.to_string_lossy(),
                            "boot_id": boot_id.unwrap_or_default(),
                            "log": log_path.to_string_lossy(),
                            "previous_crash": status.previous_crash,
                        }),
                        true,
                    );
                } else if let Some(boot_id) = boot_id {
                    outln!(
                        "daemon ready; data_dir: {}; boot_id: {}",
                        data_dir.display(),
                        boot_id
                    );
                } else {
                    outln!("daemon ready; data_dir: {}", data_dir.display());
                }
                // The structured `previous_crash` field already carries the
                // fact in machine-readable stdout; the human note must not
                // join it there, so JSON mode sends the note to stderr.
                if let Some((note, to_stderr)) =
                    crash_note_stream(json_output, crash_note.as_deref())
                {
                    if to_stderr {
                        diag!("{note}");
                    } else {
                        outln!("{note}");
                    }
                }
                return Ok(0);
            }
            Ok(Err(error))
                if probe_rejection_is_final(error.code.as_str())
                    || eliot_client::startup::repairable_data_dir_acl(&error) =>
            {
                let repairable = eliot_client::startup::repairable_data_dir_acl(&error);
                let failure = probe_rejection(
                    error.code.as_str(),
                    &error.message,
                    data_dir,
                    log_path,
                    agent_credentials_inherited(),
                );
                return Err(append_acl_report(failure, data_dir, repairable));
            }
            Ok(Err(error)) => {
                last_probe = Some(probe_summary(error.code.as_str(), &error.message));
            }
            Err(_) => {
                last_probe = Some(format!(
                    "probe timed out after {}s",
                    eliot_client::startup::STARTUP_RPC_TIMEOUT.as_secs()
                ));
            }
        }
        if Instant::now() >= deadline {
            break;
        }
        eliot_client::startup::pause_before_probe(deadline).await;
        if Instant::now() >= deadline {
            break;
        }
    }
    if let Some(failure) = eliot_client::daemon_failure_since(data_dir, start_ms)
        .filter(|failure| failure.error_code != eliot_client::startup::ALREADY_RUNNING)
    {
        return Err(startup_failure(failure, data_dir, log_path));
    }
    Err(readiness_timeout(data_dir, log_path, last_probe.as_deref()))
}

/// Probe rejections that waiting cannot resolve. `daemon.status` requires an
/// Owner caller, so an agent-credentialed or malformed probe is rejected
/// deterministically: retrying it for the full startup window only floods the
/// daemon log and ends in the same misleading timeout.
fn probe_rejection_is_final(code: &str) -> bool {
    matches!(
        code,
        "not_allowed" | "stale_generation" | "invalid" | "unsupported"
    )
}

/// Whether this process inherited a managed Agent identity. Such calls can
/// never satisfy the Owner-only readiness probe, no matter how long the wait.
fn agent_credentials_inherited() -> bool {
    std::env::var_os("ELIOT_AGENT_ID").is_some()
        || std::env::var_os("ELIOT_AGENT_GENERATION").is_some()
        || std::env::var_os("ELIOT_AGENT_TOKEN").is_some()
}

/// Bounded one-line summary of a readiness probe for timeout diagnostics.
fn probe_summary(code: &str, message: &str) -> String {
    const LIMIT: usize = 200;
    let mut summary = format!("{code}: {}", message.replace('\n', " "));
    if summary.len() > LIMIT {
        let mut end = LIMIT;
        while !summary.is_char_boundary(end) {
            end -= 1;
        }
        summary.truncate(end);
    }
    summary
}

fn probe_rejection(
    code: &str,
    message: &str,
    data_dir: &Path,
    log_path: &Path,
    agent_hint: bool,
) -> Failure {
    let mut text = format!(
        "daemon rejected the readiness probe: {}; data_dir: {}; diagnostics: {}",
        probe_summary(code, message),
        data_dir.display(),
        log_path.display()
    );
    if let Some(phase) = eliot_client::last_daemon_phase(data_dir) {
        text.push_str("; daemon log phase: ");
        text.push_str(&phase);
    }
    if agent_hint {
        text.push_str(
            "; daemon.status requires an Owner caller: unset ELIOT_AGENT_ID, ELIOT_AGENT_GENERATION and ELIOT_AGENT_TOKEN",
        );
    }
    let mut failure = Failure::new(1, text);
    failure.code = Some(code.to_owned());
    failure
}

fn readiness_timeout(data_dir: &Path, log_path: &Path, last_probe: Option<&str>) -> Failure {
    let mut text = format!(
        "daemon did not become ready within 30s; data_dir: {}; diagnostics: {}",
        data_dir.display(),
        log_path.display()
    );
    if let Some(phase) = eliot_client::last_daemon_phase(data_dir) {
        text.push_str("; daemon log phase: ");
        text.push_str(&phase);
    }
    if let Some(probe) = last_probe {
        text.push_str("; last probe: ");
        text.push_str(probe);
    }
    Failure::new(1, text)
}

pub(crate) fn read_daemon_boot_id(data_dir: &Path) -> Option<String> {
    eliot_client::daemon_info(data_dir)
        .ok()
        .flatten()
        .map(|info| info.boot_id)
}

pub(crate) fn startup_failure(
    failure: eliot_client::DaemonStartupFailure,
    data_dir: &Path,
    log_path: &Path,
) -> Failure {
    let mut result = Failure::new(
        1,
        format!(
            "daemon failed during startup: {}; data_dir: {}; diagnostics: {}",
            failure.error_code,
            data_dir.display(),
            log_path.display()
        ),
    );
    result.diagnostics = failure.diagnostics;
    eliot_core::bound_stderr_diagnostics(
        &mut result.diagnostics,
        eliot_core::MAX_STDERR_DIAGNOSTIC_BYTES,
    );
    result
}

fn append_acl_report(mut failure: Failure, data_dir: &Path, repairable: bool) -> Failure {
    if !repairable {
        return failure;
    }
    match eliot_client::data_dir_acl_report(data_dir) {
        Ok(entries) if !entries.is_empty() => {
            failure.message.push('\n');
            failure
                .message
                .push_str(&super::reads::format_foreign_data_dir_aces(&entries));
        }
        Err(error) => {
            failure.message.push_str(&format!(
                "\nData directory ACL report unavailable: {}",
                error.message
            ));
        }
        Ok(_) => {}
    }
    failure
}

pub(crate) async fn shutdown_daemon(
    data_dir: &Path,
    params: &DaemonShutdownRequest,
) -> Result<DaemonShutdownResponse, Failure> {
    params.validate().map_err(Failure::for_mutation)?;
    let response: DaemonShutdownResponse =
        crate::cli::support::call_typed(data_dir, "daemon.shutdown", params)
            .await
            .map_err(Failure::for_mutation)?;
    params
        .validate_response(&response)
        .map_err(Failure::invalid_response)?;
    Ok(response)
}
