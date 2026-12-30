use clap::{CommandFactory, Parser, error::ErrorKind};
use clap_complete::Generator;
use std::{
    env,
    path::{Path, PathBuf},
    process::ExitCode,
};

mod cli;
mod mcp;
mod task_edit;

use cli::args::{
    Cli, CliCommand, ColorChoice, MaintenanceArgs, MaintenanceCommand, McpArgs, PluginArgs,
    PluginCommand,
};
use cli::render;
use cli::support::Failure;

fn bind_task_caller(
    method: &str,
    params: &mut serde_json::Value,
    meta: Option<&serde_json::Map<String, serde_json::Value>>,
) {
    let Some(field) = eliot_core::rpc::task_caller_field(method) else {
        return;
    };
    // A shared MCP process cannot identify the calling thread by its environment.
    // Never accept the private field from tool arguments, even without metadata.
    let Some(params) = params.as_object_mut() else {
        return;
    };
    params.remove(field);
    for (harness, caps) in eliot_core::api::HarnessCapabilities::declarations() {
        if let Some((key, variable)) = caps.task_caller_identity {
            let caller = match meta {
                Some(meta) => meta.get(key).and_then(|v| v.as_str()).map(str::to_owned),
                None => env::var(variable).ok(),
            };
            if let Some(id) = caller {
                params.entry(field).or_insert_with(|| serde_json::json!({}))[*harness] = id.into();
            }
        }
    }
}

fn main() -> ExitCode {
    #[cfg(any(windows, target_os = "linux"))]
    if env::args_os()
        .nth(1)
        .is_some_and(|arg| arg == eliot_daemon::CHECK_WORKER_ARG)
    {
        let Ok(runtime) = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
        else {
            return ExitCode::FAILURE;
        };
        return if runtime.block_on(eliot_daemon::run_check_worker()).is_ok() {
            ExitCode::SUCCESS
        } else {
            ExitCode::FAILURE
        };
    }
    if let Some(status) = env::args_os().nth(1)
        && matches!(
            status.to_str(),
            Some("prepared" | "preparing" | "committed" | "aborted")
        )
        && env::var_os("ELIOT_CHECKOUT_START").is_some()
        && env::var_os("ELIOT_CHECKOUT_WORKTREE").is_some()
    {
        record_git_head_hook(status.to_str() == Some("committed"));
        return ExitCode::SUCCESS;
    }
    let mut arguments = env::args_os();
    if arguments
        .nth(1)
        .is_some_and(|value| value == eliot_daemon::HARDENED_GITHUB_HELPER)
    {
        let Some(action) = arguments.next().filter(|_| arguments.next().is_none()) else {
            return ExitCode::FAILURE;
        };
        let Ok(runtime) = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
        else {
            return ExitCode::FAILURE;
        };
        return if runtime
            .block_on(eliot_daemon::hardened_github_stdio(
                action.to_str().unwrap_or_default(),
            ))
            .is_ok()
        {
            ExitCode::SUCCESS
        } else {
            ExitCode::FAILURE
        };
    }
    let mut cli = match Cli::try_parse() {
        Ok(cli) => cli,
        Err(error) => {
            let json = env::args_os().nth(1).is_some_and(|arg| arg == "--json");
            render::configure(json, ColorChoice::Auto);
            if matches!(
                error.kind(),
                ErrorKind::DisplayHelp | ErrorKind::DisplayVersion
            ) {
                render::local_output(error.to_string().as_bytes());
                return report_exit(Ok(0));
            }
            let message = error.to_string();
            return report_failure(Failure::new(
                2,
                message.strip_prefix("error: ").unwrap_or(&message),
            ));
        }
    };
    let protocol_mode = matches!(
        &cli.command,
        Some(
            CliCommand::Mcp(_)
                | CliCommand::Plugin(_)
                | CliCommand::NativeAuthHelper { .. }
                | CliCommand::DesktopRecoveryHelper { .. }
        )
    ) || cli::foreground_daemon(cli.command.as_ref());
    render::configure(cli.json && !protocol_mode, cli.color);
    if !cli.operator_release_info && cli.operator_check_store.is_none() {
        match cli.command.as_mut() {
            None => {
                let mut help = Cli::command().render_long_help().to_string();
                if !help.ends_with('\n') {
                    help.push('\n');
                }
                render::local_output(help.as_bytes());
                return report_exit(Ok(0));
            }
            Some(CliCommand::Completion { shell }) => {
                let mut command = Cli::command().bin_name("swarm");
                command.build();
                let mut output = Vec::new();
                return match shell.try_generate(&command, &mut output) {
                    Ok(()) => {
                        render::local_output(&output);
                        report_exit(Ok(0))
                    }
                    Err(error) => report_failure(Failure::new(1, error.to_string())),
                };
            }
            Some(CliCommand::Extension(_)) => {
                if cli.json || cli.id.is_some() {
                    return report_failure(Failure::new(
                        2,
                        "extension run does not support --json or --id",
                    ));
                }
                let Some(CliCommand::Extension(args)) = cli.command.take() else {
                    unreachable!("extension command was matched");
                };
                return match cli::extension::run(args.command, cli.data_dir.as_deref()) {
                    Ok(code) => std::process::exit(code),
                    Err(error) => report_failure(error),
                };
            }
            Some(CliCommand::NativeAuthHelper { stdio }) => {
                if !*stdio {
                    return report_failure(Failure::new(2, "native-auth-helper requires --stdio"));
                }
                return report_exit(
                    eliot::native_auth_helper_stdio()
                        .map(|()| 0)
                        .map_err(Failure::for_read),
                );
            }
            Some(CliCommand::DesktopRecoveryHelper { stdio }) => {
                if !*stdio {
                    return report_failure(Failure::new(
                        2,
                        "desktop-recovery-helper requires --stdio",
                    ));
                }
                return report_exit(
                    eliot::desktop_recovery_helper_stdio()
                        .map(|()| 0)
                        .map_err(Failure::for_read),
                );
            }
            Some(command) => {
                if let Err(failure) = cli::prepare_input(command) {
                    return report_failure(failure);
                }
            }
        }
    }
    if let Err(error) = eliot_plugin::install::register_declarations([
        eliot_plugin_codex::install::discovery(),
        eliot_plugin_claude::install::discovery(),
        eliot_plugin_muse::install::discovery(),
        eliot_plugin_opencode::install::discovery(),
        eliot_plugin_antigravity::install::discovery(),
        eliot_plugin_qwen_code::install::discovery(),
    ]) {
        return report_failure(Failure::new(1, error.to_string()));
    }
    if let Err(error) = eliot::register_harness_capabilities() {
        return report_failure(Failure::new(1, error.to_string()));
    }
    if let Some(path) = &cli.operator_check_store {
        return match eliot_daemon::operator::check_update_store_copy(path) {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) => report_failure(Failure::for_read(error)),
        };
    }
    if cli.operator_release_info {
        cli::support::print_value(
            &serde_json::json!({
                "version": format!("swarm {}", env!("ELIOT_BUILD_VERSION")),
                "git_sha": option_env!("ELIOT_BUILD_GIT_SHA").filter(|sha| !sha.is_empty()),
                "store_schema": eliot_daemon::operator::STORE_SCHEMA_VERSION,
                "backup_update": true,
                "store_replacement_protocol": eliot_daemon::operator::STORE_REPLACEMENT_PROTOCOL,
                "control_reader_version": eliot_daemon::operator::CONTROL_READER_VERSION,
                // Older updaters require this release field even with no pending journal.
                "worktree_acl_journal_bytes": 768 * 1024,
                "update_readiness_v1": true,
                "supervisor_restart_exit": eliot_daemon::crash::RestartManager::RESTART,
                "container_runtime_protocol": u8::from(cfg!(target_os = "linux")),
            }),
            true,
        );
        return report_exit(Ok(0));
    }
    if let Err(error) =
        eliot_plugin::text_inference::register(eliot_plugin_claude::inference::ADAPTER)
    {
        return report_failure(Failure::new(1, error.to_string()));
    }
    let background_host = cli::foreground_daemon(cli.command.as_ref());
    #[cfg(target_os = "linux")]
    let background_host = background_host
        || matches!(
            &cli.command,
            Some(CliCommand::Daemon(cli::args::DaemonArgs {
                action: None,
                container_supervisor: true,
                ..
            }))
        );
    if background_host && let Err(error) = lower_background_priority() {
        use std::io::Write;
        let _ = writeln!(
            std::io::stderr().lock(),
            "Could not lower Swarm background priority: {error}"
        );
    }
    let is_plugin = matches!(&cli.command, Some(CliCommand::Plugin(_)));
    // One hook for both binaries: the daemon and every plugin share this
    // executable, so the code is mode-aware. A WMI-started daemon has no
    // console, so its marker file is the durable path. A plugin reports only
    // on its owned stderr pipe, bound by the nonce its daemon writes as the
    // first stdin line (never argv or environment).
    if let Some(CliCommand::Plugin(args)) = &cli.command
        && args.crash_nonce_stdin
    {
        eliot_daemon::crash::read_plugin_crash_nonce();
    }
    if !matches!(&cli.command, Some(CliCommand::Stand(_))) {
        eliot_daemon::crash::install_panic_hook(is_plugin);
    }
    // Debug-only panic trigger for crash-capture tests. Compiled out of
    // release builds: release binaries cannot panic on demand.
    #[cfg(debug_assertions)]
    if is_plugin && std::env::var("ELIOT_DEBUG_PLUGIN_PANIC").is_ok_and(|value| value == "1") {
        panic!("debug plugin panic trigger");
    }
    if is_plugin {
        match eliot_plugin::native_lifecycle::run_plugin_entry(run_inner(cli)) {
            Ok(exit_code) => exit_code,
            Err(error) => report_failure(Failure::new(1, error.to_string())),
        }
    } else if matches!(
        &cli.command,
        Some(CliCommand::Mcp(McpArgs { http: false, .. }))
    ) {
        // Each native client starts its own thin stdio bridge. A host-sized
        // scheduler in each bridge duplicates idle threads across the fleet.
        match tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
        {
            Ok(runtime) => runtime.block_on(run_inner(cli)),
            Err(error) => report_failure(Failure::new(1, error.to_string())),
        }
    } else {
        run(cli)
    }
}

/// Lower the daemon (and the Linux Runtime supervisor) before creating the
/// Tokio workers. Their children inherit the priority without changing custody.
#[cfg_attr(
    any(windows, target_os = "linux"),
    expect(
        unsafe_code,
        reason = "OS priority APIs for the current process or thread"
    )
)]
fn lower_background_priority() -> std::io::Result<()> {
    #[cfg(windows)]
    {
        use windows_sys::Win32::System::Threading::{
            BELOW_NORMAL_PRIORITY_CLASS, GetCurrentProcess, GetPriorityClass, IDLE_PRIORITY_CLASS,
            SetPriorityClass,
        };

        // SAFETY: the current-process pseudo-handle is valid and needs no close.
        let process = unsafe { GetCurrentProcess() };
        // SAFETY: process is the current-process pseudo-handle.
        let priority = unsafe { GetPriorityClass(process) };
        // SAFETY: the pseudo-handle identifies this process and the class is valid.
        if !matches!(priority, IDLE_PRIORITY_CLASS | BELOW_NORMAL_PRIORITY_CLASS)
            && unsafe { SetPriorityClass(process, BELOW_NORMAL_PRIORITY_CLASS) } == 0
        {
            return Err(std::io::Error::last_os_error());
        }
    }

    #[cfg(target_os = "linux")]
    {
        // SAFETY: PRIO_PROCESS with id 0 addresses only the calling thread.
        let priority = unsafe { libc::getpriority(libc::PRIO_PROCESS, 0) };
        // SAFETY: same thread, valid value; later workers inherit the nice value.
        if priority < 10 && unsafe { libc::setpriority(libc::PRIO_PROCESS, 0, 10) } != 0 {
            return Err(std::io::Error::last_os_error());
        }
    }

    Ok(())
}

/// Git invokes the named reference-transaction hook with its phase as argv[1].
/// Errors are advisory: a failed hook never turns a successful Git operation
/// into a failure. Resume requires exact checkout evidence and each detached
/// commit's old and new OIDs bound to its reflog row.
fn record_git_head_hook(committed: bool) {
    use std::io::Read;

    if !committed {
        return;
    }
    let Some(start) = env::var("ELIOT_CHECKOUT_START")
        .ok()
        .filter(|value| value.len() == 64 && value.bytes().all(|byte| byte.is_ascii_hexdigit()))
    else {
        return;
    };
    let Some(worktree) = env::var_os("ELIOT_CHECKOUT_WORKTREE") else {
        return;
    };
    let mut input = String::new();
    if std::io::stdin()
        .take(65_537)
        .read_to_string(&mut input)
        .is_err()
        || input.len() > 65_536
    {
        return;
    }
    let Some((old, new, receipt)) = input.lines().find_map(|line| {
        let mut fields = line.split(' ');
        let old = fields.next()?;
        let new = fields.next()?;
        if fields.next() != Some("HEAD") || fields.next().is_some() {
            return None;
        }
        let receipt = if let Some(branch) = new.strip_prefix("ref:refs/heads/") {
            (!branch.is_empty() && !branch.contains(['\t', '\r', '\n']))
                .then(|| branch.to_owned())?
        } else if (new.len() == 40 || new.len() == 64)
            && new.bytes().all(|byte| byte.is_ascii_hexdigit())
        {
            String::new()
        } else {
            return None;
        };
        Some((old, new, receipt))
    }) else {
        return;
    };
    let Some(local) = git_hook_output(&["rev-parse", "--local-env-vars"], None, &[]) else {
        return;
    };
    let local = local
        .lines()
        .filter(|name| !name.is_empty() && !name.contains('='))
        .map(str::to_owned)
        .collect::<Vec<_>>();
    let Some(dir) = git_hook_output(&["rev-parse", "--absolute-git-dir"], None, &[]) else {
        return;
    };
    let Some(expected) = git_hook_output(
        &["rev-parse", "--absolute-git-dir"],
        Some(Path::new(&worktree)),
        &local,
    ) else {
        return;
    };
    let (Ok(dir), Ok(expected)) = (std::fs::canonicalize(dir), std::fs::canonicalize(expected))
    else {
        return;
    };
    if dir != expected {
        return;
    }
    let Some(row) = git_hook_output(
        &[
            "reflog",
            "show",
            "-1",
            "--date=unix",
            "--format=%gs%x09%gD%x09%H",
            "HEAD",
        ],
        None,
        &[],
    ) else {
        return;
    };
    let Some((subject, _selector, commit)) = row.split_once('\t').and_then(|(subject, tail)| {
        let (selector, commit) = tail.split_once('\t')?;
        (!commit.contains(['\t', '\r', '\n'])).then_some((subject, selector, commit))
    }) else {
        return;
    };
    let receipt = if subject.starts_with("checkout: moving from ") {
        if !receipt.is_empty() {
            receipt
        } else {
            let Some(destination) = subject.rsplit_once(" to ").map(|(_, token)| token) else {
                return;
            };
            if destination == "HEAD" && commit == new {
                new.to_owned()
            } else if (7..=64).contains(&destination.len())
                && destination.bytes().all(|byte| byte.is_ascii_hexdigit())
                && new.starts_with(destination)
                && commit == new
            {
                destination.to_owned()
            } else {
                return;
            }
        }
    } else if subject.starts_with("commit: ")
        && receipt.is_empty()
        && old.len() == new.len()
        && matches!(new.len(), 40 | 64)
        && old.bytes().all(|byte| byte.is_ascii_hexdigit())
        && commit == new
    {
        format!("commit:{old}:{new}")
    } else {
        return;
    };
    let path = dir.join(format!("swarm-checkouts-{start}"));
    match std::fs::symlink_metadata(&path) {
        Ok(metadata) if metadata.is_file() && metadata.len() < 65_536 => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        _ => return,
    }
    if let Ok(mut file) = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
    {
        use std::io::Write;
        let _ = writeln!(file, "{receipt}\t{row}");
    }
}

#[expect(
    clippy::disallowed_methods,
    reason = "The Git hook reads only the transaction's repository identity and reflog."
)]
#[expect(
    clippy::disallowed_types,
    reason = "The Git hook invokes Git for bounded repository readback."
)]
fn git_hook_output(args: &[&str], worktree: Option<&Path>, remove: &[String]) -> Option<String> {
    let mut command = std::process::Command::new("git");
    if let Some(worktree) = worktree {
        command.arg("-C").arg(worktree);
    }
    for name in remove {
        command.env_remove(name);
    }
    let output = command.args(args).output().ok()?;
    output
        .status
        .success()
        .then(|| String::from_utf8(output.stdout).ok())
        .flatten()
        .map(|mut value| {
            // Strip Git's line terminator, not bytes belonging to a Unix path.
            if value.ends_with('\n') {
                value.pop();
                #[cfg(windows)]
                if value.ends_with('\r') {
                    value.pop();
                }
            }
            value
        })
}

#[tokio::main]
async fn run(cli: Cli) -> ExitCode {
    run_inner(cli).await
}

async fn run_inner(cli: Cli) -> ExitCode {
    let is_plugin = matches!(&cli.command, Some(CliCommand::Plugin(_)));
    let data_dir = if matches!(&cli.command, Some(CliCommand::Stand(_))) {
        if cli.data_dir.is_some() || cli.id.is_some() {
            return report_failure(Failure::new(2, "stand uses its own path and mutation IDs"));
        }
        PathBuf::new()
    } else {
        let path = match resolve_data_dir(cli.data_dir.as_deref()) {
            Ok(path) => path,
            Err(failure) => return report_failure(failure),
        };
        // Read lazily by the panic hook for the daemon this process serves.
        // Plugins never write data-directory crash files.
        if !is_plugin {
            eliot_daemon::crash::set_crash_dir(&eliot_daemon::crash::crash_dir(&path));
        }
        path
    };

    let Cli {
        json: json_output,
        id,
        command,
        ..
    } = cli;
    let Some(command) = command else {
        unreachable!("empty invocation was handled before runtime startup");
    };

    let mut doctor_acl_report = if matches!(&command, CliCommand::Doctor) {
        Some(eliot_client::data_dir_acl_report(&data_dir))
    } else {
        None
    };

    // Keep command futures out of the runtime entry frame. In debug builds
    // those nested frames can exhaust the default Windows main-thread stack.
    let result = match command {
        CliCommand::Plugin(PluginArgs {
            command: PluginCommand::CodexStopHook,
            ..
        }) => Box::pin(cli::run_codex_stop_hook(&data_dir)).await,
        CliCommand::Plugin(PluginArgs {
            command: PluginCommand::MuseWorkspaceProof,
            ..
        }) => match std::env::current_dir() {
            Ok(cwd) => {
                use std::io::Write as _;
                let mut stdout = std::io::stdout().lock();
                let _ = writeln!(stdout, "{}", cwd.display());
                let _ = stdout.flush();
                Ok(0)
            }
            Err(_) => Err(Failure::new(
                1,
                "muse-workspace-proof could not read its working directory",
            )),
        },
        CliCommand::Plugin(PluginArgs {
            command,
            detached_runtime,
            ..
        }) => Box::pin(run_plugin_command(command, detached_runtime)).await,
        command => {
            if !matches!(command, CliCommand::Stand(_)) {
                match eliot_client::data_dir::read_only_stand_exists(&data_dir) {
                    Ok(true) => {
                        return report_exit(cli::read_only_stand(
                            command,
                            &data_dir,
                            json_output,
                            id,
                        ));
                    }
                    Ok(false) => {}
                    Err(error) => return report_failure(Failure::for_read(error)),
                }
            }
            if !matches!(
                command,
                CliCommand::Daemon(_)
                    | CliCommand::App(_)
                    | CliCommand::Stand(_)
                    | CliCommand::Status
                    | CliCommand::Autonomy(_)
                    | CliCommand::Mcp(_)
                    | CliCommand::Store(_)
                    | CliCommand::Maintenance(MaintenanceArgs {
                        command: MaintenanceCommand::Compact,
                    })
            ) {
                let executable = match env::current_exe() {
                    Ok(path) => path,
                    Err(error) => return report_failure(Failure::new(1, error.to_string())),
                };
                let root_acl_repaired =
                    match eliot_client::startup::ensure_running(&data_dir, &executable).await {
                        Ok(repaired) => repaired,
                        Err(error) => {
                            if matches!(&command, CliCommand::Doctor)
                                && eliot_client::startup::repairable_data_dir_acl(&error)
                                && let Some(report) = doctor_acl_report.as_ref()
                            {
                                cli::report_doctor_acl(report, json_output);
                            }
                            return report_failure(Failure::from_core(error, false));
                        }
                    };
                if root_acl_repaired {
                    render::diagnostic(format_args!("data directory ACL repaired during startup"));
                }
                if let Some(report) = doctor_acl_report.as_mut()
                    && (root_acl_repaired || report.is_err())
                {
                    *report = eliot_client::data_dir_acl_report(&data_dir);
                }
            }
            match command {
                CliCommand::Daemon(args) => {
                    Box::pin(cli::run_daemon(args, data_dir, json_output, id)).await
                }
                #[cfg(windows)]
                CliCommand::App(args) => {
                    Box::pin(cli::run_app(args, data_dir, json_output, id)).await
                }
                #[cfg(not(windows))]
                CliCommand::App(_) => Err(Failure::new(2, "app commands require Windows")),
                command => {
                    let interruptible = !matches!(
                        &command,
                        CliCommand::Mcp(_)
                            | CliCommand::Stand(_)
                            | CliCommand::Store(_)
                            | CliCommand::Watch(_)
                    );
                    let operation =
                        cli::dispatch(command, data_dir, json_output, id, doctor_acl_report);
                    if interruptible {
                        tokio::select! {
                            biased;
                            result = operation => result,
                            signal = tokio::signal::ctrl_c() => {
                                match signal {
                                    Ok(()) => render::interruption(),
                                    Err(error) => Err(Failure::new(1, format!("cannot listen for Ctrl+C: {error}"))),
                                }
                            }
                        }
                    } else {
                        operation.await
                    }
                }
            }
        }
    };
    report_exit(result)
}

fn report_exit(result: Result<u8, Failure>) -> ExitCode {
    ExitCode::from(render::finish(result))
}

async fn run_plugin_command(command: PluginCommand, detached_runtime: bool) -> Result<u8, Failure> {
    if detached_runtime {
        #[cfg(any(windows, target_os = "linux"))]
        {
            let result = match command {
                PluginCommand::Claude => {
                    eliot_daemon::run_detached_runtime(eliot_plugin_claude::run_attached_claude)
                        .await
                }
                PluginCommand::Codex => {
                    eliot_daemon::run_detached_runtime(eliot_plugin_codex::run_attached_codex).await
                }
                PluginCommand::Opencode => {
                    eliot_daemon::run_detached_runtime(eliot_plugin_opencode::run_attached_opencode)
                        .await
                }
                PluginCommand::Antigravity => {
                    eliot_daemon::run_detached_runtime(
                        eliot_plugin_antigravity::run_attached_antigravity,
                    )
                    .await
                }
                PluginCommand::Muse => {
                    eliot_daemon::run_detached_runtime(eliot_plugin_muse::run_attached_muse).await
                }
                PluginCommand::QwenCode => {
                    eliot_daemon::run_detached_runtime(
                        eliot_plugin_qwen_code::run_attached_qwen_code,
                    )
                    .await
                }
                _ => return Err(Failure::new(1, "This harness has no detached Runtime")),
            };
            return result
                .map(|()| 0)
                .map_err(|error| Failure::new(1, error.to_string()));
        }
        #[cfg(not(any(windows, target_os = "linux")))]
        return Err(Failure::new(
            1,
            "Detached Runtime requires Windows or the supervised Linux image",
        ));
    }
    match command {
        PluginCommand::Codex => {
            eliot_plugin_codex::run_codex()
                .await
                .map_err(|error| Failure::new(1, error.to_string()))?;
            Ok(0)
        }
        PluginCommand::Muse => {
            eliot_plugin_muse::run_muse()
                .await
                .map_err(|error| Failure::new(1, error.to_string()))?;
            Ok(0)
        }
        PluginCommand::Claude => {
            eliot_plugin_claude::run_claude()
                .await
                .map_err(|error| Failure::new(1, error.to_string()))?;
            Ok(0)
        }
        PluginCommand::Opencode => {
            eliot_plugin_opencode::run_opencode()
                .await
                .map_err(|error| Failure::new(1, error.to_string()))?;
            Ok(0)
        }
        PluginCommand::Antigravity => {
            eliot_plugin_antigravity::run()
                .await
                .map_err(|error| Failure::new(1, error.to_string()))?;
            Ok(0)
        }
        PluginCommand::QwenCode => {
            eliot_plugin_qwen_code::run()
                .await
                .map_err(|error| Failure::new(1, error.to_string()))?;
            Ok(0)
        }
        PluginCommand::AntigravityHook => {
            eliot_plugin_antigravity::run_hook_helper()
                .await
                .map_err(|error| Failure::new(1, error.to_string()))?;
            Ok(0)
        }
        PluginCommand::CodexStopHook => Err(Failure::new(
            2,
            "codex-stop-hook runs with its resolved data directory",
        )),
        PluginCommand::MuseWorkspaceProof => Err(Failure::new(
            2,
            "muse-workspace-proof prints its working directory before plugin dispatch",
        )),
    }
}

fn report_failure(failure: Failure) -> ExitCode {
    report_exit(Err(failure))
}

fn resolve_data_dir(argument: Option<&Path>) -> Result<PathBuf, Failure> {
    eliot_client::resolve_data_dir(argument).map_err(|error| Failure::new(1, *error.message))
}
