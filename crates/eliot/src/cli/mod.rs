//! Thin dispatch for the `swarm` CLI.
//! Each command family owns its `CliCommand` arms outright; this
//! module only routes a parsed command to the owning family runner.
#[macro_use]
pub(crate) mod render;
mod agents;
#[cfg(windows)]
mod app;
pub(crate) mod args;
mod auth;
mod autonomy;
mod autostart;
mod binding;
mod cleanup;
mod coord;
mod daemon;
mod definitions;
pub(crate) mod extension;
mod git;
mod local;
mod local_settings;
mod operator;
mod organization;
mod project_assignment;
mod project_broadcast;
mod reads;
mod rules;
mod settings;
mod stand;
mod store;
pub(crate) mod support;
mod task;
mod update;
mod waits;

use self::args::{
    AuthCommand, CliCommand, DaemonArgs, LsArgs, MsgArgs, MsgCommand, PageArgs, ProjectArgs,
    ProjectCommand, StandAction,
};
use self::support::Failure;
#[cfg(windows)]
pub(crate) use app::run_app;
pub(crate) use daemon::run_daemon;
pub(crate) use reads::report_doctor_acl;
use std::{
    future::{Future, ready},
    path::{Path, PathBuf},
    pin::Pin,
};
pub(crate) use task::run_codex_stop_hook;

pub(crate) fn foreground_daemon(command: Option<&CliCommand>) -> bool {
    matches!(
        command,
        Some(CliCommand::Daemon(DaemonArgs {
            foreground: true,
            action: None,
            ..
        }))
    )
}

pub(crate) fn prepare_input(command: &mut CliCommand) -> Result<(), Failure> {
    let load_text = match &*command {
        // The daemon can admit a top-level Project launch as a Task using
        // the registered Project policy or an explicit Goal.
        CliCommand::Launch(args)
            if !args.queue
                && (args.chat
                    || args.parent.is_some()
                    || (args.no_policy.is_some() && args.goal_json.is_none())) =>
        {
            support::load_persisted_command_text
        }
        CliCommand::Resume(_) | CliCommand::Send(_) => support::load_persisted_command_text,
        _ => support::load_text,
    };
    let (text, file) = match command {
        CliCommand::Launch(args) => (&mut args.prompt, args.text_file.take()),
        CliCommand::Resume(args) => (&mut args.prompt, args.text_file.take()),
        CliCommand::Send(args) => (&mut args.text, args.text_file.take()),
        CliCommand::Steer(args) => (&mut args.text, args.text_file.take()),
        CliCommand::Inject(args) => (&mut args.text, args.text_file.take()),
        CliCommand::Msg(MsgArgs {
            command: MsgCommand::Send(args),
        }) => (&mut args.text, args.text_file.take()),
        CliCommand::Project(ProjectArgs {
            command: ProjectCommand::Broadcast {
                text, text_file, ..
            },
        }) => (text, text_file.take()),
        _ => return Ok(()),
    };
    *text = load_text(text.take(), file.as_deref())?;
    Ok(())
}

pub(crate) fn read_only_stand(
    command: CliCommand,
    data_dir: &Path,
    json_output: bool,
    id: Option<String>,
) -> Result<u8, Failure> {
    if id.is_some() {
        return Err(Failure::new(
            2,
            "--id is unavailable on a read-only Store stand",
        ));
    }
    match command {
        CliCommand::Doctor => {
            let report =
                eliot_daemon::operator::stand_copy_doctor(data_dir).map_err(Failure::for_read)?;
            reads::print_doctor(&report, json_output);
        }
        CliCommand::Status => {
            let high_water = eliot_daemon::operator::stand_copy_event_high_water(data_dir)
                .map_err(Failure::for_read)?;
            support::print_value_or_human(
                &serde_json::json!({"mode":"read_only", "event_high_water":high_water}),
                json_output,
                || {
                    outln!("Read-only Store snapshot · event high-water {high_water}");
                },
            );
        }
        CliCommand::Ls(LsArgs {
            after,
            page: PageArgs { limit },
            filter,
        }) => {
            let request = reads::list_params(after, limit, false, json_output, filter)?;
            let result = eliot_daemon::operator::stand_copy_agents(data_dir, &request)
                .map_err(Failure::for_read)?;
            if json_output {
                let value = serde_json::to_value(result)
                    .map_err(|_| Failure::new(4, "snapshot Agent list could not be encoded"))?;
                support::print_value(&value, true);
            } else {
                reads::print_agent_table(&result, false, 0, false);
            }
        }
        _ => {
            return Err(Failure::new(
                3,
                "read-only Store stands support status, doctor and ls",
            ));
        }
    }
    Ok(0)
}

/// Construct only the selected command future before its first poll. Keeping
/// these branches in a single async frame can exhaust the Windows debug stack.
pub(crate) fn dispatch(
    command: CliCommand,
    data_dir: PathBuf,
    json_output: bool,
    id: Option<String>,
    doctor_acl_report: Option<eliot_core::Result<Vec<eliot_client::ForeignDataDirAce>>>,
) -> Pin<Box<dyn Future<Output = Result<u8, Failure>>>> {
    match command {
        CliCommand::Stand(args) => match args.action {
            StandAction::Up {
                root,
                settings,
                profile,
                read_only_copy,
                binary,
                ttl,
            } => Box::pin(stand::up(
                root,
                settings,
                profile,
                read_only_copy,
                binary,
                ttl,
                json_output,
            )),
            StandAction::Down { path } => Box::pin(stand::down(path, json_output)),
            StandAction::List => Box::pin(stand::list(json_output)),
            StandAction::Prune => Box::pin(stand::prune(json_output)),
        },
        CliCommand::Cleanup(args) => {
            Box::pin(cleanup::run_cleanup(args, data_dir, json_output, id))
        }
        CliCommand::Artifact(args) => {
            Box::pin(cleanup::run_artifact(args, data_dir, json_output, id))
        }
        CliCommand::Settings(args) => Box::pin(settings::run(args, data_dir, json_output)),
        CliCommand::Config(args) => {
            Box::pin(definitions::run_config(args, data_dir, json_output, id))
        }
        CliCommand::Routes(args) => {
            Box::pin(definitions::run_routes(args, data_dir, json_output, id))
        }
        CliCommand::Workflow(args) => {
            Box::pin(definitions::run_workflow(args, data_dir, json_output, id))
        }
        CliCommand::Triggers(args) => {
            Box::pin(definitions::run_triggers(args, data_dir, json_output, id))
        }
        CliCommand::Auth(args) => match args.command {
            AuthCommand::Login { harness } => Box::pin(auth::login(harness, data_dir, json_output)),
        },
        CliCommand::Daemon(_) | CliCommand::App(_) => {
            unreachable!("local commands bypass general CLI dispatch")
        }
        CliCommand::Mcp(args) => Box::pin(daemon::run_mcp(args, data_dir, json_output)),
        CliCommand::Completion { .. }
        | CliCommand::Extension(_)
        | CliCommand::NativeAuthHelper { .. }
        | CliCommand::DesktopRecoveryHelper { .. } => {
            unreachable!("local commands are handled before dispatch")
        }
        CliCommand::Status => Box::pin(daemon::run_status(data_dir, json_output)),
        CliCommand::Autonomy(args) => {
            Box::pin(async move { autonomy::run(args, &data_dir, json_output).await })
        }
        CliCommand::Local(args) => {
            Box::pin(async move { local::run(args, &data_dir, json_output).await })
        }
        CliCommand::Maintenance(args) => {
            Box::pin(daemon::run_maintenance(args, data_dir, json_output))
        }
        CliCommand::Store(args) => {
            Box::pin(async move { store::run_store(args, data_dir, json_output) })
        }
        CliCommand::Provider(args) => {
            Box::pin(rules::run_provider(args, data_dir, json_output, id))
        }
        CliCommand::Project(args) => Box::pin(rules::run_project(args, data_dir, json_output, id)),
        CliCommand::Discover(args) => Box::pin(agents::run_discover(args, data_dir, json_output)),
        CliCommand::Adopt {
            session,
            goal,
            chat,
        } => Box::pin(async move {
            use support::print_value;
            support::mutate_and_print!(
                &data_dir,
                json_output,
                eliot_core::api::TaskAdoptRequest {
                    session,
                    goal,
                    chat,
                    profile: None
                }
            )
        }),
        CliCommand::Harnesses => Box::pin(agents::run_harnesses(data_dir, json_output)),
        CliCommand::Models(args) => Box::pin(agents::run_models(args, data_dir, json_output)),
        CliCommand::Quota(args) => Box::pin(agents::run_quota(args, data_dir, json_output)),
        CliCommand::Attach(args) => Box::pin(agents::run_attach(args, data_dir, json_output, id)),
        CliCommand::Archive(args) => Box::pin(agents::run_tree_change(
            args.agent,
            Some(true),
            None,
            data_dir,
            json_output,
            id,
        )),
        CliCommand::Unarchive(args) => Box::pin(agents::run_tree_change(
            args.agent,
            Some(false),
            None,
            data_dir,
            json_output,
            id,
        )),
        CliCommand::Delete(args) => Box::pin(agents::run_tree_change(
            args.target.agent,
            None,
            args.native_subtree,
            data_dir,
            json_output,
            id,
        )),
        CliCommand::Launch(args) => Box::pin(agents::run_launch(args, data_dir, json_output, id)),
        CliCommand::LaunchQueue(args) => {
            Box::pin(agents::run_launch_queue(args, data_dir, json_output))
        }
        CliCommand::Send(args) => Box::pin(agents::run_send(args, data_dir, json_output, id)),
        CliCommand::Resume(args) => Box::pin(agents::run_resume(args, data_dir, json_output, id)),
        CliCommand::Steer(args) => Box::pin(agents::run_steer(args, data_dir, json_output, id)),
        CliCommand::Inject(args) => Box::pin(agents::run_inject(args, data_dir, json_output, id)),
        CliCommand::Interrupt(args) => {
            Box::pin(agents::run_interrupt(args, data_dir, json_output, id))
        }
        CliCommand::Compact(args) => Box::pin(agents::run_compact(args, data_dir, json_output, id)),
        CliCommand::Approve(args) => Box::pin(agents::run_approve(args, data_dir, json_output, id)),
        CliCommand::Deny(args) => Box::pin(agents::run_deny(args, data_dir, json_output, id)),
        CliCommand::Answer(args) => Box::pin(agents::run_answer(args, data_dir, json_output, id)),
        CliCommand::Ls(args) => Box::pin(reads::run_ls(args, data_dir, json_output)),
        CliCommand::Top(args) => Box::pin(reads::run_top(args, data_dir, json_output)),
        CliCommand::Show(args) => Box::pin(reads::run_show(args, data_dir, json_output)),
        CliCommand::Processes(args) => Box::pin(reads::run_processes(args, data_dir, json_output)),
        CliCommand::Stats(args) => Box::pin(reads::run_stats(args, data_dir, json_output)),
        CliCommand::Usage(args) => Box::pin(reads::run_usage(args, data_dir, json_output)),
        CliCommand::Doctor => Box::pin(reads::run_doctor(data_dir, json_output, doctor_acl_report)),
        CliCommand::Heavy(args) => Box::pin(reads::run_heavy(args, data_dir, json_output)),
        CliCommand::Git(args) => {
            Box::pin(async move { git::run(args.command, &data_dir, json_output, id).await })
        }
        CliCommand::Binding(args) => Box::pin(binding::run(args, data_dir, json_output)),
        CliCommand::Task(args) => Box::pin(task::run(args, data_dir, json_output, id)),
        CliCommand::GitStatus(args) => Box::pin(reads::run_git_status(args, data_dir, json_output)),
        CliCommand::PatchDigest(args) => {
            Box::pin(reads::run_patch_digest(args, data_dir, json_output))
        }
        CliCommand::Diff(args) => Box::pin(reads::run_diff(args, data_dir, json_output)),
        CliCommand::Edits(args) => Box::pin(reads::run_edits(args, data_dir, json_output)),
        CliCommand::Watch(args) => Box::pin(reads::run_watch(args, data_dir, json_output)),
        CliCommand::Result(args) => Box::pin(reads::run_result(args, data_dir, json_output)),
        CliCommand::History(args) => Box::pin(reads::run_history(args, data_dir, json_output)),
        CliCommand::Detach(args) => Box::pin(agents::run_detach(args, data_dir, json_output, id)),
        CliCommand::Stop(args) => Box::pin(agents::run_stop(args, data_dir, json_output, id)),
        CliCommand::Configure(args) => {
            Box::pin(agents::run_configure(args, data_dir, json_output, id))
        }
        CliCommand::Worktree(args) => {
            Box::pin(agents::run_worktree(args, data_dir, json_output, id))
        }
        CliCommand::Cmd(args) => Box::pin(coord::run_cmd(args, data_dir, json_output, id)),
        CliCommand::Why(args) => Box::pin(reads::run_why(args, data_dir, json_output)),
        CliCommand::Events(args) => Box::pin(reads::run_events(args, data_dir, json_output)),
        CliCommand::Wait(args) => Box::pin(agents::run_wait(args, data_dir, json_output)),
        CliCommand::Reparent(args) => {
            Box::pin(agents::run_reparent(args, data_dir, json_output, id))
        }
        CliCommand::Handoff(args) => Box::pin(agents::run_handoff(args, data_dir, json_output, id)),
        CliCommand::Switch(args) => Box::pin(agents::run_switch(args, data_dir, json_output, id)),
        CliCommand::Chat(args) => Box::pin(async move {
            organization::run_chat(args.command, &data_dir, json_output, id).await
        }),
        CliCommand::Msg(args) => Box::pin(coord::run_msg(args, data_dir, json_output, id)),
        CliCommand::Inbox(args) => Box::pin(coord::run_inbox(args, data_dir, json_output, id)),
        CliCommand::Var(args) => Box::pin(coord::run_var(args, data_dir, json_output, id)),
        CliCommand::Who(args) => Box::pin(coord::run_who(args, data_dir, json_output)),
        CliCommand::Identity => Box::pin(coord::run_identity(data_dir, json_output)),
        CliCommand::Claim(args) => Box::pin(coord::run_claim(args, data_dir, json_output, id)),
        CliCommand::Plugin(_) => Box::pin(ready(Err(Failure::new(
            1,
            "plugin commands must be dispatched before CLI dispatch",
        )))),
    }
}
