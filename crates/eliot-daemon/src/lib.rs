#![deny(unsafe_code)]

mod acl_notice;
pub(crate) mod adhoc;
pub(crate) mod automation;
pub mod bootstrap;
mod build_identity;
mod bus;
pub mod cloud_mcp;
mod command_guard;
mod common;
mod config;
pub mod crash;
pub(crate) mod daemon;
mod daemon_process;
mod fs_invalidation;
mod git_actions;
mod git_integration;
pub use git_actions::task_publication::hardened::{
    HELPER as HARDENED_GITHUB_HELPER, helper_stdio as hardened_github_stdio,
};
mod git_monitor;
mod harness_capabilities;
pub(crate) mod logging;
mod maintenance;
mod monitor;
pub mod operator;
mod platform;
mod proxy;
pub(crate) mod publication;
mod redaction;
mod restart_capacity;
mod router;
mod rpc_latency;
pub(crate) mod scripts;
mod setup;
mod skill;
mod stand_cleanup;
mod turn_preview;
mod update_backup;
mod work_truth;
mod work_truth_repo;
mod workspace_git;
mod workspaces;

pub use config::load_cloud_access_config;
pub use config::recovery::{read_settings_for_repair, save_settings_for_repair};
pub use config::{
    load_cloud_access_audiences, load_cloud_access_snapshot, load_remote_manager_grants,
    review_pin_refusal,
};
pub use daemon::{
    StoreCompactionOutcome, StoreCompactionSpaceEstimate, compact_store_offline, run,
    run_for_update_with_agent_mcp_url, run_with_agent_mcp_url,
};
pub use logging::log_origin_rejection;
pub use platform::data_dir::{DataDir, persist_selected_root};
#[cfg(target_os = "linux")]
pub use platform::unix::{
    runtime::run_detached_codex_runtime,
    supervisor::{
        ContainerUpdate, accept_container_update, rollback_container_update,
        run as run_container_supervisor, stage_container_update, supervised_update_pid,
    },
};
#[cfg(windows)]
pub use platform::windows::runtime::run_detached_codex_runtime;
