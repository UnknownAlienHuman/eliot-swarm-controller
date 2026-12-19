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
mod project_registration;
mod proxy;
mod redaction;
mod restart_capacity;
mod router;
mod rpc_latency;
pub(crate) mod scripts;
mod setup;
mod skill;
mod stand_cleanup;
mod store_task_controls;
mod turn_preview;
mod update_backup;
mod work_truth;
mod work_truth_repo;
mod workspace_git;
mod workspaces;

pub use config::{CloudOriginConfig, check_cloud_access_grant, load_cloud_origin_config};
pub use daemon::{
    StoreCompactionOutcome, StoreCompactionSpaceEstimate, compact_store_offline, run,
    run_with_agent_mcp,
};
pub use logging::log_origin_rejection;
pub use platform::data_dir::{DataDir, persist_selected_root};
#[cfg(target_os = "linux")]
pub use platform::unix::{
    runtime::run_detached_runtime,
    supervisor::{
        ContainerUpdate, accept_container_update, rollback_container_update,
        run as run_container_supervisor, stage_container_update, supervised_update_pid,
        verify_container_rollback_release,
    },
};
#[cfg(windows)]
pub use platform::windows::runtime::run_detached_runtime;
pub use router::settings_repair::{read_settings_for_repair, save_settings_for_repair};
#[cfg(windows)]
pub use router::task_checks::worker::{CHECK_WORKER_ARG, run_check_worker};

#[cfg(test)]
fn register_test_harness_metadata() {
    static REGISTER: std::sync::Once = std::sync::Once::new();
    REGISTER.call_once(|| {
        use eliot_core::api::{
            harness::{HarnessCapabilities, ProfileCapabilities, SUPPORTED_HARNESSES},
            instructions::InstructionInventoryPath,
            native_profile::NativeSubagentsPolicy,
        };

        const INVENTORY: &[InstructionInventoryPath] = &[InstructionInventoryPath {
            path: "AGENTS.md",
            inventory_rank: 0,
            primary_rank: 0,
        }];
        eliot_core::api::register_harness_capabilities(SUPPORTED_HARNESSES.iter().enumerate().map(
            |(index, &name)| {
                (
                    name,
                    HarnessCapabilities {
                        documentation_section: Some("cleanup regression"),
                        task_route_minimum: (index == 0).then_some([1, 0, 0]),
                        instruction_inventory: if index == 0 { INVENTORY } else { &[] },
                        profile: ProfileCapabilities {
                            native_subagents_policy: Some(NativeSubagentsPolicy::deny_by_default()),
                            ..Default::default()
                        },
                        ..Default::default()
                    },
                )
            },
        ))
        .unwrap();
    });
}
