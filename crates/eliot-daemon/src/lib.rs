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
pub use config::settings::stored_section as stored_settings_section;
pub use config::{DESKTOP_WINDOW_MIN, desktop_window_in_bounds};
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
#[cfg(windows)]
pub use platform::windows::{VendorLoginConsole, prepare_vendor_login_console};
pub use router::discovery::is_mutation_id_method;
