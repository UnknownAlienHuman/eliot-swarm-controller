mod agent_reads;
mod attention;
mod attribution;
mod auth;
mod auth_login;
mod background_wake;
mod catalog;
mod cleanup;
mod command;
mod command_admission;
mod command_verbs;
mod config_ops;
mod context_notes;
mod coordination;
mod diagnose;
pub(crate) mod discovery;
mod disk_usage;
mod events;
mod folder_intake;
mod goals;
mod handoff;
mod harness_check;
mod hierarchy;
mod inference;
mod insertion_facts;
mod instructions;
mod launch_queue;
mod launch_refusal;
mod loss_recovery;
mod observations;
mod organization;
mod overview;
mod owner_inbox;
mod owner_inbox_bulk;
mod owner_rules_doctor;
mod patch_digest;
mod project_assignment;
mod project_broadcast;
mod project_discovery;
mod projects;
mod provider_resilience;
mod quota;
mod recovery;
mod resolution;
mod restart;
mod routing;
mod rpc;
mod session_reads;
pub(super) mod settings_repair;
mod settlement;
mod sources;
mod state;
mod status;
mod swarm_usage;
mod switch;
mod task_card;
pub(crate) mod task_checks;
mod task_facts;
mod task_publication;
mod task_records;
mod task_scope;
mod triggers;
mod turn_preview;
mod update_health;
mod update_probe;
mod wait;
mod wake;
mod work_truth;
mod worker_status;

#[path = "plugin_host/mod.rs"]
pub(in crate::router) mod plugin_host;

pub(crate) use agent_reads::display_agent_summary;
pub(crate) use attention::run_attention;
pub(crate) use auth_login::is_interactive_desktop_refusal;
pub(crate) use command_admission::PreparedSubmission;
pub(crate) use context_notes::run_context_notes;
pub(crate) use coordination::run_mail_reoffer;
pub(crate) use harness_check::HarnessCheckCleanupScan;
pub(crate) use launch_queue::LaunchDrains;
pub(crate) use settlement::SettlementPayload;
pub(crate) use state::{Router, RpcLogContext};
pub(crate) use triggers::run_trigger_scheduler;
pub(crate) use wait::LongPoll;
pub(crate) use wake::run_background_wakes;
pub(crate) use work_truth::{run_task_exports, run_work_truth};
pub(crate) use worker_status::WorkerReporter;

#[cfg(windows)]
pub type DesktopLaunch = (
    bool,
    fn(
        &std::path::Path,
        Option<eliot_core::api::LogonChange>,
    ) -> futures_util::future::BoxFuture<'_, Result<bool>>,
);
#[cfg(windows)]
pub(crate) static DESKTOP: OnceLock<DesktopLaunch> = OnceLock::new();

// Account wait scope (or a singleton intent ID) and interactive reserve class.
type LaunchGroup = (String, bool);

use agent_reads::FleetObservationCache;
use auth::{authorize_command, authorize_rpc_method};
use command_admission::{
    SubmissionScope, install_frozen_profile, normalize_launch, take_task_launch_intake,
    task_launch_submit_result,
};
use events::EVENT_RESPONSE_ENTRIES_MAX_BYTES;
use launch_queue::reject_launch_derived_keys;
use plugin_host::PluginHost;
use projects::{is_auto_project_id, project_logical_name, workspace_folder_name};
use recovery::{validate_retained_resume_agent, validate_retained_resume_subject};
use rpc::{
    DispatchTarget, OwnerSubmissionQueue, Principal, RpcParams, RpcReply,
    contains_known_secret_including_keys, diagnostic_principal, error_from_wire_code,
    optional_text, principal_name, reject_unknown_keys, require_owner, required_text,
};
use settlement::{attention_inject_point, command_needs_worker};
use state::STATUS_BLOCKER_MAX;

use crate::{
    bus::Bus,
    common::{PAGE_MAX, now_ms, valid_environment_name},
    config::OnRestart,
    harness_capabilities::HarnessCapabilities,
    monitor::Monitoring,
    redaction::SecretSet,
    workspaces::WorkspaceManager,
};
use eliot_core::{
    Agent, AgentState, Command, CommandState, Error, ErrorCode, Event, NativeStoreBinding, Result,
    SecretPolicy, SubmitCommand, Turn, TurnOutcome, TurnState, WorkspacePhase,
    WorkspacePreparationInput,
    api::{
        CommandChildrenRequest, CommandChildrenResponse, CommandSubmitRequest,
        CommandSubmitResponse, CrashMarker, GitFetchDefinitionArgs, LaunchCommandArgs,
        ProjectRegistrationView, SWITCH_BLANK_SCOPE_ARG, SWITCH_PROJECT_REVISION_ARG,
        SwarmWaitRequest, SwarmWaitResponse, WaitEntryResult, WorkerTaskStatus,
        discovery::method as registered_method, is_supported_harness,
    },
    is_attachment_verb, is_start_verb, is_user_event_verb,
};
use eliot_plugin::{MAX_EVENT_BYTES, sync::LockExt};
use eliot_store::{
    Admission, CommandSubmission, OwnerProcess, ProjectRegistrationInput, SubmissionContext,
};
use serde_json::{Value, json};
use std::{
    collections::{HashMap, HashSet, VecDeque},
    path::PathBuf,
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::{
    sync::{Mutex as AsyncMutex, Semaphore, broadcast, oneshot, watch},
    time::{Instant, timeout_at},
};

use crate::rpc_latency::{
    StoreHandle,
    command_submissions::{
        CommandBatchContext, CommandSubmissionPreflight, CommandSubmissionQueue, MODE_DRAIN,
        MODE_FORCE, MODE_OPEN, MODE_QUIESCE, MODE_RESTART, PendingCommandSubmission, RestartLease,
        check_binding, check_command_admission_mode, lossless_quiescing,
        preflight_command_submission, update_launch_refusal,
    },
};
