#![forbid(unsafe_code)]

//! Durable L1 state for Agents, commands, native events, turns, and source acks.

#[macro_use]
mod store;
pub use store::*;

mod assignment;
mod attention_steps;
mod autonomy;
mod canonical;
mod capacity;
mod control_failures;
mod definitions;
mod folder_intake;
mod trigger_checkpoints;
pub use definitions::{AcceptedWorkflowPolicy, is_definition_decode_failure};
pub use event_coverage::CompactionGap;
pub use folder_intake::FolderTaskInput;
pub use trigger_checkpoints::{TriggerAdmission, TriggerSettlement, TriggerSlotSource};
mod agent_custody;
mod failed_custody;
mod launch_queue;
mod launch_refusal;
mod online_backup;
use eliot_core::ErrorCode;
pub use launch_queue::{LAUNCH_SOURCE_SNAPSHOT_ARG, PendingLaunch};
pub use online_backup::{BackupBoundary, RuntimeSourceWatermark};
mod cleanup;
pub use cleanup::scratch::{ScratchArtifact, ScratchOutcome, ScratchOwner};
pub use cleanup::{
    CleanupInventoryPage, CleanupJobReceipt, DueGitResourceHead, GitParkReason, GitRemovalOutcome,
    GitResource, ModelCatalogueArtifact, ModelCatalogueSettlement, RegisteredBranches,
    WorktreeScratchBinding, cleanup_worktree_command_id,
};
mod git_integration_custody;
mod projects;
pub use git_integration_custody::IntegrationCustody;
mod projection_readers;
mod provider_holds;
pub use projection_readers::{Projection, ProjectionReaders};
pub use provider_holds::ProviderHoldRecovery;
mod restart_queue;
mod result_page;
mod settings;
pub use settings::{MAX_CONFIG_BYTES, SettingsRouteUpdate, read_definition_source};
mod status_views;

pub use attribution::{WhoAttemptRow, WhoTaskAttributionRow, WhoTaskCommitCandidate, WhoWorkerRow};
pub use capacity::{
    CapacityIdentity, OwnedExitProof, RecordedProcess, RestartResumeCandidate, RetainedGeneration,
    account_wait,
};
pub use command_children::{CommandChildrenPage, history_expired};
pub use config_overlay::AgentConfig;
pub use context::{ContextDispatch, SendInput, observe_context_digest_warnings};
pub use coordination::{
    GroupedVarSet, MailSendOutcome, MailSendResult, NoticeClaim, VarSetAdmission, VarSetAudit,
    VarSetGroupOutcome,
};
pub use digests::{
    DigestRegisterOutcome, DigestRegistered, DigestRow, DigestTurn, PendingDigestRows,
    SkippedDigestRow, child_run_digest_id,
};
pub use failed_custody::FailedGenerationExitSnapshot;
pub use fleet::{AgentListFilter, AgentListPage};
pub use git::CodeProgressState;
pub use handoff::{
    AGENT_HANDED_OFF, BriefFacts, CompactedTaskOmissions, HandoffAdmission, MAX_HANDOFF_TASK_BYTES,
    TaskInputs, TaskInstruction, TaskOmissionObservation,
};
pub use projects::ProjectRegistrationInput;
pub use resolution::{
    ConfigureReadback, RemovalEvidence, TurnInactiveProof, WorkspaceLaunchCleanup,
};
pub use retention::{
    CommandRetention, RetentionBatch, RetentionReport, RetentionSpaceStatus, StoreCompactionReport,
};
pub use turn_recovery::{
    ActiveTurnRecovery, HistoricalTurn, HistoricalTurnCursor, NativeTurnProgress, RecoveredTurn,
    TurnStallEvidence,
};
pub use usage::ResolvedUsageScope;
pub use workspace::{
    MAX_WORKTREE_ACL_JOURNAL_BYTES, StandWorkspaceRecord, oversized_worktree_acl_journal,
};

use eliot_core::api::{
    HeavySummaryView, InstructionDeliveryView, OwnerRulesDeliveryStatus, OwnerRulesDeliveryView,
    agent_state_name, is_git_oid,
};
use eliot_core::limits::{MAX_COMMAND_ID_BYTES, MAX_EVENT_BYTES, MAX_FRAME_BYTES, MAX_TEXT_BYTES};
use eliot_core::{
    self as core, Agent, AgentControl, AgentEdit, AgentState, BatchAck, Command, CommandState,
    Effect, Event, EventSubject, FileChangeHint, FrozenSetupFile, GitBaseline, GitCommit,
    GitHintPage, GitPathStatus, GitSnapshot, InjectPoint, NativeEvent, NativeStoreBinding,
    PendingRequest, ProcessIdentity, ProcessRecord, ProcessSnapshot, ProcessState, SessionUsage,
    SourceBatch, SourceGap, SourceGapAck, SubmitCommand, Turn, TurnOutcome, TurnResolutionSource,
    TurnState, TurnUsage, WorkspaceCancelOutcome, WorkspaceCreationOutcome, WorkspacePhase,
    WorkspacePreparation, WorkspacePreparationInput, WorkspaceRemovalOutcome, WorkspaceSetupArg,
    WorkspaceSetupOutcome, parse_agent_id,
};
pub use eliot_core::{Error, Result};
use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};
use serde::de::DeserializeOwned;
use serde_json::{Map, Value, json};
use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, HashSet},
    path::Path,
    sync::{Arc, OnceLock},
    time::{Duration, Instant},
};
use ulid::Ulid;
use workspace::recover_workspaces;

mod admission;
mod attention_lookup;
pub use attention_lookup::AttentionVersionReader;
mod attribution;
mod child_cleanup;
pub use child_cleanup::{ChildCleanupJob, ChildCleanupOutcome, ChildCleanupState};
mod command_children;
mod config_overlay;
mod context;
mod coordination;
pub use coordination::MAX_VAR_WRITE_GROUP;

mod digests;
mod dispatch;
pub use dispatch::{GroupedUserEventOutcome, HARNESS_UPGRADE_PRINCIPAL, MAX_DISPATCH_GROUP};
mod event_coverage;
mod fleet;
mod git;
mod goals;
mod handoff;
mod harness_checks;
pub use harness_checks::{HarnessCheckFailure, HarnessCheckRow};
mod hierarchy;
pub mod inference;
mod lifecycle;
pub use lifecycle::{PreparedRuleCoordination, RuleCoordinationDispatch, UserEventDispatch};

mod native_children;
pub mod overview;
mod reparent;
pub use native_children::{
    NATIVE_CHILD_ATTENTION_PAGE_SIZE, NativeChildrenAttention, NativeChildrenAttentionPage,
};
mod agent_edits;
mod agent_lifecycle;
mod auth_login;
mod native_events;
mod native_operation;
use native_operation::NativeOperation;
mod native_session_failure;
mod observer;
pub use coordination::PendingControllerWork;
mod owner_decisions;
mod owner_inbox;
pub use owner_decisions::{
    MissingWork, OwnerDecisionAdmission, OwnerInboxPage, OwnerProjection, StuckStates,
    WorkCommitProof, WorkCommitRequest,
};
mod chat_organization;
mod observer_live;
mod organization;
mod processes;
mod project_assignment;
mod project_broadcast;
mod project_transfer;
mod remote_managers;
mod resolution;
mod retention;
mod schema;
mod source_batches;
mod source_state;
pub use source_batches::{
    CLOSED_SOURCE_BATCH_LOCATION, PreparedSourceBatch, PreparedTaskSourceBatch, ReadyToolBatch,
};
mod source_handoff;
mod source_install;
mod switch;
pub use switch::{
    AutomaticHandoff, HANDOFF_QUEUED, HANDOFF_SETTLED, HANDOFF_WAITING,
    PROVIDER_CYBER_POLICY_REFUSED, PROVIDER_SWITCH_QUEUED, PROVIDER_SWITCH_SETTLED,
    PreparedSwitchBrief, SwitchContinuation, SwitchLaunchCheckout, SwitchLiveCheckout,
    SwitchReservation, SwitchWork,
};
mod check_runs;
mod swarm_usage;
pub use check_runs::{
    ExternalCiObservation, ExternalCiState, LocalScanWriter, LocalSecretScanRetry, ScanLaunch,
    SecretScanOutcome, SecretScanWork, TaskCheckOutcome, TaskCheckReceipt, TaskCheckRun,
    TaskCheckStep, TaskCheckWork, TaskDoneObservation, TaskDoneSubmission,
};
pub(crate) mod task_attempts;
mod task_integration;
mod tasks;
pub use task_attempts::{
    PreparedTaskStop, RemoteProviderStateClass, TASK_ADOPTION_PROJECT_DRIFT, TaskAnalysisAdmission,
    TaskAnalysisRoute, TaskClaimBlockerTransition, TaskClaimCandidate, TaskClaimInput,
    TaskClaimOutcome, TaskControllerAction, TaskCorrectionReadback, TaskDetectorSteer,
    TaskDispatchState, TaskInfraProbe, TaskIntegrationRework, TaskIntentKind, TaskIntentWork,
    TaskLaunchRefusal, TaskRemoteImportBinding, TaskRemoteRuntime, TaskRevisionOutcome,
    TaskRuntimeIntent, TaskStopCallback, TaskStopDecision, TaskStopProof, TaskTerminalReadback,
    TaskTurnAdmission, TaskTurnCapture, TaskWip, TaskWipPlan, TaskWorkspaceCustody,
    TaskWorkspaceCustodyRow, TaskWorkspaceHandoff, verdict_assignment_unavailable,
};
pub use task_integration::{
    IntegrationOutcome, IntegrationPhase, IntegrationRebuildInput, PreparedIntegrationRebuild,
    TaskCleanupEffect, TaskCleanupStep, TaskExternalCiProbe, TaskExternalCiWork, TaskForgeIntent,
    TaskForgeOutcome, TaskIntegrationStep, TaskPrIntent, TaskPrReceipt, TaskPublicationCandidate,
    TaskPublicationText, TaskPublicationWork, TaskPushAdmission, TaskPushTarget,
};
pub use tasks::{
    BOUND_LAUNCH_TASK_CREATE_METHOD, TASK_CYBER_POLICY_REFUSED, TaskAggregateReview,
    TaskControlReader, TaskCyberPolicyRefusal, TaskEditReceipt, TaskExport, TaskExportNotice,
    TaskExportReadiness, TaskLaunchBinding, TaskLaunchCheckBinding, read_task_control_store,
};
mod work_truth;
pub use work_truth::{HandoffTaskBinding, JournalTurn};
mod turn_recovery;
pub(crate) mod usage;
mod wakes;
pub use wakes::{AgentWakeRecord, AgentWakeTurnReadiness, agent_wake_delivery_args};
mod background_wakes;
pub use background_wakes::{
    BackgroundWakeArmContext, BackgroundWakeArmInput, BackgroundWakeRecord,
    BackgroundWakeToolWindow,
};
mod workspace;
