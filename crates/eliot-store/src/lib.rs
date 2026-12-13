#![forbid(unsafe_code)]

//! Durable L1 state for Agents, commands, native events, turns, and source acks.

// The call site identifies the statement without logging its SQL or parameters.
macro_rules! sql_site {
    () => {
        concat!(file!(), ":", line!(), ":", column!())
    };
    ($statement:literal) => {
        concat!(sql_site!(), " (", $statement, ")")
    };
}

macro_rules! sql_error {
    () => {
        |error| sql_error!(error)
    };
    (@ $statement:literal) => {
        |error| sql_error!(error, $statement)
    };
    ($error:expr) => {
        $crate::translate_sql_error($error, sql_site!(), false)
    };
    ($error:expr, $statement:literal) => {
        $crate::translate_sql_error(
            $error,
            sql_site!($statement),
            matches!($statement, "COMMIT" | "ROLLBACK"),
        )
    };
}

// Keep this projection in the order consumed by command_record_from_row.
macro_rules! command_record_select {
    () => {
        "SELECT id, principal, method, target, expected_generation, generation,
                expected_turn_id, turn_id, request_id, verb, args, state, outcome,
                created_at, updated_at, probe, selector, config_revision FROM commands"
    };
}

// A consumer claim commits the transition to dispatched before native I/O.
macro_rules! undispatched_swarm_note_sql {
    () => {
        "(verb='inject' AND principal GLOB 'swarm_note:*' AND state IN ('accepted','queued'))"
    };
}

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
mod launch_result;
mod online_backup;
use eliot_core::ErrorCode;
pub use launch_queue::{LAUNCH_SOURCE_SNAPSHOT_ARG, PendingLaunch};
pub use online_backup::{BackupBoundary, RuntimeSourceWatermark};
mod cleanup;
pub use cleanup::{
    CleanupInventoryPage, CleanupJobReceipt, RegisteredBranches, WorktreeScratchBinding,
    cleanup_worktree_command_id,
};
mod git_integration_custody;
mod projects;
pub use git_integration_custody::IntegrationCustody;
mod projection_readers;
mod provider_holds;
pub use projection_readers::ProjectionReaders;
mod restart_queue;
mod result_page;
mod settings;
pub use settings::SettingsRouteUpdate;
mod status_views;

pub use attribution::{WhoAttemptRow, WhoTaskAttributionRow, WhoTaskCommitCandidate, WhoWorkerRow};
pub use capacity::{
    CapacityIdentity, OwnedExitProof, RecordedProcess, RestartResumeCandidate, RetainedGeneration,
};
pub use command_children::{CommandChildrenPage, history_expired};
pub use config_overlay::AgentConfig;
pub use context::{ContextDispatch, SendInput, observe_context_digest_warnings};
pub use coordination::{
    GroupedVarSet, MailSendOutcome, MailSendResult, NoticeClaim, VarSetAudit, VarSetGroupOutcome,
};
pub use digests::{
    DigestRegisterOutcome, DigestRow, DigestTurn, PendingDigestRows, SkippedDigestRow,
    child_run_digest_id,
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
pub use retention::{RetentionReport, RetentionSpaceStatus, StoreCompactionReport};
pub use turn_recovery::{
    ActiveTurnRecovery, HistoricalTurn, HistoricalTurnCursor, NativeTurnProgress, RecoveredTurn,
    TurnStallEvidence,
};
pub use usage::ResolvedUsageScope;
pub use workspace::{
    MAX_WORKTREE_ACL_JOURNAL_BYTES, StandWorkspaceRecord, oversized_worktree_acl_journal,
};

/// Server-derived immutable input metadata carried by a prepared launch or send.
pub const LAUNCH_SOURCE_RULES_ARG: &str = "_launch_source_owner_rules";
pub const SEND_SOURCE_BASE_BYTES_ARG: &str = "_owner_rules_base_bytes";
pub const STAND_CHAT_PARENT_IDENTITY_ARG: &str = "_stand_chat_parent_identity";

pub fn input_before_owner_rules(command: &Command) -> Option<&str> {
    let input = command.args.get("text")?.as_str()?;
    match command.args.get(SEND_SOURCE_BASE_BYTES_ARG) {
        Some(bytes) => input.get(..usize::try_from(bytes.as_u64()?).ok()?),
        None => Some(input),
    }
}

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

struct InsertObservedChildArgs<'a> {
    project: &'a str,
    harness: &'a str,
    profile: &'a str,
    profile_snapshot: &'a str,
    native_scope: &'a str,
    native_ref: &'a str,
    parent: i64,
    root: i64,
    depth: i64,
    created_at: i64,
    chat: bool,
    project_scope: Option<&'a str>,
}
struct ResumeGenerationArgs<'a> {
    generation: i64,
    token: &'a str,
    updated_at: i64,
    id: i64,
    previous_generation: i64,
    native_scope: &'a str,
    native_ref: &'a str,
    clear_native: bool,
    profile_snapshot: Option<&'a str>,
}
struct CreateAgentArgs<'a> {
    project: &'a str,
    harness: &'a str,
    profile: &'a str,
    profile_snapshot: &'a str,
    workspace: &'a str,
    parent: Option<i64>,
    depth: i64,
    control: &'a str,
    profile_inherited: i64,
    created_at: i64,
    project_scope: Option<&'a str>,
    policy_applied: bool,
    policy_opt_out_reason: Option<&'a str>,
}

fn assign_worktree_path(c: &Connection, workspace: &str, id: i64) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE agents SET workspace = ?1 WHERE id = ?2",
        params![workspace, id],
    )
}
fn set_initial_workspace_state(
    c: &Connection,
    state: &str,
    updated_at: i64,
    id: i64,
) -> rusqlite::Result<usize> {
    c.execute("UPDATE agents SET state = ?1, updated_at = ?2 WHERE id = ?3 AND generation = 0 AND state = 'created'", params![state, updated_at, id])
}
fn move_agent_tree_node(
    c: &Connection,
    id: i64,
    parent: Option<i64>,
    root: i64,
    depth: i64,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE agents SET parent = ?2, root = ?3, depth = ?4 WHERE id = ?1",
        params![id, parent, root, depth],
    )
}
fn unarchive_observer(
    c: &Connection,
    updated_at: i64,
    id: i64,
    generation: i64,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE agents SET archived = 0, updated_at = ?1
             WHERE id = ?2 AND generation = ?3 AND archived = 1",
        params![updated_at, id, generation],
    )
}
fn advance_observer_generation(
    c: &Connection,
    generation: i64,
    updated_at: i64,
    id: i64,
    previous_generation: i64,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE agents SET generation = ?1, state = 'unknown', token = NULL, updated_at = ?2
        WHERE id = ?3 AND generation = ?4 AND observe_only = 1",
        params![generation, updated_at, id, previous_generation],
    )
}
fn mark_observer_unknown(
    c: &Connection,
    updated_at: i64,
    id: i64,
    generation: i64,
) -> rusqlite::Result<usize> {
    c.execute("UPDATE agents SET state = 'unknown', updated_at = ?1 WHERE id = ?2 AND generation = ?3 AND observe_only = 1", params![updated_at, id, generation])
}
fn clear_native_wake_interruption(
    c: &Connection,
    id: i64,
    generation: i64,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE agents SET native_wake_interrupted_generation = NULL
             WHERE id = ?1 AND native_wake_interrupted_generation = ?2",
        params![id, generation],
    )
}
fn insert_observed_child(
    c: &Connection,
    a: InsertObservedChildArgs<'_>,
) -> rusqlite::Result<usize> {
    c.execute(
        "INSERT INTO agents(generation, project, harness, profile, profile_snapshot,
                 native_scope, native_ref, state, origin, observe_only, token,
                 parent, root, depth, control, created_at, updated_at, chat, project_scope)
             VALUES (1, ?1, ?2, ?3, ?4, ?5, ?6, 'unknown', 'native', 1, NULL,
                 ?7, ?8, ?9, 'self', ?10, ?10, ?11, ?12)",
        params![
            a.project,
            a.harness,
            a.profile,
            a.profile_snapshot,
            a.native_scope,
            a.native_ref,
            a.parent,
            a.root,
            a.depth,
            a.created_at,
            a.chat,
            a.project_scope
        ],
    )
}
fn stop_observed_child(
    c: &Connection,
    updated_at: i64,
    id: i64,
    generation: i64,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE agents SET state = 'stopped', active_turn = NULL, pending = '[]', updated_at = ?1
             WHERE id = ?2 AND generation = ?3 AND state = 'unknown'",
        params![updated_at, id, generation],
    )
}
fn clear_custody_namespace(c: &Connection, id: i64, generation: i64) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE agents SET custody_namespace=NULL WHERE id=?1 AND generation=?2",
        params![id, generation],
    )
}
fn stop_idle_native(
    c: &Connection,
    updated_at: i64,
    id: i64,
    generation: i64,
) -> rusqlite::Result<usize> {
    c.execute("UPDATE agents AS a SET state = 'stopped', updated_at = ?1
         WHERE a.id = ?2 AND a.generation = ?3 AND a.state = 'idle' AND a.observe_only = 0
           AND TRIM(a.native_scope) <> '' AND TRIM(a.native_ref) <> ''
           AND a.active_turn IS NULL AND a.pending = '[]'
           AND NOT EXISTS (SELECT 1 FROM turns t WHERE t.agent = a.id
               AND t.generation = a.generation AND t.state IN ('running', 'unknown'))
           AND NOT EXISTS (SELECT 1 FROM pending_requests r WHERE r.agent = a.id
               AND r.generation = a.generation AND r.state = 'pending')
           AND NOT EXISTS (SELECT 1 FROM commands c WHERE c.target=a.id AND c.generation=a.generation
             AND (c.state IN ('dispatched','unknown') OR (c.state IN ('accepted','queued')
               AND NOT EXISTS (SELECT 1 FROM restart_deferred_sends d WHERE d.command_id=c.id))))", params![updated_at, id, generation])
}
fn mark_lost(c: &Connection, updated_at: i64, id: i64, generation: i64) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE agents SET state = 'lost', active_turn = NULL, pending = '[]',
                           token = NULL, updated_at = ?1
         WHERE id = ?2 AND generation = ?3",
        params![updated_at, id, generation],
    )
}
fn mark_failed(
    c: &Connection,
    updated_at: i64,
    id: i64,
    generation: i64,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE agents SET state = 'failed', active_turn = NULL, pending = '[]',
                           token = NULL, updated_at = ?1
         WHERE id = ?2 AND generation = ?3",
        params![updated_at, id, generation],
    )
}
fn mark_stopped(
    c: &Connection,
    updated_at: i64,
    id: i64,
    generation: i64,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE agents SET state = 'stopped', active_turn = NULL, pending = '[]',
                           token = NULL, updated_at = ?1
         WHERE id = ?2 AND generation = ?3",
        params![updated_at, id, generation],
    )
}
fn start_first_generation(
    c: &Connection,
    token: &str,
    updated_at: i64,
    profile_snapshot: Option<&str>,
    id: i64,
) -> rusqlite::Result<usize> {
    c.execute("UPDATE agents SET generation = 1, state = 'starting', token = ?1,
                                 updated_at = ?2,
                                 custody_namespace = (SELECT namespace FROM custody_binding WHERE singleton = 1),
                                 profile_snapshot = COALESCE(?3, profile_snapshot)
             WHERE id = ?4 AND generation = 0 AND state = 'created'", params![token, updated_at, profile_snapshot, id])
}
fn resume_generation(c: &Connection, a: ResumeGenerationArgs<'_>) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE agents
         SET generation = ?1, state = 'starting', active_turn = NULL,
             pending = '[]', token = ?2, updated_at = ?3,
             native_scope = CASE WHEN ?8 THEN NULL ELSE native_scope END,
             native_ref = CASE WHEN ?8 THEN NULL ELSE native_ref END,
             profile_snapshot = COALESCE(?9, profile_snapshot),
             custody_namespace = (SELECT namespace FROM custody_binding WHERE singleton = 1)
         WHERE id = ?4 AND generation = ?5
           AND state IN ('stopped', 'failed', 'lost')
           AND active_turn IS NULL AND native_scope = ?6 AND native_ref = ?7",
        params![
            a.generation,
            a.token,
            a.updated_at,
            a.id,
            a.previous_generation,
            a.native_scope,
            a.native_ref,
            a.clear_native,
            a.profile_snapshot
        ],
    )
}
fn record_native_wake_interruption(
    c: &Connection,
    generation: i64,
    id: i64,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE agents SET native_wake_interrupted_generation = ?1 WHERE id = ?2",
        params![generation, id],
    )
}
fn set_legacy_routing_account(c: &Connection, account: &str, id: i64) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE agents SET routing_account = ?1 WHERE id = ?2",
        params![account, id],
    )
}
fn set_accepted_routing_account(
    c: &Connection,
    account: &str,
    binding: &str,
    id: i64,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE agents SET routing_account = ?1,
             profile_snapshot = json_set(profile_snapshot, '$.accepted_route_binding', json(?2))
         WHERE id = ?3",
        params![account, binding, id],
    )
}
fn reserve_capacity_generation(
    c: &Connection,
    generation: i64,
    id: i64,
    expected: Option<i64>,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE agents SET capacity_generation = ?1
             WHERE id = ?2 AND capacity_generation IS ?3",
        params![generation, id, expected],
    )
}
fn release_capacity_generation(
    c: &Connection,
    id: i64,
    generation: i64,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE agents SET capacity_generation = NULL
         WHERE id = ?1 AND capacity_generation = ?2",
        params![id, generation],
    )
}
fn set_archived(
    c: &Connection,
    archived: bool,
    updated_at: i64,
    id: i64,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE agents SET archived=?1,updated_at=?2 WHERE id=?3",
        params![archived, updated_at, id],
    )
}
fn clear_deleted_agent_links(c: &Connection) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE agents SET parent=NULL,root=NULL WHERE id IN (SELECT id FROM deleted_agents)",
        [],
    )
}
fn delete_selected_agents(c: &Connection) -> rusqlite::Result<usize> {
    c.execute(
        "DELETE FROM agents WHERE id IN (SELECT id FROM deleted_agents)",
        [],
    )
}
fn create_agent(c: &Connection, a: CreateAgentArgs<'_>) -> rusqlite::Result<usize> {
    c.execute("INSERT INTO agents(generation, project, harness, profile,
                                profile_snapshot, workspace, state,
                                parent, depth, control, profile_inherited,
                                created_at, updated_at, project_scope, policy_applied, policy_opt_out_reason)
             VALUES (0, ?1, ?2, ?3, ?4, ?5, 'created', ?6, ?7, ?8, ?9, ?10, ?10, ?11, ?12, ?13)", params![a.project, a.harness, a.profile, a.profile_snapshot, a.workspace, a.parent, a.depth, a.control, a.profile_inherited, a.created_at, a.project_scope, a.policy_applied, a.policy_opt_out_reason])
}
fn inherit_chat(c: &Connection, id: i64) -> rusqlite::Result<usize> {
    c.execute("UPDATE agents SET chat=1 WHERE id=?1", params![id])
}
fn set_private_chat_workspace(c: &Connection, workspace: &str, id: i64) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE agents SET chat=1,workspace=?1 WHERE id=?2",
        params![workspace, id],
    )
}
fn set_profile_choice(c: &Connection, choice: &str, id: i64) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE agents SET profile_choice=?1 WHERE id=?2",
        params![choice, id],
    )
}
fn set_root(c: &Connection, root: i64, id: i64) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE agents SET root = ?1 WHERE id = ?2",
        params![root, id],
    )
}

const MAX_PAGE_ENTRIES: usize = 1_000;

fn mark_deleted_children_pruned(c: &Connection) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE commands SET children_pruned=1 WHERE id IN (
             SELECT c.parent_command FROM deleted_commands d JOIN commands c ON c.id=d.id
             WHERE c.parent_command NOT IN (SELECT id FROM deleted_commands))",
        [],
    )
}

fn set_command_config_revision(c: &Connection, revision: i64, id: &str) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE commands SET config_revision = ?1 WHERE id = ?2",
        params![revision, id],
    )
}

fn inherit_command_config_revision(c: &Connection, id: &str) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE commands SET config_revision = 1 WHERE id = ?1",
        [id],
    )
}

fn stamp_send_command_config(
    c: &Connection,
    revision: i64,
    assignment_usage: Option<&str>,
    id: &str,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE commands SET config_revision = ?1, assignment_usage = ?2 WHERE id = ?3",
        params![revision, assignment_usage, id],
    )
}

fn move_steer_to_next_input(
    c: &Connection,
    id: &str,
    outcome: &str,
    updated_at: i64,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE commands SET args = json_set(args, '$.point', 'next_input'),
            turn_id = NULL, state = 'accepted', outcome = ?2, updated_at = ?3 WHERE id = ?1",
        params![id, outcome, updated_at],
    )
}

fn set_command_turn_id(c: &Connection, turn_id: &str, id: &str) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE commands SET turn_id = ?1 WHERE id = ?2",
        params![turn_id, id],
    )
}

fn capture_stop_expected_turn(c: &Connection, turn_id: &str, id: &str) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE commands SET expected_turn_id = ?1
             WHERE id = ?2 AND state IN ('accepted', 'queued')",
        params![turn_id, id],
    )
}

fn link_interrupt_fallback_stop(
    c: &Connection,
    interrupt_id: &str,
    stop_id: &str,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE commands SET parent_command = ?1, link_kind = 'interrupt_stop', ordinal = 0
                 WHERE id = ?2",
        params![interrupt_id, stop_id],
    )
}

fn set_command_outcome(c: &Connection, outcome: &str, id: &str) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE commands SET outcome=?1 WHERE id=?2",
        params![outcome, id],
    )
}

fn link_handoff_child(
    c: &Connection,
    parent: &str,
    ordinal: i64,
    child: &str,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE commands SET parent_command=?1,link_kind='handoff',ordinal=?2 WHERE id=?3",
        params![parent, ordinal, child],
    )
}

fn refresh_handoff_parent(
    c: &Connection,
    brief_state: &str,
    successor_gate: &str,
    updated_at: i64,
    parent: &str,
) -> rusqlite::Result<usize> {
    c.execute("UPDATE commands SET outcome=json_set(outcome,'$.brief_state',?1,'$.successor_gate',?2),updated_at=?3 WHERE id=?4",params![brief_state,successor_gate,updated_at,parent])
}

fn link_selector_child(
    c: &Connection,
    parent: &str,
    link_kind: &str,
    ordinal: i64,
    child: &str,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE commands
                 SET parent_command = ?1, link_kind = ?2, ordinal = ?3
                 WHERE id = ?4 AND parent_command IS NULL
                   AND link_kind IS NULL AND ordinal IS NULL",
        params![parent, link_kind, ordinal, child],
    )
}

fn bind_owner_stop_to_send_turn(
    c: &Connection,
    turn_id: &str,
    agent: i64,
    generation: i64,
    send_command_id: &str,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE commands SET expected_turn_id = ?1
         WHERE target = ?2 AND generation = ?3 AND verb = 'stop' AND principal = 'owner'
           AND state IN ('dispatched','unknown') AND expected_turn_id IS NULL
           AND EXISTS (
             SELECT 1 FROM events AS stop_dispatch
             WHERE stop_dispatch.agent=?2 AND stop_dispatch.generation=?3
               AND stop_dispatch.kind='command.dispatched'
               AND json_extract(stop_dispatch.data,'$.command_id')=commands.id
               AND stop_dispatch.seq > (
                 SELECT MAX(send_dispatch.seq) FROM events AS send_dispatch
                 WHERE send_dispatch.agent=?2 AND send_dispatch.generation=?3
                   AND send_dispatch.kind='command.dispatched'
                   AND json_extract(send_dispatch.data,'$.command_id')=?4
               )
           )",
        params![turn_id, agent, generation, send_command_id],
    )
}

fn apply_send_turn(
    c: &Connection,
    turn_id: &str,
    outcome: &str,
    updated_at: i64,
    id: &str,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE commands SET state = 'applied', turn_id = ?1, outcome = ?2,
                             updated_at = ?3 WHERE id = ?4",
        params![turn_id, outcome, updated_at, id],
    )
}

fn reject_unqueued_send(
    c: &Connection,
    outcome: &str,
    updated_at: i64,
    id: &str,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE commands SET state = 'rejected', outcome = ?1, updated_at = ?2 WHERE id = ?3",
        params![outcome, updated_at, id],
    )
}

fn promote_deferred_sends(
    tx: &Transaction<'_>,
    agent: i64,
    generation: i64,
    updated_at: i64,
) -> rusqlite::Result<Vec<String>> {
    let mut statement = tx.prepare_cached(
        "UPDATE commands SET generation=?2, updated_at=?3
         WHERE target=?1 AND generation<?2 AND verb='send' AND state IN ('accepted','queued')
           AND EXISTS (SELECT 1 FROM restart_deferred_sends d
               JOIN agents a ON a.id=?1 AND a.generation=?2
                 AND a.state IN ('idle','busy','waiting')
                 AND a.native_scope=d.native_scope AND a.native_ref=d.native_ref
               WHERE d.command_id=commands.id)
         RETURNING id",
    )?;
    statement
        .query_map(params![agent, generation, updated_at], |row| {
            row.get::<_, String>(0)
        })?
        .collect()
}

fn detach_first_message_commands<'a>(
    tx: &Transaction<'_>,
    ids: impl Iterator<Item = &'a str> + Clone,
) -> rusqlite::Result<()> {
    let mut pinned = ids.peekable();
    if pinned.peek().is_none() {
        return Ok(());
    }
    let mut mark = tx.prepare(
        "UPDATE commands SET children_pruned = 1 WHERE id = ?1
           AND EXISTS (SELECT 1 FROM commands child WHERE child.parent_command = ?1)",
    )?;
    let mut detach = tx.prepare(
        "UPDATE commands SET parent_command = NULL, link_kind = NULL, ordinal = NULL
         WHERE id = ?1 AND parent_command IS NOT NULL",
    )?;
    for id in pinned.clone() {
        mark.execute([id])?;
    }
    for id in pinned {
        detach.execute([id])?;
    }
    Ok(())
}

struct CommandDeleter<'a> {
    statement: rusqlite::Statement<'a>,
}

impl CommandDeleter<'_> {
    fn delete(&mut self, id: &str) -> rusqlite::Result<usize> {
        self.statement.execute([id])
    }
}

fn prepare_command_deleter<'a>(tx: &'a Transaction<'_>) -> rusqlite::Result<CommandDeleter<'a>> {
    Ok(CommandDeleter {
        statement: tx.prepare("DELETE FROM commands WHERE id=?1")?,
    })
}

fn record_switch_source_stop(
    c: &Connection,
    stop_id: &str,
    switch_id: &str,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE commands SET args=json_set(args, '$.switch_source_stop_command', ?1)
                 WHERE id=?2",
        params![stop_id, switch_id],
    )
}

fn link_switch_source_stop(
    c: &Connection,
    switch_id: &str,
    stop_id: &str,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE commands SET parent_command=?1,link_kind='switch',ordinal=3 WHERE id=?2",
        params![switch_id, stop_id],
    )
}

fn set_switch_checkout_args(
    c: &Connection,
    args: &str,
    switch_id: &str,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE commands SET args=?1 WHERE id=?2",
        params![args, switch_id],
    )
}

fn link_switch_launch(c: &Connection, switch_id: &str, launch_id: &str) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE commands SET parent_command=?1,link_kind='switch',ordinal=0 WHERE id=?2",
        params![switch_id, launch_id],
    )
}

fn link_switch_handoff(
    c: &Connection,
    switch_id: &str,
    handoff_id: &str,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE commands SET parent_command=?1,link_kind='switch',ordinal=1 WHERE id=?2",
        params![switch_id, handoff_id],
    )
}

fn link_switch_disposal(
    c: &Connection,
    switch_id: &str,
    disposal_id: &str,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE commands SET parent_command=?1,link_kind='switch',ordinal=2 WHERE id=?2",
        params![switch_id, disposal_id],
    )
}

fn refresh_disposal_parent_command(
    c: &Connection,
    command_id: &str,
    state: CommandState,
    updated_at: i64,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE commands SET outcome=json_set(outcome,'$.disposal_state',?2,'$.disposal_reason',
             (SELECT json_extract(outcome,'$.message') FROM commands WHERE id=?1)), updated_at=?3
         WHERE id=(SELECT parent_command FROM commands WHERE id=?1 AND link_kind='switch' AND ordinal=2 AND verb='stop')
           AND method='swarm.switch' AND state='failed' AND json_extract(outcome,'$.disposal_command')=?1",
        params![command_id, state.as_str(), updated_at],
    )
}
/// Legacy subject copies have the daemon's thread and report or recovery
/// envelope for this recipient. A matching thread alone can be ordinary mail.
const LEGACY_ATTENTION_ADVISORY_MAIL_PREDICATE: &str =
    "sender IN ('owner', 'swarm') AND thread GLOB 'attention-*-advisory'
     AND (text GLOB ('Eliot attention report for Agent a' || recipient || ' generation *. Incident *')
          OR text GLOB ('Eliot attention recovery for Agent a' || recipient || ' generation *. Incident *'))
     AND text GLOB '*See the structured x.user.agent.attention event for details.'";
const MAX_PAGE_BYTES: usize = 900 * 1024;
const MAX_NATIVE_FAMILIES: i64 = 9;
const RETRY_WINDOW_MS: i64 = 24 * 60 * 60 * 1_000;
const EXTERNAL_CALL_RETRY_WINDOW_MS: i64 = 7 * 24 * 60 * 60 * 1_000;
/// Allowed generator-clock skew for ULID age checks. A mutation id timestamp
/// may run ahead of the Store commit clock by up to this margin; admission
/// refuses anything further ahead, and retention keeps rows long enough that
/// such an id still reads `id_expired` after pruning. See
/// docs/spec/configuration.md (daemon retention).
const RETRY_CLOCK_SKEW_MS: i64 = 5 * 60 * 1_000;
const COMMAND_METHOD: &str = "command.submit";
const INITIAL_SOURCE: &str = "stream";
const PROCESS_SOURCE: &str = "os";
const WORKSPACE_PROCESS_SOURCE: &str = "workspace_process";
const GIT_SOURCE: &str = "git";
/// Rows that still block drain, excluding passive Swarm notes and pruned
/// observer attach/detach noise. Shared by the bounded list and its total so the
/// drain report can mark truncation honestly for any omission (the list
/// bound or the page byte bound trimming full command rows).
const UNSETTLED_COMMANDS_WHERE: &str = concat!(
    "state IN ('accepted', 'queued', 'dispatched', 'unknown') AND NOT ",
    undispatched_swarm_note_sql!(),
    "
                  AND NOT (state = 'unknown' AND verb IN ('attach','detach')
                    AND EXISTS(SELECT 1 FROM agents a WHERE a.id = commands.target AND a.observe_only = 1)
                    AND NOT EXISTS(SELECT 1 FROM source_state s WHERE s.agent = commands.target
                        AND s.source NOT IN ('daemon','os','git','workspace_process') AND s.state = 'open'))
                  AND NOT (state = 'queued' AND target IS NOT NULL AND EXISTS (
                    SELECT 1 FROM agents a WHERE a.id = commands.target
                      AND (commands.generation < a.generation OR (
                        commands.generation = a.generation AND (
                          a.state IN ('stopped','failed','lost')
                          OR EXISTS(SELECT 1 FROM agent_successors h WHERE h.agent = a.id
                              AND h.generation = commands.generation))))))"
);
// Deferred Swarm notes can wait for a post-restart safe point. A claimed
// note is dispatched and remains subject to the ordinary settlement gate.
// Older-generation queued rows cannot dispatch. Future-generation inputs
// may still acquire their binding and must retain their drain gate.
const RESTART_COMMANDS_WHERE: &str = "state = 'dispatched'
    OR (state IN ('accepted', 'queued') AND NOT (
            verb = 'inject' AND principal GLOB 'swarm_note:*'
            AND COALESCE(json_extract(args, '$.point'), '') IN ('next_input', 'turn_safe_point')
        ) AND NOT EXISTS (SELECT 1 FROM restart_deferred_sends d WHERE d.command_id = commands.id)
        AND NOT (state = 'queued' AND target IS NOT NULL AND EXISTS (
            SELECT 1 FROM agents a WHERE a.id = commands.target
              AND (commands.generation < a.generation OR (
                commands.generation = a.generation AND (
                  a.state IN ('stopped','failed','lost')
                  OR EXISTS(SELECT 1 FROM agent_successors h WHERE h.agent = a.id
                      AND h.generation = commands.generation))))
        )))";

pub struct RestartCommandBlocker {
    pub id: String,
    pub verb: String,
    pub state: String,
    pub stage: String,
    pub agent: Option<String>,
    pub workspace_stop: Option<String>,
}

fn restart_exited_agents_on(
    connection: &Connection,
    owned: &[(String, i64)],
) -> Result<Vec<(String, i64)>> {
    let mut statement = connection
        .prepare_cached(
            "SELECT id,generation FROM agents
             WHERE observe_only=0 AND state IN ('busy','waiting') AND generation>0 ORDER BY id",
        )
        .map_err(sql_error!())?;
    let rows = statement
        .query_map([], |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)))
        .map_err(sql_error!())?;
    let mut exited = Vec::new();
    for row in rows {
        let (agent, generation) = row.map_err(sql_error!())?;
        let key = (format_agent_id(agent), generation);
        if !owned.contains(&key)
            && capacity::has_process_custody_exit_tx(connection, agent, generation)?
        {
            exited.push(key);
        }
    }
    Ok(exited)
}

fn has_restart_work_on(
    connection: &Connection,
    lossless: bool,
    exited: &[(String, i64)],
) -> Result<bool> {
    let needs_idle = core::api::SUPPORTED_HARNESSES
        .iter()
        .filter(|harness| core::api::HarnessCapabilities::of(harness).restart_requires_idle)
        .collect::<Vec<_>>();
    let exited = encode_json(&exited)?;
    let active: bool = connection
        .prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM agents WHERE observe_only=0 AND
           (state IN ('created','starting') OR
            ((active_turn IS NOT NULL OR state IN ('busy','waiting'))
              AND (?1 OR harness IN (SELECT value FROM json_each(?2)))))
           AND NOT EXISTS (SELECT 1 FROM json_each(?3)
               WHERE json_extract(value,'$[0]')='a'||agents.id
                 AND json_extract(value,'$[1]')=agents.generation))",
        )
        .map_err(sql_error!())?
        .query_row(
            params![lossless, encode_json(&needs_idle)?, exited],
            |row| row.get(0),
        )
        .map_err(sql_error!())?;
    if active {
        return Ok(true);
    }
    // The advisory gate may skip exact generations the seal will settle.
    // The seal reruns this gate after settlement with an empty list.
    let sql = format!(
        "SELECT EXISTS(SELECT 1 FROM commands WHERE ({RESTART_COMMANDS_WHERE})
         AND NOT EXISTS (SELECT 1 FROM json_each(?1)
             WHERE json_extract(value,'$[0]')='a'||commands.target
               AND json_extract(value,'$[1]')=commands.generation))"
    );
    connection
        .prepare_cached(&sql)
        .map_err(sql_error!())?
        .query_row([exited], |row| row.get(0))
        .map_err(sql_error!())
}
const COMMAND_RECORD_SELECT: &str = command_record_select!();
/// Live Agent rows that can still produce work. Shared by the bounded drain
/// list and its total for the same honest-truncation reason as unsettled
/// commands.
const NONTERMINAL_AGENTS_WHERE: &str =
    "observe_only = 0 AND state IN ('created', 'starting', 'idle', 'busy', 'waiting')";
// Keep all row readers in exactly the order used by agent_record_from_row.
macro_rules! agent_record_columns {
    () => {
        "agents.id, agents.generation, agents.name, agents.project, agents.harness, agents.profile,
         agents.profile_snapshot, agents.native_scope, agents.native_ref, agents.workspace, agents.effective,
         agents.pending, agents.state, agents.active_turn, agents.created_at, agents.updated_at,
         agents.origin, agents.observe_only, (agents.token IS NOT NULL AND agents.observe_only = 0),
         agents.parent, agents.root, agents.depth, agents.control, agents.profile_inherited,
         agents.profile_choice, agents.archived, agents.chat, agents.project_scope, agents.policy_opt_out_reason"
    };
}
const AGENT_RECORD_COLUMNS: &str = agent_record_columns!();
const LIST_NONTERMINAL_AGENTS_COLUMNS: &str =
    concat!("SELECT ", agent_record_columns!(), " FROM agents");
// Startup scans after Runtime adoption and loss reconciliation. A live Agent
// can recover a planned-update SEND for its exact native binding even when
// adoption kept its generation. A process-loss SEND still needs an applied
// Resume admitted after it.
const RECOVER_ACCEPTED_COMMAND_FILTER: &str =
    "state IN ('accepted', 'queued', 'dispatched', 'unknown') AND (((
       (((state = 'accepted' AND (principal = 'owner' OR verb = 'send'))
          OR (state = 'queued' AND verb = 'send')) AND parent_command IS NULL
        AND selector IS NULL
        AND NOT EXISTS (SELECT 1 FROM workspaces w
            WHERE w.agent = commands.target AND w.start_command_id = commands.id))
       OR (link_kind = 'handoff' AND state IN ('accepted','queued'))
       OR (verb = 'worktree.remove' AND state = 'queued')
       OR (link_kind = 'switch' AND ordinal = 0 AND verb = 'launch' AND state = 'accepted'
           AND EXISTS (SELECT 1 FROM commands p WHERE p.id = commands.parent_command
                       AND p.method = 'swarm.switch' AND p.state = 'dispatched')
           AND NOT EXISTS (SELECT 1 FROM workspaces w WHERE w.agent = commands.target AND w.start_command_id = commands.id))
       OR (link_kind = 'switch' AND ordinal = 2 AND verb = 'stop' AND state = 'accepted'
           AND EXISTS (SELECT 1 FROM commands p WHERE p.id = commands.parent_command
                       AND p.method = 'swarm.switch' AND p.state = 'failed')))
       AND NOT EXISTS (SELECT 1 FROM restart_deferred_sends d WHERE d.command_id=commands.id))
       OR (verb = 'send' AND state IN ('accepted', 'queued') AND turn_id IS NULL
           AND EXISTS (SELECT 1 FROM restart_deferred_sends d
               JOIN agents a ON a.id=commands.target AND a.generation=commands.generation
                 AND a.state IN ('idle','busy','waiting') AND a.archived=0 AND a.observe_only=0
                 AND a.native_scope=d.native_scope AND a.native_ref=d.native_ref
               WHERE d.command_id=commands.id AND d.sealed=1
                 AND (d.restart_id NOT GLOB 'process-loss:*' OR EXISTS (
                     SELECT 1 FROM commands resumed
                     WHERE resumed.target=a.id AND resumed.generation=a.generation
                       AND resumed.verb='resume' AND resumed.state='applied'
                       AND resumed.rowid>commands.rowid)))))";

// The local event and Applied receipt commit together. A targetless user
// event still in Dispatched has no committed effect and can finish at startup.
const RECOVER_DISPATCHED_USER_EVENT_FILTER: &str =
    "state = 'dispatched' AND verb IN ('notify', 'emit') AND target IS NULL AND generation IS NULL";

/// Retained-unresolved unknowns as a SQL predicate over durable Store facts
/// (on the `commands` table, without alias): a stored `unknown` command whose
/// target Agent generation has no live process, no open turn or reader behind
/// exactly that generation. Terminal generations (`stopped`/`failed`/`lost`)
/// retire unconditionally; rows on fenced generations are residue, so an open
/// source or a live turn only backs the command while the Agent is still on
/// that generation. Only a recorded turn matching the Agent's live turn
/// backs the command; an unknown with no turn never reads as turn-backed.
/// The predicate is exhaustive over all unknowns (no page cap) and
/// binds no id lists, so excluding it never approaches the SQLite variable
/// limit no matter how many unknowns are retained.
const RETAINED_UNKNOWN_PREDICATE: &str = "state = 'unknown'
    AND target IS NOT NULL AND generation IS NOT NULL
    AND EXISTS (
        SELECT 1 FROM agents a WHERE a.id = commands.target
        AND NOT EXISTS (
            SELECT 1 FROM processes p
            WHERE (p.owner = 'agent:a' || commands.target || '#' || commands.generation
                OR p.owner = 'workspace:a' || commands.target || '#' || commands.generation)
              AND p.state IN ('running', 'unknown')
        )
        AND NOT (commands.turn_id IS NOT NULL AND commands.turn_id IS a.active_turn)
        AND NOT (a.generation = commands.generation AND a.active_turn IS NOT NULL)
        AND (
            a.state IN ('stopped', 'failed', 'lost')
            OR a.generation != commands.generation
            OR NOT EXISTS (
                SELECT 1 FROM source_state s
                WHERE s.agent = a.id AND s.generation = commands.generation
                  AND s.source NOT IN ('daemon', 'os', 'git', 'workspace_process')
                  AND s.state = 'open'
            )
        )
    )";

const LIST_PROCESSES_FIRST_PAGE_SQL: &str =
    "SELECT host_boot_id, pid, start_time, owner, role, state, exit_code, updated_at
             FROM processes WHERE owner = ?1
             ORDER BY host_boot_id, pid, start_time LIMIT ?2";
const LIST_PROCESSES_CURSOR_PAGE_SQL: &str =
    "SELECT host_boot_id, pid, start_time, owner, role, state, exit_code, updated_at
             FROM processes WHERE owner = ?1
               AND (host_boot_id, pid, start_time) > (?2, ?3, ?4)
             ORDER BY host_boot_id, pid, start_time LIMIT ?5";

macro_rules! db {
    ($expression:expr) => {
        $expression.map_err(sql_error!())?
    };
    ($expression:expr, $statement:literal) => {
        $expression.map_err(sql_error!(@ $statement))?
    };
}

/// Candidate `c` is an admitted launch or user SEND, including an explicit
/// Resume's linked input and a handoff brief: the brief is the successor's
/// first Owner task text when its launch carries none. Use the same predicate
/// for admission and backfill. The trim set is Unicode White_Space, matching
/// Rust's command validation.
pub(crate) const FIRST_OWNER_MESSAGE_PREDICATE: &str = "
    c.principal = 'owner'
    AND c.state <> 'rejected'
    AND json_extract(c.cause, '$.rule') IS NULL
    AND c.verb IN ('launch', 'send')
    AND json_type(c.args, '$.text') = 'text'
    AND trim(json_extract(c.args, '$.text'),
             char(9,10,11,12,13,32,133,160,5760,8192,8193,8194,8195,8196,
                  8197,8198,8199,8200,8201,8202,8232,8233,8239,8287,12288)) <> ''
    AND (c.verb = 'launch' AND json_type(c.args, '$._provider_probe') IS NULL
         OR c.verb = 'send' AND json_type(c.args, '$.notice_kind') IS NULL
         AND (c.parent_command IS NULL OR c.link_kind = 'selector'
              OR c.link_kind = 'handoff' AND EXISTS (
                  SELECT 1 FROM commands p WHERE p.id = c.parent_command
                    AND p.verb = 'handoff')
              OR c.link_kind = 'send' AND EXISTS (
                  SELECT 1 FROM commands p WHERE p.id = c.parent_command
                    AND p.verb = 'resume'
                    AND json_type(p.args, '$.continue_from_stop') IS NULL
                    AND NOT EXISTS (SELECT 1 FROM restart_resume_intents r
                                    WHERE r.command_id = p.id))))
";

/// Pin the first Owner input once its command and links have been admitted.
pub(crate) fn pin_first_owner_message_tx(tx: &Transaction<'_>, command: &str) -> Result<()> {
    db!(tx.execute(
        &format!(
            "UPDATE agents SET first_owner_command = ?1
             WHERE id = (SELECT target FROM commands WHERE id = ?1)
               AND first_owner_command IS NULL AND (parent IS NULL OR chat = 1)
               AND EXISTS (SELECT 1 FROM commands c WHERE c.id = ?1
                           AND {FIRST_OWNER_MESSAGE_PREDICATE})"
        ),
        [command],
    ));
    Ok(())
}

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
pub const MAX_OWNER_SUBMISSION_GROUP: usize = MAX_VAR_WRITE_GROUP;
/// Bounded so one grouped admission hold stays near a single admission hold:
/// a command item costs roughly a millisecond of preflight and transaction
/// body, and rare single-acquisition operations must not wait behind a long
/// atomic group. The shared FULL-WAL COMMIT keeps most of its amortization.
pub const MAX_COMMAND_SUBMIT_GROUP: usize = 8;
/// Backpressure bound for submissions waiting for a group. Larger than the
/// group cap: bursts wait for the next short group instead of failing.
pub const MAX_COMMAND_SUBMIT_QUEUE: usize = 128;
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

#[derive(Clone, Debug)]
pub struct NativeBranchSwitchCandidate {
    pub agent: String,
    pub generation: i64,
    pub start_seq: i64,
    pub terminal_seq: i64,
    pub started_at_ms: i64,
    pub completed_at_ms: i64,
}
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
mod native_session_failure;
mod observer;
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
    CLOSED_SOURCE_BATCH_LOCATION, CompletionWorktreeCapture, PreparedSourceBatch, ReadyToolBatch,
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
    ExternalCiObservation, ExternalCiState, LocalScanWriter, LocalSecretScanRetry,
    SecretScanOutcome, SecretScanWork, TaskCheckOutcome, TaskCheckReceipt, TaskCheckRun,
    TaskCheckStep, TaskCheckWork, TaskDoneObservation, TaskDoneSubmission,
};
pub(crate) mod task_attempts;
mod task_integration;
mod tasks;
pub use task_attempts::{
    RemoteProviderStateClass, TASK_ADOPTION_PROJECT_DRIFT, TaskAnalysisAdmission,
    TaskAnalysisRoute, TaskClaimBlockerTransition, TaskClaimCandidate, TaskClaimInput,
    TaskClaimOutcome, TaskCorrectionReadback, TaskDetectorSteer, TaskDispatchState, TaskInfraProbe,
    TaskIntegrationRework, TaskIntentKind, TaskIntentWork, TaskLaunchRefusal,
    TaskRemoteImportBinding, TaskRemoteRuntime, TaskRevisionOutcome, TaskRuntimeIntent,
    TaskStopCallback, TaskStopDecision, TaskStopProof, TaskTerminalReadback, TaskTurnAdmission,
    TaskTurnCapture, TaskWip, TaskWorkspaceCustody, TaskWorkspaceCustodyRow, TaskWorkspaceHandoff,
    verdict_assignment_unavailable,
};
pub use task_integration::{
    IntegrationOutcome, IntegrationPhase, IntegrationRebuildInput, TaskCleanupEffect,
    TaskCleanupStep, TaskExternalCiProbe, TaskExternalCiWork, TaskForgeIntent, TaskForgeOutcome,
    TaskIntegrationStep, TaskPrIntent, TaskPrReceipt, TaskPublicationCandidate,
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

/// Freeze the Owner-rules snapshot of `generation` inside the transaction
/// that commits that generation, so the column always describes the Agent's
/// current generation. An unchanged digest keeps the stored receipt, delivery
/// state and input binding; a changed digest stores the pending view, and
/// `None` clears the slot.
/// A read-only connection to a stopped daemon's Store, or `None` when the
/// file or the named table does not exist yet.
pub(crate) fn open_stopped_store_table(db_path: &Path, table: &str) -> Result<Option<Connection>> {
    if !db_path.exists() {
        return Ok(None);
    }
    let connection = Connection::open_with_flags(
        db_path,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .map_err(sql_error!())?;
    connection
        .busy_timeout(std::time::Duration::from_secs(5))
        .map_err(sql_error!())?;
    let exists: bool = connection
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name=?1)",
            [table],
            |row| row.get(0),
        )
        .map_err(sql_error!())?;
    Ok(exists.then_some(connection))
}

pub(crate) fn freeze_generation_owner_rules_tx(
    tx: &rusqlite::Transaction<'_>,
    agent_num: i64,
    generation: i64,
    snapshot: Option<&OwnerRulesSnapshot>,
) -> Result<()> {
    let retained: Option<String> = db!(tx.query_row(
        "SELECT owner_rules_delivery FROM agents WHERE id = ?1 AND generation = ?2",
        params![agent_num, generation],
        |row| row.get(0),
    ));
    let retained = retained
        .as_deref()
        .map(decode_owner_rules_delivery)
        .transpose()?;
    let frozen = match (retained, snapshot) {
        (None, None) => return Ok(()),
        (Some(mut stored), Some(snapshot)) if stored.view.digest == snapshot.view.digest => {
            if stored.view.method != snapshot.view.method
                || stored.view.status == OwnerRulesDeliveryStatus::Delivered
                || stored.first_input.is_some()
                || snapshot.first_input.is_none()
            {
                return Ok(());
            }
            stored.first_input.clone_from(&snapshot.first_input);
            Some(stored)
        }
        (_, snapshot) => snapshot.map(|snapshot| StoredOwnerRulesDelivery {
            view: snapshot.view.clone(),
            input_command_id: None,
            first_input: snapshot.first_input.clone(),
        }),
    };
    let encoded = frozen.as_ref().map(encode_json).transpose()?;
    let changed = db!(tx.execute(
        "UPDATE agents SET owner_rules_delivery = ?1 WHERE id = ?2 AND generation = ?3",
        params![encoded, agent_num, generation],
    ));
    if changed != 1 {
        return Err(Error::new(
            ErrorCode::StaleGeneration,
            "Agent generation changed before its owner rules were frozen",
        ));
    }
    Ok(())
}

fn decode_owner_rules_delivery(value: &str) -> Result<StoredOwnerRulesDelivery> {
    let stored: StoredOwnerRulesDelivery = serde_json::from_str(value).map_err(|_| {
        Error::new(
            ErrorCode::Internal,
            "stored owner rules delivery is invalid",
        )
    })?;
    stored.view.validate()?;
    if let Some(text) = stored.first_input.as_deref() {
        validate_frozen_owner_rules(&stored.view, text)?;
    }
    Ok(stored)
}

fn validate_frozen_owner_rules(view: &OwnerRulesDeliveryView, text: &str) -> Result<()> {
    if view.method != core::api::OwnerRulesDeliveryMethod::FirstInput
        || text.len() > core::api::MAX_OWNER_RULES_BYTES
        || core::api::inference::sha256_hex(text.as_bytes()) != view.digest
    {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "frozen owner rules do not match their receipt",
        ));
    }
    Ok(())
}

/// SQLite failure metadata safe to retain independently of the input values.
pub struct SqliteDiagnostic {
    pub statement: &'static str,
    pub primary_code: Option<i32>,
    pub extended_code: Option<i32>,
    pub input_offset: Option<i32>,
}

type SqliteErrorObserver = fn(&Error, SqliteDiagnostic);
static SQLITE_ERROR_OBSERVER: OnceLock<SqliteErrorObserver> = OnceLock::new();

/// Install a process-local sink for Store SQLite diagnostics.
pub fn observe_sqlite_errors(observer: SqliteErrorObserver) {
    let _ = SQLITE_ERROR_OBSERVER.set(observer);
}

fn translate_sql_error(
    error: rusqlite::Error,
    statement: &'static str,
    report_lock_failure: bool,
) -> Error {
    let (failure, input_offset) = match &error {
        rusqlite::Error::SqliteFailure(failure, _) => (Some(failure), None),
        rusqlite::Error::SqlInputError { error, offset, .. } => (Some(error), Some(*offset)),
        _ => (None, None),
    };
    let translated = map_sql_error(&error, failure, statement);
    if (translated.code == ErrorCode::Internal
        || translated.is_persistence_failure()
        || (report_lock_failure && translated.code == ErrorCode::Busy))
        && let Some(observe) = SQLITE_ERROR_OBSERVER.get()
    {
        observe(
            &translated,
            SqliteDiagnostic {
                statement,
                primary_code: failure.map(|failure| failure.extended_code & 0xff),
                extended_code: failure.map(|failure| failure.extended_code),
                input_offset,
            },
        );
    }
    translated
}

fn map_sql_error(
    error: &rusqlite::Error,
    failure: Option<&rusqlite::ffi::Error>,
    statement: &'static str,
) -> Error {
    use rusqlite::ErrorCode as SqliteCode;

    let Some(failure) = failure else {
        return match error {
            rusqlite::Error::QueryReturnedNoRows => {
                Error::new(ErrorCode::Internal, "SQLite query returned no rows")
                    .with_where("store.sqlite.mapping")
            }
            rusqlite::Error::InvalidColumnType(index, _, kind) => Error::new(
                ErrorCode::Internal,
                format!("SQLite column {index} has unexpected type {kind}"),
            )
            .with_where("store.sqlite.mapping"),
            _ => Error::new(ErrorCode::Internal, error.to_string()),
        };
    };
    if matches!(
        error,
        rusqlite::Error::SqliteFailure(_, Some(message))
            if message == "switch_child_id_reserved"
    ) {
        return Error::new(
            ErrorCode::IdConflict,
            "mutation id is reserved by an unsettled switch",
        );
    }
    if matches!(
        failure.code,
        SqliteCode::DatabaseBusy | SqliteCode::DatabaseLocked
    ) {
        return Error::new(
            ErrorCode::Busy,
            format!("SQLite lock unavailable for Store operation: {failure} at {statement}"),
        );
    }
    // Display the extended result code and its static SQLite description.
    // The optional driver message can include SQL, trigger text or values.
    let error = Error::new(
        ErrorCode::Internal,
        format!("SQLite {failure} at {statement}"),
    );
    if matches!(
        failure.code,
        SqliteCode::DatabaseCorrupt | SqliteCode::NotADatabase
    ) || matches!(
        failure.extended_code,
        rusqlite::ffi::SQLITE_IOERR_DATA | rusqlite::ffi::SQLITE_IOERR_CORRUPTFS
    ) {
        return error
            .with_where(SQLITE_CORRUPTION)
            .with_persistence_failure();
    }
    match failure.code {
        SqliteCode::SystemIoFailure
        | SqliteCode::DiskFull
        | SqliteCode::ReadOnly
        | SqliteCode::CannotOpen
        | SqliteCode::OutOfMemory
        | SqliteCode::OperationInterrupted => error
            .with_code(ErrorCode::Unavailable)
            .with_where(core::STORE_WRITER_RECOVERING)
            .with_persistence_failure(),
        SqliteCode::ConstraintViolation => error.with_where("store.sqlite.constraint"),
        _ => error.with_where("store.sqlite.statement"),
    }
}

fn validate_remote_command_context(
    principal: &str,
    remote: Option<&core::RemoteCallContext>,
) -> Result<()> {
    if let Some(remote) = remote {
        remote.validate()?;
        if principal != "owner" && !remote_managers::is_remote(principal) {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "remote provenance requires the authenticated owner bridge",
            ));
        }
    }
    Ok(())
}

/// Event sequence stays monotonic when retained event rows are pruned.
fn event_high_water(conn: &Connection) -> Result<i64> {
    conn.query_row(
        "SELECT MAX(
             COALESCE((SELECT MAX(seq) FROM events), 0),
             COALESCE((SELECT seq FROM sqlite_sequence WHERE name = 'events'), 0)
         )",
        [],
        |row| row.get(0),
    )
    .map_err(sql_error!())
}

const SQLITE_CORRUPTION: &str = "store.sqlite.corruption";
const WRITER_PROBE_INTERVAL: Duration = Duration::from_secs(1);

#[derive(Clone, Copy)]
struct WriterRecovery {
    incident: Ulid,
    probe_at: Instant,
    undo_failed_seal: bool,
}

#[derive(Default)]
struct WriterFault {
    corrupt: Cell<bool>,
    recovery: Cell<Option<WriterRecovery>>,
}

impl WriterFault {
    fn ensure_not_corrupt(&self) -> Result<()> {
        if self.corrupt.get() {
            return Err(Error::new(
                ErrorCode::Unavailable,
                "Store corruption fenced writes and dispatch; restore the Store before resuming",
            )
            .with_where("store.writer_fence"));
        }
        Ok(())
    }

    fn defer_recovery(&self) {
        if !self.corrupt.get() && self.recovery.get().is_none() {
            self.recovery.set(Some(WriterRecovery {
                incident: Ulid::generate(),
                probe_at: Instant::now() + WRITER_PROBE_INTERVAL,
                undo_failed_seal: false,
            }));
        }
    }

    fn record(&self, error: &Error) {
        if error.failure_where.as_deref() == Some(SQLITE_CORRUPTION) {
            self.corrupt.set(true);
        } else if error.is_persistence_failure() {
            self.defer_recovery();
        }
    }
}

fn commit_transaction(tx: Transaction<'_>, write_faulted: &WriterFault) -> Result<()> {
    write_faulted.ensure_not_corrupt()?;
    let Err(error) = commit_sql(&tx) else {
        return Ok(());
    };
    let error = sql_error!(error, "COMMIT");
    write_faulted.record(&error);
    if !tx.is_autocommit() {
        match tx.rollback().map_err(sql_error!(@ "ROLLBACK")) {
            Ok(()) => return Err(error),
            Err(rollback) => write_faulted.record(&rollback),
        }
    }
    write_faulted.defer_recovery();
    Err(error.with_code(ErrorCode::Unknown))
}

fn commit_sql(tx: &Transaction<'_>) -> rusqlite::Result<()> {
    let started = COMMIT_OBSERVATION.with(|sample| sample.get().is_some().then(Instant::now));
    let result = tx.execute_batch("COMMIT");
    if let Some(started) = started
        && result.is_ok()
    {
        let committed = Instant::now();
        COMMIT_OBSERVATION.with(|sample| sample.set(Some(Some((committed, committed - started)))));
    }
    result
}

thread_local! {
    static COMMIT_OBSERVATION: Cell<Option<Option<(Instant, Duration)>>> = const { Cell::new(None) };
}

/// Observe the successful SQL COMMIT in one synchronous Store operation.
/// Readbacks and unsuccessful commits leave the observation empty.
pub fn observe_commit<T>(operation: impl FnOnce() -> T) -> (T, Option<(Instant, Duration)>) {
    struct Restore(Option<Option<(Instant, Duration)>>);

    impl Drop for Restore {
        fn drop(&mut self) {
            COMMIT_OBSERVATION.with(|sample| sample.set(self.0));
        }
    }

    let _restore = Restore(COMMIT_OBSERVATION.with(|sample| sample.replace(Some(None))));
    let result = operation();
    (result, COMMIT_OBSERVATION.with(Cell::get).flatten())
}

#[derive(Clone, Debug, PartialEq)]
pub struct Admission {
    pub command: Command,
    pub linked_command: Option<Command>,
    pub events: Vec<Event>,
    pub is_new: bool,
}

/// One bounded due provider hold that the daemon may probe through its normal
/// launch/SEND command path.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProviderProbeCandidate {
    pub scope: String,
    pub profile: String,
    pub route: Option<core::AcceptedRouteBinding>,
}

/// Maximum due probes admitted by one daemon maintenance pass.
pub const PROVIDER_PROBE_BATCH_LIMIT: usize = 4;

#[derive(Clone, Debug, PartialEq)]
pub struct Change<T> {
    pub value: T,
    pub events: Vec<Event>,
}

impl<T> Change<T> {
    pub fn without_events(value: T) -> Self {
        Self {
            value,
            events: Vec::new(),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WorkspaceGitReservation {
    Reserved,
    Deferred,
    /// A fresh ordinary removal was vetoed before recording a native effect.
    OverlappingAgent,
    MayHaveBegun,
}

#[derive(Clone, Debug, PartialEq)]
pub struct BatchCommit {
    pub ack: BatchAck,
    /// The input matched the last retained source receipt.
    pub replayed: bool,
    pub events: Vec<Event>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct WriteAdmission {
    pub result: Value,
    pub is_new: bool,
}

/// A single SQLite connection is the Store's writer. All mutations use an
/// IMMEDIATE transaction and return events only after commit succeeds.
#[derive(Clone, serde::Serialize, serde::Deserialize)]
struct StoredOwnerRulesDelivery {
    view: OwnerRulesDeliveryView,
    input_command_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    first_input: Option<String>,
}

/// Private admission material: only the public receipt is projected to clients.
#[derive(Clone)]
pub struct OwnerRulesSnapshot {
    view: OwnerRulesDeliveryView,
    first_input: Option<String>,
}

impl OwnerRulesSnapshot {
    pub fn new(view: OwnerRulesDeliveryView, first_input: Option<String>) -> Result<Self> {
        view.validate()?;
        if let Some(text) = first_input.as_deref() {
            validate_frozen_owner_rules(&view, text)?;
        }
        Ok(Self { view, first_input })
    }

    pub fn view(&self) -> &OwnerRulesDeliveryView {
        &self.view
    }

    pub fn first_input(&self) -> Option<&str> {
        self.first_input.as_deref()
    }
}

#[derive(Default)]
struct SnapshotAgentCache {
    last: Option<(i64, Agent)>,
}

pub struct Store {
    connection: Connection,
    has_first_owner_message: bool,
    has_event_prune_coverage: bool,
    write_faulted: WriterFault,
    // Each admitted apply holds a clone until its effects and settlement end.
    // Reconciliation can only replace a fence with no live apply holder.
    cleanup_attempts: Arc<()>,
    initial_cleanup_discovery: cleanup::InitialCleanupDiscovery,
    cache_workspace: cleanup::CacheWorkspaceSlot,
    /// One exact autonomy response for this pooled connection. SQLite's
    /// connection-local data_version invalidates it; no TTL is involved.
    autonomy_cache: RefCell<Option<autonomy::AutonomyCache>>,
    fleet_summaries: RefCell<Option<fleet::FleetSummaries>>,
    snapshot_agent: RefCell<Option<SnapshotAgentCache>>,
    /// Persistent keyset cursor for retention command pruning: the last
    /// examined expired root `(created_at, id)`, or `None` at the oldest.
    /// Successive passes resume here instead of restarting at the oldest
    /// root, so kept roots are not revisited every pass under the Store lock.
    retention_commands_cursor: Option<(i64, String)>,
    retention_processes_cursor: Option<(i64, i64)>,
    /// Keyset cursor for bounded scans of legacy unread advisory mail.
    retention_attention_advisory_cursor: Option<(i64, i64)>,
    /// Opaque owner of this handle's Goal round markers. A `running` marker
    /// from another holder is a crashed round: it reads as `unknown`.
    goal_holder: String,
    hierarchy_limits: core::api::HierarchyLimits,
    startup_recovery: Option<capacity::StartupRecovery>,
    capacity_policy: Option<std::sync::Arc<capacity::PolicyLoader>>,
    remote_manager_policy: Option<std::sync::Arc<remote_managers::PolicyLoader>>,
    remote_access_grant_policy: Option<std::sync::Arc<tasks::RemoteAccessGrantLoader>>,
    /// Armed only for one synchronous remote manager mutation.
    delegated_task_fence: Option<tasks::DelegatedTaskFence>,
    /// Live readback watermark, including unchanged probes. This is not a
    /// durable heartbeat; committed Git views and HEAD transitions fence restart.
    git_observed_at: BTreeMap<String, i64>,
}

/// Bounded evidence for tools in one exact, retained turn. Unknown includes
/// missing turn history, a tool-family source gap, or a truncated event tail.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ActiveToolCoverage {
    Unknown,
    Clear,
    Active { count: usize },
}

/// One retained loss row for attention startup reconciliation. `event_seq`
/// is `None` when the exact `agent.lost` evidence was pruned or never
/// retained; the row must then be skipped, never synthesized.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub struct StartupLoss {
    pub agent: String,
    pub agent_num: i64,
    pub generation: i64,
    pub event_seq: Option<i64>,
    pub updated_at: i64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StoreOpenPhase {
    ConnectionOpened,
    PragmasApplied,
    Migrated,
}

enum ReceiptWrite<'a> {
    Ordinary(&'a str),
    SealedRestart(RestartSources<'a>),
}

#[derive(Default)]
pub struct RestartSources<'a> {
    pub live: &'a [(String, i64)],
    /// Generations whose host read back the retained journal under the startup fence.
    pub exited: &'a [(String, i64)],
}

impl Store {
    pub fn open(path: &Path) -> Result<Self> {
        Self::open_with_observer(path, |_| {})
    }

    pub fn open_read_only(path: &Path) -> Result<Self> {
        core::api::HarnessCapabilities::require_registered()?;
        #[cfg(windows)]
        let owned_path = core::verbatim_path(path);
        #[cfg(windows)]
        let path: &Path = &owned_path;
        let connection =
            Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
                .map_err(sql_error!())?;
        connection
            .busy_timeout(Duration::from_secs(1))
            .map_err(sql_error!())?;
        connection
            .execute_batch("PRAGMA query_only = ON; BEGIN DEFERRED;")
            .map_err(sql_error!())?;
        schema::validate_read_only_schema(&connection)?;
        let cache_workspace = cleanup::cache_workspace_slot(&connection)?;
        // A read-only stand can contain an older Store, which it cannot migrate.
        let has_first_owner_message = connection
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM pragma_table_info('agents')
                               WHERE name = 'first_owner_command')",
                [],
                |row| row.get(0),
            )
            .map_err(sql_error!())?;
        let has_event_prune_coverage = connection
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name = 'event_prune_coverage')",
                [],
                |row| row.get(0),
            )
            .map_err(sql_error!())?;
        // Only the opening probes share this snapshot. Idle readers must not pin the WAL.
        connection
            .execute_batch("ROLLBACK")
            .map_err(sql_error!(@ "ROLLBACK"))?;
        Ok(Self {
            connection,
            has_first_owner_message,
            has_event_prune_coverage,
            write_faulted: WriterFault::default(),
            cleanup_attempts: Arc::new(()),
            initial_cleanup_discovery: cleanup::InitialCleanupDiscovery::default(),
            cache_workspace,
            autonomy_cache: RefCell::new(None),
            fleet_summaries: RefCell::new(None),
            snapshot_agent: RefCell::new(None),
            retention_commands_cursor: None,
            retention_processes_cursor: None,
            retention_attention_advisory_cursor: None,
            goal_holder: String::new(),
            hierarchy_limits: core::api::HierarchyLimits::default(),
            startup_recovery: None,
            capacity_policy: None,
            remote_manager_policy: None,
            remote_access_grant_policy: None,
            delegated_task_fence: None,
            git_observed_at: BTreeMap::new(),
        })
    }

    pub fn open_with_observer<F>(path: &Path, mut on_phase: F) -> Result<Self>
    where
        F: FnMut(StoreOpenPhase),
    {
        core::api::HarnessCapabilities::require_registered()?;
        #[cfg(windows)]
        let owned_path = core::verbatim_path(path);
        #[cfg(windows)]
        let path: &Path = &owned_path;
        #[cfg(unix)]
        if path != Path::new(":memory:") {
            // Create the database file current-user-only (0600). SQLite's
            // `-wal`/`-shm`/`-journal` siblings inherit the database file's
            // permissions, unadulterated by the umask (see `os_unix.c`: "We
            // want those files to have *exactly* the same permissions as
            // their original database, unadulterated by the umask.",
            // https://sqlite.org/src/artifact?ci=trunk&filename=src/os_unix.c);
            // no process-wide umask is needed. Windows keeps its ACL checks.
            // The `:memory:` sentinel is not a filesystem path: bypass
            // pre-creation so no literal file is created.
            use std::os::unix::fs::OpenOptionsExt;
            match std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(path)
            {
                Ok(file) => drop(file),
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => {
                    return Err(Error::new(
                        ErrorCode::PlatformIo,
                        format!("create private Store database: {error}"),
                    ));
                }
            }
        }
        let connection = Connection::open(path).map_err(sql_error!())?;
        connection
            .busy_timeout(Duration::from_secs(5))
            .map_err(sql_error!())?;
        on_phase(StoreOpenPhase::ConnectionOpened);
        let has_schema: bool = connection
            .query_row(
                "SELECT EXISTS(
                    SELECT 1 FROM sqlite_schema
                    WHERE type IN ('table', 'index') AND name NOT LIKE 'sqlite_%'
                 )",
                [],
                |row| row.get(0),
            )
            .map_err(sql_error!())?;
        if !has_schema {
            // Set this before migrations create the first table. Existing
            // databases keep their current mode until an owner opts into the
            // startup VACUUM path; retention still reuses their freed pages.
            connection
                .execute_batch("PRAGMA auto_vacuum=INCREMENTAL;")
                .map_err(sql_error!())?;
        }
        let mode: String = connection
            .query_row("PRAGMA journal_mode=WAL", [], |row| row.get(0))
            .map_err(sql_error!())?;
        if !mode.eq_ignore_ascii_case("wal") {
            return Err(Error::new(
                ErrorCode::Unavailable,
                format!("Store requires WAL, but SQLite returned journal_mode={mode}"),
            ));
        }
        connection
            .execute_batch(
                "PRAGMA synchronous=FULL;
                 PRAGMA foreign_keys=ON;
                 PRAGMA journal_size_limit=67108864;",
            )
            .map_err(sql_error!())?;
        on_phase(StoreOpenPhase::PragmasApplied);
        let cache_workspace = cleanup::cache_workspace_slot(&connection)?;

        let mut store = Self {
            connection,
            has_first_owner_message: true,
            has_event_prune_coverage: true,
            write_faulted: WriterFault::default(),
            cleanup_attempts: Arc::new(()),
            initial_cleanup_discovery: cleanup::InitialCleanupDiscovery::default(),
            cache_workspace,
            autonomy_cache: RefCell::new(None),
            fleet_summaries: RefCell::new(None),
            snapshot_agent: RefCell::new(None),
            retention_commands_cursor: None,
            retention_processes_cursor: None,
            retention_attention_advisory_cursor: None,
            git_observed_at: BTreeMap::new(),
            goal_holder: Ulid::generate().to_string(),
            hierarchy_limits: core::api::HierarchyLimits::default(),
            startup_recovery: None,
            capacity_policy: None,
            remote_manager_policy: None,
            remote_access_grant_policy: None,
            delegated_task_fence: None,
        };
        store.migrate()?;
        // These partial indexes support refusal of case collisions with
        // retained IDs. They contain only noncanonical keys and older
        // readers can ignore them.
        store
            .connection
            .execute_batch(
                "CREATE INDEX IF NOT EXISTS commands_noncanonical_id ON commands(upper(id))
                 WHERE length(id)=26 AND id<>upper(id);
             CREATE INDEX IF NOT EXISTS writes_noncanonical_id ON writes(upper(id))
                 WHERE length(id)=26 AND id<>upper(id);
             CREATE INDEX IF NOT EXISTS task_admissions_noncanonical_id
                 ON task_admissions(upper(id)) WHERE length(id)=26 AND id<>upper(id);
             CREATE INDEX IF NOT EXISTS completion_digests_noncanonical_id
                 ON completion_digests(upper(id)) WHERE length(id)=26 AND id<>upper(id);",
            )
            .map_err(sql_error!())?;
        store.bind_custody_namespace(path)?;
        on_phase(StoreOpenPhase::Migrated);
        Ok(store)
    }

    /// Install the owner `[daemon.limits]` fanout bounds loaded once at daemon
    /// startup. Until then (and in tests) the coordination-contract defaults
    /// apply. Limits gate launch/selector/re-parent admission, never reads.
    pub fn set_hierarchy_limits(&mut self, limits: core::api::HierarchyLimits) -> Result<()> {
        limits.validate()?;
        self.hierarchy_limits = limits;
        Ok(())
    }

    fn ensure_writer_healthy(&self) -> Result<()> {
        self.write_faulted.ensure_not_corrupt()?;
        if self.write_faulted.recovery.get().is_some() || !self.connection.is_autocommit() {
            self.write_faulted.defer_recovery();
            return Err(Error::new(
                ErrorCode::Unavailable,
                "Store writer recovery is pending; retry with the original operation ID",
            )
            .with_where(core::STORE_WRITER_RECOVERING));
        }
        Ok(())
    }

    fn fault_on_persistence_error<T>(&self, result: &Result<T>) {
        if let Err(error) = result {
            self.write_faulted.record(error);
            if !self.connection.is_autocommit() {
                self.write_faulted.defer_recovery();
            }
        }
    }

    /// Whether corruption or pending recovery currently prevents writes and dispatch.
    pub fn is_write_faulted(&self) -> bool {
        self.write_faulted.corrupt.get() || self.write_faulted.recovery.get().is_some()
    }

    /// Connection-local revision for derived projections. Callers compare
    /// stamps from the same writer before and after reading a snapshot.
    pub fn projection_revision(&self) -> Result<(i64, u64)> {
        self.ensure_committed_reads()?;
        autonomy::revision(&self.connection)
    }

    /// A read-only connection can pin a committed snapshot. A writer outside
    /// autocommit could still observe transaction-local rows after a failure.
    pub fn ensure_committed_reads(&self) -> Result<()> {
        if !self.connection.is_autocommit() && !db!(self.connection.is_readonly("main")) {
            return Err(Error::new(
                ErrorCode::Unavailable,
                "Store transaction state is uncertain; retained commands cannot be read",
            ));
        }
        Ok(())
    }

    /// Install the daemon-owned policy reader. The Store calls it only for a
    /// fresh start, while holding the same writer transaction that reserves it.
    pub fn set_capacity_policy(
        &mut self,
        load: impl Fn() -> Result<core::api::ScopeLimits> + Send + Sync + 'static,
    ) {
        self.capacity_policy = Some(std::sync::Arc::new(load));
    }

    /// Admit an external launch/send/stop command. Launch allocates its stable
    /// Agent row here; generation 1 is installed only by `dispatch`.
    pub fn submit(
        &mut self,
        principal: &str,
        request: SubmitCommand,
        now: i64,
    ) -> Result<Admission> {
        self.submit_with_context(principal, request, None, SubmissionContext::default(), now)
    }

    /// Admit one internal restart Resume only while its durable restart
    /// candidate remains eligible in this same Store transaction. The request
    /// carries no linked input, or only new linked text: a framed Swarm note
    /// or the exact initial launch input proven undispatched at restart. The
    /// latter is revalidated against its retained command in this transaction.
    pub fn submit_restart_resume(
        &mut self,
        request: SubmitCommand,
        continuation_brief: bool,
        now: i64,
    ) -> Result<Admission> {
        let promptless = request.args == json!({});
        let noted = request
            .args
            .as_object()
            .is_some_and(|args| args.len() == 1 && args.get("text").is_some_and(Value::is_string));
        if request.verb != "resume"
            || request.target.is_none()
            || request.expected_generation.is_none()
            || request.expected_turn_id.is_some()
            || request.request_id.is_some()
            || request.probe
            || request.selector.is_some()
            || !(promptless || noted)
            || (continuation_brief && !noted)
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "restart Resume requires one exact-generation Agent request with no input or only new linked text",
            ));
        }
        self.ensure_writer_healthy()?;
        let result = self.submit_restart_resume_inner(request, continuation_brief, now);
        self.fault_on_persistence_error(&result);
        result
    }

    /// Preserve authenticated caller provenance in the original admission transaction.
    /// A retained retry keeps its original provenance and never rewrites history.
    pub fn submit_with_context(
        &mut self,
        principal: &str,
        request: impl Into<CommandSubmission>,
        preparation: Option<WorkspacePreparationInput>,
        context: SubmissionContext<'_>,
        now: i64,
    ) -> Result<Admission> {
        let SubmissionContext {
            remote,
            owner_process,
            direct_launch,
            restart_send,
            ..
        } = context;
        if remote.is_some() || owner_process.is_some() {
            context.validate(principal)?;
        }
        self.ensure_writer_healthy()?;
        let mut submission = request.into();
        if direct_launch.is_some() {
            submission.request.args["admission_mode"] = json!("arbitrated_direct");
        }
        let result = (|| {
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            let admission = Self::submit_one_command_tx(
                &tx,
                self.hierarchy_limits,
                self.capacity_policy.as_deref(),
                self.remote_manager_policy.as_deref(),
                principal,
                submission,
                preparation,
                remote,
                owner_process,
                direct_launch,
                restart_send,
                now,
            )?;
            commit_transaction(tx, &self.write_faulted)?;
            Ok(admission)
        })();
        self.fault_on_persistence_error(&result);
        result
    }

    /// Admit already-preflighted command submissions under one FULL-WAL commit.
    /// Each item keeps its own idempotency outcome: a known refusal rolls back
    /// only its savepoint, while a persistence failure aborts the whole group
    /// and faults the writer. Nothing is visible before the outer COMMIT; after
    /// an unconfirmed COMMIT every item is resolved by its original id.
    pub fn submit_command_group(
        &mut self,
        items: Vec<CommandSubmitGroupItem>,
        now: i64,
    ) -> Vec<Result<Admission>> {
        if items.is_empty() || items.len() > MAX_COMMAND_SUBMIT_GROUP {
            return items
                .into_iter()
                .map(|_| {
                    Err(Error::new(
                        ErrorCode::Invalid,
                        "command submission group exceeds bound",
                    ))
                })
                .collect();
        }
        let mut validation: Vec<Option<Error>> = Vec::with_capacity(items.len());
        for item in &items {
            let context = SubmissionContext {
                remote: item.remote.as_ref(),
                owner_process: item.owner_process.as_ref(),
                owner_automation: item.owner_automation,
                direct_launch: None,
                direct_command_rpc: item.direct_command_rpc,
                restart_send: item.restart_send.as_deref(),
            };
            validation.push(if item.remote.is_some() || item.owner_process.is_some() {
                context.validate(&item.principal).err()
            } else {
                None
            });
        }
        if validation.iter().all(Option::is_some) {
            return validation
                .into_iter()
                .map(|error| Err(error.expect("a refused grouped submission has an error")))
                .collect();
        }
        let result = (|| {
            self.ensure_writer_healthy()?;
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            let mut changes = Vec::new();
            for (index, item) in items.into_iter().enumerate() {
                if validation[index].is_some() {
                    continue;
                }
                tx.execute_batch("SAVEPOINT command_submit")
                    .map_err(sql_error!())?;
                let outcome = Self::submit_one_command_tx(
                    &tx,
                    self.hierarchy_limits,
                    self.capacity_policy.as_deref(),
                    self.remote_manager_policy.as_deref(),
                    &item.principal,
                    item.submission,
                    item.workspace,
                    item.remote.as_ref(),
                    item.owner_process.as_ref(),
                    None,
                    item.restart_send.as_deref(),
                    now,
                );
                if let Err(error) = &outcome {
                    // A known refusal (id conflict, validation, capacity)
                    // affects only this caller. Persistence and lock failures
                    // abort the group: the transaction may no longer be usable.
                    if error.is_persistence_failure() || error.code == ErrorCode::Busy {
                        return Err(error.clone());
                    }
                    tx.execute_batch("ROLLBACK TO command_submit")
                        .map_err(sql_error!())?;
                }
                tx.execute_batch("RELEASE command_submit")
                    .map_err(sql_error!())?;
                changes.push((index, outcome));
            }
            commit_transaction(tx, &self.write_faulted)?;
            Ok(changes)
        })();
        self.fault_on_persistence_error(&result);
        match result {
            Ok(changes) => {
                let mut replies: Vec<Option<Result<Admission>>> =
                    validation.into_iter().map(|error| error.map(Err)).collect();
                for (index, change) in changes {
                    replies[index] = Some(change);
                }
                replies
                    .into_iter()
                    .map(|reply| reply.expect("every grouped submission has an outcome"))
                    .collect()
            }
            Err(error) => validation
                .into_iter()
                .map(|refused| Err(refused.unwrap_or_else(|| error.clone())))
                .collect(),
        }
    }

    /// Run one admission inside the caller's transaction. Single and grouped
    /// admission share this body so both see the same checks in the same order.
    #[allow(
        clippy::too_many_arguments,
        reason = "Single and grouped admission share one explicit transaction body."
    )]
    fn submit_one_command_tx(
        tx: &Transaction<'_>,
        hierarchy_limits: core::api::HierarchyLimits,
        capacity_policy: Option<&capacity::PolicyLoader>,
        remote_manager_policy: Option<&remote_managers::PolicyLoader>,
        principal: &str,
        submission: CommandSubmission,
        preparation: Option<WorkspacePreparationInput>,
        remote: Option<&core::RemoteCallContext>,
        owner_process: Option<&OwnerProcess>,
        direct_launch: Option<DirectLaunchArbitration<'_>>,
        restart_send: Option<&str>,
        now: i64,
    ) -> Result<Admission> {
        if let Some(pass) = direct_launch {
            launch_queue::check_arbitrated_project(tx, pass.project)?;
        }
        if restart_send.is_some() {
            restart_queue::validate_new_send(submission.request())?;
        }
        let request = submission.request();
        if remote_managers::is_remote(principal) && (request.selector.is_some() || request.probe) {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "remote managers require a single explicit target",
            ));
        }
        remote_managers::check_command(
            tx,
            remote_manager_policy,
            principal,
            &request.verb,
            request.target.as_deref(),
            request.expected_generation,
            remote,
        )?;
        let previous_command_rowid = remote.map(|_| latest_command_rowid(tx)).transpose()?;
        let mut admission = admission::submit_tx(
            tx,
            principal,
            submission,
            preparation,
            now,
            hierarchy_limits,
            capacity_policy,
        )?;
        if admission.is_new {
            if let Some(restart_id) = restart_send {
                restart_queue::park_new(tx, restart_id, &admission.command.id)?;
            }
            if let Some(pass) = direct_launch {
                let admitted_project = admission
                    .command
                    .target
                    .as_deref()
                    .map(parse_agent_id)
                    .transpose()?
                    .map(|agent| load_agent_by_num(tx, agent))
                    .transpose()?
                    .flatten()
                    .map(|agent| agent.project);
                if admitted_project.as_deref() != Some(pass.project) {
                    return Err(Error::new(
                        ErrorCode::BadState,
                        "direct launch project identity changed during arbitration",
                    ));
                }
                capacity::reject_if_uses_blocked_scope_tx(
                    tx,
                    admission.command.target.as_deref(),
                    capacity_policy,
                    pass.blocked_scopes,
                )?;
                launch_queue::advance_cursor(tx, pass.project)?;
            }
            if let Some((remote, rowid)) = remote.zip(previous_command_rowid) {
                annotate_remote_submission(tx, &mut admission, remote, rowid)?;
            }
            annotate_owner_events(tx, &mut admission.events, owner_process)?;
        }
        Ok(admission)
    }

    /// Read a retained command binding without entering the writer path.
    /// This remains available after a persistence fault because it performs
    /// no transaction or write. Store write transactions are local to their
    /// call; this refuses reads if commit/rollback leaves one active.
    pub fn replay_command_submission(
        &self,
        principal: &str,
        request: &SubmitCommand,
        remote: Option<&core::RemoteCallContext>,
    ) -> Result<Option<Admission>> {
        require_nonempty(principal, "principal")?;
        validate_remote_command_context(principal, remote)?;
        self.ensure_committed_reads()?;
        let payload_digest = admission::command_payload_digest(request)?;
        if let Some(admission) = admission::replay_command_binding(
            &self.connection,
            principal,
            request,
            &payload_digest,
        )? {
            return Ok(Some(admission));
        }
        if write_exists(&self.connection, &request.id)? {
            return Err(Error::new(
                ErrorCode::IdConflict,
                "mutation id is already used by another write",
            ));
        }
        Ok(None)
    }

    /// Resolve a targetless Git fetch retry using only its caller-authored
    /// selectors and normalized timeout. Frozen remote/OID snapshots are not
    /// consulted until a genuinely new command is prepared.
    pub fn replay_git_fetch_submission(
        &self,
        principal: &str,
        request: &SubmitCommand,
        timeout_ms: i64,
    ) -> Result<Option<Admission>> {
        require_nonempty(principal, "principal")?;
        self.ensure_committed_reads()?;
        request.validate()?;
        validate_ulid(&request.id)?;
        if request.verb != "git.fetch"
            || request.target.is_some()
            || request.expected_generation.is_some()
            || request.expected_turn_id.is_some()
            || request.request_id.is_some()
            || request.probe
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "Git fetch replay lookup requires the exact targetless command shape",
            ));
        }
        let definition =
            serde_json::from_value::<core::api::GitFetchDefinitionArgs>(request.args.clone())
                .map_err(|_| {
                    Error::new(
                        ErrorCode::Invalid,
                        "git.fetch definition args are malformed",
                    )
                })?;
        definition.validate()?;
        if encode_json(request)?.len() > MAX_FRAME_BYTES {
            return Err(Error::new(
                ErrorCode::FrameTooLarge,
                "command request exceeds 1 MiB",
            ));
        }
        let semantic_args = definition.binding_args(timeout_ms)?;
        let semantic_payload = admission::command_semantic_payload(request, semantic_args)?;
        let payload_digest = canonical::digest(&semantic_payload)?;
        if let Some(admission) = admission::replay_command_binding(
            &self.connection,
            principal,
            request,
            &payload_digest,
        )? {
            let command = &admission.command;
            if command.verb != "git.fetch" || command.target.is_some() {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "retained Git fetch binding has another command shape",
                ));
            }
            return Ok(Some(admission));
        }
        if write_exists(&self.connection, &request.id)? {
            return Err(Error::new(
                ErrorCode::IdConflict,
                "command id is already bound to another write",
            ));
        }
        Ok(None)
    }

    /// Resolve an idempotent git.integrate retry from caller-selected names
    /// before reading current branch tips.
    pub fn replay_git_integrate_submission(
        &self,
        principal: &str,
        request: &SubmitCommand,
        timeout_ms: i64,
    ) -> Result<Option<Admission>> {
        require_nonempty(principal, "principal")?;
        self.ensure_committed_reads()?;
        request.validate()?;
        validate_ulid(&request.id)?;
        if request.verb != "git.integrate"
            || request.selector.is_some()
            || request.target.is_some()
            || request.expected_generation.is_some()
            || request.expected_turn_id.is_some()
            || request.request_id.is_some()
            || request.probe
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "Git integration replay lookup requires the exact targetless command shape",
            ));
        }
        let definition =
            serde_json::from_value::<core::api::GitIntegrateDefinitionArgs>(request.args.clone())
                .map_err(|_| {
                Error::new(
                    ErrorCode::Invalid,
                    "git.integrate definition args are malformed",
                )
            })?;
        let semantic_args = definition.binding_args(timeout_ms)?;
        if encode_json(request)?.len() > MAX_FRAME_BYTES {
            return Err(Error::new(
                ErrorCode::FrameTooLarge,
                "command request exceeds 1 MiB",
            ));
        }
        let semantic_payload = admission::command_semantic_payload(request, semantic_args)?;
        let payload_digest = canonical::digest(&semantic_payload)?;
        if let Some(admission) = admission::replay_command_binding(
            &self.connection,
            principal,
            request,
            &payload_digest,
        )? {
            if admission.command.verb != "git.integrate" || admission.command.target.is_some() {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "retained Git integration binding has another command shape",
                ));
            }
            return Ok(Some(admission));
        }
        if write_exists(&self.connection, &request.id)? {
            return Err(Error::new(
                ErrorCode::IdConflict,
                "command id is already bound to another write",
            ));
        }
        Ok(None)
    }
    fn submit_restart_resume_inner(
        &mut self,
        request: SubmitCommand,
        continuation_brief: bool,
        now: i64,
    ) -> Result<Admission> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        let mut admission = admission::submit_restart_resume_tx(
            &tx,
            request,
            continuation_brief,
            self.startup_recovery.map(|startup| startup.through),
            now,
            self.hierarchy_limits,
            self.capacity_policy.as_deref(),
        )?;
        if admission.is_new
            && let (Some(agent), Some(generation)) = (
                admission.command.target.as_deref(),
                admission.command.generation,
            )
        {
            let step = core::AttentionStep {
                incident_id: format!("restart-{agent}-{generation}"),
                step: "resume_after_restart".to_owned(),
                outcome: "unknown".to_owned(),
                command_id: Some(admission.command.id.clone()),
                turn_id: None,
            };
            admission
                .events
                .push(attention_steps::insert_attention_step(
                    &tx,
                    parse_agent_id(agent)?,
                    generation,
                    &step,
                    now,
                )?);
        }
        commit_transaction(tx, &self.write_faulted)?;
        Ok(admission)
    }
}

fn unknown_start_command(connection: &Connection, agent: i64) -> Result<Option<String>> {
    connection
        .prepare_cached(
            "SELECT id FROM commands WHERE target = ?1
                 AND verb IN ('launch', 'resume') AND state = 'unknown'
             ORDER BY created_at DESC, id DESC LIMIT 1",
        )
        .map_err(sql_error!())?
        .query_row([agent], |row| row.get(0))
        .optional()
        .map_err(sql_error!())
}

fn require_resolved_start(connection: &Connection, agent: i64) -> Result<()> {
    if let Some(command) = unknown_start_command(connection, agent)? {
        return Err(Error::new(
            ErrorCode::BadState,
            format!("resolve unknown start command {command} before resuming this Agent"),
        ));
    }
    Ok(())
}

fn has_pending_resume_tx(
    tx: &Connection,
    agent: i64,
    generation: i64,
    except_id: &str,
) -> Result<bool> {
    tx.query_row(
        "SELECT EXISTS(
             SELECT 1 FROM commands
             WHERE target = ?1 AND generation = ?2 AND verb = 'resume'
               AND id <> ?3
               AND state IN ('accepted', 'queued', 'dispatched', 'unknown')
         )",
        params![agent, generation, except_id],
        |row| row.get(0),
    )
    .map_err(sql_error!())
}

/// Whether a `dispatched` and whether an `unknown` stop target this generation.
fn open_stops_tx(tx: &Connection, agent: i64, generation: i64) -> Result<(bool, bool)> {
    tx.query_row(
        "SELECT
             EXISTS(SELECT 1 FROM commands WHERE target = ?1 AND generation = ?2
                    AND verb = 'stop' AND state = 'dispatched'),
             EXISTS(SELECT 1 FROM commands WHERE target = ?1 AND generation = ?2
                    AND verb = 'stop' AND state = 'unknown')",
        params![agent, generation],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )
    .map_err(sql_error!())
}

/// A dispatched or unknown stop fences native control of its generation.
fn has_in_flight_stop_tx(tx: &Transaction<'_>, agent: i64, generation: i64) -> Result<bool> {
    let (dispatched, unknown) = open_stops_tx(tx, agent, generation)?;
    Ok(dispatched || unknown)
}

/// Resume is fenced by a dispatched stop, and by an unknown stop until the
/// stopped generation's owned exit and reader drain are proven. After that
/// proof the old session can no longer act; the stop itself stays unknown and
/// is never reissued.
fn stop_fences_resume_tx(tx: &Connection, agent: i64, generation: i64) -> Result<bool> {
    let (dispatched, unknown) = open_stops_tx(tx, agent, generation)?;
    Ok(dispatched
        || (unknown && !capacity::has_owned_exit_and_reader_drain_tx(tx, agent, generation)?))
}

impl Store {
    /// Record an authenticated Owner submission before its handler runs.
    pub fn record_owner_submission(
        &mut self,
        method: &str,
        mutation_id: Option<&str>,
        process: &OwnerProcess,
        now: i64,
    ) -> Result<Event> {
        self.ensure_writer_healthy()?;
        let result = (|| {
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            let event = owner_submission_event_tx(&tx, method, mutation_id, process, now)?;
            commit_transaction(tx, &self.write_faulted)?;
            Ok(event)
        })();
        self.fault_on_persistence_error(&result);
        result
    }

    /// Commit a bounded group of already-authenticated Owner RPC audit facts.
    /// Each known item refusal is isolated by a savepoint and returned after
    /// the common FULL-WAL commit. An unconfirmed outer commit fails every item.
    pub fn record_owner_submission_group(
        &mut self,
        submissions: &[(String, Option<String>, OwnerProcess)],
        now: i64,
    ) -> Vec<Result<Event>> {
        match submissions {
            [] => return Vec::new(),
            [(method, mutation_id, process)] => {
                return vec![self.record_owner_submission(
                    method,
                    mutation_id.as_deref(),
                    process,
                    now,
                )];
            }
            _ => {}
        }
        if submissions.len() > MAX_OWNER_SUBMISSION_GROUP {
            return submissions
                .iter()
                .map(|_| {
                    Err(Error::new(
                        ErrorCode::Invalid,
                        "Owner submission group exceeds bound",
                    ))
                })
                .collect();
        }

        let result = (|| {
            self.ensure_writer_healthy()?;
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!(@ "BEGIN IMMEDIATE"))?;
            let mut outcomes = Vec::with_capacity(submissions.len());
            for (method, mutation_id, process) in submissions {
                tx.execute_batch("SAVEPOINT owner_submission")
                    .map_err(sql_error!(@ "SAVEPOINT owner_submission"))?;
                let outcome =
                    owner_submission_event_tx(&tx, method, mutation_id.as_deref(), process, now);
                if let Err(error) = &outcome {
                    if error.code == ErrorCode::Busy
                        || error.code == ErrorCode::Internal
                        || error.is_persistence_failure()
                    {
                        return Err(error.clone());
                    }
                    tx.execute_batch("ROLLBACK TO owner_submission")
                        .map_err(sql_error!(@ "ROLLBACK TO owner_submission"))?;
                }
                tx.execute_batch("RELEASE owner_submission")
                    .map_err(sql_error!(@ "RELEASE owner_submission"))?;
                outcomes.push(outcome);
            }
            commit_transaction(tx, &self.write_faulted)?;
            Ok(outcomes)
        })();
        self.fault_on_persistence_error(&result);
        match result {
            Ok(outcomes) => outcomes,
            Err(error) => submissions.iter().map(|_| Err(error.clone())).collect(),
        }
    }

    /// Persist an idempotent non-command write. L1 uses this for daemon shutdown;
    /// command admission remains in the commands table.
    pub fn record_write(
        &mut self,
        id: &str,
        principal: &str,
        method: &str,
        semantic_payload: &Value,
        result: &Value,
        now: i64,
    ) -> Result<WriteAdmission> {
        self.ensure_writer_healthy()?;
        let outcome = self.record_write_inner(
            id,
            principal,
            ReceiptWrite::Ordinary(method),
            semantic_payload,
            result,
            now,
        );
        self.fault_on_persistence_error(&outcome);
        outcome.map(|(admission, _)| admission)
    }

    /// Publish the restart receipt only if the same transaction can seal the
    /// connection before COMMIT. The caller holds the daemon writer boundary.
    pub fn record_restart_and_seal(
        &mut self,
        id: &str,
        principal: &str,
        semantic_payload: &Value,
        result: &Value,
        now: i64,
        sources: RestartSources<'_>,
    ) -> Result<(WriteAdmission, Vec<Event>)> {
        self.ensure_writer_healthy()?;
        let outcome = self.record_write_inner(
            id,
            principal,
            ReceiptWrite::SealedRestart(sources),
            semantic_payload,
            result,
            now,
        );
        self.fault_on_persistence_error(&outcome);
        outcome
    }

    fn record_write_inner(
        &mut self,
        id: &str,
        principal: &str,
        intent: ReceiptWrite<'_>,
        semantic_payload: &Value,
        result: &Value,
        now: i64,
    ) -> Result<(WriteAdmission, Vec<Event>)> {
        let (method, seal, sources) = match intent {
            ReceiptWrite::Ordinary(method) => (method, false, RestartSources::default()),
            ReceiptWrite::SealedRestart(sources) => ("daemon.shutdown", true, sources),
        };
        require_nonempty(principal, "principal")?;
        require_nonempty(method, "method")?;
        validate_ulid(id)?;
        let digest = canonical::digest(semantic_payload)?;
        let result_json = encode_json(result)?;
        if result_json.len() > MAX_EVENT_BYTES {
            return Err(Error::new(
                ErrorCode::FrameTooLarge,
                "write result exceeds 64 KiB",
            ));
        }
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        let mut restart_events = Vec::new();
        if command_binding(&tx, id)?.is_some() {
            return Err(Error::new(
                ErrorCode::IdConflict,
                "mutation id is already used by a command",
            ));
        }
        // Completion-digest registrations reserve the shared mutation-id
        // namespace: a generic write admitted under a pending digest id
        // would poison the later digest delivery with a write binding.
        // Only the exact registered digest-delivery conversion (through
        // `mail_send_digest_delivery`) may reuse the id.
        if digest_id_bound(&tx, id)? {
            return Err(Error::new(
                ErrorCode::IdConflict,
                "write id is already used by a completion digest",
            ));
        }
        if tx
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM switch_child_id_reservations WHERE id=?1)",
                [id],
                |row| row.get::<_, bool>(0),
            )
            .map_err(sql_error!())?
        {
            return Err(Error::new(
                ErrorCode::IdConflict,
                "write id is reserved by a switch child",
            ));
        }
        if let Some((old_principal, old_method, old_digest, old_result)) = write_binding(&tx, id)? {
            if old_principal != principal || old_method != method || old_digest != digest {
                return Err(Error::new(
                    ErrorCode::IdConflict,
                    "write id is already bound to another principal, method, or payload",
                ));
            }
            // A receipt alone (including one written by an older release)
            // cannot authorize sealing or restarting this daemon epoch.
            if seal {
                return Err(Error::new(
                    ErrorCode::IdConflict,
                    "restart receipt is already recorded",
                ));
            }
            let result = decode_json(&old_result)?;
            commit_transaction(tx, &self.write_faulted)?;
            return Ok((
                WriteAdmission {
                    result,
                    is_new: false,
                },
                Vec::new(),
            ));
        }
        if seal {
            // Recheck under the immediate transaction before gaps and receipt.
            let lossless = semantic_payload["lossless_drain"] == true;
            if lossless && !sources.exited.is_empty() {
                let proven = restart_exited_agents_on(&tx, sources.live)?;
                for (agent, generation) in proven
                    .into_iter()
                    .filter(|key| sources.exited.contains(key))
                {
                    lifecycle::transition_lost_tx(
                        &tx,
                        parse_agent_id(&agent)?,
                        generation,
                        now,
                        core::DAEMON_RESTART_REASON,
                        &AgentLossEvidence::default(),
                        &mut restart_events,
                    )?;
                }
            }
            if has_restart_work_on(&tx, lossless, &[])? {
                return Err(Error::new(
                    ErrorCode::RestartBusy,
                    "admitted work is still running",
                ));
            }
            if lossless {
                let prepare_id = required_string(semantic_payload, "restart_id")?;
                restart_events.push(restart_queue::seal(&tx, &prepare_id, now)?);
            }
            for (agent, generation) in sources.live {
                let agent_num = parse_agent_id(agent)?;
                let current = load_agent_by_num(&tx, agent_num)?.ok_or_else(|| {
                    Error::new(ErrorCode::NotFound, "restart gap Agent was not found")
                })?;
                if *generation <= 0 || current.generation != *generation {
                    return Err(Error::new(
                        ErrorCode::StaleGeneration,
                        "restart gap generation is no longer current",
                    ));
                }
                observer::require_controlled(&current)?;
                if !current.is_terminal() {
                    restart_events.extend(source_handoff::native_restart_gaps_tx(
                        &tx, &current, id, now,
                    )?);
                }
            }
        }
        if method == "daemon.shutdown" && !seal {
            match semantic_payload["mode"].as_str() {
                Some("prepare_restart") if semantic_payload["drain_seconds"].is_u64() => {
                    restart_queue::park(&tx, id)?;
                }
                Some("cancel_restart") => {
                    if let Some(restart_id) = semantic_payload["restart_id"].as_str() {
                        restart_queue::unpark(&tx, restart_id)?;
                        restart_events.push(restart_queue::record_update_cancelled(
                            &tx, restart_id, now,
                        )?);
                    }
                }
                _ => {}
            }
        }
        validate_external_call_id(&tx, id, now)?;
        insert_write_tx(&tx, id, principal, method, &digest, &result_json, now)?;
        let committed = if seal {
            tx.pragma_update(None, "query_only", true)
                .map_err(sql_error!())
                .and_then(|()| commit_transaction(tx, &self.write_faulted))
        } else {
            commit_transaction(tx, &self.write_faulted)
        };
        if seal
            && committed.is_err()
            && !self.write_faulted.corrupt.get()
            && let Err(error) = self.connection.pragma_update(None, "query_only", false)
        {
            let error = sql_error!(error, "PRAGMA query_only = OFF");
            self.write_faulted.record(&error);
            self.write_faulted.defer_recovery();
            if let Some(mut recovery) = self.write_faulted.recovery.get() {
                recovery.undo_failed_seal = true;
                self.write_faulted.recovery.set(Some(recovery));
            }
            return Err(error.with_code(ErrorCode::Unknown));
        }
        committed?;
        Ok((
            WriteAdmission {
                result: result.clone(),
                is_new: true,
            },
            restart_events,
        ))
    }

    /// Record a dispatch decision before the caller performs native I/O. A
    /// dispatched or unknown command is never dispatched again by this method.
    pub fn dispatch(&mut self, id: &str, now: i64) -> Result<Change<Command>> {
        self.ensure_writer_healthy()?;
        if let Some(command) = self.get_command(id)?
            && command.verb == "stop"
            && let Some(target) = command.target.as_deref()
            && let Some(agent) = self.get_agent(target)?
            && let Some(workspace) =
                workspace::pending_workspace_for_stop(&self.connection, &agent)?
        {
            let change = self.request_workspace_cancel(
                id,
                &workspace.start_command_id,
                workspace.target_generation,
                now,
            )?;
            let value = self.get_command(id)?.ok_or_else(|| {
                Error::new(ErrorCode::Internal, "workspace stop command disappeared")
            })?;
            return Ok(Change {
                value,
                events: change.events,
            });
        }
        let result = self.dispatch_inner(id, now, None, None, None, None);
        self.fault_on_persistence_error(&result);
        result
    }

    /// Bind Owner rules and claim next-input context when the send can dispatch.
    pub fn dispatch_with_context(
        &mut self,
        id: &str,
        now: i64,
        render_owner_rules: impl Fn(&OwnerRulesDeliveryView, Option<&str>, &str) -> Result<String>,
    ) -> Result<Change<ContextDispatch>> {
        self.ensure_writer_healthy()?;
        let command = self.get_command(id)?.ok_or_else(|| {
            Error::new(ErrorCode::NotFound, format!("command {id} was not found"))
        })?;
        if command.verb != "send" {
            return Err(Error::new(
                ErrorCode::BadState,
                "context can be claimed only with a send dispatch",
            ));
        }
        let mut input = SendInput::default();
        let send = dispatch::SendDispatch {
            input: &mut input,
            render_owner_rules: &render_owner_rules,
        };
        let result = self.dispatch_inner(id, now, None, None, Some(send), None);
        self.fault_on_persistence_error(&result);
        let change = result?;
        Ok(Change {
            value: ContextDispatch {
                command: change.value,
                input,
            },
            events: change.events,
        })
    }

    /// Append the verified store to an unchanged launch target in the same
    /// transaction that commits its generation, credential and dispatch decision.
    pub fn dispatch_with_native_store_binding(
        &mut self,
        id: &str,
        now: i64,
        expected_agent: &Agent,
        binding: &core::ProfileStoreResult,
    ) -> Result<Change<Command>> {
        self.ensure_writer_healthy()?;
        let result =
            self.dispatch_inner(id, now, Some((expected_agent, binding)), None, None, None);
        self.fault_on_persistence_error(&result);
        result
    }

    /// Dispatch an exact admitted Resume. The same transaction that commits
    /// its new generation freezes current Owner rules unless it is replaying
    /// a proved-unsent FirstInput launch. For an ordinary retained
    /// route, refreshes its pinned executable. A refused dispatch leaves the
    /// previous generation's Owner-rules receipt unchanged.
    pub fn dispatch_resume(
        &mut self,
        id: &str,
        now: i64,
        executable: Option<(&Agent, &core::api::RouteQualificationBinding)>,
        owner_rules: impl Fn(&str) -> Result<Option<OwnerRulesSnapshot>>,
    ) -> Result<Change<Command>> {
        self.ensure_writer_healthy()?;
        let result = self.dispatch_inner(id, now, None, executable, None, Some(&owner_rules));
        self.fault_on_persistence_error(&result);
        result
    }

    /// Use the existing command outbox for a qualified idle handoff. Its
    /// authority is internal and never comes from caller-supplied Stop args.
    pub fn submit_harness_upgrade_stop(
        &mut self,
        agent: &Agent,
        qualification: &core::api::RouteQualificationBinding,
        now: i64,
    ) -> Result<Option<Admission>> {
        let Some(current) = self.get_agent(&agent.id)? else {
            return Ok(None);
        };
        if current.generation != agent.generation
            || current.profile_snapshot != agent.profile_snapshot
            || !dispatch::harness_upgrade_idle_on(&self.connection, &current, None)?
        {
            return Ok(None);
        }
        definitions::refreshed_resume_profile_snapshot(&self.connection, &current, qualification)?;
        let mut request = SubmitCommand::new(Ulid::generate().to_string(), "stop");
        request.target = Some(current.id);
        request.expected_generation = Some(current.generation);
        request.args = json!({
            "force": false,
            "qualification": qualification,
            "resume_id": Ulid::generate().to_string(),
        });
        self.submit(dispatch::HARNESS_UPGRADE_PRINCIPAL, request, now)
            .map(Some)
    }

    /// An intervening Owner Stop supersedes the automatic handoff. Read the
    /// latest Stop before testing its principal, generation and custody proof.
    pub fn pending_harness_upgrade_resume(&self, agent: &Agent) -> Result<Option<String>> {
        self.ensure_committed_reads()?;
        if agent.observe_only || agent.archived || agent.state != AgentState::Stopped {
            return Ok(None);
        }
        let id: Option<String> = db!(self
            .connection
            .query_row(
                "SELECT id FROM commands WHERE target=?1 AND generation=?2 AND verb='stop'
             ORDER BY rowid DESC LIMIT 1",
                params![parse_agent_id(&agent.id)?, agent.generation],
                |row| row.get(0),
            )
            .optional());
        let Some(id) = id else { return Ok(None) };
        let Some(stop) = self.get_command(&id)? else {
            return Ok(None);
        };
        if stop.principal != dispatch::HARNESS_UPGRADE_PRINCIPAL
            || stop.state != CommandState::Applied
            || !stop.outcome.as_ref().is_some_and(|proof| {
                proof["process_custody_exit_proven"] == true
                    && proof["native_source_drain_proven"] == true
            })
        {
            return Ok(None);
        }
        Ok(stop.args["resume_id"].as_str().map(str::to_owned))
    }

    /// Settle a known command result. `unknown` is durable and does not authorize
    /// replay; later exact readback may resolve it to a terminal state.
    pub fn settle(
        &mut self,
        id: &str,
        state: CommandState,
        outcome: Option<Value>,
        now: i64,
    ) -> Result<Change<Command>> {
        self.ensure_writer_healthy()?;
        if state == CommandState::Applied
            && self
                .get_command(id)?
                .is_some_and(|command| command.verb == "run")
        {
            return Err(Error::new(
                ErrorCode::BadState,
                "a Run is applied only with its atomic fixed child-set commit",
            ));
        }
        let result = self.settle_inner(id, state, outcome, now, false);
        self.fault_on_persistence_error(&result);
        result
    }

    /// Host-only proof that this dispatched start never created an OS child.
    /// Commit failure, source retirement and capacity release atomically.
    pub fn settle_unspawned_start(
        &mut self,
        id: &str,
        outcome: Value,
        now: i64,
    ) -> Result<Change<Command>> {
        self.ensure_writer_healthy()?;
        let result = self.settle_inner(id, CommandState::Failed, Some(outcome), now, true);
        self.fault_on_persistence_error(&result);
        result
    }

    pub fn get_agent(&self, id: &str) -> Result<Option<Agent>> {
        self.load_snapshot_agent(parse_agent_id(id)?)
    }

    /// Native sessions recorded for one Agent across all its generations.
    /// See [`native_events::agent_native_sessions`].
    pub fn agent_native_sessions(&self, agent_id: &str) -> Result<Vec<(String, String)>> {
        native_events::agent_native_sessions(&self.connection, agent_id)
    }

    fn load_snapshot_agent(&self, agent_num: i64) -> Result<Option<Agent>> {
        if let Some(cache) = self.snapshot_agent.borrow().as_ref()
            && let Some((id, agent)) = cache.last.as_ref()
            && *id == agent_num
        {
            return Ok(Some(agent.clone()));
        }
        let agent = load_agent_by_num(&self.connection, agent_num)?;
        if let Some(cache) = self.snapshot_agent.borrow_mut().as_mut() {
            cache.last = agent.as_ref().map(|agent| (agent_num, agent.clone()));
        }
        Ok(agent)
    }

    pub fn get_agent_instruction_delivery(
        &self,
        id: &str,
    ) -> Result<Option<InstructionDeliveryView>> {
        self.ensure_committed_reads()?;
        let agent_num = parse_agent_id(id)?;
        let value: Option<Option<String>> = self
            .connection
            .query_row(
                "SELECT instruction_delivery FROM agents WHERE id = ?1",
                [agent_num],
                |row| row.get(0),
            )
            .optional()
            .map_err(sql_error!())?;
        value
            .flatten()
            .map(|value| {
                serde_json::from_str(&value).map_err(|error| {
                    Error::new(
                        ErrorCode::Internal,
                        format!("invalid stored instruction delivery: {error}"),
                    )
                })
            })
            .transpose()
    }

    /// Project only the public receipt; never decode private input bytes here.
    pub fn get_agent_owner_rules_delivery(
        &self,
        id: &str,
    ) -> Result<Option<OwnerRulesDeliveryView>> {
        self.ensure_committed_reads()?;
        let view: Option<String> = db!(self
            .connection
            .query_row(
                "SELECT owner_rules_delivery -> '$.view' FROM agents WHERE id = ?1",
                [parse_agent_id(id)?],
                |row| row.get(0),
            )
            .optional())
        .flatten();
        view.as_deref()
            .map(|encoded| {
                let view: OwnerRulesDeliveryView = decode_typed_json(encoded)?;
                view.validate()?;
                Ok(view)
            })
            .transpose()
    }

    /// Daemon-only input budgeting. Never use this private snapshot for a DTO.
    pub fn get_agent_owner_rules_input(
        &self,
        id: &str,
        generation: Option<i64>,
    ) -> Result<Option<OwnerRulesSnapshot>> {
        self.ensure_committed_reads()?;
        Ok(
            read_owner_rules_delivery_on(&self.connection, parse_agent_id(id)?, generation)?.map(
                |stored| OwnerRulesSnapshot {
                    view: stored.view,
                    first_input: stored.first_input,
                },
            ),
        )
    }

    /// Freeze delivery metadata even when a launch has no applicable linked input.
    /// A refusal can retain a diagnostic receipt without authorizing native start.
    pub fn record_launch_owner_rules_delivery(
        &mut self,
        command_id: &str,
        view: &OwnerRulesDeliveryView,
    ) -> Result<bool> {
        view.validate()?;
        self.ensure_writer_healthy()?;
        let stored = StoredOwnerRulesDelivery {
            view: view.clone(),
            input_command_id: None,
            first_input: None,
        };
        let result = self
            .connection
            .execute(
                "UPDATE agents SET owner_rules_delivery = ?1
             WHERE generation = 0 AND owner_rules_delivery IS NULL
               AND id = (SELECT target FROM commands WHERE id = ?2 AND verb = 'launch'
                         AND (?3 OR state IN ('accepted','queued')))",
                params![
                    encode_json(&stored)?,
                    command_id,
                    view.status == OwnerRulesDeliveryStatus::NotDelivered,
                ],
            )
            .map_err(sql_error!());
        self.fault_on_persistence_error(&result);
        Ok(result? == 1)
    }

    /// Retain the instruction facts and optional automatic primary source before
    /// the launch dispatch can perform native I/O. Replays keep the first capture.
    pub fn record_launch_instruction_delivery(
        &mut self,
        command_id: &str,
        facts: &InstructionDeliveryView,
        expected_text: Option<&str>,
        delivered_text: Option<&str>,
        now: i64,
    ) -> Result<bool> {
        facts.validate()?;
        self.ensure_writer_healthy()?;
        let result = (|| {
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            let Some(launch) = load_command(&tx, command_id)? else {
                return Err(Error::new(
                    ErrorCode::NotFound,
                    "launch command was not found",
                ));
            };
            if launch.verb != "launch"
                || !matches!(launch.state, CommandState::Accepted | CommandState::Queued)
            {
                return Ok(false);
            }
            let target = launch.target.as_deref().ok_or_else(|| {
                Error::new(ErrorCode::SourceIntegrity, "launch command has no Agent")
            })?;
            let agent_num = parse_agent_id(target)?;
            let agent: Option<(i64, Option<String>, bool, Option<String>)> = tx
                .query_row(
                    "SELECT generation, workspace, chat, instruction_delivery FROM agents WHERE id = ?1",
                    [agent_num],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
                )
                .optional()
                .map_err(sql_error!())?;
            let Some((generation, workspace, chat, existing)) = agent else {
                return Err(Error::new(
                    ErrorCode::NotFound,
                    "launch Agent was not found",
                ));
            };
            if generation != 0 || chat || existing.is_some() {
                return Ok(false);
            }
            if facts.source_workspace.as_deref() != workspace.as_deref() {
                return Err(Error::new(
                    ErrorCode::StaleGeneration,
                    "instruction workspace changed before launch facts were committed",
                ));
            }

            if let Some(delivered_text) = delivered_text {
                let expected_text = expected_text.ok_or_else(|| {
                    Error::new(
                        ErrorCode::Invalid,
                        "instruction delivery has no linked input text",
                    )
                })?;
                let mut linked = load_linked_command(&tx, command_id)?.ok_or_else(|| {
                    Error::new(
                        ErrorCode::BadState,
                        "launch input disappeared before instruction delivery",
                    )
                })?;
                if !matches!(linked.state, CommandState::Accepted | CommandState::Queued)
                    || launch.args.get("text").and_then(Value::as_str) != Some(expected_text)
                    || linked.args.get("text").and_then(Value::as_str) != Some(expected_text)
                {
                    return Err(Error::new(
                        ErrorCode::SourceIntegrity,
                        "retained launch and linked input do not share the expected text",
                    ));
                }
                linked.args["text"] = Value::String(delivered_text.to_owned());
                let linked_args = encode_json(&linked.args)?;
                // The frozen launch request and both mutation digests still
                // bind the caller's original request. Only the internal
                // first input gains the automatic source before dispatch.
                let changed = tx
                    .execute(
                        "UPDATE commands SET args = ?1, updated_at = ?2
                         WHERE id = ?3 AND state IN ('accepted', 'queued')",
                        params![linked_args, now, linked.id],
                    )
                    .map_err(sql_error!())?;
                if changed != 1 {
                    return Err(Error::new(
                        ErrorCode::BadState,
                        "launch input settled before instruction delivery committed",
                    ));
                }
            }
            let encoded = encode_json(facts)?;
            let changed = tx
                .execute(
                    "UPDATE agents SET instruction_delivery = ?1
                     WHERE id = ?2 AND generation = 0 AND instruction_delivery IS NULL",
                    params![encoded, agent_num],
                )
                .map_err(sql_error!())?;
            if changed != 1 {
                return Ok(false);
            }
            commit_transaction(tx, &self.write_faulted)?;
            Ok(true)
        })();
        self.fault_on_persistence_error(&result);
        result
    }

    /// Load the current-generation token for native environment installation.
    pub fn get_agent_token(&self, agent: &str, generation: i64) -> Result<Option<String>> {
        let agent_num = parse_agent_id(agent)?;
        let token: Option<Option<String>> = self
            .connection
            .query_row(
                "SELECT token FROM agents WHERE id = ?1 AND generation = ?2 AND observe_only = 0",
                params![agent_num, generation],
                |row| row.get(0),
            )
            .optional()
            .map_err(sql_error!())?;
        Ok(token.flatten())
    }

    /// All agents after the cursor, oldest first, with an explicit
    /// truncation flag: the byte cap can cut the page below `limit`, so
    /// callers must carry the flag forward instead of treating a short page
    /// as complete.
    pub fn list_agents(&self, after: Option<&str>, limit: usize) -> Result<(Vec<Agent>, bool)> {
        validate_limit(limit)?;
        let after_num = after.map(parse_agent_id).transpose()?.unwrap_or(0);
        let mut statement = self
            .connection
            .prepare(concat!(
                "SELECT ",
                agent_record_columns!(),
                "
                 FROM agents WHERE id > ?1 ORDER BY id LIMIT ?2"
            ))
            .map_err(sql_error!())?;
        let rows = statement
            .query_map(params![after_num, limit as i64], agent_record_from_row)
            .map_err(sql_error!())?;
        let mut agents = Vec::new();
        for row in rows {
            agents.push(agent_from_record(
                &self.connection,
                row.map_err(sql_error!())?,
            )?);
        }
        let fetched = agents.len();
        enforce_page_bytes(&mut agents)?;
        let truncated = agents.len() < fetched;
        Ok((agents, truncated))
    }

    /// Page routed attention candidates. Registration existence is an indexed
    /// candidate check; child activity is inspected in separate bounded pages.
    pub fn list_attention_agents(&self, after: Option<&str>, limit: usize) -> Result<Vec<Agent>> {
        validate_limit(limit)?;
        let after_num = after.map(parse_agent_id).transpose()?.unwrap_or(0);
        let mut statement = self
            .connection
            .prepare(concat!(
                "SELECT ",
                agent_record_columns!(),
                "
                 FROM agents
                 WHERE id IN (
                     SELECT id FROM (
                         SELECT id FROM agents INDEXED BY agents_attention_active
                         WHERE id > ?1 AND observe_only = 0 AND state IN ('busy', 'waiting')
                         ORDER BY id LIMIT ?2
                     )
                     UNION
                     SELECT id FROM (
                         SELECT r.producer AS id
                         FROM native_child_registrations r INDEXED BY native_children_producer
                         CROSS JOIN agents a
                         WHERE r.producer > ?1 AND a.id = r.producer
                           AND a.generation = r.producer_generation AND a.observe_only = 0
                         GROUP BY r.producer ORDER BY r.producer LIMIT ?2
                     )
                 )
                 ORDER BY id LIMIT ?2"
            ))
            .map_err(sql_error!())?;
        let rows = statement
            .query_map(params![after_num, limit as i64], agent_record_from_row)
            .map_err(sql_error!())?;
        let mut agents = Vec::new();
        for row in rows {
            agents.push(agent_from_record(
                &self.connection,
                row.map_err(sql_error!())?,
            )?);
        }
        enforce_page_bytes(&mut agents)?;
        Ok(agents)
    }

    /// One bounded page of retained loss evidence for attention startup:
    /// currently-`lost` Agents with their latest `agent.lost` sequence, most
    /// recently updated first. Callers drain every page through the `after`
    /// cursor (the last row's `(updated_at, id)`), so eligible evidence is
    /// never permanently omitted; each step stays bounded. A `None` sequence
    /// means the exact `agent.lost` evidence was pruned or never retained:
    /// callers skip that row rather than synthesizing an event identity.
    /// Callers deduplicate reported incidents through the existing
    /// `AgentLost` handling per incident.
    pub fn startup_lost_agents(
        &self,
        limit: usize,
        after: Option<(i64, i64)>,
    ) -> Result<Vec<StartupLoss>> {
        validate_limit(limit)?;
        let (updated_at, id) = after.unwrap_or((i64::MAX, i64::MAX));
        let mut statement = self
            .connection
            .prepare(
                "SELECT id, generation, updated_at FROM agents INDEXED BY agents_lost_recent
                 WHERE observe_only = 0 AND state = 'lost'
                   AND (updated_at, id) < (?1, ?2)
                 ORDER BY updated_at DESC, id DESC LIMIT ?3",
            )
            .map_err(sql_error!())?;
        let rows = statement
            .query_map(params![updated_at, id, limit as i64], |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, i64>(2)?,
                ))
            })
            .map_err(sql_error!())?;
        let mut agents = Vec::new();
        for row in rows {
            agents.push(row.map_err(sql_error!())?);
        }
        let mut losses = Vec::with_capacity(agents.len());
        for (num, generation, row_updated_at) in agents {
            let seq = latest_lost_seq(&self.connection, num, generation)?;
            losses.push(StartupLoss {
                agent: format_agent_id(num),
                agent_num: num,
                generation,
                event_seq: seq,
                updated_at: row_updated_at,
            });
        }
        enforce_page_bytes(&mut losses)?;
        Ok(losses)
    }

    /// Latest retained `agent.lost` sequence for one Agent generation, for
    /// attention checks that meet a lost Agent through a non-loss trigger
    /// (a sweep must report the same deterministic loss identity as the
    /// `agent.lost` event path). `None` when the exact evidence was pruned
    /// or never retained: callers skip that row rather than synthesizing an
    /// event identity.
    pub fn latest_lost_event_seq(&self, agent: &str, generation: i64) -> Result<Option<i64>> {
        let agent_num = parse_agent_id(agent)?;
        latest_lost_seq(&self.connection, agent_num, generation)
    }

    /// Timestamp of one retained event, for deterministic loss-report
    /// identity. `None` when the evidence was pruned.
    pub fn daemon_event_timestamp(&self, seq: i64) -> Result<Option<i64>> {
        self.connection
            .query_row(
                "SELECT ts FROM events WHERE seq = ?1",
                params![seq],
                |row| row.get(0),
            )
            .optional()
            .map_err(sql_error!())
    }

    /// Whether an attention incident event with this incident id is retained.
    /// Startup reconciliation uses it to make a post-restart re-report of the
    /// same loss evidence a no-op without a second incident ledger.
    pub fn attention_incident_exists(&self, incident_id: &str) -> Result<bool> {
        self.connection
            .query_row(
                "SELECT EXISTS(
                     SELECT 1 FROM events
                     WHERE kind = 'x.user.agent.attention'
                       AND json_extract(data, '$.data.incident_id') = ?1
                 )",
                params![incident_id],
                |row| row.get(0),
            )
            .map_err(sql_error!())
    }

    /// Whether Swarm already mailed this retained fact to the recipient.
    pub fn swarm_mail_thread_exists(&self, thread: &str, recipient: &str) -> Result<bool> {
        let num = parse_agent_id(recipient)?;
        self.connection
            .query_row(
                "SELECT EXISTS(
                     SELECT 1 FROM messages WHERE thread = ?1 AND recipient = ?2 AND sender = 'swarm'
                 )",
                params![thread, num],
                |row| row.get(0),
            )
            .map_err(sql_error!())
    }

    /// Match an attention mutation's committed delivery even if the Agent
    /// now reports a different supervisor. The write ID by itself proves
    /// neither the sender nor the incident.
    pub fn swarm_mail_receipt_matches_thread(&self, id: &str, thread: &str) -> Result<bool> {
        self.connection
            .query_row(
                "SELECT EXISTS(
                    SELECT 1 FROM writes w JOIN json_each(w.result,'$.deliveries') d
                    JOIN messages m ON m.delivery_id=json_extract(d.value,'$.delivery_id')
                    WHERE w.id=?1 AND w.principal='owner' AND w.method='mail.send'
                      AND m.sender='swarm' AND m.thread=?2
                      AND 'a'||m.recipient=json_extract(d.value,'$.recipient')
                      AND m.recipient_generation=json_extract(d.value,'$.recipient_generation')
                )",
                params![id, thread],
                |row| row.get(0),
            )
            .map_err(sql_error!())
    }

    /// Whether an owner notice naming this attention incident was committed.
    /// The notice text names the incident id, which is unique per incident.
    pub fn attention_owner_notice_exists(&self, incident_id: &str) -> Result<bool> {
        self.connection
            .query_row(
                "SELECT EXISTS(
                     SELECT 1 FROM events
                     WHERE kind = 'x.user.notify'
                       AND json_extract(data, '$.message') LIKE '%' || ?1 || '%'
                 )",
                params![incident_id],
                |row| row.get(0),
            )
            .map_err(sql_error!())
    }

    /// Return live Agent projections independently of historical-row volume.
    pub fn list_nonterminal_agents(&self, limit: usize) -> Result<Vec<Agent>> {
        validate_limit(limit)?;
        let sql = format!(
            "{LIST_NONTERMINAL_AGENTS_COLUMNS} WHERE {NONTERMINAL_AGENTS_WHERE} ORDER BY id LIMIT ?1"
        );
        let mut statement = self.connection.prepare(&sql).map_err(sql_error!())?;
        let rows = statement
            .query_map([limit as i64], agent_record_from_row)
            .map_err(sql_error!())?;
        let mut agents = Vec::new();
        for row in rows {
            agents.push(agent_from_record(
                &self.connection,
                row.map_err(sql_error!())?,
            )?);
        }
        enforce_page_bytes(&mut agents)?;
        Ok(agents)
    }

    /// Total nonterminal Agents ignoring the drain list bound and the page
    /// byte bound. Compare with the bounded list to mark truncation honestly
    /// for any omission reason.
    pub fn count_nonterminal_agents(&self) -> Result<i64> {
        let sql = format!("SELECT COUNT(*) FROM agents WHERE {NONTERMINAL_AGENTS_WHERE}");
        self.connection
            .query_row(&sql, [], |row| row.get(0))
            .map_err(sql_error!())
    }

    /// Candidates for journal readback. The seal rechecks process exit within its transaction.
    pub fn restart_exited_agents(&self, owned: &[(String, i64)]) -> Result<Vec<(String, i64)>> {
        self.ensure_committed_reads()?;
        restart_exited_agents_on(&self.connection, owned)
    }

    /// Advisory gate before backing up. The seal repeats it after settling the candidates.
    pub fn has_restart_work(&self, lossless: bool, exited: &[(String, i64)]) -> Result<bool> {
        has_restart_work_on(&self.connection, lossless, exited)
    }

    pub fn restart_command_blockers(&self, limit: i64) -> Result<Vec<RestartCommandBlocker>> {
        let sql = format!(
            "WITH blockers AS (
                SELECT id, verb, state, target, generation, outcome, parent_command, link_kind, created_at
                FROM commands WHERE {RESTART_COMMANDS_WHERE} ORDER BY created_at, id LIMIT ?1
             )
             SELECT b.id, b.verb, b.state, b.target,
                    json_extract(b.outcome, '$.stage'), w.phase,
                    json_extract(w.outcome, '$.stop_command_id')
             FROM blockers b LEFT JOIN workspaces w ON w.agent = b.target AND (
                (w.start_command_id = b.id AND w.target_generation = b.generation + 1)
                OR (b.link_kind = 'send' AND w.start_command_id = b.parent_command
                    AND w.target_generation = b.generation))
             ORDER BY b.created_at, b.id"
        );
        let mut statement = self.connection.prepare_cached(&sql).map_err(sql_error!())?;
        let rows = statement
            .query_map([limit], |row| {
                let verb: String = row.get(1)?;
                let state: String = row.get(2)?;
                let stage: Option<String> = row.get(4)?;
                let phase: Option<String> = row.get(5)?;
                let stage = match (verb.as_str(), phase) {
                    ("launch" | "resume", Some(phase)) => format!("workspace.{phase}"),
                    ("send", Some(phase)) => format!("waiting for workspace.{phase}"),
                    _ => stage
                        .filter(|stage| {
                            !stage.is_empty()
                                && stage.len() <= 64
                                && stage.bytes().all(|byte| {
                                    byte.is_ascii_alphanumeric() || b"._-".contains(&byte)
                                })
                        })
                        .unwrap_or_else(|| match state.as_str() {
                            "accepted" => "pre_dispatch".to_owned(),
                            "queued" => "dispatch_queue".to_owned(),
                            _ => "dispatched".to_owned(),
                        }),
                };
                Ok(RestartCommandBlocker {
                    id: row.get(0)?,
                    verb,
                    state,
                    stage,
                    agent: row.get::<_, Option<i64>>(3)?.map(format_agent_id),
                    workspace_stop: row.get(6)?,
                })
            })
            .map_err(sql_error!())?;
        rows.collect::<rusqlite::Result<Vec<_>>>()
            .map_err(sql_error!())
    }

    /// Total unsettled commands ignoring the drain list bound and the page
    /// byte bound. Compare with the bounded list to mark truncation honestly
    /// for any omission reason.
    pub fn count_unsettled_commands(&self) -> Result<i64> {
        let sql = format!("SELECT COUNT(*) FROM commands WHERE {UNSETTLED_COMMANDS_WHERE}");
        self.connection
            .query_row(&sql, [], |row| row.get(0))
            .map_err(sql_error!())
    }

    /// Live custody snapshot from the Store source of truth: distinct process
    /// owners with at least one non-exited (`running`/`unknown`) process
    /// record, ordered by owner. Returns the bounded prefix and the total
    /// distinct owner count; the caller reports truncation as
    /// `owners.len() < total`, so no omission can read back as completeness.
    /// A held workspace operation lock alone writes no process record and
    /// never appears here; only observed live children do.
    /// Pin the live-only index: without statistics SQLite can prefer the
    /// full owner/state index and visit every retained exited incarnation.
    pub fn live_process_owners(&self, limit: usize) -> Result<(Vec<LiveProcessOwner>, usize)> {
        validate_limit(limit)?;
        let total: i64 = self
            .connection
            .query_row(
                "SELECT COUNT(*) FROM (SELECT DISTINCT owner FROM processes INDEXED BY processes_live_owner WHERE state IN ('running','unknown'))",
                [],
                |row| row.get(0),
            )
            .map_err(sql_error!())?;
        let mut statement = self
            .connection
            .prepare(
                "SELECT DISTINCT owner FROM processes INDEXED BY processes_live_owner WHERE state IN ('running','unknown')
                 ORDER BY owner LIMIT ?1",
            )
            .map_err(sql_error!())?;
        let rows = statement
            .query_map([limit as i64], |row| row.get::<_, String>(0))
            .map_err(sql_error!())?;
        let mut owners = Vec::new();
        for row in rows {
            if let Some(owner) = parse_live_process_owner(&row.map_err(sql_error!())?) {
                owners.push(owner);
            }
        }
        Ok((owners, usize::try_from(total.max(0)).unwrap_or(0)))
    }

    /// Last retained-event watermark for status and retention readback: the
    /// same `rule_history_coverage.pruned_through` the event bounds report.
    pub fn retention_watermark(&self) -> Result<i64> {
        retention::coverage_pruned_through(&self.connection)
    }

    /// Classify the daemon's current unknown IDs using the same durable
    /// predicate as the drain page and count.
    pub fn retained_unknown_ids(&self, ids: &[String]) -> Result<HashSet<String>> {
        if ids.is_empty() {
            return Ok(HashSet::new());
        }
        let sql = format!(
            "SELECT commands.id FROM json_each(?1) AS requested
             CROSS JOIN commands ON commands.id = requested.value
             WHERE {RETAINED_UNKNOWN_PREDICATE}"
        );
        let mut statement = self.connection.prepare_cached(&sql).map_err(sql_error!())?;
        statement
            .query_map([encode_json(&ids)?], |row| row.get(0))
            .map_err(sql_error!())?
            .collect::<rusqlite::Result<_>>()
            .map_err(sql_error!())
    }

    /// Total retained-unresolved unknowns, exhaustive over all stored
    /// unknowns: no page cap, so an older retained unknown can never hide
    /// behind the classification bound and block drain forever.
    pub fn count_retained_unknown_commands(&self) -> Result<i64> {
        let sql = format!(
            "SELECT COUNT(*) FROM commands INDEXED BY commands_retained_unknown_page
             WHERE {RETAINED_UNKNOWN_PREDICATE}"
        );
        self.connection
            .query_row(&sql, [], |row| row.get(0))
            .map_err(sql_error!())
    }

    /// Bounded retained-unresolved page for the drain receipt, oldest first,
    /// with the same predicate as the total. The caller marks truncation
    /// honestly against the total for any omission reason.
    pub fn list_retained_unknown_commands(&self, limit: usize) -> Result<Vec<Command>> {
        self.list_commands_matching(RETAINED_UNKNOWN_PREDICATE, limit)
    }

    /// Observation mode for one bounded drain page. Read it with the page in
    /// one committed snapshot or under the writer lock.
    pub fn drain_agent_observation_modes(
        &self,
        page: &[Command],
    ) -> Result<BTreeMap<String, bool>> {
        let agents = page
            .iter()
            .filter_map(|command| command.target.as_deref())
            .map(parse_agent_id)
            .collect::<Result<Vec<_>>>()?;
        let mut statement = self
            .connection
            .prepare_cached(
                "SELECT id,observe_only FROM agents WHERE id IN (SELECT value FROM json_each(?1))",
            )
            .map_err(sql_error!())?;
        statement
            .query_map([encode_json(&agents)?], |row| {
                Ok((format_agent_id(row.get(0)?), row.get(1)?))
            })
            .map_err(sql_error!())?
            .collect::<rusqlite::Result<BTreeMap<_, _>>>()
            .map_err(sql_error!())
    }

    /// Return unsettled commands without letting terminal history consume the limit.
    pub fn list_unsettled_commands(&self, limit: usize) -> Result<Vec<Command>> {
        self.list_commands_matching(UNSETTLED_COMMANDS_WHERE, limit)
    }

    /// Return unsettled commands with retained-unresolved unknowns excluded in
    /// SQL before `ORDER BY`/`LIMIT`, so retained entries can never occupy the
    /// bounded drain prefix and hide a live command behind it. The predicate
    /// binds no ids, so the exclusion never approaches the SQLite variable
    /// limit. Callers compare the companion excluding count against the
    /// returned page and keep blocking while unlisted commands remain: an
    /// unlisted id is never excused.
    pub fn list_unsettled_commands_excluding_retained(&self, limit: usize) -> Result<Vec<Command>> {
        self.list_commands_matching(
            &format!("{UNSETTLED_COMMANDS_WHERE} AND NOT ({RETAINED_UNKNOWN_PREDICATE})"),
            limit,
        )
    }

    fn list_commands_matching(&self, predicate: &str, limit: usize) -> Result<Vec<Command>> {
        validate_limit(limit)?;
        let sql = format!(
            "{COMMAND_RECORD_SELECT} WHERE {predicate} ORDER BY created_at, rowid LIMIT ?1"
        );
        let mut statement = self.connection.prepare(&sql).map_err(sql_error!())?;
        let rows = statement
            .query_map([limit as i64], command_record_from_row)
            .map_err(sql_error!())?;
        let mut commands = Vec::new();
        for row in rows {
            commands.push(command_from_raw(row.map_err(sql_error!())?)?.command);
        }
        enforce_page_bytes(&mut commands)?;
        Ok(commands)
    }

    /// Total unsettled commands with retained-unresolved unknowns excluded in
    /// SQL, ignoring the drain list bound and the page byte bound. Compare
    /// with the excluding bounded list to mark truncation honestly for any
    /// reason. The predicate binds no ids: at any retained count the query
    /// still prepares with a single `LIMIT` bind.
    pub fn count_unsettled_commands_excluding_retained(&self) -> Result<i64> {
        let sql = format!(
            "SELECT COUNT(*) FROM commands WHERE {UNSETTLED_COMMANDS_WHERE} AND NOT ({RETAINED_UNKNOWN_PREDICATE})"
        );
        self.connection
            .query_row(&sql, [], |row| row.get(0))
            .map_err(sql_error!())
    }

    /// Page keys for recoverable admissions and unfinished local user events.
    /// The rowid cursor remains usable if an earlier page settles or is pruned.
    pub fn recover_accepted_command_keys(
        &self,
        after: Option<(i64, i64)>,
        limit: usize,
    ) -> Result<Vec<(String, i64, i64)>> {
        self.ensure_writer_healthy()?;
        validate_limit(limit)?;
        let (created_at, rowid) = after.unwrap_or((i64::MIN, i64::MIN));
        let sql = format!(
            "SELECT id, created_at, rowid FROM commands
             WHERE (({RECOVER_ACCEPTED_COMMAND_FILTER}) OR ({RECOVER_DISPATCHED_USER_EVENT_FILTER}))
               AND (created_at, rowid) > (?1, ?2)
             ORDER BY created_at, rowid LIMIT ?3"
        );
        let mut statement = self.connection.prepare(&sql).map_err(sql_error!())?;
        let rows = statement
            .query_map(params![created_at, rowid, limit as i64], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?))
            })
            .map_err(sql_error!())?;
        rows.collect::<rusqlite::Result<Vec<_>>>()
            .map_err(sql_error!())
    }

    /// Recheck one key under the Store lock before handing it to the scheduler.
    /// Full retained commands are loaded individually, not as a wire-sized page.
    pub fn recover_accepted_admission(&self, id: &str) -> Result<Option<Admission>> {
        self.ensure_writer_healthy()?;
        let eligible = self
            .connection
            .query_row(
                &format!(
                    "SELECT EXISTS(SELECT 1 FROM commands
                     WHERE id = ?1
                       AND (({RECOVER_ACCEPTED_COMMAND_FILTER}) OR ({RECOVER_DISPATCHED_USER_EVENT_FILTER})))"
                ),
                [id],
                |row| row.get::<_, bool>(0),
            )
            .map_err(sql_error!())?;
        if !eligible {
            return Ok(None);
        }
        let command = load_command(&self.connection, id)?
            .ok_or_else(|| Error::new(ErrorCode::Internal, "recovery command disappeared"))?;
        let linked_command = load_linked_command(&self.connection, id)?
            .filter(|linked| matches!(linked.state, CommandState::Accepted | CommandState::Queued));
        Ok(Some(Admission {
            command,
            linked_command,
            events: Vec::new(),
            is_new: false,
        }))
    }

    /// Count task Agents without truncating at a page limit.
    pub fn agent_count(&self) -> Result<i64> {
        self.connection
            .query_row(
                "SELECT COUNT(*) FROM agents WHERE json_type(profile_snapshot, '$._harness_check') IS NULL",
                [],
                |row| row.get(0),
            )
            .map_err(sql_error!())
    }

    pub fn get_command(&self, id: &str) -> Result<Option<Command>> {
        Ok(load_command_record(&self.connection, id)?.map(|record| record.command))
    }

    /// Read the retained SEND expansion of a start command.
    pub fn get_linked_send(&self, parent: &str) -> Result<Option<Command>> {
        load_linked_command(&self.connection, parent)
    }

    /// Original Owner input pinned by a root or chat, across generations.
    pub fn first_owner_message_command(&self, agent: &str) -> Result<Option<Command>> {
        self.ensure_committed_reads()?;
        if !self.has_first_owner_message {
            return Ok(None);
        }
        let id: Option<String> = self
            .connection
            .query_row(
                "SELECT first_owner_command FROM agents WHERE id = ?1",
                [parse_agent_id(agent)?],
                |row| row.get(0),
            )
            .optional()
            .map_err(sql_error!())?
            .flatten();
        match id {
            Some(id) => load_command(&self.connection, &id),
            None => Ok(None),
        }
    }

    /// Read the command that started the generation. Later Resume admissions
    /// can target the same generation without ever starting a Runtime.
    pub fn generation_start_command(
        &self,
        agent: &str,
        generation: i64,
    ) -> Result<Option<Command>> {
        let id: Option<String> = self
            .connection
            .prepare_cached(
                "WITH start(id) AS (
                     SELECT COALESCE(
                         (SELECT json_extract(data, '$.command_id') FROM events
                          WHERE agent = ?1 AND generation = ?2 AND source = 'daemon'
                            AND kind = 'command.dispatched'
                            AND json_extract(data, '$.verb') IN ('launch', 'resume')
                          ORDER BY seq LIMIT 1),
                         (SELECT json_extract(data, '$.command_id') FROM events
                          WHERE agent = ?1 AND generation = ?2 AND source = 'daemon'
                            AND kind = 'agent.starting'
                          ORDER BY seq LIMIT 1))
                 )
                 SELECT c.id FROM commands c, start
                 WHERE c.target = ?1 AND c.generation = ?2 AND c.verb IN ('launch', 'resume')
                   AND (c.id = start.id OR (start.id IS NULL AND (
                       c.verb = 'launch' OR (
                           c.state IN ('dispatched', 'applied', 'failed', 'unknown')
                           AND (c.expected_generation IS NULL OR c.expected_generation < c.generation)
                           AND json_extract(c.outcome, '$.stage') IS NOT 'workspace'))))
                 ORDER BY c.created_at DESC, c.id DESC LIMIT 1",
            )
            .map_err(sql_error!())?
            .query_row(params![parse_agent_id(agent)?, generation], |row| row.get(0))
            .optional()
            .map_err(sql_error!())?;
        id.map(|id| self.get_command(&id))
            .transpose()
            .map(Option::flatten)
    }

    /// Latest retained terminal for this exact turn, for diagnostic fields
    /// that are deliberately not a second persisted Turn projection.
    pub fn turn_terminal_event(
        &self,
        agent: &str,
        generation: i64,
        turn_id: &str,
    ) -> Result<Option<Event>> {
        let record = self
            .connection
            .query_row(
                "SELECT seq, ts, kind, agent, generation, source, native_id, data, subject, cause
             FROM events INDEXED BY owner_inbox_turn_events
             WHERE agent = ?1 AND generation = ?2 AND kind IN ('turn.completed', 'turn.unknown')
               AND json_type(data, '$.turn_id') = 'text'
               AND CAST(json_extract(data, '$.turn_id') AS TEXT) = ?3
             ORDER BY seq DESC LIMIT 1",
                params![parse_agent_id(agent)?, generation, turn_id],
                event_record_from_row,
            )
            .optional()
            .map_err(sql_error!())?;
        record.map(event_from_record).transpose()
    }

    pub fn get_turn(&self, agent: &str, generation: i64, turn_id: &str) -> Result<Option<Turn>> {
        let agent_num = parse_agent_id(agent)?;
        load_turn(&self.connection, agent_num, generation, turn_id)
    }

    /// Set-based unknown-turn mask for one exact page: the subset of
    /// `turn_ids` with an unsettled command whose outcome is uncertain in
    /// Store or the daemon's write-fault overlay. Both id sets encode once
    /// per page; the query rides the `commands_turn_unknown` partial index
    /// instead of rescanning command history per turn.
    pub fn turns_with_unknown_commands(
        &self,
        agent: &str,
        generation: i64,
        turn_ids: &[String],
        memory_unknown: &[String],
    ) -> Result<HashSet<String>> {
        let keys = turn_ids
            .iter()
            .cloned()
            .map(|turn_id| (generation, turn_id))
            .collect::<Vec<_>>();
        Ok(self
            .turns_with_unknown_commands_for_page(agent, &keys, memory_unknown)?
            .into_iter()
            .map(|(_, turn_id)| turn_id)
            .collect())
    }

    /// Return the retained starting SEND command for an exact generation/turn.
    /// Legacy rows without a unique retained binding remain unbound.
    pub fn turn_command_id(
        &self,
        agent: &str,
        generation: i64,
        turn_id: &str,
    ) -> Result<Option<String>> {
        let agent_num = parse_agent_id(agent)?;
        self.connection
            .query_row(
                "SELECT start_command_id FROM turns
                 WHERE agent = ?1 AND generation = ?2 AND turn_id = ?3
                   AND start_command_id IS NOT NULL",
                params![agent_num, generation, turn_id],
                |row| row.get(0),
            )
            .optional()
            .map_err(sql_error!())
    }

    /// Stable sequence for the current unhealthy source episode. The caller
    /// first checks the current projected state; this reads only committed
    /// source transitions and does not infer health from silence.
    pub fn latest_unhealthy_source_event_seq(
        &self,
        agent: &str,
        generation: i64,
        source: &str,
    ) -> Result<Option<i64>> {
        let agent_num = parse_agent_id(agent)?;
        self.connection
            .query_row(
                "SELECT seq FROM events
                 WHERE agent = ?1 AND generation = ?2
                   AND kind IN ('source.health', 'source.closed')
                   AND json_extract(data, '$.source') = ?3
                   AND (json_extract(data, '$.state') = 'closed'
                        OR json_extract(data, '$.health') IN ('slow', 'stale', 'error'))
                 ORDER BY seq DESC LIMIT 1",
                params![agent_num, generation, source],
                |row| row.get(0),
            )
            .optional()
            .map_err(sql_error!())
    }

    /// Summarize exact-turn tool events only when the retained history proves
    /// coverage. No tool names, arguments, or outputs leave Store.
    pub fn active_tool_coverage(
        &self,
        agent: &str,
        generation: i64,
        turn_id: &str,
    ) -> Result<ActiveToolCoverage> {
        const MAX_TOOL_EVENTS: usize = 512;
        const MAX_GAP_EVENTS: usize = 128;

        let agent_num = parse_agent_id(agent)?;
        let start_seq: Option<i64> = self
            .connection
            .query_row(
                "SELECT seq FROM events
                 WHERE agent = ?1 AND generation = ?2 AND kind = 'turn.started'
                   AND json_extract(data, '$.turn_id') = ?3
                 ORDER BY seq DESC LIMIT 1",
                params![agent_num, generation, turn_id],
                |row| row.get(0),
            )
            .optional()
            .map_err(sql_error!())?;
        let Some(start_seq) = start_seq else {
            return Ok(ActiveToolCoverage::Unknown);
        };

        let (tool_owners, healthy_tool_owners): (i64, i64) = self
            .connection
            .query_row(
                "SELECT COUNT(*), COALESCE(SUM(CASE
                     WHEN s.state = 'open' AND s.health = 'ok' THEN 1 ELSE 0 END), 0)
                 FROM source_owners o JOIN source_state s
                   ON s.agent = o.agent AND s.generation = o.generation AND s.source = o.source
                 WHERE o.agent = ?1 AND o.generation = ?2 AND o.family = 'tool'",
                params![agent_num, generation],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .map_err(sql_error!())?;
        if tool_owners == 0 || tool_owners != healthy_tool_owners {
            return Ok(ActiveToolCoverage::Unknown);
        }

        let mut gaps = self
            .connection
            .prepare(
                "SELECT data FROM events
                 WHERE agent = ?1 AND generation = ?2 AND seq > ?3 AND kind = 'source.gap'
                 ORDER BY seq LIMIT ?4",
            )
            .map_err(sql_error!())?;
        let gap_rows = gaps
            .query_map(
                params![
                    agent_num,
                    generation,
                    start_seq,
                    (MAX_GAP_EVENTS + 1) as i64
                ],
                |row| row.get::<_, String>(0),
            )
            .map_err(sql_error!())?;
        let mut gap_count = 0_usize;
        for row in gap_rows {
            gap_count += 1;
            if gap_count > MAX_GAP_EVENTS {
                return Ok(ActiveToolCoverage::Unknown);
            }
            let data = decode_json(&row.map_err(sql_error!())?)?;
            if data
                .get("families")
                .and_then(Value::as_array)
                .is_some_and(|families| {
                    families
                        .iter()
                        .any(|family| family.as_str() == Some("tool"))
                })
            {
                return Ok(ActiveToolCoverage::Unknown);
            }
        }

        let mut statement = self
            .connection
            .prepare(
                "SELECT kind, data FROM events
                 WHERE agent = ?1 AND generation = ?2 AND seq > ?3
                   AND kind IN ('tool.started', 'tool.completed')
                   AND json_extract(data, '$.turn_id') = ?4
                 ORDER BY seq LIMIT ?5",
            )
            .map_err(sql_error!())?;
        let rows = statement
            .query_map(
                params![
                    agent_num,
                    generation,
                    start_seq,
                    turn_id,
                    (MAX_TOOL_EVENTS + 1) as i64
                ],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
            )
            .map_err(sql_error!())?;
        let mut active = HashSet::new();
        let mut event_count = 0_usize;
        for row in rows {
            event_count += 1;
            if event_count > MAX_TOOL_EVENTS {
                return Ok(ActiveToolCoverage::Unknown);
            }
            let (kind, raw_data) = row.map_err(sql_error!())?;
            let data = decode_json(&raw_data)?;
            let Some(key) = data
                .get("item_id")
                .or_else(|| data.get("tool_call_id"))
                .or_else(|| data.get("tool_id"))
                .or_else(|| data.get("call_id"))
                .or_else(|| data.get("tool_use_id"))
                .or_else(|| data.get("toolUseId"))
                .or_else(|| data.get("itemId"))
                .and_then(Value::as_str)
                .filter(|value| !value.is_empty())
            else {
                return Ok(ActiveToolCoverage::Unknown);
            };
            match kind.as_str() {
                "tool.started" => {
                    active.insert(key.to_owned());
                }
                "tool.completed" if active.remove(key) => {}
                _ => return Ok(ActiveToolCoverage::Unknown),
            }
        }
        if event_count == 0 {
            return Ok(ActiveToolCoverage::Unknown);
        }
        Ok(if active.is_empty() {
            ActiveToolCoverage::Clear
        } else {
            ActiveToolCoverage::Active {
                count: active.len(),
            }
        })
    }

    /// Find the newest retained generation with a turn at or before the resume source.
    pub fn latest_retained_turn_generation(
        &self,
        agent: &str,
        through_generation: i64,
    ) -> Result<Option<i64>> {
        let agent_num = parse_agent_id(agent)?;
        self.connection
            .query_row(
                "SELECT MAX(generation) FROM turns WHERE agent = ?1 AND generation <= ?2",
                params![agent_num, through_generation],
                |row| row.get(0),
            )
            .map_err(sql_error!())
    }

    pub fn list_turns(&self, agent: &str, generation: i64, limit: usize) -> Result<Vec<Turn>> {
        validate_limit(limit)?;
        let agent_num = parse_agent_id(agent)?;
        let Some(agent_row) = load_agent_by_num(&self.connection, agent_num)? else {
            return Err(Error::new(
                ErrorCode::NotFound,
                format!("Agent {agent} was not found"),
            ));
        };
        let harness = agent_row.harness;
        let mut statement = self
            .connection
            .prepare(
                "SELECT agent, generation, turn_id, state, status, outcome, native_status,
                        final_text, started_at, completed_at, usage, config_revision, preceded_by,
                        resolution_source, effective_model, native_error_message, native_trigger
                 FROM turns WHERE agent = ?1 AND generation = ?2
                 ORDER BY COALESCE(started_at, completed_at, 0) DESC, turn_id DESC
                 LIMIT ?3",
            )
            .map_err(sql_error!())?;
        let rows = statement
            .query_map(
                params![agent_num, generation, limit as i64],
                turn_record_from_row,
            )
            .map_err(sql_error!())?;
        let mut turns = Vec::new();
        for row in rows {
            turns.push(turn_from_record(row.map_err(sql_error!())?, &harness)?);
        }
        enforce_page_bytes(&mut turns)?;
        Ok(turns)
    }

    /// Latest terminal process events (`agent.lost`, `agent.failed`, and an
    /// idle `agent.stopped` recorded before restart) for one generation,
    /// newest first. Powers `diagnose` process/exit steps: the exit code,
    /// NTSTATUS and redacted stderr tail ride on these events.
    /// Bounded like every other page; at most `limit` rows. The stopped
    /// branch seeks the partial index so an absent terminal proves nothing
    /// over the Agent's wider journal; the failed/lost branch keeps its
    /// existing covering seek.
    pub fn latest_agent_terminal_events(
        &self,
        agent: &str,
        generation: i64,
        limit: usize,
    ) -> Result<Vec<Event>> {
        validate_limit(limit)?;
        let agent_num = parse_agent_id(agent)?;
        let mut statement = self
            .connection
            .prepare(
                "SELECT seq, ts, kind, agent, generation, source, native_id, data, subject, cause
                 FROM events INDEXED BY autonomy_fleet_agent_state_event
                 WHERE agent = ?1 AND generation = ?2 AND kind IN ('agent.failed', 'agent.lost')
                 UNION ALL
                 SELECT seq, ts, kind, agent, generation, source, native_id, data, subject, cause
                 FROM events INDEXED BY events_diagnose_stopped
                 WHERE agent = ?1 AND generation = ?2 AND kind = 'agent.stopped'
                   AND json_extract(data, '$.reason') = 'owned_exit_before_restart'
                 ORDER BY seq DESC LIMIT ?3",
            )
            .map_err(sql_error!())?;
        let rows = statement
            .query_map(
                params![agent_num, generation, limit as i64],
                event_record_from_row,
            )
            .map_err(sql_error!())?;
        let mut events = Vec::new();
        for row in rows {
            events.push(event_from_record(row.map_err(sql_error!())?)?);
        }
        Ok(events)
    }

    pub fn read_events(
        &self,
        after: i64,
        limit: usize,
        through: Option<i64>,
    ) -> Result<Vec<Event>> {
        self.require_retained(after)?;
        self.read_retained_events(after, limit, through)
    }

    /// Read physical rows after the caller has checked its replay floor.
    pub fn read_retained_events(
        &self,
        after: i64,
        limit: usize,
        through: Option<i64>,
    ) -> Result<Vec<Event>> {
        validate_limit(limit)?;
        if after < 0 || through.is_some_and(|bound| bound < after) {
            return Err(Error::new(
                ErrorCode::Invalid,
                "invalid event sequence bounds",
            ));
        }
        let mut statement = self
            .connection
            .prepare(
                "SELECT seq, ts, kind, agent, generation, source, native_id, data, subject, cause
                 FROM events
                 WHERE seq > ?1 AND (?2 IS NULL OR seq <= ?2)
                 ORDER BY seq LIMIT ?3",
            )
            .map_err(sql_error!())?;
        let rows = statement
            .query_map(params![after, through, limit as i64], event_record_from_row)
            .map_err(sql_error!())?;
        let mut events = Vec::new();
        for row in rows {
            events.push(event_from_record(row.map_err(sql_error!())?)?);
        }
        enforce_page_bytes(&mut events)?;
        Ok(events)
    }

    /// Agent-filtered replay through the `events_agent (agent, seq)` index:
    /// rows of the named Agents in `(after, through]`, restricted to `kinds`
    /// and `sources` when those are nonempty, in sequence order, at most
    /// `limit` rows within the page byte bound. The work is bounded by the
    /// named Agents' own rows, never by the rest of the journal. The caller
    /// checks the replay floor for the filter before reading. Agent-less
    /// `var.changed` facts whose encoded scope is in `var_scopes` ride
    /// along through the `events_kind` index, so an Agent waiting on a
    /// variable it can read sees the version bump; the fact never carries
    /// the value.
    #[allow(
        clippy::too_many_arguments,
        reason = "The operation's distinct inputs remain explicit at its established call boundary."
    )]
    pub fn read_agent_events(
        &self,
        agents: &[i64],
        kinds: &[&str],
        sources: &[&str],
        var_scopes: &[&str],
        after: i64,
        through: i64,
        limit: usize,
    ) -> Result<Vec<Event>> {
        validate_limit(limit)?;
        if after < 0 || through < after {
            return Err(Error::new(
                ErrorCode::Invalid,
                "invalid event sequence bounds",
            ));
        }
        if [agents.len(), kinds.len(), sources.len(), var_scopes.len()]
            .into_iter()
            .any(|len| len > MAX_PAGE_ENTRIES)
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "agent event reads take at most 1,000 Agents, kinds or sources",
            ));
        }
        if agents.is_empty() && var_scopes.is_empty() {
            return Ok(Vec::new());
        }
        let placeholders = |count: usize| vec!["?"; count].join(",");
        let mut sql = format!(
            "SELECT seq, ts, kind, agent, generation, source, native_id, data, subject, cause
             FROM events INDEXED BY events_agent
             WHERE agent IN ({}) AND seq > ? AND seq <= ?",
            placeholders(agents.len())
        );
        if !kinds.is_empty() {
            sql.push_str(&format!(" AND kind IN ({})", placeholders(kinds.len())));
        }
        if !sources.is_empty() {
            sql.push_str(&format!(" AND source IN ({})", placeholders(sources.len())));
        }
        sql.push_str(" ORDER BY seq LIMIT ?");
        let mut values: Vec<rusqlite::types::Value> =
            agents.iter().map(|agent| (*agent).into()).collect();
        values.push(after.into());
        values.push(through.into());
        values.extend(kinds.iter().map(|kind| (*kind).to_owned().into()));
        values.extend(sources.iter().map(|source| (*source).to_owned().into()));
        values.push((limit as i64).into());
        let mut statement = self.connection.prepare(&sql).map_err(sql_error!())?;
        let rows = statement
            .query_map(rusqlite::params_from_iter(values), event_record_from_row)
            .map_err(sql_error!())?;
        let mut events = Vec::new();
        for row in rows {
            events.push(event_from_record(row.map_err(sql_error!())?)?);
        }
        if !var_scopes.is_empty() && (kinds.is_empty() || kinds.contains(&"var.changed")) {
            let mut sql = format!(
                "SELECT seq, ts, kind, agent, generation, source, native_id, data, subject, cause
                 FROM events INDEXED BY events_kind
                 WHERE kind = 'var.changed' AND seq > ? AND seq <= ? AND agent IS NULL
                   AND json_extract(data, '$.scope') IN ({})",
                placeholders(var_scopes.len())
            );
            if !sources.is_empty() {
                sql.push_str(&format!(" AND source IN ({})", placeholders(sources.len())));
            }
            sql.push_str(" ORDER BY seq LIMIT ?");
            let mut values: Vec<rusqlite::types::Value> = vec![after.into(), through.into()];
            values.extend(var_scopes.iter().map(|scope| (*scope).to_owned().into()));
            values.extend(sources.iter().map(|source| (*source).to_owned().into()));
            values.push((limit as i64).into());
            let mut statement = self.connection.prepare(&sql).map_err(sql_error!())?;
            let rows = statement
                .query_map(rusqlite::params_from_iter(values), event_record_from_row)
                .map_err(sql_error!())?;
            for row in rows {
                events.push(event_from_record(row.map_err(sql_error!())?)?);
            }
            events.sort_by_key(|event| event.seq);
            events.truncate(limit);
        }
        enforce_page_bytes(&mut events)?;
        Ok(events)
    }

    /// Replay must report pruned history instead of silently omitting it.
    fn require_retained(&self, after: i64) -> Result<()> {
        let retained = retention::coverage_pruned_through(&self.connection)?;
        if after < retained {
            return Err(Error::new(
                ErrorCode::HistoryGap,
                format!(
                    "requested event history is no longer fully retained. Earliest resume cursor is {retained}."
                ),
            ));
        }
        Ok(())
    }

    pub fn event_bounds(&self) -> Result<core::api::EventsBoundsResponse> {
        Ok(core::api::EventsBoundsResponse {
            pruned_through: retention::coverage_pruned_through(&self.connection)?,
            hi: self.high_water()?,
        })
    }

    /// Read one checkout's native evidence near its observed reflog transition.
    /// The owner is scoped to the preceding generation. Other Agents must be
    /// bound to the same worktree, with a turn overlapping the transition.
    pub fn native_branch_switch_candidates(
        &self,
        agent: &str,
        generation: i64,
        workspace: &str,
        branch: &str,
        observed_at_ms: i64,
    ) -> Result<Vec<NativeBranchSwitchCandidate>> {
        let agent_num = parse_agent_id(agent)?;
        let window_start = observed_at_ms.saturating_sub(1_000);
        let window_end = observed_at_ms.saturating_add(1_000);
        // A pending resume can still carry the preceding generation. Anchor
        // the range to the applied start that actually preceded the checkout.
        let start_ms: Option<i64> = self
            .connection
            .query_row(
                "SELECT created_at FROM commands
                 WHERE target = ?1 AND generation = ?2 AND state = 'applied'
                   AND verb IN ('launch', 'resume') AND created_at <= ?3
                 ORDER BY created_at DESC, id DESC LIMIT 1",
                params![agent_num, generation, window_end],
                |row| row.get(0),
            )
            .optional()
            .map_err(sql_error!())?;
        let start_ms = start_ms.ok_or_else(|| {
            Error::new(
                ErrorCode::WorkspaceBranchUnattributed,
                "the preceding generation's applied start is no longer retained",
            )
        })?;
        let display_workspace = core::display_path(workspace);
        let verbatim_workspace = core::verbatim_path(std::path::Path::new(workspace))
            .to_string_lossy()
            .into_owned();
        let workspace_filter = |column: &str| {
            if cfg!(windows) {
                format!(
                    "lower(replace({column}, char(92), '/')) IN (
                        lower(replace(?6, char(92), '/')), lower(replace(?7, char(92), '/')),
                        lower(replace(?8, char(92), '/')))"
                )
            } else {
                format!("{column} IN (?6, ?7, ?8)")
            }
        };
        let bound_workspace_filter = workspace_filter("a.workspace");
        let legacy_workspace_filter =
            workspace_filter("json_extract(c.data, '$.git_branch_switch.cwd')");
        // These predicates match the existing partial indexes. Seek starts by
        // generation and time, then seek the matching terminal in that turn.
        let index_kinds = "'turn.started', 'turn.completed', 'message.completed',
                           'tool.started', 'tool.completed', 'request.opened',
                           'request.resolved', 'request.closed'";
        let mut statement = self
            .connection
            .prepare(&format!(
                "WITH scoped_turns AS (
                     SELECT t.agent, t.generation, t.turn_id, t.started_at
                     FROM turns t INDEXED BY turns_agent_result_order
                     WHERE t.agent = ?1 AND t.generation = ?2
                       AND t.started_at <= ?5 AND (t.completed_at IS NULL OR t.completed_at >= ?4)
                     UNION ALL
                     SELECT t.agent, t.generation, t.turn_id, t.started_at
                     FROM agents a CROSS JOIN turns t INDEXED BY turns_agent_result_order
                     WHERE a.id <> ?1 AND {bound_workspace_filter} AND t.agent = a.id
                       AND t.started_at <= ?5 AND (t.completed_at IS NULL OR t.completed_at >= ?4)
                 )
                 SELECT c.agent, c.generation, c.seq, s.seq, s.ts, s.data, c.data
                 FROM scoped_turns t
                 CROSS JOIN events s INDEXED BY events_native_progress_time
                 CROSS JOIN events c INDEXED BY attention_native_turn_activity
                 WHERE s.agent = t.agent AND s.generation = t.generation
                   AND s.ts BETWEEN CASE WHEN t.agent = ?1 THEN MAX(t.started_at, ?3)
                                         ELSE t.started_at END AND ?5
                   AND s.kind = 'tool.started' AND s.source = 'stream' AND s.native_id IS NOT NULL
                   AND s.source NOT IN ('daemon', 'os', 'git', 'workspace_process')
                   AND s.kind IN ({index_kinds})
                   AND json_extract(s.data, '$.turn_id') = t.turn_id
                   AND c.agent = t.agent AND c.generation = t.generation AND c.seq > s.seq
                   AND json_extract(c.data, '$.turn_id') = json_extract(s.data, '$.turn_id')
                   AND json_extract(c.data, '$.item_id') = json_extract(s.data, '$.item_id')
                   AND c.kind = 'tool.completed' AND c.source = 'stream' AND c.native_id IS NOT NULL
                   AND c.source NOT IN ('daemon', 'os', 'git', 'workspace_process')
                   AND c.kind IN ({index_kinds})
                   AND json_extract(c.data, '$.status') = 'completed'
                   AND (({legacy_workspace_filter}
                         AND json_extract(c.data, '$.git_branch_switch.branch') IS NOT NULL)
                        OR (json_extract(s.data, '$.tool') = 'commandExecution'
                            AND json_extract(c.data, '$.exit_code') = 0
                            AND json_type(s.data, '$.cwd') = 'text')
                        OR (json_extract(c.data, '$.tool_kind') = 'shell'
                            AND json_extract(s.data, '$.tool_kind') = 'shell'
                            AND json_type(c.data, '$.shell_execution_cwd') = 'text'))
                 ORDER BY c.seq DESC"
            ))
            .map_err(sql_error!())?;
        let rows = statement
            .query_map(
                params![
                    agent_num,
                    generation,
                    start_ms,
                    window_start,
                    window_end,
                    workspace,
                    display_workspace,
                    verbatim_workspace
                ],
                |row| {
                    Ok((
                        row.get::<_, i64>(0)?,
                        row.get::<_, i64>(1)?,
                        row.get::<_, i64>(2)?,
                        row.get::<_, i64>(3)?,
                        row.get::<_, i64>(4)?,
                        row.get::<_, String>(5)?,
                        row.get::<_, String>(6)?,
                    ))
                },
            )
            .map_err(sql_error!())?;
        let mut candidates = Vec::new();
        for row in rows {
            let (
                agent_num,
                generation,
                terminal_seq,
                start_seq,
                start_ts,
                start_data,
                terminal_data,
            ) = row.map_err(sql_error!())?;
            let start: Value = serde_json::from_str(&start_data).map_err(|_| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "invalid native tool start event",
                )
            })?;
            let terminal: Value = serde_json::from_str(&terminal_data).map_err(|_| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "invalid native tool terminal event",
                )
            })?;
            let Some(checkout) = workspace::native_branch_checkout(&start, &terminal, start_ts)
            else {
                continue;
            };
            if !workspace::checkout_target_matches(&checkout, branch)
                || core::workspace_path_key(&checkout.cwd) != core::workspace_path_key(workspace)
                || checkout.started_at_ms > window_end
                || checkout.completed_at_ms < window_start
            {
                continue;
            }
            if candidates.len() == 64 {
                return Err(Error::new(
                    ErrorCode::WorkspaceBranchUnattributed,
                    "native checkout evidence reached its read bound",
                ));
            }
            candidates.push(NativeBranchSwitchCandidate {
                agent: format!("a{agent_num}"),
                generation,
                start_seq,
                terminal_seq,
                started_at_ms: checkout.started_at_ms,
                completed_at_ms: checkout.completed_at_ms,
            });
        }
        Ok(candidates)
    }

    pub fn high_water(&self) -> Result<i64> {
        event_high_water(&self.connection)
    }

    /// Keep only the live generations whose authenticated Runtime readback
    /// still matches the committed start and process identities. Settle the
    /// other generations through the existing restart recovery path.
    pub fn recover_on_restart(
        &mut self,
        runtime_readbacks: &[AgentRuntimeReadback],
        now: i64,
    ) -> Result<Vec<Event>> {
        self.ensure_writer_healthy()?;
        let result = self.recover_on_restart_inner(runtime_readbacks, now);
        self.fault_on_persistence_error(&result);
        result
    }

    pub fn matches_agent_runtime_start(
        &self,
        agent: &str,
        generation: i64,
        start_op_id: &str,
        process: &ProcessIdentity,
        native_session: (&str, &str),
    ) -> Result<bool> {
        matches_agent_runtime_start(
            &self.connection,
            (parse_agent_id(agent)?, generation),
            start_op_id,
            process,
            native_session,
        )
    }

    fn recover_on_restart_inner(
        &mut self,
        runtime_readbacks: &[AgentRuntimeReadback],
        now: i64,
    ) -> Result<Vec<Event>> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        coordination::close_released_runtime_waits_tx(&tx, now)?;
        restart_queue::close_resolved_update_stop_waits_tx(&tx, None, now)?;
        coordination::close_settled_analysis_route_waits_tx(&tx, now)?;
        let mut adopted = BTreeMap::new();
        let mut refusals = BTreeMap::new();
        for readback in runtime_readbacks {
            let Ok(agent) = parse_agent_id(&readback.agent) else {
                continue;
            };
            let key = (agent, readback.generation);
            let refusal = match &readback.outcome {
                RuntimeReadback::Refused(reason) => Some(*reason),
                RuntimeReadback::Verified {
                    start_op_id,
                    process,
                    native_scope,
                    native_ref,
                } => {
                    if matches_agent_runtime_start(
                        &tx,
                        key,
                        start_op_id,
                        process,
                        (native_scope, native_ref),
                    )? {
                        adopted.insert(key, start_op_id);
                        None
                    } else {
                        Some(
                            "The authenticated Runtime does not match the committed start, native session, or process identity",
                        )
                    }
                }
            };
            if let Some(reason) = refusal {
                refusals.insert(key, reason);
            }
        }
        adopted.retain(|key, _| !refusals.contains_key(key));
        let agent_ids = encode_json(&adopted.keys().map(|(agent, _)| agent).collect::<Vec<_>>())?;
        db!(tx.execute(
            "UPDATE agents SET token = NULL WHERE token IS NOT NULL
               AND id NOT IN (SELECT value FROM json_each(?1))",
            [&agent_ids],
        ));
        // A native child that ended with its parent stays ended.
        db!(tx.execute("UPDATE agents SET state = 'unknown', active_turn = NULL, pending = '[]', updated_at = ?1 WHERE observe_only = 1 AND state NOT IN ('stopped', 'failed', 'lost')", [now]));
        db!(source_state::stale_observe_only_at_restart(&tx, now));
        let adopted_process_owners = adopted
            .keys()
            .map(|(agent, generation)| format!("agent:a{agent}#{generation}"))
            .collect::<Vec<_>>();
        processes::mark_unadopted_processes_unknown(&tx, now, &adopted_process_owners)?;
        db!(source_state::stale_native_at_restart(&tx, now, &agent_ids));
        // Clear only commandless notice reservations (crash between claim
        // commit and submit); notices with a durable command are untouched.
        db!(coordination::clear_orphaned_notice_reservations(&tx));
        db!(coordination::clear_orphaned_message_presentations(&tx));
        let mut dispatched_statement = tx
            .prepare(&format!(
                "SELECT id, target, generation, verb, outcome, state = 'dispatched' FROM commands
                 WHERE (state = 'dispatched' AND NOT ({RECOVER_DISPATCHED_USER_EVENT_FILTER}))
                    OR (state = 'unknown' AND verb = 'stop' AND principal = 'owner'
                        AND parent_command IS NULL)
                 ORDER BY created_at, rowid"
            ))
            .map_err(sql_error!())?;
        let dispatched_rows = dispatched_statement
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, Option<i64>>(1)?,
                    row.get::<_, Option<i64>>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, Option<String>>(4)?,
                    row.get::<_, bool>(5)?,
                ))
            })
            .map_err(sql_error!())?;
        let mut dispatched_commands = Vec::new();
        for row in dispatched_rows {
            dispatched_commands.push(row.map_err(sql_error!())?);
        }
        drop(dispatched_statement);

        let mut events = Vec::new();
        restart_queue::recover_unsealed(&tx, now, &mut events)?;
        recover_workspaces(&tx, now, &mut events)?;
        let adopted_producers = adopted.keys().copied().collect::<Vec<_>>();
        Self::recover_lost_native_children_tx(&tx, &adopted_producers, now, &mut events)?;
        let mut stops = Vec::new();
        for (command_id, target, generation, verb, encoded_outcome, dispatched) in
            dispatched_commands
        {
            if verb == "stop" {
                stops.push(command_id.clone());
            }
            if !dispatched {
                continue;
            }
            let previous_outcome = encoded_outcome.as_deref().map(decode_json).transpose()?;
            let outcome = if verb == "switch" {
                previous_outcome.unwrap_or_else(|| json!({}))
            } else if verb == "inject" {
                context::unknown_claim_outcome(previous_outcome.as_ref(), "daemon_restart")
            } else {
                json!({"reason": "daemon_restart"})
            };
            update_command_state(
                &tx,
                &command_id,
                CommandState::Unknown,
                Some(&outcome),
                None,
                now,
            )?;
            events.push(insert_daemon_command_event(
                &tx,
                now,
                "command.unknown",
                target,
                generation,
                &command_id,
                json!({"command_id": command_id, "reason": "daemon_restart"}),
            )?);
        }
        for command_id in stops {
            if let Some(record) = load_command_record(&tx, &command_id)? {
                resolution::settle_proven_owner_stop_tx(&tx, &record, now, &mut events)?;
            }
        }
        coordination::close_retired_workspace_resume_waits_tx(&tx, None, now)?;

        // A generation-0 Created Agent still has its accepted initial launch:
        // dispatch advances it to Starting and marks that launch dispatched
        // in this same transaction. Ordinary accepted-command recovery
        // handles that pre-effect case; do not classify it as lost.
        let mut statement = tx
            .prepare(
                "SELECT id, generation, state = 'idle' FROM agents
                 WHERE observe_only = 0 AND state IN ('starting', 'idle', 'busy', 'waiting') ORDER BY id",
            )
            .map_err(sql_error!())?;
        let rows = statement
            .query_map([], |row| {
                Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?, row.get(2)?))
            })
            .map_err(sql_error!())?;
        let mut agents = Vec::new();
        for row in rows {
            agents.push(row.map_err(sql_error!())?);
        }
        drop(statement);

        for (agent_num, generation, idle) in agents {
            let key = (agent_num, generation);
            let wait_key = format!("runtime-adoption:agent:a{agent_num}:{generation}");
            if let Some(start) = adopted.get(&key) {
                coordination::sync_owner_wait_tx(&tx, &wait_key, None, now)?;
                // An older daemon could apply a Resume from evidence
                // without rebinding its parked inputs.
                if let Some(record) = load_command_record(&tx, start)?
                    && record.state == CommandState::Applied
                {
                    restart_queue::settle_applied_resume_tx(&tx, &record, now, &mut events)?;
                }
                events.push(insert_daemon_event(
                    &tx,
                    now,
                    "agent.runtime_adopted",
                    "agent",
                    Some(agent_num),
                    Some(generation),
                    json!({"start_op_id":start}),
                )?);
                continue;
            }
            if let Some(reason) = refusals.get(&key)
                && coordination::owner_wait_delivery_on(&tx, &wait_key)?.is_none()
                && !coordination::runtime_adoption_custody_released(&tx, agent_num, generation)?
            {
                let wait = core::api::OwnerWait {
                    reason: format!("Runtime adoption refused. {reason}."),
                    next_step: "Swarm will verify the old process family exited before resuming or releasing its custody.".to_owned(),
                    next_at_ms: None,
                    owner_action: None,
                };
                coordination::sync_owner_wait_tx(&tx, &wait_key, Some(&wait), now)?;
            }
            let evidence = AgentLossEvidence {
                origin_evidence: refusals
                    .get(&key)
                    .map(|reason| format!("Runtime adoption refused. {reason}.")),
                ..AgentLossEvidence::default()
            };
            if idle
                && lifecycle::stop_exited_idle_on_restart_tx(
                    &tx,
                    agent_num,
                    generation,
                    now,
                    &mut events,
                )?
            {
                continue;
            }
            lifecycle::transition_lost_tx(
                &tx,
                agent_num,
                generation,
                now,
                core::DAEMON_RESTART_REASON,
                &evidence,
                &mut events,
            )?;
        }
        // Retained children of producer generations that ended before this
        // start (including rows written before this rule existed).
        native_children::end_native_children_with_parent_tx(&tx, None, now, &mut events)?;
        git::recover_ended_git_sources_tx(&tx, now, &mut events)?;
        // Settle only the exact pre-Git creation cancellation after restart
        // has reconciled both dispatched commands and Agent custody.
        workspace::recover_workspace_cancellations(&tx, now, &mut events)?;
        events.extend(provider_holds::recover_removed_route_holds_tx(&tx, now)?);
        commit_transaction(tx, &self.write_faulted)?;
        Ok(events)
    }

    /// Record the Host's proof of reader drain, then
    /// release the generation if the OS source has already closed; otherwise
    /// the OS-source closure releases it later. Closing sources or marking an
    /// Agent lost is not sufficient by itself, and missing facts never fail
    /// Host settlement.
    pub fn record_owned_reader_drained(
        &mut self,
        agent: &str,
        generation: i64,
        now: i64,
    ) -> Result<Vec<Event>> {
        self.ensure_writer_healthy()?;
        let result = (|| {
            let agent_num = parse_agent_id(agent)?;
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            let current = load_agent_by_num(&tx, agent_num)?
                .ok_or_else(|| Error::new(ErrorCode::NotFound, "owned-exit Agent was not found"))?;
            observer::require_controlled(&current)?;
            if generation <= 0 || generation > current.generation {
                return Err(Error::new(
                    ErrorCode::StaleGeneration,
                    "owned-exit generation does not exist",
                ));
            }
            capacity::record_owned_reader_drain_tx(&tx, agent_num, generation, now)?;
            let events = capacity::release_owned_exit_event_tx(
                &tx,
                agent_num,
                generation,
                "owned_control_exit",
                now,
            )?
            .into_iter()
            .collect();
            commit_transaction(tx, &self.write_faulted).map(|()| events)
        })();
        self.fault_on_persistence_error(&result);
        result
    }

    /// Explicit Owner/host assertion that a generation is lost: the only path
    /// that records `owner_marked_lost`. Daemon telemetry of a spontaneous
    /// exit passes its truthful cause through `mark_lost_with_exit` instead.
    pub fn mark_lost(&mut self, agent: &str, generation: i64, now: i64) -> Result<Vec<Event>> {
        self.mark_lost_with_exit(
            agent,
            generation,
            now,
            core::OWNER_MARKED_LOST_REASON,
            &AgentLossEvidence::default(),
        )
    }

    /// Mark an agent generation lost with its process exit evidence: the
    /// numeric exit code, the Windows NTSTATUS hex for crash statuses, and
    /// the bounded redacted stderr tail, and any separately classified
    /// origin and evidence. The truthful loss
    /// cause is recorded on `agent.lost`, the open turn's `turn.unknown`,
    /// and the dispatched commands' `command.unknown`.
    pub fn mark_lost_with_exit(
        &mut self,
        agent: &str,
        generation: i64,
        now: i64,
        reason: &str,
        evidence: &AgentLossEvidence,
    ) -> Result<Vec<Event>> {
        self.ensure_writer_healthy()?;
        let result = self.mark_lost_inner(agent, generation, now, reason, evidence);
        self.fault_on_persistence_error(&result);
        result
    }

    fn mark_lost_inner(
        &mut self,
        agent: &str,
        generation: i64,
        now: i64,
        reason: &str,
        evidence: &AgentLossEvidence,
    ) -> Result<Vec<Event>> {
        let agent_num = parse_agent_id(agent)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        let current = load_agent_by_num(&tx, agent_num)?.ok_or_else(|| {
            Error::new(ErrorCode::NotFound, format!("Agent {agent} was not found"))
        })?;
        if current.generation != generation {
            return Err(Error::new(
                ErrorCode::StaleGeneration,
                format!("Agent {agent} is at generation {}", current.generation),
            ));
        }
        let mut events = Vec::new();
        lifecycle::transition_lost_tx(
            &tx,
            agent_num,
            generation,
            now,
            reason,
            evidence,
            &mut events,
        )?;
        commit_transaction(tx, &self.write_faulted)?;
        Ok(events)
    }
}

/// Host readback from the exact committed Runtime endpoint for a chat.
pub struct AgentRuntimeReadback {
    pub agent: String,
    pub generation: i64,
    pub outcome: RuntimeReadback,
}

pub enum RuntimeReadback {
    /// Construct after authenticating the peer and checking its OS process
    /// identity against the bound start. Store checks the durable owner.
    Verified {
        start_op_id: String,
        process: ProcessIdentity,
        native_scope: String,
        native_ref: String,
    },
    Refused(&'static str),
}

fn matches_agent_runtime_start(
    tx: &Connection,
    (agent, generation): (i64, i64),
    start_op_id: &str,
    process: &ProcessIdentity,
    (native_scope, native_ref): (&str, &str),
) -> Result<bool> {
    let Ok(start_time) = validate_process_identity(process) else {
        return Ok(false);
    };
    tx.query_row(
        "SELECT EXISTS(
           SELECT 1 FROM agents a JOIN commands c ON c.target = a.id AND c.generation = a.generation
           JOIN processes p ON p.owner = ('agent:a' || a.id || '#' || a.generation)
           WHERE a.id = ?1 AND a.generation = ?2 AND a.capacity_generation = a.generation
             AND a.observe_only = 0 AND a.token IS NOT NULL
             AND a.state IN ('idle','busy','waiting') AND a.native_ref = ?3 AND a.native_scope = ?8
             AND c.id = ?4 AND c.verb IN ('launch','resume') AND c.state = 'applied'
             AND p.role = 'plugin' AND p.state <> 'exited'
             AND (?5 IS NULL OR p.host_boot_id = ?5)
             AND p.pid = ?6 AND p.start_time = ?7
         )",
        params![
            agent,
            generation,
            native_ref,
            start_op_id,
            (!cfg!(windows)).then_some(process.host_boot_id.as_str()),
            process.pid,
            start_time,
            native_scope
        ],
        |row| row.get(0),
    )
    .map_err(sql_error!())
}

/// Evidence bound to one confirmed generation loss. The stderr tail and
/// origin evidence have already passed the host's redaction policy.
#[derive(Default)]
pub struct AgentLossEvidence {
    pub exit: Option<eliot_core::ProcessExit>,
    pub stderr_tail: Option<String>,
    pub origin: Option<eliot_core::FailureOrigin>,
    pub origin_evidence: Option<String>,
}

#[derive(Clone, Copy)]
enum ProcessSourceKind {
    Agent,
    Workspace,
}

impl ProcessSourceKind {
    fn source(self) -> &'static str {
        match self {
            Self::Agent => PROCESS_SOURCE,
            Self::Workspace => WORKSPACE_PROCESS_SOURCE,
        }
    }
    fn family(self) -> &'static str {
        match self {
            Self::Agent => "process",
            Self::Workspace => "workspace_process",
        }
    }
    fn owner(self, agent: &str, generation: i64) -> String {
        match self {
            Self::Agent => format!("agent:{agent}#{generation}"),
            Self::Workspace => format!("workspace:{agent}#{generation}"),
        }
    }
}

impl Store {
    pub fn ensure_workspace_process_source(
        &mut self,
        agent: &str,
        target_generation: i64,
        now: i64,
    ) -> Result<Vec<Event>> {
        self.ensure_writer_healthy()?;
        let result = self.ensure_process_source_inner(
            agent,
            target_generation,
            now,
            ProcessSourceKind::Workspace,
        );
        self.fault_on_persistence_error(&result);
        result
    }

    pub fn observe_workspace_processes(
        &mut self,
        agent: &str,
        target_generation: i64,
        snapshot: &ProcessSnapshot,
        now: i64,
    ) -> Result<Vec<Event>> {
        self.ensure_writer_healthy()?;
        if encode_json(snapshot)?.len() > MAX_FRAME_BYTES {
            return Err(Error::new(
                ErrorCode::FrameTooLarge,
                "workspace process snapshot exceeds frame bound",
            ));
        }
        let records: Vec<ProcessRecord> = snapshot
            .samples
            .iter()
            .map(|sample| sample.record.clone())
            .collect();
        // Completeness describes only this custody snapshot. It never proves
        // departure of a missing row from a different/prior runner's Job.
        let result = self.observe_processes_inner(
            agent,
            target_generation,
            &records,
            now,
            ProcessSourceKind::Workspace,
        );
        self.fault_on_persistence_error(&result);
        result
    }

    pub fn set_workspace_process_source_status(
        &mut self,
        agent: &str,
        target_generation: i64,
        health: &str,
        closed: bool,
        now: i64,
    ) -> Result<Vec<Event>> {
        self.ensure_writer_healthy()?;
        let result = self.set_process_source_status_inner(
            agent,
            target_generation,
            health,
            closed,
            now,
            ProcessSourceKind::Workspace,
        );
        self.fault_on_persistence_error(&result);
        result
    }

    /// Install OS process ownership before the caller spawns this generation.
    pub fn ensure_process_source(
        &mut self,
        agent: &str,
        generation: i64,
        now: i64,
    ) -> Result<Vec<Event>> {
        self.ensure_writer_healthy()?;
        let result =
            self.ensure_process_source_inner(agent, generation, now, ProcessSourceKind::Agent);
        self.fault_on_persistence_error(&result);
        result
    }

    fn ensure_process_source_inner(
        &mut self,
        agent: &str,
        generation: i64,
        now: i64,
        scope: ProcessSourceKind,
    ) -> Result<Vec<Event>> {
        let agent_num = parse_agent_id(agent)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        let current = load_agent_by_num(&tx, agent_num)?
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "process source Agent was not found"))?;
        validate_process_generation(&tx, &current, generation, scope, true)?;
        if matches!(scope, ProcessSourceKind::Agent)
            && !current.observe_only
            && current.state != AgentState::Starting
        {
            return Err(Error::new(
                ErrorCode::StaleGeneration,
                "controlled startup requires the current Starting generation",
            ));
        }
        let owner: Option<(String, String)> = tx
            .query_row(
                "SELECT source, mechanism FROM source_owners
                 WHERE agent = ?1 AND generation = ?2 AND family = ?3",
                params![agent_num, generation, scope.family()],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .map_err(sql_error!())?;
        let source = load_source_state(&tx, agent_num, generation, scope.source())?;
        let mut events = Vec::new();
        match (owner, source) {
            (Some((source, mechanism)), Some(_))
                if source == scope.source() && mechanism == "os" => {}
            (None, None)
                if matches!(scope, ProcessSourceKind::Workspace) || !current.is_terminal() =>
            {
                db!(tx.execute(
                    "INSERT INTO source_owners(agent, generation, family, source, mechanism)
                     VALUES (?1, ?2, ?3, ?4, 'os')",
                    params![agent_num, generation, scope.family(), scope.source()],
                ));
                db!(source_state::open_source(
                    &tx,
                    agent_num,
                    generation,
                    scope.source(),
                    now
                ));
                events.push(insert_daemon_event(
                    &tx,
                    now,
                    "source.opened",
                    "source",
                    Some(agent_num),
                    Some(generation),
                    json!({"source": scope.source(), "families": [scope.family()], "mechanism": "os", "owner": scope.owner(agent, generation)}),
                )?);
            }
            _ => {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "process source ownership is missing, conflicting, or terminal",
                ));
            }
        }
        commit_transaction(tx, &self.write_faulted)?;
        Ok(events)
    }

    /// Update OS health independently of lifecycle, and close only after exact drain.
    pub fn set_process_source_status(
        &mut self,
        agent: &str,
        generation: i64,
        health: &str,
        closed: bool,
        now: i64,
    ) -> Result<Vec<Event>> {
        self.ensure_writer_healthy()?;
        let result = self.set_process_source_status_inner(
            agent,
            generation,
            health,
            closed,
            now,
            ProcessSourceKind::Agent,
        );
        self.fault_on_persistence_error(&result);
        result
    }

    fn set_process_source_status_inner(
        &mut self,
        agent: &str,
        generation: i64,
        health: &str,
        closed: bool,
        now: i64,
        scope: ProcessSourceKind,
    ) -> Result<Vec<Event>> {
        if !matches!(health, "ok" | "slow" | "stale" | "error") {
            return Err(Error::new(
                ErrorCode::Invalid,
                "process source health must be ok, slow, stale, or error",
            ));
        }
        let agent_num = parse_agent_id(agent)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        let current = load_agent_by_num(&tx, agent_num)?
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "process source Agent was not found"))?;
        validate_process_generation(&tx, &current, generation, scope, false)?;
        let source = require_process_source(&tx, agent_num, generation, scope)?;
        if closed {
            if matches!(scope, ProcessSourceKind::Workspace) {
                let workspace = workspace::load_workspace(&tx, agent_num)?.ok_or_else(|| {
                    Error::new(ErrorCode::NotFound, "managed preparation was not found")
                })?;
                if workspace.target_generation == generation
                    && workspace.phase != WorkspacePhase::Removed
                {
                    return Err(Error::new(
                        ErrorCode::BadState,
                        "workspace process source remains open for later preparation or removal work",
                    ));
                }
            }
            let retained: bool = tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM processes
                 WHERE owner = ?1 AND state IN ('running', 'unknown'))",
                    [scope.owner(agent, generation)],
                    |row| row.get(0),
                )
                .map_err(sql_error!())?;
            if retained {
                return Err(Error::new(
                    ErrorCode::BadState,
                    "OS source cannot close while a process is running or unknown",
                ));
            }
        }
        let state = if closed {
            "closed"
        } else {
            source.state.as_str()
        };
        let mut events = Vec::new();
        if state != source.state || health != source.health {
            db!(source_state::set_process_source_status(
                &tx,
                state,
                health,
                now,
                agent_num,
                generation,
                scope.source()
            ));
            events.push(insert_daemon_event(
                &tx,
                now,
                if state != source.state {
                    "source.closed"
                } else {
                    "source.health"
                },
                "source",
                Some(agent_num),
                Some(generation),
                json!({"source": scope.source(), "state": state, "health": health}),
            )?);
        }
        if closed && matches!(scope, ProcessSourceKind::Agent) {
            events.extend(capacity::release_owned_exit_event_tx(
                &tx,
                agent_num,
                generation,
                "owned_exit_os_closed",
                now,
            )?);
        }
        commit_transaction(tx, &self.write_faulted)?;
        Ok(events)
    }

    /// Accept only host-authoritative OS observations, including historical exits.
    /// Missing records are not evidence of departure; this never reduces an Agent.
    pub fn observe_processes(
        &mut self,
        agent: &str,
        generation: i64,
        records: &[ProcessRecord],
        now: i64,
    ) -> Result<Vec<Event>> {
        self.ensure_writer_healthy()?;
        let result =
            self.observe_processes_inner(agent, generation, records, now, ProcessSourceKind::Agent);
        self.fault_on_persistence_error(&result);
        result
    }

    pub fn list_processes(
        &self,
        owner: &str,
        after: Option<&ProcessIdentity>,
        limit: usize,
    ) -> Result<Vec<ProcessRecord>> {
        require_nonempty(owner, "process owner")?;
        validate_limit(limit)?;
        let cursor = after
            .map(|identity| {
                validate_process_identity(identity).map(|start_time| (identity, start_time))
            })
            .transpose()?;
        let mut statement = self
            .connection
            .prepare_cached(match cursor {
                None => LIST_PROCESSES_FIRST_PAGE_SQL,
                Some(_) => LIST_PROCESSES_CURSOR_PAGE_SQL,
            })
            .map_err(sql_error!())?;
        let rows = match cursor {
            None => statement
                .query_map(params![owner, limit as i64], process_record_from_row)
                .map_err(sql_error!())?,
            Some((identity, start_time)) => statement
                .query_map(
                    params![
                        owner,
                        identity.host_boot_id.as_str(),
                        identity.pid,
                        start_time,
                        limit as i64
                    ],
                    process_record_from_row,
                )
                .map_err(sql_error!())?,
        };
        let mut records = Vec::new();
        for row in rows {
            records.push(row.map_err(sql_error!())?);
        }
        enforce_page_bytes(&mut records)?;
        Ok(records)
    }

    /// Native model facts and validated file-change causes count at their original timestamps.
    /// Ownership was verified on commit; later handoff cannot erase those facts.
    pub fn last_model_progress(&self, agent: &str, generation: i64) -> Result<Option<i64>> {
        let agent_num = parse_agent_id(agent)?;
        let exists: bool = self
            .connection
            .prepare_cached("SELECT EXISTS(SELECT 1 FROM agents WHERE id = ?1)")
            .map_err(sql_error!())?
            .query_row([agent_num], |row| row.get(0))
            .map_err(sql_error!())?;
        if !exists {
            return Ok(None);
        }
        let native = native_children::native_progress(&self.connection, agent_num, generation)?;
        let git: Option<i64> = self
            .connection
            .prepare_cached(GIT_PROGRESS_SQL)
            .map_err(sql_error!())?
            .query_row(params![agent_num, generation], |row| row.get(0))
            .optional()
            .map_err(sql_error!())?;
        Ok(native.into_iter().chain(git).max())
    }
}

const GIT_PROGRESS_SQL: &str = "SELECT ts FROM events WHERE agent = ?1 AND generation = ?2
    AND source = 'git' AND kind = 'file.changed' ORDER BY ts DESC LIMIT 1";

impl Store {
    pub fn ensure_git_source(
        &mut self,
        agent: &str,
        generation: i64,
        workspace: &str,
        now: i64,
    ) -> Result<Vec<Event>> {
        self.ensure_writer_healthy()?;
        let result = (|| {
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            let current = git::current_git_agent(&tx, agent, generation, Some(workspace))?;
            let agent_num = parse_agent_id(agent)?;
            let mut statement = tx
                .prepare(
                    "SELECT source, mechanism FROM source_owners
                 WHERE agent = ?1 AND generation = ?2 AND family IN ('git', 'file')",
                )
                .map_err(sql_error!())?;
            let rows = statement
                .query_map(params![agent_num, generation], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
                })
                .map_err(sql_error!())?;
            let owners = rows
                .collect::<rusqlite::Result<Vec<_>>>()
                .map_err(sql_error!())?;
            drop(statement);
            let source = load_source_state(&tx, agent_num, generation, GIT_SOURCE)?;
            let mut events = Vec::new();
            if owners.is_empty() && source.is_none() && !current.is_terminal() {
                for family in ["git", "file"] {
                    db!(tx.execute(
                        "INSERT INTO source_owners(agent, generation, family, source, mechanism)
                         VALUES (?1, ?2, ?3, 'git', 'git')",
                        params![agent_num, generation, family],
                    ));
                }
                db!(source_state::open_source(
                    &tx, agent_num, generation, GIT_SOURCE, now
                ));
                events.push(insert_daemon_event(
                    &tx, now, "source.opened", "source", Some(agent_num), Some(generation),
                    json!({"source": GIT_SOURCE, "families": ["git", "file"], "workspace": workspace}),
                )?);
            } else if owners.len() != 2
                || source.is_none()
                || owners
                    .iter()
                    .any(|(source, mechanism)| source != GIT_SOURCE || mechanism != "git")
            {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "Git source ownership is missing, conflicting, or terminal",
                ));
            }
            commit_transaction(tx, &self.write_faulted)?;
            Ok(events)
        })();
        self.fault_on_persistence_error(&result);
        result
    }
}

fn validate_git_oid(oid: &str) -> Result<()> {
    if !is_git_oid(oid) {
        return Err(Error::new(
            ErrorCode::Invalid,
            "Git object id must be a full SHA-1 or SHA-256 hex id",
        ));
    }
    Ok(())
}

fn validate_process_identity(identity: &ProcessIdentity) -> Result<i64> {
    require_nonempty(&identity.host_boot_id, "host_boot_id")?;
    if identity.pid == 0 {
        return Err(Error::new(
            ErrorCode::Invalid,
            "process PID must be positive",
        ));
    }
    i64::try_from(identity.start_time).map_err(|_| {
        Error::new(
            ErrorCode::Invalid,
            "process start_time exceeds a signed 64-bit integer",
        )
    })
}

fn process_record_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<ProcessRecord> {
    let state = serde_json::from_value(Value::String(row.get(5)?)).map_err(|error| {
        rusqlite::Error::FromSqlConversionFailure(5, rusqlite::types::Type::Text, Box::new(error))
    })?;
    Ok(ProcessRecord {
        identity: ProcessIdentity {
            host_boot_id: row.get(0)?,
            pid: row.get(1)?,
            start_time: u64::try_from(row.get::<_, i64>(2)?).map_err(|error| {
                rusqlite::Error::FromSqlConversionFailure(
                    2,
                    rusqlite::types::Type::Integer,
                    Box::new(error),
                )
            })?,
        },
        owner: row.get(3)?,
        role: row.get(4)?,
        state,
        exit_code: row.get(6)?,
        updated_at: row.get(7)?,
    })
}

fn require_process_source(
    connection: &Connection,
    agent: i64,
    generation: i64,
    scope: ProcessSourceKind,
) -> Result<SourceStateRecord> {
    let owned: bool = connection
        .query_row(
            "SELECT EXISTS(
             SELECT 1 FROM source_owners o JOIN source_state s
               ON s.agent = o.agent AND s.generation = o.generation AND s.source = o.source
             WHERE o.agent = ?1 AND o.generation = ?2 AND o.family = ?3
               AND o.source = ?4 AND o.mechanism = 'os'
         )",
            params![agent, generation, scope.family(), scope.source()],
            |row| row.get(0),
        )
        .map_err(sql_error!())?;
    if !owned {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "OS process ownership was not committed before observation",
        ));
    }
    load_source_state(connection, agent, generation, scope.source())?
        .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "OS source state is missing"))
}

fn close_finished_workspace_process_source(
    tx: &Transaction<'_>,
    agent: i64,
    generation: i64,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<()> {
    let workspace = workspace::load_workspace(tx, agent)?.ok_or_else(|| {
        Error::new(
            ErrorCode::NotFound,
            "workspace process lifetime has no preparation",
        )
    })?;
    if workspace.target_generation < generation
        || workspace.target_generation == generation && workspace.phase != WorkspacePhase::Removed
    {
        return Ok(());
    }
    close_drained_workspace_process_source(tx, agent, generation, now, events)
}

fn close_drained_workspace_process_source(
    tx: &Transaction<'_>,
    agent: i64,
    generation: i64,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<()> {
    let Some(source) = load_source_state(tx, agent, generation, WORKSPACE_PROCESS_SOURCE)? else {
        return Ok(());
    };
    if source.state != "open" {
        return Ok(());
    }
    let retained: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM processes WHERE owner = ?1 AND state IN ('running','unknown'))",
        [format!("workspace:{}#{generation}", format_agent_id(agent))], |row| row.get(0),
    ).map_err(sql_error!())?;
    let state = if retained { "open" } else { "closed" };
    let health = if retained {
        "stale"
    } else {
        source.health.as_str()
    };
    if state == source.state && health == source.health {
        return Ok(());
    }
    db!(source_state::close_workspace_process_source(
        tx, state, health, now, agent, generation
    ));
    events.push(insert_daemon_event(
        tx,
        now,
        if retained {
            "source.health"
        } else {
            "source.closed"
        },
        "source",
        Some(agent),
        Some(generation),
        json!({"source": WORKSPACE_PROCESS_SOURCE, "state": state, "health": health}),
    )?);
    Ok(())
}

fn validate_process_generation(
    connection: &Connection,
    agent: &Agent,
    generation: i64,
    scope: ProcessSourceKind,
    installing: bool,
) -> Result<()> {
    if agent.observe_only && installing {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "retired observer generations cannot register processes",
        ));
    }
    if generation <= 0 {
        return Err(Error::new(
            ErrorCode::StaleGeneration,
            "process generation must be positive",
        ));
    }
    match scope {
        ProcessSourceKind::Agent
            if generation > agent.generation || installing && generation != agent.generation =>
        {
            return Err(Error::new(
                ErrorCode::StaleGeneration,
                "process generation is not the admitted Agent generation",
            ));
        }
        ProcessSourceKind::Workspace => {
            let workspace = workspace::load_workspace(connection, parse_agent_id(&agent.id)?)?
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::NotFound,
                        "workspace process source requires a managed preparation",
                    )
                })?;
            if installing
                && (workspace.target_generation != generation
                    || workspace.phase == WorkspacePhase::Removed)
                || !installing
                    && workspace.target_generation != generation
                    && generation > agent.generation
            {
                return Err(Error::new(
                    ErrorCode::StaleGeneration,
                    "process generation is not the exact managed preparation target",
                ));
            }
            // Late exits/status for a retired target also require its already
            // committed workspace_process binding; this never creates a past owner.
        }
        ProcessSourceKind::Agent => {}
    }
    Ok(())
}

struct AgentRecord {
    project_scope: Option<String>,
    id: i64,
    generation: i64,
    name: Option<String>,
    project: String,
    harness: String,
    profile: String,
    profile_snapshot: String,
    native_scope: Option<String>,
    native_ref: Option<String>,
    workspace: Option<String>,
    effective: Option<String>,
    pending: String,
    state: String,
    active_turn: Option<String>,
    created_at: i64,
    updated_at: i64,
    origin: String,
    observe_only: bool,
    own_identity: bool,
    parent: Option<i64>,
    root: Option<i64>,
    depth: i64,
    control: String,
    profile_inherited: bool,
    profile_choice: Option<String>,
    archived: bool,
    chat: bool,
    policy_opt_out_reason: Option<String>,
}

struct CommandRecord {
    command: Command,
    state: CommandState,
    target: Option<i64>,
    expected_turn_id: Option<String>,
    /// Configuration revision captured at admission: the latest retained
    /// `agent_config` revision for the target Agent generation, or 0 when
    /// none existed (or the command is targetless). Never rewritten: a
    /// retry or redispatch keeps the original stamp.
    config_revision: i64,
}

struct TurnRecord {
    agent: i64,
    generation: i64,
    turn_id: String,
    state: String,
    status: Option<String>,
    outcome: Option<String>,
    native_status: Option<String>,
    final_text: Option<String>,
    started_at: Option<i64>,
    completed_at: Option<i64>,
    usage: Option<String>,
    /// Configuration revision the turn ran under, copied from its bound
    /// send command at turn creation. 0 when no overlay applied.
    config_revision: i64,
    /// Causal predecessor of a non-success terminal outcome: the command
    /// whose terminal event settled the turn. NULL for success, running
    /// turns and rows settled before predecessors were recorded.
    preceded_by: Option<String>,
    /// Owner provenance: 'owner' only for turns settled by an owner
    /// `turn.resolve` assertion without native terminal evidence, else NULL.
    resolution_source: Option<String>,
    effective_model: Option<String>,
    native_error_message: Option<String>,
    native_trigger: Option<String>,
}

struct SourceStateRecord {
    cursor: Option<String>,
    last_store_seq: Option<i64>,
    last_batch_id: Option<String>,
    last_batch_digest: Option<Vec<u8>>,
    last_batch_first_seq: Option<i64>,
    last_batch_last_seq: Option<i64>,
    last_batch_dropped: i64,
    state: String,
    health: String,
    gap_id: Option<String>,
    gap_digest: Option<Vec<u8>>,
    gap_from: Option<String>,
    gap_to: Option<String>,
    gap_seq: Option<i64>,
    last_handoff_digest: Option<Vec<u8>>,
    last_handoff: Option<String>,
}

struct CommandInsert<'a> {
    id: &'a str,
    principal: &'a str,
    method: &'a str,
    payload_digest: &'a [u8],
    target: Option<i64>,
    selector: Option<&'a str>,
    expected_generation: Option<i64>,
    generation: Option<i64>,
    expected_turn_id: Option<&'a str>,
    parent_command: Option<&'a str>,
    link_kind: Option<&'a str>,
    ordinal: Option<i64>,
    turn_id: Option<&'a str>,
    request_id: Option<&'a str>,
    probe: bool,
    verb: &'a str,
    args: &'a Value,
    state: CommandState,
    outcome: Option<&'a Value>,
    created_at: i64,
    updated_at: i64,
}

impl<'a> CommandInsert<'a> {
    fn admitted(
        principal: &'a str,
        request: &'a SubmitCommand,
        payload_digest: &'a [u8],
        target: (i64, i64),
        now: i64,
    ) -> Self {
        Self {
            id: &request.id,
            principal,
            method: COMMAND_METHOD,
            payload_digest,
            target: Some(target.0),
            selector: None,
            expected_generation: request.expected_generation,
            generation: Some(target.1),
            expected_turn_id: request.expected_turn_id.as_deref(),
            parent_command: None,
            link_kind: None,
            ordinal: None,
            turn_id: None,
            request_id: None,
            probe: request.probe,
            verb: &request.verb,
            args: &request.args,
            state: CommandState::Accepted,
            outcome: None,
            created_at: now,
            updated_at: now,
        }
    }

    fn targetless_admitted(
        principal: &'a str,
        request: &'a SubmitCommand,
        payload_digest: &'a [u8],
        now: i64,
    ) -> Self {
        Self {
            id: &request.id,
            principal,
            method: COMMAND_METHOD,
            payload_digest,
            target: None,
            selector: None,
            expected_generation: None,
            generation: None,
            expected_turn_id: None,
            parent_command: None,
            link_kind: None,
            ordinal: None,
            turn_id: None,
            request_id: None,
            probe: false,
            verb: &request.verb,
            args: &request.args,
            state: CommandState::Accepted,
            outcome: None,
            created_at: now,
            updated_at: now,
        }
    }
}

struct EventRecord {
    seq: i64,
    ts: i64,
    kind: String,
    agent: Option<i64>,
    generation: Option<i64>,
    source: String,
    native_id: Option<String>,
    data: String,
    subject: Option<String>,
    cause: Option<String>,
}

struct EventInsert<'a> {
    ts: i64,
    kind: &'a str,
    family: Option<&'a str>,
    agent: Option<i64>,
    generation: Option<i64>,
    source: &'a str,
    native_id: Option<&'a str>,
    cursor: Option<&'a str>,
    payload_digest: Option<&'a [u8]>,
    subject: Option<EventSubject>,
    cause: Option<core::EventCause>,
    data: Value,
}

struct DaemonEventInput<'a> {
    ts: i64,
    kind: &'a str,
    family: &'a str,
    agent: Option<i64>,
    generation: Option<i64>,
    data: Value,
    cause: Option<core::EventCause>,
}

impl<'a> DaemonEventInput<'a> {
    fn new(
        ts: i64,
        kind: &'a str,
        family: &'a str,
        agent: Option<i64>,
        generation: Option<i64>,
        data: Value,
    ) -> Self {
        Self {
            ts,
            kind,
            family,
            agent,
            generation,
            data,
            cause: None,
        }
    }

    fn with_cause(mut self, cause: core::EventCause) -> Self {
        self.cause = Some(cause);
        self
    }
}

struct NativeEventInsert<'a> {
    ts: i64,
    native_event: &'a NativeEvent,
    family: &'a str,
    agent: i64,
    generation: i64,
    source: &'a str,
    cursor: Option<&'a str>,
    payload_digest: &'a [u8],
    subject: Option<EventSubject>,
    cause: Option<core::EventCause>,
}

struct TurnInsert<'a> {
    agent: i64,
    generation: i64,
    turn_id: &'a str,
    start_command_id: Option<&'a str>,
    state: TurnState,
    status: Option<&'a str>,
    outcome: Option<&'a str>,
    native_status: Option<&'a str>,
    final_text: Option<&'a str>,
    started_at: Option<i64>,
    completed_at: Option<i64>,
    usage: Option<&'a str>,
    config_revision: i64,
    preceded_by: Option<&'a str>,
    effective_model: Option<&'a str>,
    native_trigger: Option<&'a str>,
}

/// One live custody owner: an Agent generation with at least one
/// non-exited process record. `workspace` distinguishes live workspace
/// children (`workspace:` owners) from controlled native children
/// (`agent:` owners).
pub struct LiveProcessOwner {
    pub agent: String,
    pub generation: i64,
    pub workspace: bool,
}

/// Parse a stored process owner (`agent:<id>#<generation>` or
/// `workspace:<id>#<generation>`). Anything else is a corrupt row the drain
/// report must not fabricate custody from.
fn parse_live_process_owner(owner: &str) -> Option<LiveProcessOwner> {
    let (scope, rest) = owner.split_once(':')?;
    let workspace = match scope {
        "agent" => false,
        "workspace" => true,
        _ => return None,
    };
    let (agent, generation) = rest.rsplit_once('#')?;
    let generation = generation.parse::<i64>().ok()?;
    if agent.trim().is_empty() || generation < 0 {
        return None;
    }
    Some(LiveProcessOwner {
        agent: agent.to_owned(),
        generation,
        workspace,
    })
}

fn agent_record_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<AgentRecord> {
    Ok(AgentRecord {
        id: row.get(0)?,
        generation: row.get(1)?,
        name: row.get(2)?,
        project: row.get(3)?,
        harness: row.get(4)?,
        profile: row.get(5)?,
        profile_snapshot: row.get(6)?,
        native_scope: row.get(7)?,
        native_ref: row.get(8)?,
        workspace: row.get(9)?,
        effective: row.get(10)?,
        pending: row.get(11)?,
        state: row.get(12)?,
        active_turn: row.get(13)?,
        created_at: row.get(14)?,
        updated_at: row.get(15)?,
        origin: row.get(16)?,
        observe_only: row.get(17)?,
        own_identity: row.get(18)?,
        parent: row.get(19)?,
        root: row.get(20)?,
        depth: row.get(21)?,
        control: row.get(22)?,
        profile_inherited: row.get(23)?,
        profile_choice: row.get(24)?,
        archived: row.get(25)?,
        chat: row.get(26)?,
        project_scope: row.get(27)?,
        policy_opt_out_reason: row.get(28)?,
    })
}

fn agent_from_record(connection: &Connection, record: AgentRecord) -> Result<Agent> {
    let pending = decode_pending_requests(&record.pending)?;
    let preparation = match workspace::load_workspace(connection, record.id)? {
        Some(workspace) => Some(workspace),
        None => record
            .workspace
            .as_deref()
            .map(|path| workspace::load_workspace_by_path(connection, path))
            .transpose()?
            .flatten(),
    };
    Ok(Agent {
        archived: record.archived,
        chat: record.chat,
        id: format_agent_id(record.id),
        generation: record.generation,
        origin: parse_enum(&record.origin, "Agent origin")?,
        observe_only: record.observe_only,
        own_identity: record.own_identity,
        parent: record.parent.map(format_agent_id),
        // Production launch/attach always write root; a NULL root only arises
        // from raw test rows without hierarchy metadata and reads self-rooted.
        root: format_agent_id(record.root.unwrap_or(record.id)),
        depth: record.depth,
        control: AgentControl::parse(&record.control)?,
        name: record.name,
        project: record.project,
        policy_opt_out_reason: record
            .policy_opt_out_reason
            .map(core::api::sanitize_project_policy_opt_out_reason),
        project_scope: record.project_scope,
        harness: record.harness,
        profile: record.profile,
        profile_snapshot: decode_json(&record.profile_snapshot)?,
        profile_inherited: record.profile_inherited,
        profile_choice: record
            .profile_choice
            .as_deref()
            .map(decode_json)
            .transpose()?
            .map(serde_json::from_value)
            .transpose()
            .map_err(|_| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "stored routing decision is malformed",
                )
            })?,
        native_scope: record.native_scope,
        native_ref: record.native_ref,
        workspace: record.workspace,
        workspace_phase: preparation.as_ref().map(|workspace| workspace.phase),
        branch: preparation
            .as_ref()
            .map(|workspace| workspace.requested_branch.clone()),
        base_ref: preparation
            .as_ref()
            .and_then(|workspace| workspace.base_ref.clone()),
        base_oid: preparation
            .as_ref()
            .map(|workspace| workspace.base_oid.clone()),
        effective: record
            .effective
            .map(|value| decode_json(&value))
            .transpose()?,
        state: parse_enum(&record.state, "Agent state")?,
        activity: if record.origin == "native" && record.observe_only {
            Some(native_children::activity(
                connection,
                record.id,
                record.generation,
            )?)
        } else {
            None
        },
        active_turn: record.active_turn,
        pending,
        created_at: record.created_at,
        updated_at: record.updated_at,
    })
}

fn load_agent_by_num(connection: &Connection, id: i64) -> Result<Option<Agent>> {
    let record = connection
        .prepare_cached(concat!(
            "SELECT ",
            agent_record_columns!(),
            "
             FROM agents WHERE id = ?1"
        ))
        .map_err(sql_error!())?
        .query_row([id], agent_record_from_row)
        .optional()
        .map_err(sql_error!())?;
    record
        .map(|record| agent_from_record(connection, record))
        .transpose()
}

fn command_record_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<CommandRecordRaw> {
    Ok(CommandRecordRaw {
        id: row.get(0)?,
        principal: row.get(1)?,
        method: row.get(2)?,
        target: row.get(3)?,
        expected_generation: row.get(4)?,
        generation: row.get(5)?,
        expected_turn_id: row.get(6)?,
        turn_id: row.get(7)?,
        request_id: row.get(8)?,
        verb: row.get(9)?,
        args: row.get(10)?,
        state: row.get(11)?,
        outcome: row.get(12)?,
        created_at: row.get(13)?,
        updated_at: row.get(14)?,
        probe: row.get(15)?,
        selector: row.get(16)?,
        config_revision: row.get(17)?,
    })
}

struct CommandRecordRaw {
    id: String,
    principal: String,
    method: String,
    target: Option<i64>,
    expected_generation: Option<i64>,
    generation: Option<i64>,
    expected_turn_id: Option<String>,
    turn_id: Option<String>,
    request_id: Option<String>,
    verb: String,
    args: String,
    state: String,
    outcome: Option<String>,
    created_at: i64,
    updated_at: i64,
    probe: bool,
    selector: Option<String>,
    config_revision: i64,
}

fn command_from_raw(raw: CommandRecordRaw) -> Result<CommandRecord> {
    let target = raw.target;
    let state = parse_enum(&raw.state, "command state")?;
    Ok(CommandRecord {
        command: Command {
            id: raw.id,
            principal: raw.principal,
            method: raw.method,
            verb: raw.verb,
            target: target.map(format_agent_id),
            selector: raw.selector,
            expected_generation: raw.expected_generation,
            generation: raw.generation,
            args: decode_json(&raw.args)?,
            state,
            turn_id: raw.turn_id,
            request_id: raw.request_id,
            outcome: raw.outcome.as_deref().map(decode_json).transpose()?,
            created_at: raw.created_at,
            updated_at: raw.updated_at,
            probe: raw.probe,
            config_revision: raw.config_revision,
            config: None,
        },
        state,
        target,
        expected_turn_id: raw.expected_turn_id,
        config_revision: raw.config_revision,
    })
}

fn load_command_record(connection: &Connection, id: &str) -> Result<Option<CommandRecord>> {
    let raw = connection
        .query_row(
            concat!(command_record_select!(), " WHERE id = ?1"),
            [id],
            command_record_from_row,
        )
        .optional()
        .map_err(sql_error!())?;
    raw.map(command_from_raw).transpose()
}

fn load_command(connection: &Connection, id: &str) -> Result<Option<Command>> {
    Ok(load_command_record(connection, id)?.map(|record| record.command))
}

fn command_binding(connection: &Connection, id: &str) -> Result<Option<(String, String, Vec<u8>)>> {
    connection
        .query_row(
            "SELECT principal, method, payload_digest FROM commands WHERE id = ?1",
            [id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()
        .map_err(sql_error!())
}

fn repo_git_write_conflicts_tx(
    tx: &Transaction<'_>,
    command_id: &str,
    common_dir: &str,
) -> Result<bool> {
    let current_rowid: i64 = if command_id.is_empty() {
        // An event-driven writer starts behind already-admitted Git commands.
        i64::MAX
    } else {
        tx.query_row(
            "SELECT rowid FROM commands WHERE id = ?1",
            [command_id],
            |row| row.get(0),
        )
        .map_err(sql_error!())?
    };
    let git_action_pending = tx
        .query_row(
            "SELECT EXISTS(
                 SELECT 1 FROM git_integration_custody
                 WHERE common_dir = ?2 AND cleaned = 0 AND command_id <> ?1
             ) OR EXISTS(
             SELECT 1
             FROM commands prior
             WHERE prior.verb IN ('git.fetch','git.integrate')
               AND prior.id <> ?1
               AND prior.state IN ('accepted','queued','dispatched','unknown')
               AND json_extract(prior.args, '$.common_dir') = ?2
               AND (prior.state IN ('dispatched','unknown') OR prior.rowid < ?3)
               AND NOT (prior.verb = 'git.integrate' AND prior.state = 'unknown'
                        AND EXISTS (SELECT 1 FROM git_integration_custody c
                                    WHERE c.command_id = prior.id AND c.cleaned = 1 AND c.ref_pending = 0))
         )",
            params![command_id, common_dir, current_rowid],
            |row| row.get(0),
        )
        .map_err(sql_error!())?;
    if git_action_pending {
        return Ok(true);
    }
    tx.query_row(
        "SELECT EXISTS(
             SELECT 1
             FROM workspaces workspace
             JOIN commands prior ON (
                 (prior.verb = 'launch' AND prior.id = workspace.start_command_id)
                 OR (prior.verb = 'worktree.remove' AND prior.target = workspace.agent)
             )
             WHERE prior.id <> ?1
               AND workspace.repo_common_dir = ?2
               AND (prior.verb <> 'worktree.remove'
                    OR json_extract(prior.args, '$.target_generation') = workspace.target_generation)
               AND (
                   (json_extract(workspace.outcome, '$.native_git_write_dispatched') = 1
                    AND workspace.phase IN ('creating','removing','unknown')
                    AND ((prior.verb = 'launch'
                          AND json_extract(workspace.outcome, '$.stage') = 'creation'
                          AND NOT (COALESCE(json_extract(workspace.outcome, '$.reuse'), 0) = 1
                                   AND json_type(workspace.outcome, '$.resume_previous') IS NOT NULL))
                         OR (prior.verb = 'worktree.remove'
                             AND json_extract(workspace.outcome, '$.stage') = 'removal'
                             AND json_extract(workspace.outcome, '$.command_id') = prior.id)))
                   OR (json_type(workspace.outcome, '$.native_git_write_dispatched') IS NULL
                       AND workspace.phase IN ('creating','removing','unknown')
                       AND ((prior.verb = 'launch'
                             AND json_extract(workspace.outcome, '$.stage') = 'creation'
                             AND NOT (COALESCE(json_extract(workspace.outcome, '$.reuse'), 0) = 1
                                      AND json_type(workspace.outcome, '$.resume_previous') IS NOT NULL))
                            OR (prior.verb = 'worktree.remove'
                                AND workspace.phase IN ('removing','unknown')
                                AND json_extract(workspace.outcome, '$.stage') = 'removal'
                                AND json_extract(workspace.outcome, '$.command_id') = prior.id)))
                   OR (prior.rowid < ?3
                       AND prior.state IN ('accepted','queued','dispatched')
                       AND ((prior.verb = 'launch'
                             AND json_extract(workspace.outcome, '$.native_git_write_dispatched') = 0
                             AND workspace.phase = 'creating'
                             AND json_extract(workspace.outcome, '$.stage') = 'creation'
                             AND json_extract(workspace.outcome, '$.reuse') IS NOT 1)
                            OR (prior.verb = 'worktree.remove'
                                AND ((prior.state IN ('accepted','queued')
                                      AND workspace.phase IN ('ready','failed'))
                                     OR (prior.state = 'dispatched'
                                         AND json_extract(workspace.outcome, '$.native_git_write_dispatched') = 0
                                         AND workspace.phase = 'removing'
                                         AND json_extract(workspace.outcome, '$.stage') = 'removal'
                                         AND json_extract(workspace.outcome, '$.command_id') = prior.id)))))
               )
         )",
        params![command_id, common_dir, current_rowid],
        |row| row.get(0),
    )
    .map_err(sql_error!())
}

pub(crate) fn resume_parent_payload_matches(
    connection: &Connection,
    parent: &Command,
    args: &Value,
) -> Result<bool> {
    if parent.verb != "resume"
        || parent.request_id.is_some()
        || parent.probe
        || parent.turn_id.is_some()
    {
        return Ok(false);
    }
    let digest = canonical::digest(&json!({
        "target": parent.target.as_deref(),
        "verb": parent.verb.as_str(),
        "args": args,
        "expected_generation": parent.expected_generation,
        "expected_turn_id": Value::Null,
    }))?;
    let Some((principal, method, stored_digest)) = command_binding(connection, &parent.id)? else {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "resume parent has no retained command binding",
        ));
    };
    Ok(principal == parent.principal && method == parent.method && stored_digest == digest)
}

fn command_cause_tx(connection: &Connection, command_id: &str) -> Result<Option<core::EventCause>> {
    let encoded: Option<String> = connection
        .query_row(
            "SELECT cause FROM commands WHERE id = ?1",
            [command_id],
            |row| row.get(0),
        )
        .optional()
        .map_err(sql_error!())?
        .flatten();
    Ok(decode_event_cause(encoded.as_deref(), Some(command_id)))
}

fn has_open_request_reply(
    connection: &Connection,
    agent: i64,
    generation: i64,
    request_id: &str,
    except_command: Option<&str>,
) -> Result<bool> {
    admission::request_reply_blocked(connection, agent, generation, request_id, except_command)
}

type StoredWriteBinding = (String, String, Vec<u8>, String);

fn insert_write_tx(
    tx: &Transaction<'_>,
    id: &str,
    principal: &str,
    method: &str,
    digest: &[u8],
    result_json: &str,
    now: i64,
) -> Result<()> {
    validate_mutation_admission(tx, id)?;
    insert_write_receipt_tx(tx, id, principal, method, digest, result_json, now)
}

/// Persist a receipt for an ID already admitted by the caller's transaction.
fn insert_write_receipt_tx(
    tx: &Transaction<'_>,
    id: &str,
    principal: &str,
    method: &str,
    digest: &[u8],
    result_json: &str,
    now: i64,
) -> Result<()> {
    db!(tx.execute(
        "INSERT INTO writes(id, principal, method, payload_digest, result, created_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
        params![id, principal, method, digest, result_json, now],
    ));
    Ok(())
}

struct AgentDeleteWriteResult<'a> {
    id: &'a str,
    digest: &'a [u8],
    pending_json: &'a str,
    result_json: &'a str,
}

fn settle_agent_delete_write(
    tx: &Transaction<'_>,
    receipt: AgentDeleteWriteResult<'_>,
) -> rusqlite::Result<usize> {
    tx.execute(
        "UPDATE writes SET result=?1
                 WHERE id=?2 AND principal='owner' AND method='agent.delete'
                   AND payload_digest=?3 AND result=?4",
        params![
            receipt.result_json,
            receipt.id,
            receipt.digest,
            receipt.pending_json
        ],
    )
}

fn retain_deleted_command_write_tombstones(
    tx: &Transaction<'_>,
    created_at: i64,
) -> rusqlite::Result<usize> {
    tx.execute(
        "INSERT INTO writes(id,principal,method,payload_digest,result,created_at)
         SELECT c.id,c.principal,c.method,c.payload_digest,'{}',?1
         FROM deleted_commands d JOIN commands c ON c.id=d.id
         WHERE NOT EXISTS (SELECT 1 FROM writes w WHERE w.id=c.id)",
        [created_at],
    )
}

fn interrupt_running_bulk_cleanup_writes(
    tx: &Transaction<'_>,
    finished_at: i64,
) -> rusqlite::Result<usize> {
    tx.execute(
        "UPDATE writes
             SET result=json_set(result, '$.state', 'interrupted',
                          '$.reason', 'cleanup_worker_lost', '$.finished_at', ?1)
             WHERE method='cleanup.apply_all' AND json_extract(result, '$.state')='running'",
        [finished_at],
    )
}

struct CleanupWriteResult<'a> {
    id: &'a str,
    principal: &'a str,
    method: &'a str,
    result_json: &'a str,
}

fn record_cleanup_write_result(
    tx: &Transaction<'_>,
    receipt: CleanupWriteResult<'_>,
) -> rusqlite::Result<usize> {
    tx.execute(
        "UPDATE writes SET result=?1 WHERE id=?2 AND principal=?3 AND method=?4",
        params![
            receipt.result_json,
            receipt.id,
            receipt.principal,
            receipt.method
        ],
    )
}

struct InferenceWriteReceipt<'a> {
    id: &'a str,
    principal: &'a str,
    method: &'a str,
    digest: &'a [u8],
    result_json: &'a str,
    created_at: i64,
    sequence: Option<i64>,
}

fn insert_inference_write_receipt(
    tx: &Connection,
    receipt: InferenceWriteReceipt<'_>,
) -> rusqlite::Result<usize> {
    tx.execute(
        "INSERT INTO writes(id,principal,method,payload_digest,result,created_at,inference_seq) VALUES (?1,?2,?3,?4,?5,?6,?7)",
        params![
            receipt.id,
            receipt.principal,
            receipt.method,
            receipt.digest,
            receipt.result_json,
            receipt.created_at,
            receipt.sequence,
        ],
    )
}

struct ExpiredInferenceWrite<'a> {
    id: &'a str,
    principal: &'a str,
    through_sequence: i64,
}

fn delete_expired_inference_write(
    tx: &Transaction<'_>,
    write: ExpiredInferenceWrite<'_>,
) -> rusqlite::Result<usize> {
    tx.execute(
        "DELETE FROM writes WHERE id=?1 AND principal=?2 AND inference_seq<=?3",
        params![write.id, write.principal, write.through_sequence],
    )
}

fn record_launch_intent_write_result(
    tx: &Transaction<'_>,
    id: &str,
    result_json: &str,
) -> rusqlite::Result<usize> {
    tx.execute(
        "UPDATE writes SET result=?2 WHERE id=?1",
        params![id, result_json],
    )
}

struct WriteRetentionBatch {
    cutoff: i64,
    limit: i64,
}

fn delete_expired_writes(tx: &Transaction<'_>, batch: WriteRetentionBatch) -> Result<usize> {
    tx.execute(
        &format!(
            "DELETE FROM writes WHERE id IN ({})",
            retention::prune_write_select("cleanup_plans", true, true)
        ),
        rusqlite::named_params! {
            ":write_cutoff": batch.cutoff,
            ":write_limit": batch.limit,
            ":running_goal": goals::goal_round_running_outcome_json()?,
        },
    )
    .map_err(sql_error!())
}

/// Whether a remote manager admitted `id`: its `remote.mutation` Event is retained.
fn remote_receipt_on(conn: &Connection, id: &str, method: &str) -> Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM events WHERE kind='remote.mutation'
         AND json_extract(data,'$.request_id')=?1 AND json_extract(data,'$.method')=?2)",
        params![id, method],
        |row| row.get(0),
    )
    .map_err(sql_error!())
}

/// Check the shared ULID namespace at insertion, after authorization and exact
/// replay. Derived and opaque IDs retain their own format rules.
fn validate_mutation_admission(connection: &Connection, id: &str) -> Result<()> {
    let Ok(ulid) = Ulid::from_string(id) else {
        return Ok(());
    };
    let refusal = if ulid.to_string() != id {
        Error::invalid_mutation_id()
    } else {
        let collides: bool = connection
            .prepare_cached(
                "SELECT EXISTS(
                    SELECT 1 FROM commands WHERE length(id)=26 AND id<>upper(id) AND upper(id)=?1
                    UNION ALL
                    SELECT 1 FROM writes WHERE length(id)=26 AND id<>upper(id) AND upper(id)=?1
                    UNION ALL
                    SELECT 1 FROM task_admissions
                        WHERE length(id)=26 AND id<>upper(id) AND upper(id)=?1
                    UNION ALL
                    SELECT 1 FROM completion_digests
                        WHERE length(id)=26 AND id<>upper(id) AND upper(id)=?1
                )",
            )
            .map_err(sql_error!())?
            .query_row([id], |row| row.get(0))
            .map_err(sql_error!())?;
        if !collides {
            return Ok(());
        }
        Error::new(
            ErrorCode::IdConflict,
            "mutation ULID conflicts with a retained noncanonical spelling; use the original stored ID",
        )
    };
    // Restore recreates previously admitted IDs under the exact journal hash
    // guard. The original spelling is part of that evidence.
    if tasks::task_control_replay_active(connection)? {
        return Ok(());
    }
    Err(refusal)
}

fn write_binding(connection: &Connection, id: &str) -> Result<Option<StoredWriteBinding>> {
    // Task operations keep their admissions after retention prunes the shared
    // binding, so their IDs stay reserved. A retained shared binding takes precedence.
    connection
        .query_row(
            "SELECT principal, method, payload_digest, result FROM writes WHERE id = ?1
             UNION ALL
             SELECT principal, method, digest, 'null' FROM task_admissions
             WHERE id = ?1 AND method IN ('task.create', 'task.edit', 'task.cancel', 'task.stop', 'task.resume', 'task.steer',
                 'task.interrupt', 'task.gate.decide', 'task.manager.start', 'task.done', 'task.note', 'task.blocked')
             LIMIT 1",
            [id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .optional()
        .map_err(sql_error!())
}

fn digest_id_bound(connection: &Connection, id: &str) -> Result<bool> {
    connection
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM completion_digests WHERE id = ?1)",
            [id],
            |row| row.get(0),
        )
        .map_err(sql_error!())
}

fn read_cleanup_receipt<T: DeserializeOwned>(json: &str) -> Result<T> {
    serde_json::from_str(json)
        .map_err(|_| Error::new(ErrorCode::SourceIntegrity, "invalid cleanup receipt"))
}

fn replay_cleanup_write<T: DeserializeOwned>(
    conn: &Connection,
    principal: &str,
    id: &str,
    method: &str,
    digest: &[u8],
) -> Result<Option<T>> {
    if let Some((p, m, d, result)) = write_binding(conn, id)? {
        if p != principal || m != method || d != digest {
            return Err(Error::new(
                ErrorCode::IdConflict,
                "cleanup write id has another binding",
            ));
        }
        return read_cleanup_receipt(&result).map(Some);
    }
    if command_binding(conn, id)?.is_some() || digest_id_bound(conn, id)? {
        return Err(Error::new(
            ErrorCode::IdConflict,
            "cleanup id is already in use",
        ));
    }
    Ok(None)
}

/// Shared digest-ID reservation: no public write path may bind a fresh
/// pending digest id. Only the exact registered digest-delivery conversion
/// (through `mail_send_digest_delivery`) may reuse the id.
pub(crate) fn ensure_no_digest_id(
    connection: &Connection,
    id: &str,
    what: &'static str,
) -> Result<()> {
    if digest_id_bound(connection, id)? {
        return Err(Error::new(ErrorCode::IdConflict, what));
    }
    Ok(())
}

fn write_exists(connection: &Connection, id: &str) -> Result<bool> {
    connection
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM writes WHERE id = ?1
                UNION ALL SELECT 1 FROM task_admissions
                WHERE id = ?1 AND method IN ('task.create', 'task.edit', 'task.cancel', 'task.stop', 'task.resume', 'task.steer',
                 'task.interrupt', 'task.gate.decide', 'task.manager.start', 'task.done', 'task.note', 'task.blocked'))",
            [id],
            |row| row.get(0),
        )
        .map_err(sql_error!())
}

fn load_linked_command(connection: &Connection, parent: &str) -> Result<Option<Command>> {
    Ok(load_linked_command_record(connection, parent)?.map(|record| record.command))
}

fn load_linked_command_record(
    connection: &Connection,
    parent: &str,
) -> Result<Option<CommandRecord>> {
    let child_id: Option<String> = connection
        .query_row(
            "SELECT id FROM commands
             WHERE parent_command = ?1 AND link_kind = 'send' AND ordinal = 0",
            [parent],
            |row| row.get(0),
        )
        .optional()
        .map_err(sql_error!())?;
    match child_id {
        Some(id) => load_command_record(connection, &id),
        None => Ok(None),
    }
}

fn admit_command(
    tx: &Transaction<'_>,
    command: &CommandInsert<'_>,
    event_data: Value,
) -> Result<Event> {
    if event_data.get("command_id").and_then(Value::as_str) != Some(command.id) {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "command admission event does not match its command row",
        ));
    }
    let cause = ordinary_command_cause(command.id);
    insert_command(tx, command, &cause)?;
    if matches!(command.verb, "send" | "resume" | "steer" | "inject") {
        db!(tx.execute(
            "UPDATE agents SET archived=0,updated_at=?1 WHERE id=?2 AND archived=1",
            params![command.created_at, command.target]
        ));
    }
    insert_daemon_event_input(
        tx,
        DaemonEventInput::new(
            command.created_at,
            &format!("command.{}", command.state.as_str()),
            "command",
            command.target,
            command.generation,
            event_data,
        )
        .with_cause(cause),
    )
}

// Notice claim and command admission are separate transactions. Bind only
// the Store's frozen claim to its new send, never to a later inbox snapshot.
fn bind_notice_tx(
    tx: &Transaction<'_>,
    request: &SubmitCommand,
    events: &mut [Event],
    cause: core::EventCause,
) -> Result<()> {
    validate_event_cause_shape(&cause, Some(&request.id))?;
    let changed = tx.execute(
        "UPDATE commands SET cause=?1 WHERE id=?2 AND principal='owner' AND verb='send'
            AND json_extract(args,'$.notice_kind')='mail'
            AND EXISTS(SELECT 1 FROM mail_notices WHERE recipient=commands.target AND open_notice_command=?2)",
        params![encode_json(&cause)?, request.id],
    ).map_err(sql_error!())?;
    if changed != 1 {
        return Err(Error::new(
            ErrorCode::StaleSubject,
            "mail notice claim changed before admission",
        ));
    }
    for event in events {
        if event
            .cause
            .as_ref()
            .is_some_and(|old| old.command_id == request.id)
        {
            annotate_admission_event_cause_tx(tx, event, &cause)?;
        }
    }
    Ok(())
}

fn ordinary_command_cause(command_id: &str) -> core::EventCause {
    core::EventCause {
        command_id: command_id.to_owned(),
        rule: None,
        remote_call: None,
        depth: 0,
        trigger_path: Vec::new(),
    }
}

/// Common direct/rule/script admission event boundary. The caller first binds
/// the new command row; every returned event associated with that command uses
/// this same compare-and-swap, including events without data.command_id.
fn annotate_admission_event_cause_tx(
    tx: &Transaction<'_>,
    event: &mut Event,
    cause: &core::EventCause,
) -> Result<()> {
    validate_event_cause_shape(cause, Some(&cause.command_id))?;
    if event.source != "daemon"
        || event
            .cause
            .as_ref()
            .is_some_and(|old| old.command_id != cause.command_id)
    {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "admission event is not bound to its causal command",
        ));
    }
    let original = event.cause.as_ref().map(encode_json).transpose()?;
    let encoded = encode_json(cause)?;
    let changed = tx
        .execute(
            "UPDATE events SET cause = ?1 WHERE seq = ?2 AND source = 'daemon' AND cause IS ?3",
            params![encoded, event.seq, original],
        )
        .map_err(sql_error!())?;
    if changed != 1 {
        let stored: Option<String> = tx
            .query_row(
                "SELECT cause FROM events WHERE seq = ?1",
                [event.seq],
                |row| row.get(0),
            )
            .optional()
            .map_err(sql_error!())?
            .flatten();
        if decode_event_cause(stored.as_deref(), Some(&cause.command_id)).as_ref() != Some(cause) {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "admission event cause changed before annotation",
            ));
        }
    }
    event.cause = Some(cause.clone());
    Ok(())
}

fn annotate_new_event_cause_tx(
    tx: &Transaction<'_>,
    event: &mut Event,
    cause: core::EventCause,
) -> Result<()> {
    validate_event_cause_shape(&cause, None)?;
    if event.source != "daemon" {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "only a newly committed daemon event can inherit a controller cause",
        ));
    }
    let encoded = encode_json(&cause)?;
    let changed = tx
        .execute(
            "UPDATE events SET cause = ?1 WHERE seq = ?2 AND source = 'daemon' AND cause IS NULL",
            params![encoded, event.seq],
        )
        .map_err(sql_error!())?;
    if changed != 1 {
        let stored: Option<String> = tx
            .query_row(
                "SELECT cause FROM events WHERE seq = ?1",
                [event.seq],
                |row| row.get(0),
            )
            .optional()
            .map_err(sql_error!())?
            .flatten();
        if decode_event_cause(stored.as_deref(), None).as_ref() != Some(&cause) {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "event cause could not be bound to its newly committed event",
            ));
        }
    }
    event.cause = Some(cause);
    Ok(())
}

/// OS-reported peer information for an authenticated Owner submission.
#[derive(Clone, Debug, serde::Deserialize, serde::Serialize)]
pub struct OwnerProcess {
    pub pid: Option<u32>,
    pub image_path: Option<String>,
}

/// One already-preflighted command submission queued for grouped admission,
/// with owned provenance so it can wait for the writer across awaits.
/// Grouped items are never arbitrated launches: arbitration keeps its own
/// single admission through the launch worker.
pub struct CommandSubmitGroupItem {
    pub principal: String,
    pub submission: CommandSubmission,
    pub workspace: Option<WorkspacePreparationInput>,
    pub remote: Option<core::RemoteCallContext>,
    pub owner_process: Option<OwnerProcess>,
    pub owner_automation: bool,
    pub direct_command_rpc: bool,
    pub restart_send: Option<String>,
}

#[derive(Clone, Copy, Default)]
pub struct SubmissionContext<'a> {
    pub remote: Option<&'a core::RemoteCallContext>,
    pub owner_process: Option<&'a OwnerProcess>,
    /// Internal admission provenance for a deferred launch.
    pub owner_automation: bool,
    pub direct_launch: Option<DirectLaunchArbitration<'a>>,
    /// Admission came through the authenticated command submission RPC.
    pub direct_command_rpc: bool,
    /// The Router's live lossless preparation, selected under the Store lock.
    pub restart_send: Option<&'a str>,
}

#[derive(Clone, Copy)]
pub struct DirectLaunchArbitration<'a> {
    pub project: &'a str,
    pub blocked_scopes: &'a std::collections::HashSet<String>,
}

/// A durable envelope with any local event already decoded at preflight.
/// Keeping both private binds the validation to the original digest input.
pub struct CommandSubmission {
    request: SubmitCommand,
    notice: Option<core::EventCause>,
    event: Option<core::api::UserEventCommand>,
    continuation_text: Option<String>,
    launch_owner_rules: Option<OwnerRulesSnapshot>,
}

impl CommandSubmission {
    pub fn with_notice(mut self, claim: NoticeClaim) -> Self {
        self.notice = Some(claim.cause);
        self
    }

    pub fn user_event(request: SubmitCommand) -> Result<Self> {
        let event = core::api::UserEventCommand::decode(&request.verb, request.args.clone())?;
        event.validate_admission()?;
        Ok(Self {
            request,
            event: Some(event),
            notice: None,
            continuation_text: None,
            launch_owner_rules: None,
        })
    }

    pub fn resume_continuation(request: SubmitCommand, text: String) -> Result<Self> {
        if request.kind() != core::CommandVerb::Resume {
            return Err(Error::new(
                ErrorCode::Invalid,
                "continuation Resume requires an exact Stop command ID",
            ));
        }
        core::ResumeContinuationArgs::read(&request.args)?;
        Ok(Self {
            request,
            event: None,
            continuation_text: Some(text),
            notice: None,
            launch_owner_rules: None,
        })
    }

    pub fn with_launch_owner_rules(mut self, snapshot: Option<OwnerRulesSnapshot>) -> Self {
        self.launch_owner_rules = snapshot;
        self
    }

    pub fn launch_owner_rules(&self) -> Option<&OwnerRulesSnapshot> {
        self.launch_owner_rules.as_ref()
    }

    pub fn request(&self) -> &SubmitCommand {
        &self.request
    }
}

impl From<SubmitCommand> for CommandSubmission {
    fn from(request: SubmitCommand) -> Self {
        Self {
            request,
            event: None,
            notice: None,
            continuation_text: None,
            launch_owner_rules: None,
        }
    }
}

impl SubmissionContext<'_> {
    fn validate(self, principal: &str) -> Result<()> {
        validate_remote_command_context(principal, self.remote)?;
        if (self.owner_process.is_some() || self.owner_automation) && principal != "owner" {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "Owner provenance requires an Owner submission",
            ));
        }
        Ok(())
    }
}

fn annotate_owner_events(
    tx: &Transaction<'_>,
    events: &mut [Event],
    process: Option<&OwnerProcess>,
) -> Result<()> {
    let Some(process) = process else {
        return Ok(());
    };
    let process = json!(process);
    for event in events {
        if !event.kind.starts_with("command.") {
            continue;
        }
        let mut data = event.data.clone();
        data["owner_process"] = process.clone();
        let encoded = encode_json(&data)?;
        if encoded.len() > MAX_EVENT_BYTES {
            continue;
        }
        tx.execute(
            "UPDATE events SET data = ?1 WHERE seq = ?2",
            params![encoded, event.seq],
        )
        .map_err(sql_error!())?;
        event.data = data;
    }
    Ok(())
}

fn latest_command_rowid(tx: &Transaction<'_>) -> Result<i64> {
    tx.query_row("SELECT COALESCE(MAX(rowid), 0) FROM commands", [], |row| {
        row.get(0)
    })
    .map_err(sql_error!())
}

fn annotate_remote_submission(
    tx: &Transaction<'_>,
    admission: &mut Admission,
    remote: &core::RemoteCallContext,
    previous_command_rowid: i64,
) -> Result<()> {
    let root_cause = command_cause_tx(tx, &admission.command.id)?.ok_or_else(|| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "new admission has no command cause",
        )
    })?;
    for event in &mut admission.events {
        annotate_remote_admission_event_tx(tx, event, &root_cause, remote, previous_command_rowid)?;
    }
    Ok(())
}

/// Associate every event returned by this fresh admission, including
/// agent.created, before its original transaction commits. Existing causal
/// command/rule/depth fields are preserved. The rowid fence prevents this
/// request from rewriting a command that predates the admission transaction.
fn annotate_remote_admission_event_tx(
    tx: &Transaction<'_>,
    event: &mut Event,
    root_cause: &core::EventCause,
    remote: &core::RemoteCallContext,
    previous_command_rowid: i64,
) -> Result<()> {
    if event.source != "daemon" {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "admission provenance requires a daemon event",
        ));
    }
    let mut cause = event.cause.clone().unwrap_or_else(|| root_cause.clone());
    let stored = command_cause_tx(tx, &cause.command_id)?.ok_or_else(|| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "admission event has no bound command",
        )
    })?;
    if stored.command_id != cause.command_id
        || stored.rule != cause.rule
        || stored.depth != cause.depth
        || stored
            .remote_call
            .as_ref()
            .is_some_and(|known| known != remote)
    {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "admission event differs from its command cause",
        ));
    }
    cause.remote_call = Some(remote.clone());
    validate_event_cause_shape(&cause, Some(&cause.command_id))?;
    let encoded = encode_json(&cause)?;
    let changed = tx
        .execute(
            "UPDATE commands SET cause = ?1 WHERE id = ?2 AND rowid > ?3 AND cause = ?4",
            params![
                encoded,
                cause.command_id,
                previous_command_rowid,
                encode_json(&stored)?
            ],
        )
        .map_err(sql_error!())?;
    if changed != 1 {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "remote cause does not name a newly admitted command",
        ));
    }
    annotate_admission_event_cause_tx(tx, event, &cause)
}

fn admit_linked_send(
    tx: &Transaction<'_>,
    principal: &str,
    parent: &str,
    (agent, generation): (i64, i64),
    text: &str,
    probe: bool,
    now: i64,
) -> Result<(String, Event)> {
    let agent_id = format_agent_id(agent);
    let mut request = SubmitCommand::new(format!("{parent}/send"), "send");
    request.args = json!({"text": text});
    request.expected_generation = Some(generation);
    request.probe = probe;
    check_rpc_frame(
        "agent.command",
        &json!({
            "agent_id": agent_id,
            "generation": generation,
            "command_id": request.id,
            "verb": "send",
            "args": request.args,
        }),
    )?;
    let digest = canonical::digest(&json!({
        "target": agent_id,
        "verb": "send",
        "args": request.args,
        "probe": probe,
        "expected_generation": generation,
        "expected_turn_id": Value::Null,
    }))?;
    let command = CommandInsert {
        parent_command: Some(parent),
        link_kind: Some("send"),
        ordinal: Some(0),
        state: CommandState::Queued,
        ..CommandInsert::admitted(principal, &request, &digest, (agent, generation), now)
    };
    let event = admit_command(
        tx,
        &command,
        json!({"command_id": request.id, "parent_command": parent, "verb": "send"}),
    )?;
    Ok((request.id, event))
}

fn reject_shaped_command_args(args: &Value) -> Result<()> {
    if core::SecretPolicy::default().contains_native_value(args) {
        return Err(Error::new(
            ErrorCode::SecretInPayload,
            "command arguments contain a credential",
        ));
    }
    Ok(())
}

fn insert_command(
    tx: &Transaction<'_>,
    command: &CommandInsert<'_>,
    cause: &core::EventCause,
) -> Result<()> {
    validate_event_cause_shape(cause, Some(command.id))?;
    if cause.depth != 0 || cause.rule.is_some() || !cause.trigger_path.is_empty() {
        return Err(Error::new(
            ErrorCode::Invalid,
            "ordinary command admission must start at cause depth zero",
        ));
    }
    reject_shaped_command_args(command.args)?;
    let project_binding = projects::capture_project_command_binding_tx(tx, command)?;
    let assignment_binding = project_assignment::capture_binding(tx, command)?;
    validate_mutation_admission(tx, command.id)?;
    let args = encode_json(command.args)?;
    let outcome = encode_command_outcome(command.outcome)?;
    let cause = encode_json(cause)?;
    db!(tx.execute(
        "INSERT INTO commands(
             id, principal, method, payload_digest, target, expected_generation,
             generation, expected_turn_id, parent_command, link_kind, ordinal,
             turn_id, request_id, verb, args, state, outcome, created_at, updated_at, probe, cause,
             project_binding, selector, config_revision, assignment_binding
         ) VALUES (
             ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18, ?19, ?20, ?21, ?22, ?23, 0, ?24
         )",
        params![
            command.id,
            command.principal,
            command.method,
            command.payload_digest,
            command.target,
            command.expected_generation,
            command.generation,
            command.expected_turn_id,
            command.parent_command,
            command.link_kind,
            command.ordinal,
            command.turn_id,
            command.request_id,
            command.verb,
            args,
            command.state.as_str(),
            outcome,
            command.created_at,
            command.updated_at,
            command.probe,
            cause,
            project_binding,
            command.selector,
            assignment_binding,
        ],
    ));
    Ok(())
}

/// Latest retained `configure` revision for one Agent generation, or 0 when
/// no `configure` ever applied. Reads inside the caller's transaction so an
/// admission stamp and a revision bump stay serialized.
fn current_config_revision_tx(tx: &Transaction<'_>, agent: i64, generation: i64) -> Result<i64> {
    tx.query_row(
        "SELECT COALESCE(MAX(revision), 0) FROM agent_config WHERE agent = ?1 AND generation = ?2",
        params![agent, generation],
        |row| row.get(0),
    )
    .map_err(sql_error!())
}

fn update_command_state(
    tx: &Transaction<'_>,
    id: &str,
    state: CommandState,
    outcome: Option<&Value>,
    generation: Option<i64>,
    now: i64,
) -> Result<()> {
    let previous: String = tx
        .query_row("SELECT state FROM commands WHERE id = ?1", [id], |row| {
            row.get(0)
        })
        .optional()
        .map_err(sql_error!())?
        .ok_or_else(|| Error::new(ErrorCode::NotFound, "command state row was not found"))?;
    let previous: CommandState = parse_enum(&previous, "command state")?;
    if !core::command_transition_allowed(previous, state) {
        return Err(Error::new(
            ErrorCode::BadState,
            "command state transition is not allowed",
        ));
    }
    write_command_state(tx, id, state, outcome, generation, now)?;
    provider_holds::command_terminal_tx(tx, id, previous, state, now)
}

fn read_owner_rules_delivery_on(
    connection: &Connection,
    agent_num: i64,
    generation: Option<i64>,
) -> Result<Option<StoredOwnerRulesDelivery>> {
    let encoded: Option<Option<String>> = connection
        .query_row(
            "SELECT owner_rules_delivery FROM agents
             WHERE id = ?1 AND (?2 IS NULL OR generation = ?2)",
            params![agent_num, generation],
            |row| row.get(0),
        )
        .optional()
        .map_err(sql_error!())?;
    encoded
        .flatten()
        .as_deref()
        .map(decode_owner_rules_delivery)
        .transpose()
}

/// Called only after the generation, handoff brief and input-order gates pass.
/// Commit the offer with the native dispatch decision so a waiting SEND cannot
/// reserve the rules or inherit a preparation made for an earlier delivery.
fn bind_send_owner_rules_tx(
    tx: &Transaction<'_>,
    agent_num: i64,
    command: &mut Command,
    render: &dispatch::RenderOwnerRules<'_>,
    now: i64,
) -> Result<()> {
    let mut retained = read_owner_rules_delivery_on(tx, agent_num, None)?;
    if let Some(stored) = &retained
        && stored.view.status == OwnerRulesDeliveryStatus::Offered
    {
        if stored.input_command_id.as_deref() == Some(&command.id) {
            return Ok(());
        }
        // Older daemons could reserve the rules before checking SEND order.
        // The eligible SEND can replace such a reservation before native I/O.
        let previous = stored
            .input_command_id
            .as_deref()
            .map(|previous| load_command(tx, previous))
            .transpose()?
            .flatten();
        if previous.is_none_or(|previous| {
            matches!(
                previous.state,
                CommandState::Dispatched | CommandState::Applied | CommandState::Unknown
            )
        }) {
            return Err(Error::new(
                ErrorCode::OwnerRulesUnavailable,
                "send could not bind the retained owner rules to this input",
            ));
        }
    }
    let mut args_changed = command.args.get(SEND_SOURCE_BASE_BYTES_ARG).is_some();
    if args_changed {
        let input = input_before_owner_rules(command).ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "invalid retained Owner-rules input",
            )
        })?;
        command.args["text"] = json!(input);
        if let Some(args) = command.args.as_object_mut() {
            args.remove(SEND_SOURCE_BASE_BYTES_ARG);
        }
    }
    if let Some(stored) = &mut retained
        && !matches!(
            stored.view.status,
            OwnerRulesDeliveryStatus::Delivered | OwnerRulesDeliveryStatus::Unknown
        )
    {
        if stored.view.method == core::api::OwnerRulesDeliveryMethod::FirstInput {
            let text = core::CommandText::required(&command.args)?.text;
            let prepared = render(&stored.view, stored.first_input.as_deref(), text)?;
            if prepared.len() > MAX_TEXT_BYTES {
                return Err(Error::new(
                    ErrorCode::FrameTooLarge,
                    "owner rules exceed the input byte budget",
                ));
            }
            command.args[SEND_SOURCE_BASE_BYTES_ARG] = json!(text.len());
            command.args["text"] = json!(prepared);
            args_changed = true;
        }
        stored.view.status = OwnerRulesDeliveryStatus::Offered;
        stored.view.delivered = false;
        stored.input_command_id = Some(command.id.clone());
        db!(tx.execute(
            "UPDATE agents SET owner_rules_delivery = ?1 WHERE id = ?2",
            params![encode_json(stored)?, agent_num],
        ));
    }
    if args_changed {
        db!(tx.execute(
            "UPDATE commands SET args = ?1, updated_at = ?2 WHERE id = ?3",
            params![encode_json(&command.args)?, now, command.id],
        ));
    }
    Ok(())
}

fn settle_owner_rules_failure_tx(
    tx: &Transaction<'_>,
    command_id: &str,
    state: CommandState,
    outcome: Option<&Value>,
) -> Result<()> {
    let asserted = outcome
        .and_then(|value| value.get("resolution_source"))
        .and_then(Value::as_str)
        == Some("owner");
    let status = match (state, asserted) {
        (CommandState::Unknown, _) | (CommandState::Applied, true) => {
            OwnerRulesDeliveryStatus::Unknown
        }
        (CommandState::Rejected | CommandState::Failed | CommandState::Cancelled, _) => {
            OwnerRulesDeliveryStatus::NotDelivered
        }
        _ => return Ok(()),
    };
    let binding: Option<(Option<i64>, String, Option<i64>)> = tx
        .query_row(
            "SELECT target, verb, generation FROM commands
             WHERE id = ?1 AND verb IN ('launch', 'send')",
            [command_id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()
        .map_err(sql_error!())?;
    let Some((Some(agent_num), verb, generation)) = binding else {
        return Ok(());
    };
    if verb == "send" {
        return update_owner_rules_input_status(tx, agent_num, command_id, status);
    }
    // A definite launch failure can close an unbound receipt for this
    // generation. An uncertain start can still acquire its first input.
    if status == OwnerRulesDeliveryStatus::NotDelivered {
        tx.execute(
            "UPDATE agents SET owner_rules_delivery =
                json_set(owner_rules_delivery, '$.view.status', json(?1))
             WHERE id = ?2 AND generation = ?3
               AND json_extract(owner_rules_delivery, '$.view.status') = 'pending'
               AND json_extract(owner_rules_delivery, '$.input_command_id') IS NULL",
            params![encode_json(&status)?, agent_num, generation],
        )
        .map_err(sql_error!())?;
    }
    Ok(())
}

fn update_owner_rules_input_status(
    tx: &Transaction<'_>,
    agent_num: i64,
    command_id: &str,
    status: OwnerRulesDeliveryStatus,
) -> Result<()> {
    let Some(mut stored) = read_owner_rules_delivery_on(tx, agent_num, None)? else {
        return Ok(());
    };
    if stored.input_command_id.as_deref() != Some(command_id) {
        return Ok(());
    }
    stored.view.status = status;
    stored.view.delivered = status == OwnerRulesDeliveryStatus::Delivered;
    if stored.view.delivered {
        // This transition runs only with exact native SEND acceptance. The
        // rendered input is retained in its original command, not re-rendered.
        stored.first_input = None;
    }
    stored.view.validate()?;
    tx.execute(
        "UPDATE agents SET owner_rules_delivery = ?1 WHERE id = ?2",
        params![encode_json(&stored)?, agent_num],
    )
    .map_err(sql_error!())?;
    Ok(())
}

fn encode_command_outcome(outcome: Option<&Value>) -> Result<Option<String>> {
    let policy = core::SecretPolicy::default();
    outcome
        .map(|value| {
            if policy.contains_native_key(value) {
                return Err(Error::new(
                    ErrorCode::SecretInPayload,
                    "command outcome key contains a credential",
                ));
            }
            encode_json(&policy.redacted_values(value.clone()))
        })
        .transpose()
}

fn write_command_state(
    tx: &Transaction<'_>,
    id: &str,
    state: CommandState,
    outcome: Option<&Value>,
    generation: Option<i64>,
    now: i64,
) -> Result<()> {
    let encoded_outcome = encode_command_outcome(outcome)?;
    db!(tx.execute(
        "UPDATE commands
         SET state = ?1, outcome = ?2, generation = COALESCE(?3, generation), updated_at = ?4
         WHERE id = ?5",
        params![state.as_str(), encoded_outcome, generation, now, id],
    ));
    settle_owner_rules_failure_tx(tx, id, state, outcome)?;
    coordination::settle_notice_terminal_tx(tx, id, state, now)?;
    handoff::refresh_parent_tx(tx, id, now)?;
    switch::refresh_disposal_parent_tx(tx, id, state, now)
}

pub(crate) fn owner_submission_event_tx(
    tx: &Transaction<'_>,
    method: &str,
    mutation_id: Option<&str>,
    process: &OwnerProcess,
    now: i64,
) -> Result<Event> {
    insert_daemon_event(
        tx,
        now,
        "owner.submitted",
        "owner",
        None,
        None,
        json!({"method": method, "mutation_id": mutation_id, "owner_process": process}),
    )
}

fn insert_daemon_event(
    tx: &Transaction<'_>,
    ts: i64,
    kind: &str,
    family: &str,
    agent: Option<i64>,
    generation: Option<i64>,
    data: Value,
) -> Result<Event> {
    insert_daemon_event_input(
        tx,
        DaemonEventInput::new(ts, kind, family, agent, generation, data),
    )
}

// The parent operation's final receipt is written later in the transaction.
// Freeze its origin once for both the new Task and its creation event.
fn insert_child_created_event(
    tx: &Transaction<'_>,
    now: i64,
    parent: &str,
    child: &str,
    operation: &str,
    slot: usize,
    status: core::api::TaskStatus,
) -> Result<Event> {
    let mut input = DaemonEventInput::new(
        now,
        "task.created",
        "task",
        None,
        None,
        json!({"task_id":child, "parent_id":parent, "rev":1, "status":status}),
    );
    input.cause =
        trigger_checkpoints::record_child_birth_tx(tx, parent, child, operation, slot, now)?;
    insert_daemon_event_input(tx, input)
}

fn insert_task_event(
    tx: &Transaction<'_>,
    ts: i64,
    kind: &str,
    task: &str,
    data: Value,
) -> Result<Event> {
    let family = if kind == "x.user.notify" {
        "daemon"
    } else {
        "task"
    };
    let mut input = DaemonEventInput::new(ts, kind, family, None, None, data);
    input.cause = trigger_checkpoints::task_event_cause(tx, task)?;
    let event = insert_daemon_event_input(tx, input)?;
    // Both refusal DTOs lack a Task field. Keep their wire shape and bind
    // their producer in the same column used for scoped runtime events.
    if kind == "task.claim_blocked" {
        db!(tx.execute(
            "UPDATE events SET task_id=?1 WHERE seq=?2",
            params![task, event.seq]
        ));
    }
    Ok(event)
}

fn insert_daemon_event_input(tx: &Transaction<'_>, event: DaemonEventInput<'_>) -> Result<Event> {
    let subject = match (event.agent, event.generation) {
        (Some(agent), Some(generation)) => event_subject_for_generation(tx, agent, generation)?,
        _ => None,
    };
    insert_event(
        tx,
        EventInsert {
            ts: event.ts,
            kind: event.kind,
            family: Some(event.family),
            agent: event.agent,
            generation: event.generation,
            source: "daemon",
            native_id: None,
            cursor: None,
            payload_digest: None,
            subject,
            cause: event.cause,
            data: event.data,
        },
    )
}

fn record_retired_task_control_boundary_tx(
    tx: &Transaction<'_>,
    seq: i64,
    at: i64,
    task: &str,
    operation: &str,
) -> Result<()> {
    db!(tx.execute(
        "INSERT INTO events(seq,ts,kind,family,source,data)
         VALUES (?1,?2,'task.budget_control_retired','task','daemon',?3)",
        params![
            seq,
            at,
            encode_json(&json!({"task_id":task,"operation_id":operation}))?
        ],
    ));
    Ok(())
}

// Keep event-table mutations in the table owner. Callers retain their existing
// transactions, coverage writes, and affected-row handling.
fn delete_agent_tree_events_tx(tx: &Transaction<'_>) -> rusqlite::Result<usize> {
    tx.execute(
        "DELETE FROM events WHERE agent IN (SELECT id FROM deleted_agents)",
        [],
    )
}

fn delete_events_where_tx(
    tx: &Transaction<'_>,
    filter: &str,
    bindings: impl rusqlite::Params,
) -> rusqlite::Result<usize> {
    tx.execute(&format!("DELETE FROM events WHERE {filter}"), bindings)
}

fn update_native_warning_event_tx(
    tx: &Transaction<'_>,
    data: &str,
    seq: i64,
) -> rusqlite::Result<usize> {
    tx.execute("UPDATE events SET data=?1 WHERE seq=?2", params![data, seq])
}

fn insert_daemon_command_event(
    tx: &Transaction<'_>,
    ts: i64,
    kind: &str,
    agent: Option<i64>,
    generation: Option<i64>,
    command_id: &str,
    data: Value,
) -> Result<Event> {
    insert_daemon_event_for_command(
        tx,
        command_id,
        DaemonEventInput::new(ts, kind, "command", agent, generation, data),
    )
}

fn insert_daemon_event_for_command(
    tx: &Transaction<'_>,
    command_id: &str,
    mut event: DaemonEventInput<'_>,
) -> Result<Event> {
    if event
        .data
        .get("command_id")
        .and_then(Value::as_str)
        .is_some_and(|event_command_id| event_command_id != command_id)
    {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "daemon event command id differs from its verified producer",
        ));
    }
    let command = load_command_record(tx, command_id)?.ok_or_else(|| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "daemon command event references a missing command",
        )
    })?;
    let bound = !event
        .agent
        .is_some_and(|agent| command.target != Some(agent))
        && !event
            .generation
            .is_some_and(|generation| command.command.generation != Some(generation));
    event.cause = if bound {
        command_cause_tx(tx, command_id)?
    } else {
        None
    };
    insert_daemon_event_input(tx, event)
}

fn event_subject_for_generation(
    tx: &Transaction<'_>,
    agent_num: i64,
    generation: i64,
) -> Result<Option<EventSubject>> {
    let Some(agent) = load_agent_by_num(tx, agent_num)? else {
        return Ok(None);
    };
    if agent.generation != generation {
        return Ok(None);
    }
    Ok(Some(EventSubject::from(&agent)))
}

fn insert_native_event(tx: &Transaction<'_>, event: NativeEventInsert<'_>) -> Result<Event> {
    insert_event(
        tx,
        EventInsert {
            ts: event.ts,
            kind: &event.native_event.kind,
            family: Some(event.family),
            agent: Some(event.agent),
            generation: Some(event.generation),
            source: event.source,
            native_id: Some(&event.native_event.native_id),
            cursor: event.cursor,
            payload_digest: Some(event.payload_digest),
            subject: event.subject,
            cause: event.cause,
            data: event.native_event.data.clone(),
        },
    )
}

fn insert_task_native_event(
    tx: &Transaction<'_>,
    mut event: EventInsert<'_>,
    scope: &core::CommandScope,
    runtime_id: &str,
    current: bool,
) -> Result<Event> {
    let data = event.data.as_object_mut().ok_or_else(|| {
        Error::new(
            ErrorCode::Invalid,
            "Task native event data must be an object",
        )
    })?;
    data.insert("task_id".to_owned(), json!(scope.task));
    data.insert("scope".to_owned(), json!(scope));
    data.insert("runtime_id".to_owned(), json!(runtime_id));
    data.insert("current".to_owned(), Value::Bool(current));
    event.cause = trigger_checkpoints::task_event_cause(tx, &scope.task)?;
    let stored = insert_event(tx, event)?;
    db!(tx.execute(
        "UPDATE events
         SET task_id=?1,task_rev=?2,task_gen=?3,attempt_id=?4,runtime_id=?5,current=?6
         WHERE seq=?7",
        params![
            scope.task,
            scope.rev,
            scope.r#gen,
            scope.attempt_id,
            runtime_id,
            current,
            stored.seq
        ],
    ));
    Ok(stored)
}

fn insert_event(tx: &Transaction<'_>, mut event: EventInsert<'_>) -> Result<Event> {
    if event.kind == "turn.unknown" {
        let fields = event.data.as_object_mut().ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "unknown turn event must be an object",
            )
        })?;
        fields.insert("outcome".to_owned(), json!(core::TurnOutcome::Unknown));
        if let Some(cause) = event
            .cause
            .as_ref()
            .filter(|c| event.agent.is_some() || c.trigger_path.is_empty())
        {
            fields
                .entry("command_id")
                .or_insert_with(|| json!(cause.command_id));
        }
    }
    let policy = core::SecretPolicy::default();
    if [
        Some(event.kind),
        Some(event.source),
        event.family,
        event.native_id,
        event.cursor,
    ]
    .into_iter()
    .flatten()
    .any(|value| policy.contains_native_secret(value))
        || policy.contains_native_key(&event.data)
    {
        return Err(Error::new(
            ErrorCode::SecretInPayload,
            "event binding contains a credential",
        ));
    }
    policy.redact_values(&mut event.data);
    let data_json = encode_json(&event.data)?;
    if data_json.len() > MAX_EVENT_BYTES {
        return Err(Error::new(
            ErrorCode::FrameTooLarge,
            "persisted event data exceeds 64 KiB",
        ));
    }
    let subject_json = event.subject.as_ref().map(encode_json).transpose()?;
    if let Some(cause) = &event.cause {
        validate_event_cause_shape(cause, None)?;
    }
    let cause_json = event.cause.as_ref().map(encode_json).transpose()?;
    if [&subject_json, &cause_json]
        .into_iter()
        .flatten()
        .any(|value| policy.contains_native_secret(value))
    {
        return Err(Error::new(
            ErrorCode::SecretInPayload,
            "event subject or cause contains a credential",
        ));
    }
    let mut insert = db!(
        tx.prepare_cached(
            "INSERT INTO events(ts, kind, family, agent, generation, source, native_id,
                            cursor, payload_digest, data, subject, cause)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)"
        ),
        "prepare INSERT INTO events"
    );
    db!(
        insert.execute(params![
            event.ts,
            event.kind,
            event.family,
            event.agent,
            event.generation,
            event.source,
            event.native_id,
            event.cursor,
            event.payload_digest,
            data_json,
            subject_json,
            cause_json,
        ]),
        "execute INSERT INTO events"
    );
    let seq = tx.last_insert_rowid();
    if event.kind == "session.usage"
        && let (Some(agent), Some(generation)) = (event.agent, event.generation)
    {
        usage::context::record(tx, seq, agent, generation, event.ts, &event.data)?;
    }

    Ok(Event {
        seq,
        ts: event.ts,
        kind: event.kind.to_owned(),
        agent: event.agent.map(format_agent_id),
        generation: event.generation,
        source: event.source.to_owned(),
        native_id: event.native_id.map(ToOwned::to_owned),
        data: event.data,
        subject: event.subject,
        cause: event.cause,
    })
}

fn event_record_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<EventRecord> {
    Ok(EventRecord {
        seq: row.get(0)?,
        ts: row.get(1)?,
        kind: row.get(2)?,
        agent: row.get(3)?,
        generation: row.get(4)?,
        source: row.get(5)?,
        native_id: row.get(6)?,
        data: row.get(7)?,
        subject: row.get(8)?,
        cause: row.get(9)?,
    })
}

fn event_from_record(record: EventRecord) -> Result<Event> {
    let subject = record
        .subject
        .as_deref()
        .map(decode_json)
        .transpose()?
        .map(|value| {
            serde_json::from_value::<EventSubject>(value)
                .map_err(|error| Error::new(ErrorCode::Internal, error.to_string()))
        })
        .transpose()?;
    let cause = decode_event_cause(record.cause.as_deref(), None);
    Ok(Event {
        seq: record.seq,
        ts: record.ts,
        kind: record.kind,
        agent: record.agent.map(format_agent_id),
        generation: record.generation,
        source: record.source,
        native_id: record.native_id,
        data: decode_json(&record.data)?,
        subject,
        cause,
    })
}

fn validate_event_cause_shape(
    cause: &core::EventCause,
    expected_command_id: Option<&str>,
) -> Result<()> {
    cause.validate()?;
    if expected_command_id.is_some_and(|expected| expected != cause.command_id) {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "event cause binding is invalid",
        ));
    }
    Ok(())
}

fn decode_event_cause(
    encoded: Option<&str>,
    expected_command_id: Option<&str>,
) -> Option<core::EventCause> {
    let cause = serde_json::from_str::<core::EventCause>(encoded?).ok()?;
    validate_event_cause_shape(&cause, expected_command_id).ok()?;
    Some(cause)
}

fn turn_record_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<TurnRecord> {
    Ok(TurnRecord {
        agent: row.get(0)?,
        generation: row.get(1)?,
        turn_id: row.get(2)?,
        state: row.get(3)?,
        status: row.get(4)?,
        outcome: row.get(5)?,
        native_status: row.get(6)?,
        final_text: row.get(7)?,
        started_at: row.get(8)?,
        completed_at: row.get(9)?,
        usage: row.get(10)?,
        config_revision: row.get(11)?,
        preceded_by: row.get(12)?,
        resolution_source: row.get(13)?,
        effective_model: row.get(14)?,
        native_error_message: row.get(15)?,
        native_trigger: row.get(16)?,
    })
}

fn turn_from_record(record: TurnRecord, harness: &str) -> Result<Turn> {
    let usage = record
        .usage
        .as_deref()
        .map(|value| decode_turn_usage(value, harness))
        .transpose()?;
    let state: TurnState = parse_enum(&record.state, "turn state")?;
    let resolution_source = record
        .resolution_source
        .as_deref()
        .map(|value| parse_enum(value, "turn resolution source"))
        .transpose()?;
    let outcome = decode_turn_outcome(
        harness,
        state,
        record.status.as_deref(),
        record.outcome.as_deref(),
        resolution_source,
    )?;
    let native_status = record.native_status.filter(|value| !value.is_empty());
    Ok(Turn {
        agent: format_agent_id(record.agent),
        generation: record.generation,
        turn_id: record.turn_id,
        state,
        status: record.status,
        outcome,
        native_status,
        final_text: record.final_text,
        started_at: record.started_at,
        completed_at: record.completed_at,
        usage,
        config_revision: record.config_revision,
        config: None,
        preceded_by: record.preceded_by.filter(|value| !value.is_empty()),
        resolution_source,
        effective_model: record.effective_model,
        native_error_message: record.native_error_message,
        native_trigger: record.native_trigger,
    })
}

fn decode_turn_outcome(
    harness: &str,
    state: TurnState,
    status: Option<&str>,
    stored_outcome: Option<&str>,
    resolution_source: Option<TurnResolutionSource>,
) -> Result<Option<TurnOutcome>> {
    Ok(match (resolution_source, stored_outcome) {
        (Some(TurnResolutionSource::Unknown), _) => Some(TurnOutcome::Unknown),
        (_, Some(value)) => Some(
            TurnOutcome::parse(value)
                .ok_or_else(|| Error::new(ErrorCode::Internal, "invalid stored turn outcome"))?,
        ),
        (_, None) if state == TurnState::Completed => Some(
            TurnOutcome::classify_legacy_status_for_harness(harness, status),
        ),
        (_, None) => None,
    })
}

fn decode_turn_usage(value: &str, harness: &str) -> Result<TurnUsage> {
    decode_reported_turn_usage(value).map(|usage| usage.normalized(harness))
}

fn decode_reported_turn_usage(value: &str) -> Result<TurnUsage> {
    serde_json::from_str(value).map_err(|error| {
        Error::new(
            ErrorCode::Internal,
            format!("invalid stored turn usage: {error}"),
        )
    })
}

fn late_turn_usage(event: &NativeEvent) -> Result<(&str, TurnUsage)> {
    let turn_id = event.data["turn_id"].as_str().unwrap_or_default();
    require_nonempty(turn_id, "turn usage id")?;
    let usage = serde_json::from_value(event.data["usage"].clone())
        .map_err(|_| Error::new(ErrorCode::Invalid, "turn usage report is invalid"))?;
    Ok((turn_id, usage))
}

fn decode_session_usage(value: &str, harness: &str) -> Result<SessionUsage> {
    serde_json::from_str(value)
        .map(|usage: SessionUsage| usage.normalized(harness))
        .map_err(|error| {
            Error::new(
                ErrorCode::Internal,
                format!("invalid stored session usage: {error}"),
            )
        })
}

/// Fleet fallback for generations whose newest terminal turn carries no
/// native turn usage (Muse never sends any). Projects the latest retained
/// session snapshot's cumulative input/output/cache counters into a
/// session-scoped [`TurnUsage`] so `agent.list` never reads heavy session
/// spend as no usage. Returns `None` when the snapshot carries no cumulative
/// counters (context occupancy or cost alone is not usage). Never derives a
/// total and never presents the result as turn expenditure: the inner scope
/// is always `"session"`, paired with the summary's `"session"` marker.
fn session_fallback_usage(snapshot: &SessionUsage) -> Option<TurnUsage> {
    let tokens = snapshot.cumulative_tokens.as_ref()?;
    if tokens.input_tokens.is_none()
        && tokens.output_tokens.is_none()
        && tokens.cache_read_tokens.is_none()
        && tokens.cache_write_tokens.is_none()
    {
        return None;
    }
    Some(TurnUsage {
        scope: Some("session".to_owned()),
        message_id: None,
        input_tokens: tokens.input_tokens,
        output_tokens: tokens.output_tokens,
        reasoning_tokens: None,
        thinking_tokens: None,
        cache_read_tokens: tokens.cache_read_tokens,
        cache_write_tokens: tokens.cache_write_tokens,
        total_tokens: None,
        first_call_input_tokens: None,
        provider_cost: None,
    })
}

/// One heavy episode row for the fleet readback.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HeavyWindowRow {
    pub agent: String,
    pub generation: i64,
    pub data: Value,
}

const HEAVY_ROLLUP_EPISODES: i64 = 201;

impl Store {
    /// Latest retained `session.usage` snapshot for one Agent generation, or
    /// `None` when no session fact was ever committed. Only the latest
    /// snapshot is retained: older and duplicate snapshots never replace it.
    pub fn get_session_usage(&self, agent: &str, generation: i64) -> Result<Option<SessionUsage>> {
        let agent_num = parse_agent_id(agent)?;
        let snapshot: Option<(String, String)> = self
            .connection
            .query_row(
                "SELECT s.snapshot, a.harness FROM session_usage s JOIN agents a ON a.id = s.agent
                 WHERE s.agent = ?1 AND s.generation = ?2",
                params![agent_num, generation],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .map_err(sql_error!())?;
        snapshot
            .map(|(value, harness)| decode_session_usage(&value, &harness))
            .transpose()
    }
    /// Heavy-work rollup for one Agent generation, or `None` when no heavy
    /// episode was ever recorded. The count is exact; the CPU total sums the
    /// latest 201 episodes so one pathological agent cannot stall a fleet
    /// page. Malformed own-journal data fails loud as internal, never quiet.
    pub fn heavy_rollup(&self, agent: &str, generation: i64) -> Result<Option<HeavySummaryView>> {
        let agent_num = parse_agent_id(agent)?;
        let count: i64 = self
            .connection
            .query_row(
                "SELECT COUNT(*) FROM events WHERE kind = 'activity.heavy' AND agent = ?1 AND generation = ?2",
                params![agent_num, generation],
                |row| row.get(0),
            )
            .map_err(sql_error!())?;
        if count <= 0 {
            return Ok(None);
        }
        let mut statement = self
            .connection
            .prepare(
                "SELECT data FROM events WHERE kind = 'activity.heavy' AND agent = ?1 AND generation = ?2 ORDER BY seq DESC LIMIT ?3",
            )
            .map_err(sql_error!())?;
        let rows = statement
            .query_map(
                params![agent_num, generation, HEAVY_ROLLUP_EPISODES],
                |row| row.get::<_, String>(0),
            )
            .map_err(sql_error!())?;
        project_heavy_rollup(
            count,
            rows.map(|row| {
                serde_json::from_str(&row.map_err(sql_error!())?).map_err(heavy_rollup_error)
            }),
        )
    }
}

#[derive(serde::Deserialize)]
struct HeavyRollupEpisode {
    category: Option<Value>,
    ended_at: Option<Value>,
    cpu_ms: u64,
}

fn heavy_rollup_error(_: serde_json::Error) -> Error {
    Error::new(ErrorCode::Internal, "heavy episode data is malformed")
}

fn project_heavy_rollup(
    count: i64,
    rows: impl IntoIterator<Item = Result<HeavyRollupEpisode>>,
) -> Result<Option<HeavySummaryView>> {
    if count <= 0 {
        return Ok(None);
    }
    let mut latest_category = None;
    let mut latest_ended_at = None;
    let mut total_cpu_ms: u64 = 0;
    for row in rows {
        let episode = row?;
        if latest_category.is_none() {
            latest_category = episode
                .category
                .as_ref()
                .and_then(Value::as_str)
                .map(str::to_owned);
            latest_ended_at = episode.ended_at.as_ref().and_then(Value::as_i64);
        }
        total_cpu_ms = total_cpu_ms.saturating_add(episode.cpu_ms);
    }
    let Some(category) = latest_category.filter(|category| !category.trim().is_empty()) else {
        return Err(Error::new(
            ErrorCode::Internal,
            "heavy episode data is malformed",
        ));
    };
    Ok(Some(HeavySummaryView {
        episodes: count as u64,
        latest_category: Some(category),
        latest_ended_at,
        total_cpu_ms,
    }))
}

impl Store {
    /// Newest journal payload for one kind, if any. Used for diagnostic
    /// readbacks (for example the last `harness_contract_mismatch`); never
    /// for control flow.
    pub fn latest_event_data(&self, kind: &str) -> Result<Option<Value>> {
        let raw: Option<String> = self
            .connection
            .query_row(
                "SELECT data FROM events WHERE kind = ?1 ORDER BY seq DESC LIMIT 1",
                params![kind],
                |row| row.get(0),
            )
            .optional()
            .map_err(sql_error!())?;
        raw.map(|raw| {
            serde_json::from_str(&raw)
                .map_err(|_| Error::new(ErrorCode::Internal, "event data is malformed"))
        })
        .transpose()
    }
    /// Bounded heavy episodes in a window, newest first. The row cap keeps
    /// one pathological fleet from stalling the readback; `truncated` names
    /// the cut. Agent filters carry `"a<num>"` ids validated by the caller.
    pub fn heavy_episodes(
        &self,
        agents: Option<&[String]>,
        generation: Option<i64>,
        since: i64,
        limit: usize,
    ) -> Result<(Vec<HeavyWindowRow>, bool)> {
        let mut sql = String::from(
            "SELECT agent, generation, data FROM events WHERE kind = 'activity.heavy' AND ts >= ?1",
        );
        let mut nums = Vec::new();
        if let Some(agents) = agents {
            if agents.is_empty() {
                return Ok((Vec::new(), false));
            }
            for agent in agents {
                nums.push(parse_agent_id(agent)?);
            }
            let placeholders = nums
                .iter()
                .enumerate()
                .map(|(index, _)| format!("?{}", index + 2))
                .collect::<Vec<_>>()
                .join(", ");
            sql.push_str(&format!(" AND agent IN ({placeholders})"));
        }
        let generation_index = nums.len() + 2;
        if generation.is_some() {
            sql.push_str(&format!(" AND generation = ?{generation_index}"));
        }
        sql.push_str(" ORDER BY seq DESC LIMIT ?");
        let mut statement = self.connection.prepare(&sql).map_err(sql_error!())?;
        let mut params: Vec<&dyn rusqlite::ToSql> = vec![&since];
        // `params!` cannot spell a dynamic list; bind positionally instead.
        let mut bound: Vec<Box<dyn rusqlite::ToSql>> = Vec::new();
        for num in &nums {
            bound.push(Box::new(*num));
        }
        if let Some(generation) = generation {
            bound.push(Box::new(generation));
        }
        let cap = limit.saturating_add(1);
        bound.push(Box::new(i64::try_from(cap).unwrap_or(i64::MAX)));
        for value in &bound {
            params.push(value.as_ref());
        }
        let rows = statement
            .query_map(params.as_slice(), |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, String>(2)?,
                ))
            })
            .map_err(sql_error!())?;
        let mut episodes = Vec::new();
        for row in rows {
            let (agent, generation, raw) = row.map_err(sql_error!())?;
            let data: Value = serde_json::from_str(&raw)
                .map_err(|_| Error::new(ErrorCode::Internal, "heavy episode data is malformed"))?;
            episodes.push(HeavyWindowRow {
                agent: format_agent_id(agent),
                generation,
                data,
            });
        }
        let truncated = episodes.len() > limit;
        episodes.truncate(limit);
        Ok((episodes, truncated))
    }
}

fn agent_config_from_row(
    agent: i64,
    generation: i64,
    row: &rusqlite::Row<'_>,
) -> rusqlite::Result<AgentConfig> {
    let requested: String = row.get(1)?;
    let effective: String = row.get(2)?;
    let requested: Value = serde_json::from_str(&requested).map_err(|_| {
        rusqlite::Error::FromSqlConversionFailure(
            1,
            rusqlite::types::Type::Text,
            Box::new(ConfigDecodeError),
        )
    })?;
    let effective: Value = serde_json::from_str(&effective).map_err(|_| {
        rusqlite::Error::FromSqlConversionFailure(
            2,
            rusqlite::types::Type::Text,
            Box::new(ConfigDecodeError),
        )
    })?;
    Ok(AgentConfig {
        agent: format_agent_id(agent),
        generation,
        revision: row.get(0)?,
        requested_model: requested
            .get("model")
            .and_then(Value::as_str)
            .map(ToOwned::to_owned),
        requested_effort: requested
            .get("effort")
            .and_then(Value::as_str)
            .map(ToOwned::to_owned),
        model: effective
            .get("model")
            .and_then(Value::as_str)
            .map(ToOwned::to_owned),
        effort: effective
            .get("effort")
            .and_then(Value::as_str)
            .map(ToOwned::to_owned),
        application: row.get(3)?,
        provenance: row.get(4)?,
        command_id: row.get(5)?,
        created_at: row.get(6)?,
    })
}

#[derive(Debug)]
struct ConfigDecodeError;

impl std::fmt::Display for ConfigDecodeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("invalid stored agent_config JSON")
    }
}

impl std::error::Error for ConfigDecodeError {}

fn get_agent_config_tx(
    tx: &Transaction<'_>,
    agent: i64,
    generation: i64,
    revision: i64,
) -> Result<Option<AgentConfig>> {
    tx.query_row(
        "SELECT revision, requested, effective, application, provenance, command_id, created_at
         FROM agent_config WHERE agent = ?1 AND generation = ?2 AND revision = ?3",
        params![agent, generation, revision],
        |row| agent_config_from_row(agent, generation, row),
    )
    .optional()
    .map_err(sql_error!())
}

fn load_turn(
    connection: &Connection,
    agent: i64,
    generation: i64,
    turn_id: &str,
) -> Result<Option<Turn>> {
    let record = connection
        .query_row(
            "SELECT agent, generation, turn_id, state, status, outcome, native_status,
                    final_text, started_at, completed_at, usage, config_revision, preceded_by,
                    resolution_source, effective_model, native_error_message, native_trigger
             FROM turns WHERE agent = ?1 AND generation = ?2 AND turn_id = ?3",
            params![agent, generation, turn_id],
            turn_record_from_row,
        )
        .optional()
        .map_err(sql_error!())?;
    record
        .map(|record| {
            let harness = load_harness_by_num(connection, agent)?;
            turn_from_record(record, &harness)
        })
        .transpose()
}

/// Stored harness for one agent row, used to classify legacy turn rows that
/// carry no canonical outcome. Missing agent rows classify generically.
fn load_harness_by_num(connection: &Connection, agent: i64) -> Result<String> {
    connection
        .query_row("SELECT harness FROM agents WHERE id = ?1", [agent], |row| {
            row.get::<_, String>(0)
        })
        .optional()
        .map_err(sql_error!())
        .map(|harness| harness.unwrap_or_default())
}

fn insert_turn(tx: &Transaction<'_>, turn: TurnInsert<'_>) -> Result<()> {
    // Keep cursors stable across native readback, retention and VACUUM.
    let insertion_seq: i64 = db!(tx.query_row(
        "UPDATE turn_insertion_sequence SET last_seq = last_seq + 1
         WHERE singleton = 1 RETURNING last_seq",
        [],
        |row| row.get(0),
    ));
    db!(tx.execute(
        "INSERT INTO turns(agent, generation, turn_id, start_command_id, state, status, outcome, native_status,
                           final_text, started_at, completed_at, usage, config_revision,
                           preceded_by, effective_model, insertion_seq, native_trigger, assignment_usage)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17,
                 (SELECT assignment_usage FROM commands
                  WHERE id = ?4 AND verb = 'send' AND target = ?1 AND generation = ?2))",
        params![
            turn.agent,
            turn.generation,
            turn.turn_id,
            turn.start_command_id,
            turn_state_name(turn.state),
            turn.status,
            turn.outcome,
            turn.native_status,
            turn.final_text,
            turn.started_at,
            turn.completed_at,
            turn.usage,
            turn.config_revision,
            turn.preceded_by,
            turn.effective_model,
            insertion_seq,
            turn.native_trigger,
        ],
    ));
    Ok(())
}

fn delete_agent_tree_turns(c: &Connection) -> rusqlite::Result<usize> {
    c.execute(
        "DELETE FROM turns WHERE agent IN (SELECT id FROM deleted_agents)",
        [],
    )
}

fn mark_active_turn_unknown(
    c: &Connection,
    completed_at: i64,
    agent: i64,
    generation: i64,
    turn_id: &str,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE turns SET state = 'unknown', completed_at = ?1
                 WHERE agent = ?2 AND generation = ?3 AND turn_id = ?4",
        params![completed_at, agent, generation, turn_id],
    )
}

fn mark_running_native_child_turn_unknown(
    c: &Connection,
    agent: i64,
    generation: i64,
    turn_id: &str,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE turns SET state = 'unknown' WHERE agent = ?1 AND generation = ?2
                 AND turn_id = ?3 AND state = 'running'",
        params![agent, generation, turn_id],
    )
}

fn complete_owner_interrupted_turn(
    c: &Connection,
    agent: i64,
    generation: i64,
    turn_id: &str,
    completed_at: i64,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE turns SET state = 'completed', status = 'interrupted_by_owner',
           outcome = 'interrupted', completed_at = COALESCE(completed_at, ?4),
           resolution_source = 'owner'
         WHERE agent = ?1 AND generation = ?2 AND turn_id = ?3",
        params![agent, generation, turn_id, completed_at],
    )
}

fn mark_stopped_turn_unknown(
    c: &Connection,
    completed_at: i64,
    agent: i64,
    generation: i64,
    turn_id: &str,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE turns SET state = 'unknown', completed_at = COALESCE(completed_at, ?1)
         WHERE agent = ?2 AND generation = ?3 AND turn_id = ?4 AND state <> 'unknown'",
        params![completed_at, agent, generation, turn_id],
    )
}

fn clear_native_followup_pending(
    c: &Connection,
    agent: i64,
    generation: i64,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE turns SET native_followup_pending = 0
             WHERE agent = ?1 AND generation = ?2 AND native_followup_pending = 1",
        params![agent, generation],
    )
}

fn increment_turn_tool_calls(
    c: &Connection,
    agent: i64,
    generation: i64,
    turn_id: &str,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE turns SET tool_calls = tool_calls + 1
             WHERE agent = ?1 AND generation = ?2 AND turn_id = ?3
               AND state IN ('running', 'unknown')",
        params![agent, generation, turn_id],
    )
}

fn merge_completed_turn_usage(
    c: &Connection,
    agent: i64,
    generation: i64,
    turn_id: &str,
    usage: &str,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE turns SET usage=?4
          WHERE agent=?1 AND generation=?2 AND turn_id=?3 AND state='completed'",
        params![agent, generation, turn_id, usage],
    )
}

fn bind_native_turn_command(
    c: &Connection,
    command_id: &str,
    agent: i64,
    generation: i64,
    turn_id: &str,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE turns SET start_command_id = ?1
                 WHERE agent = ?2 AND generation = ?3 AND turn_id = ?4 AND state = 'running'
                   AND native_trigger IS NOT NULL AND start_command_id IS NULL
                   AND native_wake_cancel_reason IS NULL",
        params![command_id, agent, generation, turn_id],
    )
}

fn record_native_wake_cancel_reason(
    c: &Connection,
    reason: &str,
    agent: i64,
    generation: i64,
    turn_id: &str,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE turns SET native_wake_cancel_reason = ?1
             WHERE agent = ?2 AND generation = ?3 AND turn_id = ?4",
        params![reason, agent, generation, turn_id],
    )
}

fn record_turn_message(
    c: &Connection,
    text: &str,
    agent: i64,
    generation: i64,
    turn_id: &str,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE turns SET final_text = ?1, messages = messages + 1
             WHERE agent = ?2 AND generation = ?3 AND turn_id = ?4
               AND state IN ('running', 'unknown')",
        params![text, agent, generation, turn_id],
    )
}

fn clear_unknown_turn_placeholder(
    c: &Connection,
    agent: i64,
    generation: i64,
    turn_id: &str,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE turns SET outcome = NULL, preceded_by = NULL
                 WHERE agent = ?1 AND generation = ?2 AND turn_id = ?3 AND state = 'unknown'",
        params![agent, generation, turn_id],
    )
}

fn clear_turn_effective_model(
    c: &Connection,
    agent: i64,
    generation: i64,
    turn_id: &str,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE turns SET effective_model = NULL
         WHERE agent = ?1 AND generation = ?2 AND turn_id = ?3",
        params![agent, generation, turn_id],
    )
}

fn resolve_owner_unknown_turn(
    c: &Connection,
    status: &str,
    outcome: &str,
    completed_at: i64,
    agent: i64,
    generation: i64,
    turn_id: &str,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE turns SET state = ?1, status = ?2, outcome = ?3, completed_at = ?4, resolution_source = 'owner'
             WHERE agent = ?5 AND generation = ?6 AND turn_id = ?7 AND state = 'unknown'",
        params![turn_state_name(TurnState::Completed), status, outcome, completed_at, agent, generation, turn_id],
    )
}

fn resolve_historical_unknown_turn(
    c: &Connection,
    status: &str,
    outcome: &str,
    completed_at: i64,
    agent: i64,
    generation: i64,
    turn_id: &str,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE turns SET state='completed',status=?1,outcome=?2,
                     completed_at=COALESCE(completed_at,?3),resolution_source=NULL
                 WHERE agent=?4 AND generation=?5 AND turn_id=?6 AND state='unknown'",
        params![status, outcome, completed_at, agent, generation, turn_id],
    )
}

struct NativeTerminalTurnWrite<'a> {
    state: TurnState,
    status: Option<&'a str>,
    outcome: Option<&'a str>,
    native_status: Option<&'a str>,
    final_text: Option<&'a str>,
    completed_at: i64,
    usage: Option<&'a str>,
    preceded_by: Option<&'a str>,
    native_error_message: Option<&'a str>,
    effective_model: Option<&'a str>,
    native_followup_pending: bool,
    agent: i64,
    generation: i64,
    turn_id: &'a str,
}

fn apply_native_terminal_turn(
    c: &Connection,
    write: NativeTerminalTurnWrite<'_>,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE turns SET state = ?1, status = COALESCE(?2, status),
                              outcome = COALESCE(?3, outcome),
                              native_status = COALESCE(?4, native_status),
                              final_text = COALESCE(?5, final_text), completed_at = ?6,
                              usage = COALESCE(?7, usage),
                              preceded_by = COALESCE(?8, preceded_by),
                              native_error_message = COALESCE(?9, native_error_message),
                              effective_model = COALESCE(?10, effective_model),
                              native_followup_pending = ?11
             WHERE agent = ?12 AND generation = ?13 AND turn_id = ?14",
        params![
            turn_state_name(write.state),
            write.status,
            write.outcome,
            write.native_status,
            write.final_text,
            write.completed_at,
            write.usage,
            write.preceded_by,
            write.native_error_message,
            write.effective_model,
            write.native_followup_pending,
            write.agent,
            write.generation,
            write.turn_id,
        ],
    )
}

struct ObserverTurnFactWrite<'a> {
    state: TurnState,
    status: Option<&'a str>,
    outcome: Option<&'a str>,
    native_status: Option<&'a str>,
    final_text: Option<&'a str>,
    started_at: Option<i64>,
    completed_at: Option<i64>,
    usage: Option<&'a str>,
    message_increment: i64,
    agent: i64,
    generation: i64,
    turn_id: &'a str,
}

fn update_observer_turn_fact(
    c: &Connection,
    write: ObserverTurnFactWrite<'_>,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE turns SET state = ?1, status = ?2, outcome = COALESCE(?3, outcome),
                              native_status = COALESCE(?4, native_status),
                              final_text = ?5, started_at = ?6, completed_at = ?7,
                              usage = COALESCE(?8, usage), messages = messages + ?9
             WHERE agent = ?10 AND generation = ?11 AND turn_id = ?12",
        params![
            turn_state_name(write.state),
            write.status,
            write.outcome,
            write.native_status,
            write.final_text,
            write.started_at,
            write.completed_at,
            write.usage,
            write.message_increment,
            write.agent,
            write.generation,
            write.turn_id,
        ],
    )
}

fn load_source_state(
    connection: &Connection,
    agent: i64,
    generation: i64,
    source: &str,
) -> Result<Option<SourceStateRecord>> {
    connection
        .prepare_cached("SELECT cursor, last_store_seq, last_batch_id, last_batch_digest,
                    last_batch_first_seq, last_batch_last_seq, state, health,
                    gap_id, gap_digest, gap_from, gap_to, gap_seq, last_handoff_digest, last_handoff,
                    last_batch_dropped
             FROM source_state WHERE agent = ?1 AND generation = ?2 AND source = ?3").map_err(sql_error!())?.query_row(params![agent, generation, source],
            |row| {
                Ok(SourceStateRecord {
                    cursor: row.get(0)?,
                    last_store_seq: row.get(1)?,
                    last_batch_id: row.get(2)?,
                    last_batch_digest: row.get(3)?,
                    last_batch_first_seq: row.get(4)?,
                    last_batch_last_seq: row.get(5)?,
                    state: row.get(6)?,
                    health: row.get(7)?,
                    gap_id: row.get(8)?,
                    gap_digest: row.get(9)?,
                    gap_from: row.get(10)?,
                    gap_to: row.get(11)?,
                    gap_seq: row.get(12)?,
                    last_handoff_digest: row.get(13)?,
                    last_handoff: row.get(14)?,
                    last_batch_dropped: row.get(15)?,
                })
            },
        )
        .optional()
        .map_err(sql_error!())
}

fn delete_agent_tree_source_owners_tx(tx: &Transaction<'_>) -> rusqlite::Result<usize> {
    tx.execute(
        "DELETE FROM source_owners WHERE agent IN (SELECT id FROM deleted_agents)",
        [],
    )
}

struct ManifestSourceOwner<'a> {
    agent: i64,
    generation: i64,
    family: &'a str,
    mechanism: &'a str,
}

fn insert_manifest_source_owner_tx(
    tx: &Transaction<'_>,
    owner: ManifestSourceOwner<'_>,
) -> rusqlite::Result<usize> {
    tx.execute(
        "INSERT INTO source_owners(agent, generation, family, source, mechanism)
                 VALUES (?1, ?2, ?3, ?4, ?5)",
        params![
            owner.agent,
            owner.generation,
            owner.family,
            INITIAL_SOURCE,
            owner.mechanism,
        ],
    )
}

struct SourceOwnerTransfer<'a> {
    agent: i64,
    generation: i64,
    family: &'a str,
    predecessor: &'a str,
    successor: &'a str,
    mechanism: &'a str,
}

fn transfer_source_owner_tx(
    tx: &Transaction<'_>,
    transfer: SourceOwnerTransfer<'_>,
) -> rusqlite::Result<usize> {
    tx.execute(
        "UPDATE source_owners SET source = ?1, mechanism = ?2
                 WHERE agent = ?3 AND generation = ?4 AND family = ?5 AND source = ?6",
        params![
            transfer.successor,
            transfer.mechanism,
            transfer.agent,
            transfer.generation,
            transfer.family,
            transfer.predecessor,
        ],
    )
}

fn install_initial_source_plan(
    tx: &Transaction<'_>,
    agent: i64,
    generation: i64,
    now: i64,
) -> Result<()> {
    // The initial install is an empty open stream source. The validated
    // manifest plan is installed by `install_plugin_sources` after PluginHost
    // manifest validation and before `agent.start`, so launch/resume dispatch
    // must not choose families per harness here.
    db!(source_state::open_source(
        tx,
        agent,
        generation,
        INITIAL_SOURCE,
        now
    ));
    Ok(())
}

fn install_stream_source_plan(
    tx: &Transaction<'_>,
    agent: i64,
    generation: i64,
    families: &[&str],
    now: i64,
) -> Result<()> {
    for family in families {
        db!(tx.execute(
            "INSERT INTO source_owners(agent, generation, family, source, mechanism)
             VALUES (?1, ?2, ?3, ?4, 'stream')",
            params![agent, generation, family, INITIAL_SOURCE],
        ));
    }
    db!(source_state::open_source(
        tx,
        agent,
        generation,
        INITIAL_SOURCE,
        now
    ));
    Ok(())
}

/// Resolve the Store-owned source family for a normalized native event kind.
pub fn family_for_kind(kind: &str) -> Result<&'static str> {
    match kind {
        "session.ready"
        | "session.ended"
        | "session.usage"
        | "session.context.compacted"
        | eliot_core::UNCLASSIFIED_NATIVE_EVENT
        | eliot_core::NATIVE_WARNING_EVENT
        | "quota.observed" => Ok("session"),
        "turn.started"
        | "turn.completed"
        | "turn.usage"
        | "turn.unknown"
        | "turn.input_bound"
        | "turn.model_observed"
        | "turn.notice" => Ok("turn"),
        "message.completed" => Ok("message"),
        "tool.started"
        | "tool.completed"
        | "tool.background_ended"
        | "tool.file.edited"
        | "hook.before_tool"
        | "hook.after_tool" => Ok("tool"),
        "hook.before_model" => Ok("turn"),
        "request.opened" | "request.resolved" | "request.closed" => Ok("request"),
        other => Err(Error::new(
            ErrorCode::Unsupported,
            format!("L1 Store does not persist native event {other}"),
        )),
    }
}

fn send_gate_open(connection: &Connection, agent_num: i64, generation: i64) -> Result<bool> {
    let Some(agent) = load_agent_by_num(connection, agent_num)? else {
        return Err(Error::new(
            ErrorCode::NotFound,
            "send target Agent was not found",
        ));
    };
    if agent.generation != generation
        || agent.state != AgentState::Idle
        || agent.active_turn.is_some()
        || (core::api::HarnessCapabilities::of(&agent.harness).stream_failure_closes_input
            && source_batches::stream_input_refusal(connection, agent_num, generation)?.is_some())
    {
        return Ok(false);
    }
    send_outcome_gate_open(connection, agent_num, generation)
}

/// Only an adapter that can prove a native input binding may accept a new
/// SEND into an open commandless turn. Other sends wait on the idle gate.
fn send_input_gate_open(connection: &Connection, agent_num: i64, generation: i64) -> Result<bool> {
    if send_gate_open(connection, agent_num, generation)? {
        return Ok(true);
    }
    let Some(agent) = load_agent_by_num(connection, agent_num)? else {
        return Err(Error::new(
            ErrorCode::NotFound,
            "send target Agent was not found",
        ));
    };
    if !core::api::HarnessCapabilities::of(&agent.harness).accepts_send_during_native_turn {
        return Ok(false);
    }
    let Some(turn_id) = agent
        .active_turn
        .as_deref()
        .filter(|_| agent.generation == generation && agent.state == AgentState::Busy)
    else {
        return Ok(false);
    };
    if !is_unbound_native_turn(connection, agent_num, generation, turn_id)? {
        return Ok(false);
    }
    send_outcome_gate_open_except(connection, agent_num, generation, Some(turn_id))
}

/// A running turn the harness started by itself that has no bound send.
fn is_unbound_native_turn(
    connection: &Connection,
    agent_num: i64,
    generation: i64,
    turn_id: &str,
) -> Result<bool> {
    connection
        .query_row(
            "SELECT EXISTS(
                 SELECT 1 FROM turns
                 WHERE agent = ?1 AND generation = ?2 AND turn_id = ?3 AND state = 'running'
                   AND native_trigger IS NOT NULL AND start_command_id IS NULL
                   AND native_wake_cancel_reason IS NULL
             )",
            params![agent_num, generation, turn_id],
            |row| row.get(0),
        )
        .map_err(sql_error!())
}

/// The durable part of the SEND gate also applies after a generation stops.
fn send_outcome_gate_open(
    connection: &Connection,
    agent_num: i64,
    generation: i64,
) -> Result<bool> {
    send_outcome_gate_open_except(connection, agent_num, generation, None)
}

fn send_outcome_gate_open_except(
    connection: &Connection,
    agent_num: i64,
    generation: i64,
    open_native_turn: Option<&str>,
) -> Result<bool> {
    let mut statement = connection
        .prepare_cached(SEND_OUTCOME_GATE_SQL)
        .map_err(sql_error!())?;
    statement
        .exists(params![agent_num, generation, open_native_turn])
        .map(|blocked| !blocked)
        .map_err(sql_error!())
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SendOutcomeGateBlocker {
    pub kind: String,
    pub id: String,
    pub verb: Option<String>,
    pub state: String,
}

const SEND_OUTCOME_GATE_SQL: &str = "SELECT 'turn', turn_id, NULL, state
     FROM turns
     WHERE agent = ?1 AND generation = ?2 AND state IN ('running', 'unknown')
       AND turn_id IS NOT ?3
     UNION ALL
     SELECT 'command', id, verb, state
     FROM commands
     WHERE target = ?1 AND generation = ?2
       AND state IN ('dispatched', 'unknown')
       AND (verb IN ('stop','compact') OR (verb = 'send' AND turn_id IS NULL))
     UNION ALL
     SELECT 'session', command_id, NULL, 'broken'
     FROM broken_native_sessions WHERE agent = ?1 AND generation = ?2";

/// Return the exact retained rows that close the durable SEND outcome gate.
/// `send_outcome_gate_open_except` uses this same projection as its predicate.
fn send_outcome_gate_blockers(
    connection: &Connection,
    agent_num: i64,
    generation: i64,
    open_native_turn: Option<&str>,
) -> Result<Vec<SendOutcomeGateBlocker>> {
    let mut statement = connection
        .prepare_cached(SEND_OUTCOME_GATE_SQL)
        .map_err(sql_error!())?;
    let rows = statement
        .query_map(params![agent_num, generation, open_native_turn], |row| {
            Ok(SendOutcomeGateBlocker {
                kind: row.get(0)?,
                id: row.get(1)?,
                verb: row.get(2)?,
                state: row.get(3)?,
            })
        })
        .map_err(sql_error!())?;
    rows.collect::<rusqlite::Result<Vec<_>>>()
        .map_err(sql_error!())
}

/// Identify gate blockers for one queued SEND using the same native-turn
/// exception as send_input_gate_open.
pub(crate) fn queued_send_gate_blockers(
    connection: &Connection,
    command_id: &str,
) -> Result<Vec<SendOutcomeGateBlocker>> {
    let command: Option<(i64, i64)> = connection
        .query_row(
            "SELECT target, generation FROM commands
             WHERE id = ?1 AND verb = 'send' AND state IN ('accepted','queued')
               AND target IS NOT NULL AND generation IS NOT NULL",
            [command_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()
        .map_err(sql_error!())?;
    let Some((agent_num, generation)) = command else {
        return Ok(Vec::new());
    };
    let agent = load_agent_by_num(connection, agent_num)?;
    let open_native_turn = match agent {
        Some(agent)
            if agent.generation == generation
                && agent.state == AgentState::Busy
                && core::api::HarnessCapabilities::of(&agent.harness)
                    .accepts_send_during_native_turn =>
        {
            match agent.active_turn.as_deref() {
                Some(turn_id)
                    if is_unbound_native_turn(connection, agent_num, generation, turn_id)? =>
                {
                    Some(turn_id.to_owned())
                }
                _ => None,
            }
        }
        _ => None,
    };
    send_outcome_gate_blockers(
        connection,
        agent_num,
        generation,
        open_native_turn.as_deref(),
    )
}

fn earliest_pending_send(
    connection: &Connection,
    agent_num: i64,
    generation: i64,
) -> Result<Option<String>> {
    connection
        .query_row(
            "SELECT id FROM commands
             WHERE target = ?1 AND generation = ?2 AND verb = 'send'
               AND state IN ('accepted', 'queued')
             ORDER BY created_at, rowid LIMIT 1",
            params![agent_num, generation],
            |row| row.get(0),
        )
        .optional()
        .map_err(sql_error!())
}

/// Admission order of one command as `(created_at, rowid)`: the shared
/// settings-lane order for sends and configures. An earlier-admitted command
/// passes a later one, and a later command waits for an earlier one.
fn command_admission_key(connection: &Connection, id: &str) -> Result<(i64, i64)> {
    connection
        .query_row(
            "SELECT created_at, rowid FROM commands WHERE id = ?1",
            [id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()
        .map_err(sql_error!())?
        .ok_or_else(|| Error::new(ErrorCode::Internal, "queued command disappeared"))
}

/// Earliest not-yet-terminal `configure` for one Agent generation, with its
/// admission key. A dispatched or unknown configure holds the settings
/// lane, but only for later-admitted sends: an earlier send still dispatches
/// first so it never runs under newer configuration.
fn earliest_pending_configure_key(
    connection: &Connection,
    agent_num: i64,
    generation: i64,
) -> Result<Option<(String, i64, i64)>> {
    connection
        .query_row(
            "SELECT id, created_at, rowid FROM commands
             WHERE target = ?1 AND generation = ?2 AND verb = 'configure'
               AND state IN ('accepted', 'queued', 'dispatched', 'unknown')
             ORDER BY created_at, rowid LIMIT 1",
            params![agent_num, generation],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()
        .map_err(sql_error!())
}

/// Earliest send input that has not frozen its revision or association yet
/// (accepted, queued, or dispatched/unknown with no turn), with its
/// admission key. An earlier one holds the settings lane for a later
/// `configure` until it dispatches or its turn association lands.
fn earliest_unresolved_send_key(
    connection: &Connection,
    agent_num: i64,
    generation: i64,
) -> Result<Option<(String, i64, i64)>> {
    connection
        .query_row(
            "SELECT id, created_at, rowid FROM commands
             WHERE target = ?1 AND generation = ?2 AND verb = 'send'
               AND (state IN ('accepted', 'queued')
                    OR (state IN ('dispatched', 'unknown') AND turn_id IS NULL))
             ORDER BY created_at, rowid LIMIT 1",
            params![agent_num, generation],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()
        .map_err(sql_error!())
}

/// Current-generation `send` input awaiting `turn.started` (accepted,
/// queued, dispatched or unknown, no turn). Shared send-lane proof for
/// the notice claim and admission gates.
fn has_pending_send_input(
    connection: &Connection,
    agent_num: i64,
    generation: i64,
) -> Result<bool> {
    connection
        .query_row(
            "SELECT EXISTS(
                 SELECT 1 FROM commands
                 WHERE target = ?1 AND generation = ?2 AND verb = 'send'
                   AND state IN ('accepted', 'queued', 'dispatched', 'unknown')
                   AND turn_id IS NULL
             )",
            params![agent_num, generation],
            |row| row.get(0),
        )
        .map_err(sql_error!())
}

/// Unknown command or turn fencing notice presentation; shared by the
/// notice claim gate and mail admission revalidation.
fn agent_has_active_stop_tx(
    connection: &Connection,
    agent_num: i64,
    generation: i64,
) -> Result<bool> {
    connection
        .query_row(
            "SELECT EXISTS(
                 SELECT 1 FROM commands INDEXED BY commands_target
                 WHERE target = ?1 AND generation = ?2 AND verb = 'stop'
                   AND state IN ('accepted', 'queued', 'dispatched', 'applied', 'unknown')
             )",
            params![agent_num, generation],
            |row| row.get(0),
        )
        .map_err(sql_error!())
}

fn has_unknown_gate(connection: &Connection, agent_num: i64) -> Result<bool> {
    let unknown_command: bool = connection
        .query_row(
            "SELECT EXISTS(
                 SELECT 1 FROM commands WHERE target = ?1 AND state = 'unknown'
             )",
            params![agent_num],
            |row| row.get(0),
        )
        .map_err(sql_error!())?;
    if unknown_command {
        return Ok(true);
    }
    connection
        .query_row(
            "SELECT EXISTS(
                 SELECT 1 FROM turns WHERE agent = ?1 AND state = ?2
             )",
            params![agent_num, turn_state_name(TurnState::Unknown)],
            |row| row.get(0),
        )
        .map_err(sql_error!())
}

fn decode_pending_request(
    id: String,
    turn_id: String,
    kind: String,
    details: String,
) -> Result<PendingRequest> {
    Ok(PendingRequest {
        id,
        turn_id,
        kind,
        details: decode_json(&details)?,
    })
}

fn stale_generation_requests(tx: &Transaction<'_>, agent: i64, generation: i64) -> Result<()> {
    db!(native_events::stale_generation_requests_tx(
        tx,
        native_events::PendingRequestGeneration { agent, generation },
    ));
    Ok(())
}

fn load_pending_request(
    connection: &Connection,
    agent: i64,
    generation: i64,
    request_id: &str,
) -> Result<Option<(PendingRequest, String)>> {
    let row = connection
        .query_row(
            "SELECT turn_id, kind, details, state FROM pending_requests
             WHERE agent = ?1 AND generation = ?2 AND request_id = ?3",
            params![agent, generation, request_id],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                ))
            },
        )
        .optional()
        .map_err(sql_error!())?;
    row.map(|(turn_id, kind, details, state)| {
        Ok((
            decode_pending_request(request_id.to_owned(), turn_id, kind, details)?,
            state,
        ))
    })
    .transpose()
}

fn capture_single_pending_request(
    connection: &Connection,
    agent: i64,
    generation: i64,
) -> Result<PendingRequest> {
    let mut statement = connection
        .prepare(
            "SELECT request_id, turn_id, kind, details FROM pending_requests
             WHERE agent = ?1 AND generation = ?2 AND state = 'pending'
             ORDER BY request_id LIMIT 2",
        )
        .map_err(sql_error!())?;
    let rows = statement
        .query_map(params![agent, generation], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, String>(3)?,
            ))
        })
        .map_err(sql_error!())?;
    let mut pending = Vec::with_capacity(2);
    for row in rows {
        pending.push(row.map_err(sql_error!())?);
    }
    match pending.len() {
        0 => Err(Error::new(
            ErrorCode::NotFound,
            "Agent has no pending native request",
        )),
        1 => {
            let (id, turn_id, kind, details) = pending.pop().ok_or_else(|| {
                Error::new(ErrorCode::Internal, "captured pending request disappeared")
            })?;
            decode_pending_request(id, turn_id, kind, details)
        }
        _ => Err(Error::new(
            ErrorCode::Invalid,
            "request_id is required when multiple native requests are pending",
        )),
    }
}

fn validate_resume_ready_subject_tx(
    tx: &Transaction<'_>,
    projection: &Agent,
    agent_num: i64,
    generation: i64,
    native_event: &NativeEvent,
) -> Result<()> {
    if native_event.kind != "session.ready" {
        return Ok(());
    }
    let (count, command_id): (i64, Option<String>) = tx
        .query_row(
            "SELECT COUNT(*), MIN(id) FROM commands
             WHERE target = ?1 AND generation = ?2 AND verb = 'resume'
               AND state IN ('dispatched','unknown','applied')",
            params![agent_num, generation],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .map_err(sql_error!())?;
    if count == 0 {
        return Ok(());
    }
    if count != 1 {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "resumed generation has multiple retained start commands",
        ));
    }
    let command_id = command_id.ok_or_else(|| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "resumed generation has no retained start command id",
        )
    })?;
    let command = load_command_record(tx, &command_id)?
        .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "resume command row is missing"))?;
    let old_generation = command
        .command
        .expected_generation
        .or_else(|| {
            command
                .command
                .generation
                .and_then(|value| value.checked_sub(1))
        })
        .ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "resume command has no old generation",
            )
        })?;
    let command_id_matches = match native_event.data.get("command_id") {
        None | Some(Value::Null) => true,
        Some(Value::String(reported)) => reported == &command_id,
        Some(_) => false,
    };
    if command.target != Some(agent_num)
        || command.command.verb != "resume"
        || command.command.generation != Some(generation)
        || old_generation.checked_add(1) != Some(generation)
        || !command_id_matches
    {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "session readiness does not match the exact resumed generation",
        ));
    }
    if command
        .command
        .outcome
        .as_ref()
        .and_then(|outcome| outcome.get("restart_fresh_native"))
        .and_then(Value::as_bool)
        == Some(true)
    {
        if !result_page::is_restart_resume_intent_tx(tx, &command_id)?
            || projection.native_scope.is_some()
            || projection.native_ref.is_some()
            || ["native_scope", "native_ref"].into_iter().any(|field| {
                native_event
                    .data
                    .get(field)
                    .and_then(Value::as_str)
                    .is_none_or(|value| value.trim().is_empty())
            })
        {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "fresh restart readiness requires a new native subject",
            ));
        }
        return Ok(());
    }
    let retained_scope = projection
        .native_scope
        .as_deref()
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "resume lost its retained native scope",
            )
        })?;
    let retained_ref = projection
        .native_ref
        .as_deref()
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "resume lost its retained native reference",
            )
        })?;
    if native_event
        .data
        .get("native_scope")
        .and_then(Value::as_str)
        != Some(retained_scope)
        || native_event.data.get("native_ref").and_then(Value::as_str) != Some(retained_ref)
    {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "resumed session readiness changed its retained native subject",
        ));
    }
    Ok(())
}

fn command_cause_for_turn_tx(
    tx: &Transaction<'_>,
    agent_num: i64,
    generation: i64,
    turn_id: &str,
) -> Result<Option<core::EventCause>> {
    if load_turn(tx, agent_num, generation, turn_id)?.is_none() {
        return Ok(None);
    }
    let Some(command_id) = command_id_for_turn_tx(tx, agent_num, generation, turn_id)? else {
        return Ok(None);
    };
    command_cause_tx(tx, &command_id)
}

fn command_id_for_turn_tx(
    tx: &Transaction<'_>,
    agent_num: i64,
    generation: i64,
    turn_id: &str,
) -> Result<Option<String>> {
    let mut statement = tx
        .prepare(
            "SELECT id FROM commands
             WHERE target = ?1 AND generation = ?2 AND turn_id = ?3
               AND verb = 'send' AND state = 'applied'
             ORDER BY id LIMIT 2",
        )
        .map_err(sql_error!())?;
    let rows = statement
        .query_map(params![agent_num, generation, turn_id], |row| {
            row.get::<_, String>(0)
        })
        .map_err(sql_error!())?;
    let mut ids = Vec::with_capacity(2);
    for row in rows {
        ids.push(row.map_err(sql_error!())?);
    }
    match ids.as_slice() {
        [command_id] => Ok(Some(command_id.clone())),
        _ => Ok(None),
    }
}

fn contains_secret_marker(value: &Value) -> bool {
    match value {
        Value::Object(object) => object.iter().any(|(key, child)| {
            (matches!(key.as_str(), "is_secret" | "isSecret") && child.as_bool() == Some(true))
                || contains_secret_marker(child)
        }),
        Value::Array(items) => items.iter().any(contains_secret_marker),
        _ => false,
    }
}

fn update_agent_projection(tx: &Transaction<'_>, agent: &Agent) -> Result<()> {
    observer::require_controlled(agent)?;
    let agent_num = parse_agent_id(&agent.id)?;
    let effective = agent.effective.as_ref().map(encode_json).transpose()?;
    let pending = encode_json(&agent.pending)?;
    if agent.pending.len() > MAX_PAGE_ENTRIES || pending.len() > MAX_PAGE_BYTES {
        return Err(Error::new(
            ErrorCode::FrameTooLarge,
            "Agent pending request projection exceeds its bound",
        ));
    }
    let changed = tx
        .execute(
            "UPDATE agents SET generation = ?1, state = ?2, active_turn = ?3,
                               native_scope = ?4, native_ref = ?5, effective = ?6,
                               pending = ?7, updated_at = ?8,
                               token = CASE WHEN ?9 THEN NULL ELSE token END
             WHERE id = ?10",
            params![
                agent.generation,
                agent_state_name(agent.state),
                agent.active_turn,
                agent.native_scope,
                agent.native_ref,
                effective,
                pending,
                agent.updated_at,
                agent.is_terminal(),
                agent_num,
            ],
        )
        .map_err(sql_error!())?;
    if changed != 1 {
        return Err(Error::new(
            ErrorCode::NotFound,
            format!("Agent {} was not found", agent.id),
        ));
    }
    Ok(())
}

fn cancel_pending_command_tx(
    tx: &Transaction<'_>,
    agent: i64,
    generation: i64,
    command_id: &str,
    reason: &str,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<()> {
    let outcome = json!({"reason": reason});
    update_command_state(
        tx,
        command_id,
        CommandState::Cancelled,
        Some(&outcome),
        None,
        now,
    )?;
    events.push(insert_daemon_command_event(
        tx,
        now,
        "command.cancelled",
        Some(agent),
        Some(generation),
        command_id,
        json!({"command_id": command_id, "reason": reason}),
    )?);
    Ok(())
}

fn fail_unstarted_launch_tx(
    tx: &Transaction<'_>,
    agent_num: i64,
    command_id: &str,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<()> {
    let command = load_command_record(tx, command_id)?
        .ok_or_else(|| Error::new(ErrorCode::NotFound, "initial launch command was not found"))?;
    if command.target != Some(agent_num)
        || command.command.verb != "launch"
        || command.command.generation != Some(0)
        || !matches!(
            command.state,
            CommandState::Rejected | CommandState::Failed | CommandState::Cancelled
        )
    {
        return Err(Error::new(
            ErrorCode::StaleGeneration,
            "initial launch no longer has its exact pre-dispatch binding",
        ));
    }
    let agent = load_agent_by_num(tx, agent_num)?
        .ok_or_else(|| Error::new(ErrorCode::NotFound, "initial launch Agent was not found"))?;
    if agent.generation != 0 || agent.state != AgentState::Created {
        return Err(Error::new(
            ErrorCode::StaleGeneration,
            "initial launch Agent changed before its pre-dispatch failure was committed",
        ));
    }

    cancel_unstarted_launch_input(tx, command_id, agent_num, now, events)?;
    let changed = tx
        .execute(
            "UPDATE agents SET state = 'failed', active_turn = NULL, pending = '[]',
                               token = NULL, updated_at = ?1
             WHERE id = ?2 AND generation = 0 AND state = 'created'",
            params![now, agent_num],
        )
        .map_err(sql_error!())?;
    if changed != 1 {
        return Err(Error::new(
            ErrorCode::StaleGeneration,
            "initial launch Agent changed before failure settlement",
        ));
    }
    events.push(insert_daemon_event_for_command(
        tx,
        command_id,
        DaemonEventInput::new(
            now,
            "agent.failed",
            "agent",
            Some(agent_num),
            Some(0),
            json!({
                "agent_id": agent.id,
                "command_id": command_id,
                "reason": "launch_not_dispatched"
            }),
        ),
    )?);
    Ok(())
}

fn cancel_unstarted_launch_input(
    tx: &Transaction<'_>,
    command_id: &str,
    agent_num: i64,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<()> {
    let Some(linked) = load_linked_command(tx, command_id)? else {
        return Ok(());
    };
    let linked = load_command_record(tx, &linked.id)?.ok_or_else(|| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "linked launch input disappeared",
        )
    })?;
    if linked.target != Some(agent_num) {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "linked launch input no longer matches its exact parent",
        ));
    }
    if !matches!(linked.state, CommandState::Accepted | CommandState::Queued) {
        return Ok(());
    }
    let outcome = json!({"reason": "launch_not_dispatched", "native_dispatched": false});
    update_command_state(
        tx,
        &linked.command.id,
        CommandState::Cancelled,
        Some(&outcome),
        None,
        now,
    )?;
    events.push(insert_daemon_command_event(
        tx,
        now,
        "command.cancelled",
        Some(agent_num),
        linked.command.generation,
        &linked.command.id,
        json!({"command_id": linked.command.id, "outcome": outcome}),
    )?);
    Ok(())
}

fn command_ids_in_state(
    connection: &Connection,
    agent: i64,
    generation: i64,
    state: &str,
) -> Result<Vec<String>> {
    let mut statement = connection
        .prepare(
            "SELECT id FROM commands
             WHERE target = ?1 AND generation = ?2 AND state = ?3
             ORDER BY created_at, rowid",
        )
        .map_err(sql_error!())?;
    let rows = statement
        .query_map(params![agent, generation, state], |row| row.get(0))
        .map_err(sql_error!())?;
    let mut ids = Vec::new();
    for row in rows {
        ids.push(row.map_err(sql_error!())?);
    }
    Ok(ids)
}

fn pending_command_ids(
    connection: &Connection,
    agent: i64,
    generation: i64,
) -> Result<Vec<String>> {
    let mut statement = connection
        .prepare(
            "SELECT id FROM commands
             WHERE target = ?1 AND generation = ?2 AND state IN ('accepted', 'queued')
             ORDER BY created_at, rowid",
        )
        .map_err(sql_error!())?;
    let rows = statement
        .query_map(params![agent, generation], |row| row.get(0))
        .map_err(sql_error!())?;
    let mut ids = Vec::new();
    for row in rows {
        ids.push(row.map_err(sql_error!())?);
    }
    Ok(ids)
}

fn terminalize_generation_commands(
    tx: &Transaction<'_>,
    agent: i64,
    generation: i64,
    now: i64,
    reason: &str,
    preserve_dispatched_stop: bool,
) -> Result<Vec<native_events::PendingCommandEvent>> {
    let mut statement = tx
        .prepare(
            "SELECT id, verb, outcome FROM commands
             WHERE target = ?1 AND generation = ?2 AND state = 'dispatched'
             ORDER BY created_at, rowid",
        )
        .map_err(sql_error!())?;
    let rows = statement
        .query_map(params![agent, generation], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, Option<String>>(2)?,
            ))
        })
        .map_err(sql_error!())?;
    let mut dispatched = Vec::new();
    for row in rows {
        dispatched.push(row.map_err(sql_error!())?);
    }
    drop(statement);
    for (id, verb, encoded_outcome) in dispatched {
        // A committed session.ended boundary proves the session stopped, but it
        // does not bind that end to an in-flight stop RPC. Keep a dispatched
        // stop pending for its exact agent.stop reply. Generic loss/restart
        // paths do not set this flag and continue to settle dispatched stops
        // as unknown.
        if preserve_dispatched_stop && verb == "stop" {
            continue;
        }
        let previous = encoded_outcome.as_deref().map(decode_json).transpose()?;
        let outcome = context::unknown_claim_outcome(previous.as_ref(), reason);
        update_command_state(tx, &id, CommandState::Unknown, Some(&outcome), None, now)?;
    }
    let mut context_events = Vec::new();
    let safe_point_steers =
        load_agent_by_num(tx, agent)?.is_some_and(|agent| agent.steers_at_turn_safe_point());
    for id in pending_command_ids(tx, agent, generation)? {
        if handoff::held_successor_tx(tx, &id)? {
            continue;
        }
        // A restart preparation owns parked input across the session end:
        // sealing then adoption promotes it, while cancellation and recovery
        // settle it. Cancelling here would lose an update-parked SEND.
        if restart_queue::is_parked(tx, &id)? {
            continue;
        }
        let mut outcome = json!({"reason": reason});
        let record = load_command_record(tx, &id)?;
        if let Some(record) = record.filter(|record| {
            record.command.verb == "inject" || (safe_point_steers && record.command.verb == "steer")
        }) {
            if record.command.verb == "inject" {
                outcome["delivery"] = json!("cancelled");
                if record
                    .command
                    .outcome
                    .is_some_and(|value| value["delivery"] == "moved")
                {
                    outcome["moved"] = json!(true);
                }
            }
            context_events.push(native_events::PendingCommandEvent {
                command_id: id.clone(),
                state: CommandState::Cancelled,
                data: json!({"command_id": id, "state": "cancelled", "outcome": outcome}),
            });
        }
        update_command_state(tx, &id, CommandState::Cancelled, Some(&outcome), None, now)?;
    }
    Ok(context_events)
}

fn require_nonempty(value: &str, field: &str) -> Result<()> {
    if value.trim().is_empty() {
        return Err(Error::new(
            ErrorCode::Invalid,
            format!("{field} must not be empty"),
        ));
    }
    Ok(())
}

fn required_string(value: &Value, field: &str) -> Result<String> {
    value
        .get(field)
        .and_then(Value::as_str)
        .filter(|text| !text.trim().is_empty())
        .map(ToOwned::to_owned)
        .ok_or_else(|| {
            Error::new(
                ErrorCode::Invalid,
                format!("{field} must be a non-empty string"),
            )
        })
}

fn check_input(text: &str) -> Result<()> {
    if text.len() > MAX_TEXT_BYTES {
        return Err(Error::new(
            ErrorCode::FrameTooLarge,
            "inline input exceeds 512 KiB",
        ));
    }
    Ok(())
}

fn check_rpc_frame(method: &str, params: &impl serde::Serialize) -> Result<()> {
    let frame = json!({
        "jsonrpc": "2.0",
        "id": "preflight",
        "method": method,
        "params": params,
    });
    if encode_json(&frame)?.len() > MAX_FRAME_BYTES {
        return Err(Error::new(
            ErrorCode::FrameTooLarge,
            "encoded plugin request exceeds 1 MiB",
        ));
    }
    Ok(())
}

fn validate_limit(limit: usize) -> Result<()> {
    if !(1..=MAX_PAGE_ENTRIES).contains(&limit) {
        return Err(Error::new(
            ErrorCode::Invalid,
            "page limit must be between 1 and 1,000",
        ));
    }
    Ok(())
}

/// Latest retained `agent.lost` sequence for one Agent generation number.
fn latest_lost_seq(
    connection: &Connection,
    agent_num: i64,
    generation: i64,
) -> Result<Option<i64>> {
    connection
        .query_row(
            "SELECT seq FROM events INDEXED BY events_agent_lost
             WHERE kind = 'agent.lost' AND agent = ?1 AND generation = ?2
             ORDER BY seq DESC LIMIT 1",
            params![agent_num, generation],
            |row| row.get(0),
        )
        .optional()
        .map_err(sql_error!())
}

fn enforce_page_bytes<T: serde::Serialize>(items: &mut Vec<T>) -> Result<()> {
    if items.is_empty() {
        return Ok(());
    }
    // Linear sizing: serialize each candidate entry once (escaped JSON bytes)
    // and account for the enclosing brackets plus one comma per gap, matching
    // exactly how `serde_json` encodes `Vec<T>` (`[` entries `,` `]`).
    // The result is the longest fitting prefix, identical to reserializing
    // each shrinking prefix but without the quadratic work under the Store
    // mutex. `MAX_PAGE_BYTES` (900 KiB) leaves headroom for the 1 MiB
    // response frame envelope.
    let mut total = 2_usize;
    let mut keep = 0_usize;
    for (index, item) in items.iter().enumerate() {
        let len = encode_json(item)?.len();
        let next = total
            .saturating_add(len)
            .saturating_add(if index == 0 { 0 } else { 1 });
        if next > MAX_PAGE_BYTES {
            break;
        }
        total = next;
        keep = index + 1;
    }
    if keep == 0 {
        items.clear();
        return Err(Error::new(
            ErrorCode::FrameTooLarge,
            "one page entry exceeds the 900 KiB response bound",
        ));
    }
    items.truncate(keep);
    Ok(())
}

fn encode_json(value: &impl serde::Serialize) -> Result<String> {
    serde_json::to_string(value).map_err(|error| Error::new(ErrorCode::Invalid, error.to_string()))
}

fn decode_json(value: &str) -> Result<Value> {
    decode_typed_json(value)
}

fn decode_typed_json<T: DeserializeOwned>(value: &str) -> Result<T> {
    serde_json::from_str(value).map_err(|error| Error::new(ErrorCode::Internal, error.to_string()))
}

fn decode_pending_requests(value: &str) -> Result<Vec<PendingRequest>> {
    serde_json::from_str(value).map_err(|error| {
        Error::new(
            ErrorCode::Internal,
            format!("invalid stored pending requests: {error}"),
        )
    })
}

fn parse_enum<T: DeserializeOwned>(value: &str, what: &str) -> Result<T> {
    serde_json::from_value(Value::String(value.to_owned())).map_err(|error| {
        Error::new(
            ErrorCode::Internal,
            format!("invalid stored {what}: {error}"),
        )
    })
}

fn format_agent_id(id: i64) -> String {
    format!("a{id}")
}

fn validate_ulid(id: &str) -> Result<Ulid> {
    Ulid::from_string(id).map_err(|_| Error::invalid_mutation_id())
}

/// ULID timestamp of `id` in commit-clock milliseconds, or `None` when the
/// id is not a ULID. Shared by the admission `id_expired` check and the
/// `command.children` pruned-history classification so both read one clock.
fn ulid_timestamp_ms(id: &str) -> Option<i64> {
    let parsed = Ulid::from_string(id).ok()?;
    Some(i64::try_from(parsed.timestamp_ms()).unwrap_or(i64::MAX))
}

fn validate_id_age(id: &str, now: i64) -> Result<()> {
    validate_ulid(id)?;
    // `validate_ulid` just accepted this id, so the timestamp parse cannot fail.
    let created_at = ulid_timestamp_ms(id).unwrap_or(i64::MAX);
    if now.saturating_sub(created_at) > RETRY_WINDOW_MS {
        return Err(Error::new(
            ErrorCode::IdExpired,
            "mutation id is older than the 24-hour retry window",
        )
        .with_field(
            "params.id",
            "ULID minted within the last 24 hours; the window has passed, so mint a fresh ULID for a new write (retries reuse the id returned by the first write)",
        ));
    }
    // A ULID further ahead than the allowed generator-clock skew is a client
    // clock error, not a retry: refusing it at admission keeps every retained
    // id skew-bounded, so the retention floors can promise `id_expired` (and
    // mail `history_gap`) after pruning instead of a re-admitted-as-new id.
    if created_at.saturating_sub(now) > RETRY_CLOCK_SKEW_MS {
        return Err(Error::new(
            ErrorCode::Invalid,
            "mutation id is more than the allowed clock skew in the future",
        )
        .with_field(
            "params.id",
            "ULID with a timestamp within 5 minutes of the daemon clock; check the caller clock and mint a fresh ULID",
        ));
    }
    Ok(())
}

/// Validate a caller-supplied external call ID that has no retained receipt.
/// The retention migration fences pre-upgrade IDs whose receipts may have been
/// pruned under the former 24-hour policy. Exact retained bindings are read
/// back before this check so an existing operation can still be settled.
pub(crate) fn validate_external_call_id(connection: &Connection, id: &str, now: i64) -> Result<()> {
    validate_ulid(id)?;
    let created_at = ulid_timestamp_ms(id).unwrap_or(i64::MAX);
    let expired_through: i64 = connection
        .query_row(
            "SELECT expired_through_ms FROM external_call_id_policy WHERE singleton=1",
            [],
            |row| row.get(0),
        )
        .map_err(sql_error!())?;
    if created_at <= expired_through
        || now.saturating_sub(created_at) > EXTERNAL_CALL_RETRY_WINDOW_MS
    {
        return Err(Error::new(
            ErrorCode::IdExpired,
            "external call id is outside the retry window or below the retained expiry fence",
        )
        .with_field(
            "params.id",
            "reuse the original id only while its receipt is retained; otherwise resolve the outcome before starting new work",
        ));
    }
    if created_at.saturating_sub(now) > RETRY_CLOCK_SKEW_MS {
        return Err(Error::new(
            ErrorCode::Invalid,
            "external call id is more than the allowed clock skew in the future",
        ));
    }
    Ok(())
}

pub(crate) fn advance_external_call_id_fence_tx(
    tx: &Transaction<'_>,
    cutoff: i64,
) -> rusqlite::Result<()> {
    tx.execute(
        "UPDATE external_call_id_policy
         SET expired_through_ms = ?1
         WHERE singleton=1 AND expired_through_ms < ?1",
        [cutoff.saturating_add(RETRY_CLOCK_SKEW_MS)],
    )?;
    Ok(())
}

fn turn_state_name(state: TurnState) -> &'static str {
    match state {
        TurnState::Running => "running",
        TurnState::Completed => "completed",
        TurnState::Unknown => "unknown",
    }
}
