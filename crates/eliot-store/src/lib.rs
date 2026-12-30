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
pub use cleanup::{
    DueGitResourceHead, GitParkReason, GitRemovalOutcome, GitResource, OriginSweepInput,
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
pub use context::{ContextDispatch, SendInput};
pub use coordination::MailSendResult;
pub use failed_custody::FailedGenerationExitSnapshot;
pub use fleet::{AgentListFilter, AgentListPage};
pub use git::CodeProgressState;
pub use handoff::{AGENT_HANDED_OFF, BriefFacts, HandoffAdmission};
pub use projects::{ProjectMoveEvidence, ProjectRegistrationInput};
pub use resolution::{RemovalEvidence, TurnInactiveProof, WorkspaceLaunchCleanup};
pub use retention::{
    CommandRetention, RetentionBatch, RetentionFamily, RetentionReport, RetentionSpaceStatus,
    StoreCompactionReport,
};
pub use turn_recovery::{
    ActiveTurnRecovery, HistoricalTurn, HistoricalTurnCursor, NativeTurnProgress, RecoveredTurn,
    TurnStallEvidence,
};
pub use workspace::StandWorkspaceRecord;

use eliot_core::api::{
    HeavySummaryView, InstructionDeliveryView, OwnerRulesDeliveryStatus, OwnerRulesDeliveryView,
    agent_state_name, is_git_oid,
};
use eliot_core::limits::{MAX_EVENT_BYTES, MAX_FRAME_BYTES, MAX_TEXT_BYTES};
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
mod command_children;
mod config_overlay;
mod context;
mod coordination;

mod dispatch;
pub use dispatch::{GroupedUserEventOutcome, MAX_DISPATCH_GROUP};
mod event_coverage;
mod fleet;
mod git;
mod goals;
mod handoff;
mod harness_checks;
pub use harness_checks::{HarnessCheckFailure, HarnessCheckRow};
mod hierarchy;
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
pub use schema::LegacyTaskProcess;
mod source_batches;
mod source_state;
pub use source_batches::{CLOSED_SOURCE_BATCH_LOCATION, PreparedSourceBatch, ReadyToolBatch};
mod source_handoff;
mod source_install;
mod switch;
pub use switch::{
    AutomaticHandoff, HANDOFF_QUEUED, HANDOFF_SETTLED, HANDOFF_WAITING,
    PROVIDER_CYBER_POLICY_REFUSED, PROVIDER_SWITCH_QUEUED, PROVIDER_SWITCH_SETTLED,
    SwitchContinuation, SwitchWork,
};
mod check_runs;
mod swarm_usage;
pub use check_runs::{
    ExternalCiObservation, ExternalCiState, TaskCheckOutcome, TaskCheckReceipt, TaskCheckRun,
    TaskCheckStep, TaskCheckWork, TaskDoneObservation, TaskDoneSubmission,
};
pub(crate) mod task_attempts;
mod task_integration;
mod tasks;
pub use task_attempts::{
    TASK_ADOPTION_PROJECT_DRIFT, TaskAnalysisAdmission, TaskAnalysisRoute, TaskCheckpointWatch,
    TaskClaimBlockerTransition, TaskClaimCandidate, TaskClaimInput, TaskClaimOutcome,
    TaskControllerAction, TaskIntegrationRework, TaskStopProof, TaskWip, TaskWorkspaceCustody,
    TaskWorkspaceCustodyRow, TaskWorkspaceHandoff, verdict_assignment_unavailable,
};
pub use task_integration::{
    IntegrationOutcome, IntegrationPhase, IntegrationRebuildInput, PreparedIntegrationRebuild,
    PublicationRemovalRead, TaskCheckpointDisposition, TaskCheckpointInput, TaskCheckpointPhase,
    TaskCheckpointStep, TaskCleanupEffect, TaskCleanupStep, TaskExternalCiProbe,
    TaskExternalCiWork, TaskForgeIntent, TaskForgeOutcome, TaskIntegrationStep, TaskPrIntent,
    TaskPrReceipt, TaskPublicationCandidate, TaskPublicationText, TaskPublicationWork,
    TaskPushAdmission, TaskPushTarget, can_park_missing_cleanup_registration,
};
pub use tasks::{
    BOUND_LAUNCH_TASK_CREATE_METHOD, TASK_CYBER_POLICY_REFUSED, TaskAggregateReview,
    TaskCyberPolicyRefusal, TaskEditReceipt, TaskExport, TaskExportNotice, TaskLaunchBinding,
    TaskLaunchCheckBinding, TaskRequestHistory,
};
mod background_wakes;
mod turn_recovery;
pub(crate) mod usage;
mod work_truth;
pub use background_wakes::{
    BackgroundWakeArmContext, BackgroundWakeArmInput, BackgroundWakeRecord,
    BackgroundWakeToolWindow,
};
mod workspace;

#[cfg(test)]
mod store_regression_tests {
    pub(crate) fn register_test_harness_metadata() {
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
            eliot_core::api::register_harness_capabilities(
                SUPPORTED_HARNESSES
                    .iter()
                    .enumerate()
                    .map(|(index, &name)| {
                        (
                            name,
                            HarnessCapabilities {
                                documentation_section: Some("cleanup regression"),
                                steer_next_turn: index == 0,
                                instruction_inventory: if index == 0 { INVENTORY } else { &[] },
                                profile: ProfileCapabilities {
                                    native_subagents_policy: Some(
                                        NativeSubagentsPolicy::deny_by_default(),
                                    ),
                                    ..Default::default()
                                },
                                ..Default::default()
                            },
                        )
                    }),
            )
            .unwrap();
        });
    }

    #[cfg(test)]
    #[test]
    fn resumed_agent_takes_unread_mail_and_current_note_once_and_replies() {
        use eliot_core::api::{MailMode, MailSendRequest};
        register_test_harness_metadata();
        let temp = tempfile::tempdir().unwrap();
        let mut store = crate::Store::open(&temp.path().join("mail.db")).unwrap();
        store.task_write(|tx| {
            tx.execute_batch("INSERT INTO agents(id,generation,project,harness,profile,profile_snapshot,
                native_scope,native_ref,state,origin,observe_only,depth,control,created_at,updated_at,chat,project_scope)
                SELECT value,1,'fixture','fixture','fixture','{}','fixture',value,'idle','native',0,0,'self',1,1,0,'fixture'
                FROM json_each('[1,2]');
                UPDATE agents SET state='stopped' WHERE id=2").unwrap();
            Ok(())
        }).unwrap();
        let message = |to: &str, reply| MailSendRequest {
            id: ulid::Ulid::generate().to_string(),
            to: vec![to.into()],
            mode: MailMode::Queue,
            text: "message".into(),
            wake: false,
            thread: Some("topic".into()),
            reply_to_delivery: reply,
        };
        let queued = store
            .mail_send("owner", &message("a2", None), Default::default(), 1)
            .unwrap();
        let old_id = &queued.value.deliveries[0].delivery_id;
        store
            .task_write(|tx| {
                tx.execute_batch(
                    "UPDATE agents SET state='idle',generation=2,
                effective=json_object('context_points',json_array('next_input')) WHERE id=2",
                )
                .unwrap();
                assert!(crate::coordination::has_unread_mail(tx, 2)?);
                Ok(())
            })
            .unwrap();
        let sent = store
            .mail_send("agent:a1:1", &message("a2", None), Default::default(), 2)
            .unwrap();
        let id = sent.value.deliveries[0].delivery_id.clone();
        store
            .queue_fact_note(&sent.events[0], "task_card", "review this", None, 3)
            .unwrap();
        let mut take = || {
            let op = ulid::Ulid::generate();
            let now = op.timestamp_ms() as i64;
            let mut send = eliot_core::SubmitCommand::new(op.to_string(), "send");
            send.target = Some("a2".into());
            send.expected_generation = Some(2);
            send.args = serde_json::json!({"text":"continue"});
            let cmd = store.submit("owner", send, now).unwrap().command;
            store
                .task_write(|tx| {
                    let agent = crate::load_agent_by_num(tx, 2)?.unwrap();
                    crate::context::next_input_tx(tx, 2, &agent, &cmd, now, &mut Vec::new())
                })
                .unwrap()
        };
        let first = take();
        let mail = first.text_with_mail.unwrap();
        assert!(mail.contains(old_id) && mail.contains(&id));
        assert_eq!(first.context_items.len(), 1);
        assert!(first.context_items[0].text.contains("review this"));
        assert_eq!(take(), crate::SendInput::default());
        store
            .mail_send(
                "agent:a2:2",
                &message("a1", Some(id.clone())),
                Default::default(),
                4,
            )
            .unwrap();
        let inbox = store.mail_inbox("agent:a1:1", &Default::default()).unwrap();
        assert_eq!(inbox.deliveries[0].reply_to_delivery.as_ref(), Some(&id));
    }

    #[test]
    fn owner_inbox_keeps_other_tasks_during_routing_publication() {
        use crate::{
            OwnerInboxPage, ProjectRegistrationInput, ProjectionReaders, SettingsRouteUpdate, Store,
        };
        use eliot_core::api::{
            AccountDefinition, RouteDefinition, RoutesDefinition, SUPPORTED_HARNESSES,
            SettingsSection, TaskGateDecisionRequest, WorkflowDefinition,
        };
        use rusqlite::{Connection, params};
        use serde_json::json;

        register_test_harness_metadata();
        let id = || ulid::Ulid::generate().to_string();
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        let path = root.join("eliot.db");
        let at = ulid::Ulid::generate().timestamp_ms() as i64;
        let mut store = Store::open(&path).unwrap();
        let mut workflow = WorkflowDefinition::default();
        workflow.gate.claim = "owner".into();
        let harness = SUPPORTED_HARNESSES[0];
        let routes = RoutesDefinition {
            account: [(
                "fixture".into(),
                AccountDefinition {
                    max_live: 1,
                    reserve: 0,
                },
            )]
            .into(),
            route: vec![RouteDefinition {
                id: "fixture".into(),
                harness: harness.into(),
                model: "fixture".into(),
                family: "fixture".into(),
                account: "fixture".into(),
                priority: 0,
                fallback: vec![],
                price: json!("unknown"),
                verified_version: "1".into(),
                legacy_profile: None,
            }],
            ..RoutesDefinition::default()
        };
        store
            .bootstrap_definitions(
                Some(&workflow),
                Some(SettingsRouteUpdate {
                    expected_rev: 0,
                    definition: routes,
                }),
                false,
                None,
            )
            .unwrap();
        let project = "fixture-project";
        let checkout = root.to_string_lossy().into_owned();
        store
            .upsert_project_registration(
                "owner",
                &ProjectRegistrationInput {
                    id: project.into(),
                    checkout: checkout.clone(),
                    repo_common_dir: checkout,
                    git: None,
                    profiles: vec!["fixture".into()],
                    actions: vec![],
                    ..Default::default()
                },
                at,
            )
            .unwrap();

        let affected = id();
        let neighbor = id();
        let gate_id = id();
        let gate = json!({
            "id": gate_id, "task_id": affected, "rev": 1, "gen": 0,
            "workflow_rev": 1, "policy_rev": 0, "state": "open",
            "subject": {"kind":"claim","route_binding":{
                "route_id":"fixture","routes_rev":1,"harness":harness,"verified_version":"1",
                "model":"fixture","account_id":"fixture","process_profile_id":"fixture",
                "process_profile_rev":"fixture"
            }},
            "basis":"fixture",
            "decision_id":null
        });
        {
            // Retain only the ordinary claim wait and an unrelated Owner-held Task.
            // The route status and Inbox result are computed by the production Store.
            let db = Connection::open(&path).unwrap();
            for (task, reason, gate) in [
                (&affected, "gate:claim", Some(gate.to_string())),
                (&neighbor, "blocked:input", None),
            ] {
                db.execute(
                    "INSERT INTO tasks(id,rev,gen,status,request,scope,kind,mode,review,depends,
                         project_id,budget_root_id,creation_workflow_rev,attempts_left,wall_left_ms,
                         counters,created_at,updated_at,held_reason,gate_wait)
                     VALUES (?1,1,0,'held','fixture','[]','report','direct',0,'[]',
                         ?2,?1,1,0,0,'{}',?3,?3,?4,?5)",
                    params![task, project, at, reason, gate],
                )
                .unwrap();
                db.execute(
                    "INSERT INTO export_pending(task_id,rev,definition) VALUES (?1,1,'{}')",
                    [task],
                )
                .unwrap();
            }
        }
        let readers = ProjectionReaders::new(path);
        readers
            .bind_task_routing(&store, Ok(Default::default()))
            .unwrap();
        let read = || {
            readers
                .read_with_task_routing(|snapshot| {
                    snapshot.owner_projection_from_snapshot(
                        at,
                        &Default::default(),
                        Some(OwnerInboxPage {
                            after: None,
                            aged_only: false,
                            limit: 20,
                        }),
                    )
                })
                .unwrap()
                .items
        };
        let before = read();
        let revision = store
            .prepare_settings_history(
                None,
                &"a".repeat(64),
                &[SettingsSection::Routing],
                "owner",
                at,
                None,
            )
            .unwrap();
        let during = read();
        let select = |items: Vec<eliot_core::api::OwnerInboxItem>, task: &str| {
            items
                .into_iter()
                .find(|item| item.subject == format!("task:{task}"))
                .unwrap()
        };
        assert_eq!(
            select(before.clone(), &neighbor),
            select(during.clone(), &neighbor)
        );
        assert_ne!(
            select(before, &affected).detail.as_deref(),
            Some("Executor route could not be verified.")
        );
        let item = select(during, &affected);
        assert_eq!(
            item.detail.as_deref(),
            Some("Executor route could not be verified.")
        );
        assert!(
            item.choices
                .iter()
                .any(|choice| choice.method == "task.get")
        );
        assert!(
            !item
                .choices
                .iter()
                .any(|choice| choice.method == "task.gate.decide")
        );
        let error = store
            .decide_task_gate(
                "owner",
                &TaskGateDecisionRequest {
                    id: id(),
                    task_id: affected,
                    expected_rev: 1,
                    gate_id,
                    reject: None,
                },
                &Default::default(),
                at,
            )
            .expect_err("writer must reject while routing is pending");
        assert_eq!(error.code, eliot_core::ErrorCode::Conflict, "{error:?}");
        assert_eq!(
            error.failure_where.as_deref(),
            Some("settings.task_routing.input")
        );
        assert!(revision > 0);
        drop(readers);
        drop(store);
    }

    #[cfg(test)]
    #[test]
    fn unchanged_process_health_does_not_begin_a_write_transaction() {
        register_test_harness_metadata();
        let path =
            std::env::temp_dir().join(format!("swarm-os-health-{}.db", ulid::Ulid::generate()));
        let mut store = crate::Store::open(&path).unwrap();
        let db = rusqlite::Connection::open(&path).unwrap();
        db.execute(
            "INSERT INTO agents(id,generation,project,harness,profile,profile_snapshot,
                 native_scope,native_ref,state,origin,observe_only,token,parent,root,depth,
                 control,created_at,updated_at,chat,project_scope)
             VALUES (1,1,'fixture','fixture','fixture','{}','fixture','fixture',
                 'starting','native',0,NULL,NULL,NULL,0,'self',10,10,0,'fixture')",
            [],
        )
        .unwrap();
        store.ensure_process_source("a1", 1, 11).unwrap();
        let readback = || -> (String, String, i64, i64) {
            db.query_row(
                "SELECT state, health, updated_at, (SELECT count(*) FROM events)
                 FROM source_state WHERE agent=1 AND generation=1 AND source='os'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .unwrap()
        };
        let before = readback();
        assert_eq!((&*before.0, &*before.1, before.2), ("open", "ok", 11));
        db.execute_batch("BEGIN IMMEDIATE").unwrap();
        assert!(
            store
                .set_process_source_status("a1", 1, "ok", false, 22)
                .unwrap()
                .is_empty()
        );
        assert_eq!(readback(), before);
        db.execute_batch("ROLLBACK").unwrap();

        let wrong = store
            .set_process_source_status("a1", 2, "ok", false, 23)
            .unwrap_err();
        assert_eq!(wrong.code, eliot_core::ErrorCode::StaleGeneration);
        let changed = store
            .set_process_source_status("a1", 1, "slow", false, 33)
            .unwrap();
        assert_eq!(changed.len(), 1);
        assert_eq!(changed[0].kind, "source.health");
        assert_eq!(readback(), ("open".into(), "slow".into(), 33, before.3 + 1));
        let closed = store
            .set_process_source_status("a1", 1, "slow", true, 44)
            .unwrap();
        assert!(closed.iter().any(|event| event.kind == "source.closed"));
        let state = readback();
        assert_eq!((&*state.0, &*state.1, state.2), ("closed", "slow", 44));

        drop(db);
        drop(store);
        std::fs::remove_file(path).unwrap();
    }

    #[cfg(test)]
    #[test]
    fn context_expiry_probe_only_observes_due_unclaimed_next_input() {
        register_test_harness_metadata();
        let path = std::env::temp_dir().join(format!("swarm-expiry-{}.db", ulid::Ulid::generate()));
        let writer = crate::Store::open(&path).unwrap();
        let view = || crate::Store::open_read_only(&path).unwrap();
        assert!(!view().has_due_next_input_contexts(100).unwrap());

        // Only exercise the indexed candidate predicate on committed rows. No
        // Task or external effect is needed to establish the read/write boundary.
        let db = rusqlite::Connection::open(&path).unwrap();
        db.execute(
            "INSERT INTO agents(id,generation,project,harness,profile,profile_snapshot,
                 native_scope,native_ref,state,origin,observe_only,token,parent,root,depth,
                 control,created_at,updated_at,chat,project_scope)
             VALUES (1,1,'fixture','fixture','fixture','{}','fixture','fixture',
                 'unknown','native',1,NULL,NULL,NULL,0,'self',10,10,0,'fixture')",
            [],
        )
        .unwrap();
        let insert = |id: &str, state: &str, point: &str, turn: Option<&str>, deadline: i64| {
            db.execute(
                "INSERT INTO commands
                   (id,principal,method,payload_digest,target,generation,turn_id,verb,
                    args,state,created_at,updated_at,config_revision)
                 VALUES (?1,'owner','context.inject','fixture',1,1,?2,'inject',?3,?4,10,10,0)",
                rusqlite::params![
                    id,
                    turn,
                    serde_json::json!({"point": point, "expires_at_ms": deadline}).to_string(),
                    state
                ],
            )
            .unwrap();
        };
        insert("future", "accepted", "next_input", None, 101);
        insert("claimed", "queued", "next_input", Some("claimed-turn"), 90);
        insert("closed", "applied", "next_input", None, 90);
        insert("other", "accepted", "active_turn", None, 90);
        assert!(!view().has_due_next_input_contexts(100).unwrap());
        insert("due", "queued", "next_input", None, 100);
        assert!(!view().has_due_next_input_contexts(99).unwrap());
        assert!(view().has_due_next_input_contexts(100).unwrap());
        db.execute("UPDATE commands SET turn_id='new-turn' WHERE id='due'", [])
            .unwrap();
        assert!(!view().has_due_next_input_contexts(100).unwrap());
        assert!(view().has_due_next_input_contexts(101).unwrap());
        drop(db);
        drop(writer);
        std::fs::remove_file(path).unwrap();
    }

    #[cfg(test)]
    #[test]
    fn expired_hold_projection_releases_only_exact_due_scope() {
        register_test_harness_metadata();
        let path = std::env::temp_dir().join(format!("swarm-hold-{}.db", ulid::Ulid::generate()));
        let mut writer = crate::Store::open(&path).unwrap();
        let reader = crate::Store::open_read_only(&path).unwrap();
        let db = rusqlite::Connection::open(&path).unwrap();
        let due = "route:expiry-fixture-due";
        let future = "route:expiry-fixture-future";
        assert!(!reader.has_expired_provider_holds(100).unwrap());
        for (scope, reset) in [(due, 100), (future, 101)] {
            db.execute(
                "INSERT INTO provider_holds
                 (scope,kind,retry_after,state,updated_at,held_since,source)
                 VALUES (?1,'rate_limit',?2,'held',10,10,'{}')",
                rusqlite::params![scope, reset],
            )
            .unwrap();
        }

        assert!(!reader.has_expired_provider_holds(99).unwrap());
        assert!(reader.has_expired_provider_holds(100).unwrap());
        let events = writer.release_expired_provider_holds(100, 64).unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].kind, "provider.hold_cleared");
        assert_eq!(events[0].data["scope"], due);
        assert_eq!(events[0].data["reason"], "provider_reset_elapsed");

        let holds = db
            .query_row("SELECT scope, retry_after FROM provider_holds", [], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
            })
            .unwrap();
        assert_eq!(holds, (future.to_owned(), 101));
        assert!(!reader.has_expired_provider_holds(100).unwrap());
        assert!(
            writer
                .release_expired_provider_holds(100, 64)
                .unwrap()
                .is_empty()
        );
        assert!(reader.has_expired_provider_holds(101).unwrap());
        // A permanent Hold is not eligible for retirement or a standalone
        // trial. Its first missing notice still needs the ordinary writer.
        db.execute(
            "UPDATE provider_holds SET task_only=1,kind='auth',source=NULL,retry_after=NULL
             WHERE scope=?1",
            [future],
        )
        .unwrap();
        let plan = reader.provider_hold_recovery(102).unwrap().unwrap();
        let events = writer.prepare_provider_hold_recovery(&plan, 102).unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].kind, "provider.hold_recovery_needs_owner");
        assert!(reader.provider_hold_recovery(103).unwrap().is_none());

        // An orphaned Task trial keeps its deadline. The earlier notice
        // explains why no standalone probe was available, not a live claim.
        db.execute(
            "UPDATE provider_holds SET kind='outage',updated_at=104,next_probe_at=105 WHERE scope=?1",
            [future],
        ).unwrap();
        let plan = reader.provider_hold_recovery(105).unwrap().unwrap();
        let events = writer.prepare_provider_hold_recovery(&plan, 105).unwrap();
        assert_eq!(events[0].data["reason"], "probe_target_unavailable");
        assert!(reader.provider_hold_recovery(106).unwrap().is_none());
        let item = || {
            crate::owner_inbox::project_item(
                &db,
                eliot_core::api::OwnerInboxKind::Hold,
                future,
                106,
            )
            .unwrap()
        };
        assert!(item().is_none());
        db.execute(
            "INSERT INTO tasks(id,rev,status,held_reason,provider_wait_scope,request,scope,kind,mode,
                 review,depends,budget_root_id,creation_workflow_rev,attempts_left,wall_left_ms,
                 counters,created_at,updated_at)
             VALUES ('waiting',1,'held','provider',?1,'fixture','[]','report','direct',
                 0,'[]','waiting',1,1,1000,'{}',105,105)",
            [future],
        )
        .unwrap();
        let due = item().unwrap();
        let wait = due.owner_wait().unwrap();
        assert_eq!(wait.reason, "outage");
        assert_eq!(wait.next_at_ms, Some(105));
        assert!(wait.next_step.contains("No standalone probe was available"));
        db.execute("UPDATE tasks SET status='cancelled' WHERE id='waiting'", [])
            .unwrap();
        assert!(item().is_none());
        db.execute(
            "UPDATE provider_holds SET probe_outcome_unknown=1 WHERE scope=?1",
            [future],
        )
        .unwrap();
        let unknown = item().unwrap();
        assert!(unknown.outcome_unknown);
        assert!(
            unknown
                .owner_wait()
                .unwrap()
                .next_step
                .starts_with("Read back")
        );
        drop(db);
        drop(reader);
        drop(writer);
        std::fs::remove_file(path).unwrap();
    }
}
