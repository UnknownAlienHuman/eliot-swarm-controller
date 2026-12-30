//! Durable Task Attempt execution, runtime outbox and recovery custody.

use super::tasks::{
    CYBER_POLICY_ROUTE_WAIT, CYBER_POLICY_WAIT, TASK_CYBER_POLICY_REFUSED, TASK_INFRA_PROBES,
    TaskAdmission, TaskAdmissionOutcome, enum_text, insert_task_admission_tx,
    latest_task_cyber_policy_refusal_on, replay, task_summary,
};
use super::*;
use eliot_core::hex_digest;
pub use runtime::TaskControllerAction;

mod admission_gate;
mod adoption;
mod analysis;
pub(crate) mod checkpoint;
mod claim;
mod claim_admission;
mod corrections;
mod detector;
mod dispatch;
mod edits;
mod facts;
mod infra;
mod intents;
mod launch;
mod management;
mod owner_control;
pub use owner_control::{OwnerTask, OwnerTaskChange};
mod projections;
mod providers;
mod recovery;
mod restart_cleanup;
mod rework;
pub(super) mod runtime;
mod scheduling;
mod source;
mod stop;
mod transitions;
mod turn_control;
mod turns;
mod usage_history;
mod workspaces;

pub use analysis::{TaskAnalysisAdmission, TaskAnalysisRoute, verdict_assignment_unavailable};
pub(crate) use analysis::{
    accepted_code_review_on, close_terminal_analysis_tx, enter_task_analysis_tx,
};
pub use claim::{TaskClaimCandidate, TaskClaimInput, TaskClaimOutcome};
use claim_admission::*;
pub use corrections::TaskCorrectionReadback;
pub(super) use corrections::settle_task_input_corrections;
pub use detector::{TaskDetectorSteer, TaskStopCallback, TaskStopDecision, TaskTurnCapture};
pub(super) use detector::{record_task_turn_observation_tx, settle_unreported_turn_tx};
pub(crate) use edits::{
    decide_dependency_gate_tx, decide_verdict_gate_tx, task_held_resume_on, verdict_task_gate_on,
};
use eliot_core::{
    AcceptedRouteBinding, AttemptRole, AttemptStatus, ClaimBlocker, ClaimBlockerReason, ClaimFacts,
    CommandScope, NativeWorkEvidence, ProcessIdentity, TaskAttempt, TaskEditRuntime,
    TaskExecutionEvent, TaskExecutionFact, TaskExecutionIntent, TaskExecutionState, TaskFactKind,
    TaskFactReceipt, TaskFactRequest, WorkspacePreparationInput,
    api::{
        ProjectRegistrationView, TaskAdoptRequest, TaskAdoptResponse, TaskAdoptionState,
        TaskCancelRequest, TaskCreateRequest, TaskDefinition, TaskEditRequest,
        TaskGateDecisionRequest, TaskGateSubject, TaskGateView, TaskManagerStartRequest,
        TaskManagerStartResponse, TaskMode, TaskMutationResponse, TaskPlanChild, TaskPlanRequest,
        TaskPlanResponse, TaskPlanSection, TaskPlanStatus, TaskStatus, TaskSummary,
        WorkflowDefinition,
    },
    reduce_task_execution,
};
use facts::validate_task_credential_digest;
pub use infra::TaskInfraProbe;
pub(crate) use infra::retain_infra_failure_tx;
pub use intents::{
    TASK_ADOPTION_PROJECT_DRIFT, TaskClaimBlockerTransition, TaskDispatchState,
    TaskInstanceBinding, TaskIntentKind, TaskIntentWork, TaskLaunchRefusal, TaskRuntimeIntent,
    TaskStopProof, TaskWip,
};
use intents::{
    TaskIntentReason, insert_task_intent_tx, settle_task_stop_on,
    supersede_cancelled_task_dispatches_tx, supersede_paused_task_commands_tx,
    task_intent_reason_on, write_task_intent_reason_tx,
};
pub(crate) use intents::{record_task_source_cursor_tx, write_runtime_receipt};
pub(crate) use projections::{TaskOwnerWaitRow, owner_inbox_task_waits};
pub(crate) use providers::task_account_blocker_on;
pub(crate) use restart_cleanup::{
    CLEANUP_FACT_WAIT, CUSTODY_BLOCKED_CLEANUP, RELEASED_TASK_WORKSPACE,
    TASK_WORKSPACE_CLEANUP_FOR_START, TASK_WORKSPACE_CLEANUPS,
    TaskRestartCleanReleaseAuthorization, task_restart_clean_release_authorization_on,
    task_restart_clean_release_authorization_valid_on,
};
pub use rework::TaskIntegrationRework;
pub(super) use rework::{accepted_base_on, rework_instructions_on, task_integration_rework_on};
use runtime::{
    TASK_RUNTIME_DISPATCH, begin_task_start_tx, decode_runtime_json, encode_runtime_json,
    load_task_runtime_intent_on, read_intent_scopes, read_runtime_enum, read_runtime_enum_from_row,
    reconcile_edited_start_on, require_bound_executor_start_on, require_native_key,
    runtime_enum_text, scope_matches_attempt, task_start_route_current, validate_process_identity,
};
use scheduling::{
    TASK_MANAGER_AUTO_DUE, TASK_MANAGER_CLAIM_OWNER, TASK_MANAGER_CONTROLLER, TASK_MANAGER_ELIGIBLE,
};
use serde::{Deserialize, Serialize};
pub use source::TaskTerminalReadback;
use source::{
    decode_wip, last_task_terminal_turn_on, require_task_terminal_turn, task_custody_wait_thread,
    task_terminal_outcome, task_terminal_turn_binding, unproven_task_terminal_turn, wip_start_on,
};
pub(crate) use source::{
    require_task_source_scope_on, task_source_runtime_on, task_terminal_readback_for_turn_on,
};
use stop::{begin_task_stop_on, close_pending_on};
use transitions::{authorize_edited_attempt_tx, retain_task_session, settle_task_detector_turn_tx};
pub(crate) use transitions::{
    load_task_attempt_on, load_task_execution_state_on, persist_task_execution_transition_tx,
    persist_task_result_transition_tx, require_current_task_scope_on, task_check_continuation_on,
};
pub use turn_control::TaskTurnAdmission;
pub(super) use turn_control::validate_turn_control_fact;
use usage_history::settle_parked_executor_budget_tx;
pub(crate) use usage_history::{native_child_usage_turn, settle_task_budget_receipt_tx};
pub use workspaces::{
    TaskCheckpointWatch, TaskWorkspaceCustody, TaskWorkspaceCustodyRow, TaskWorkspaceHandoff,
};
pub(crate) use workspaces::{
    TaskWorkspaceReadback, cancelled_move_starts_on, task_cleanup_workspace_on,
    task_workspace_custody_page_on,
};

/// A reboot or an exited family proves writer exit, not source drain. Only a reconciled
/// Runtime may supply the resume operation for the same Attempt.
pub enum TaskStartRecovery<'a> {
    Unproven,
    Reconciled(Box<PreparedTaskStop>, &'a str),
    HostRebooted {
        loss: &'a str,
    },
    DamagedJournal {
        identity: &'a ProcessIdentity,
        exit_code: Option<i32>,
        loss: &'a str,
    },
}

/// Read-only evidence. The writer rechecks custody and mutable inputs before settlement.
pub struct PreparedTaskStop {
    scope: CommandScope,
    proof: TaskStopProof,
    encoded: String,
    process: Option<String>,
    binding: source::TaskTurnBinding,
    terminal: Option<(i64, String)>,
    drained_instance: Option<CommandScope>,
    wip: Option<String>,
    high_water: i64,
    budget_receipts: Vec<usage_history::ParkedExecutorBudgetReceipt>,
}

pub struct TaskWipPlan<'a> {
    wip: &'a TaskWip,
    encoded: String,
}

#[cfg(test)]
mod instance_tests {
    #[test]
    fn task_instance_binding_keeps_the_original_start_after_reopen() {
        use crate::{ProjectRegistrationInput, Store, TaskInstanceBinding};
        use eliot_core::CommandScope;
        use rusqlite::{Connection, params};

        crate::store_regression_tests::register_test_harness_metadata();
        let id = || ulid::Ulid::generate().to_string();
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        let path = root.join("eliot.db");
        let now = ulid::Ulid::generate().timestamp_ms() as i64;
        let mut store = Store::open(&path).unwrap();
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
                    profiles: vec![],
                    actions: vec![],
                },
                now,
            )
            .unwrap();

        let scope = CommandScope {
            task: id(),
            rev: 1,
            r#gen: 1,
            op_id: id(),
            attempt_id: id(),
        };
        let other = CommandScope {
            op_id: id(),
            ..scope.clone()
        };
        {
            let db = Connection::open(&path).unwrap();
            db.execute(
                "INSERT INTO tasks(id,rev,gen,status,request,scope,kind,mode,review,depends,
                     project_id,budget_root_id,creation_workflow_rev,attempts_left,wall_left_ms,
                     counters,created_at,updated_at,current_attempt_id)
                 VALUES (?1,1,1,'claimed','fixture','[]','report','direct',0,'[]',
                     ?2,?1,1,0,0,'{}',?3,?3,?4)",
                params![scope.task, project, now, scope.attempt_id],
            )
            .unwrap();
            db.execute(
                "INSERT INTO task_attempts(task_id,gen,attempt_id,authorized_rev,role,n,status,
                     budget_charge,native_work,deadline_ms,route_binding_json,created_at,updated_at)
                 VALUES (?1,1,?2,1,'executor',1,'starting','reserved','unknown',?3,'{}',?3,?3)",
                params![scope.task, scope.attempt_id, now],
            )
            .unwrap();
            for start in [&scope, &other] {
                db.execute(
                    "INSERT INTO task_runtime_intents(op_id,task_id,rev,gen,attempt_id,kind,
                         state,scope_json,created_at,updated_at)
                     VALUES (?1,?2,1,1,?3,'start','sending',?4,?5,?5)",
                    params![
                        start.op_id,
                        start.task,
                        start.attempt_id,
                        serde_json::to_string(start).unwrap(),
                        now
                    ],
                )
                .unwrap();
            }
        }
        let binding = TaskInstanceBinding {
            leaf: id(),
            parent_identity: "parent-at-creation".to_owned(),
            directory_identity: "directory-at-creation".to_owned(),
        };
        let changed = TaskInstanceBinding {
            directory_identity: id(),
            ..binding.clone()
        };
        let digest = "a".repeat(64);
        store
            .bind_task_credential(&scope, &digest, Some(&binding))
            .unwrap();
        store
            .bind_task_credential(&scope, &digest, Some(&binding))
            .unwrap();
        assert!(
            store
                .bind_task_credential(&scope, &digest, Some(&changed))
                .is_err()
        );
        store
            .bind_task_credential(&other, &"b".repeat(64), None)
            .unwrap();
        drop(store);

        let mut reopened = Store::open(&path).unwrap();
        assert_eq!(
            reopened.task_instance_binding(&scope).unwrap(),
            Some(binding.clone())
        );
        assert_eq!(reopened.task_instance_binding(&other).unwrap(), None);
        let wrong = CommandScope {
            rev: 2,
            ..scope.clone()
        };
        assert_eq!(reopened.task_instance_binding(&wrong).unwrap(), None);

        let db = Connection::open(&path).unwrap();
        let status = |status: &str| {
            db.execute(
                "UPDATE tasks SET status=?1 WHERE id=?2",
                params![status, scope.task],
            )
            .unwrap()
        };
        let local = reopened.custody_namespace().unwrap();
        let stop = CommandScope {
            op_id: id(),
            ..scope.clone()
        };
        db.execute(
            "INSERT INTO task_attempt_custody(task_id,gen,attempt_id,custody_namespace,updated_at)
             VALUES (?1,?2,?3,'foreign-fixture',?4)",
            params![scope.task, scope.r#gen, scope.attempt_id, now],
        )
        .unwrap();
        // Call the real writer with synthetic closure evidence (not a native OS exit).
        status("done");
        assert!(
            reopened
                .retired_task_instances(Some(&scope.task))
                .unwrap()
                .is_empty()
        );
        reopened
            .task_write(|tx| super::intents::record_drained_task_instance_tx(tx, &stop, &scope))
            .unwrap();
        assert!(reopened.retired_task_instances(None).unwrap().is_empty());
        db.execute(
            "UPDATE task_attempt_custody SET custody_namespace=?1 WHERE attempt_id=?2",
            params![local, scope.attempt_id],
        )
        .unwrap();
        reopened
            .task_write(|tx| super::intents::record_drained_task_instance_tx(tx, &stop, &wrong))
            .unwrap();
        reopened
            .task_write(|tx| super::intents::record_drained_task_instance_tx(tx, &stop, &other))
            .unwrap();
        assert!(reopened.retired_task_instances(None).unwrap().is_empty());
        reopened
            .task_write(|tx| super::intents::record_drained_task_instance_tx(tx, &stop, &scope))
            .unwrap();
        assert_eq!(
            reopened.retired_task_instances(Some(&scope.task)).unwrap(),
            vec![(scope.clone(), binding.clone())]
        );
        status("claimed");
        assert!(reopened.retired_task_instances(None).unwrap().is_empty());
        status("cancelled");
        assert_eq!(
            reopened.retired_task_instances(None).unwrap(),
            vec![(scope.clone(), binding.clone())]
        );
        assert!(
            reopened
                .retired_task_instances(Some(&id()))
                .unwrap()
                .is_empty()
        );
        reopened
            .settle_task_instance_removal(&scope, &changed)
            .unwrap();
        assert_eq!(reopened.retired_task_instances(None).unwrap().len(), 1);
        reopened
            .settle_task_instance_removal(&scope, &binding)
            .unwrap();
        assert!(reopened.retired_task_instances(None).unwrap().is_empty());
        // A terminal row cannot exclude a sender prepared in this boot.
        // After reopen, both Starts need inspection, even with a tied timestamp.
        #[cfg(windows)]
        {
            let starts =
                |through| super::cancelled_move_starts_on(&db, &scope, project, through).unwrap();
            reopened.bind_startup_recovery(false).unwrap();
            assert!(starts(reopened.high_water().unwrap()).is_empty());
            let cancelled = eliot_core::TaskExecutionFact::Cancelled {
                task_id: scope.task.clone(),
            };
            let event = reopened
                .task_write(|tx| {
                    crate::insert_task_event(
                        tx,
                        now,
                        "task.cancelled",
                        &scope.task,
                        serde_json::json!(cancelled),
                    )
                })
                .unwrap();
            assert!(starts(reopened.startup_recovery_through().unwrap().unwrap()).is_empty());
            drop(reopened);
            reopened = Store::open(&path).unwrap();
            assert_eq!(reopened.startup_recovery_through().unwrap(), None);
            reopened.bind_startup_recovery(false).unwrap();
            let through = reopened.startup_recovery_through().unwrap().unwrap();
            assert_eq!(through, event.seq);
            let mut expected = [scope.clone(), other];
            expected.sort_by(|a, b| a.op_id.cmp(&b.op_id));
            assert_eq!(starts(through), expected);
            status("claimed");
            assert!(starts(through).is_empty());
        }
        drop(db);
        drop(reopened);
        temp.close().unwrap();
    }
}
