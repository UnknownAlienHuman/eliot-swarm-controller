//! Scratch fixtures for tests that exercise real Store/daemon boundaries.
pub fn register_test_harness_metadata() {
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

#[cfg(feature = "test-support")]
use eliot_core::CommandScope;
#[cfg(feature = "test-support")]
use rusqlite::{Connection, params};
#[cfg(feature = "test-support")]
use std::path::Path;

/// Prepare a frozen Task Start for the native source-intake integration test.
#[cfg(feature = "test-support")]
pub fn seed_task_source_intake(path: &Path, runtime: &CommandScope, at: i64) {
    {
        // Seed only the frozen owner tuple; let the production Store admit
        // and commit the incoming native event, not the fixture.
        let db = Connection::open(path).unwrap();
        let tx = db.unchecked_transaction().unwrap();
        tx.execute(
            "INSERT INTO tasks(id,rev,gen,status,request,scope,kind,mode,review,depends,
                 project_id,budget_root_id,creation_workflow_rev,attempts_left,wall_left_ms,
                 counters,created_at,updated_at,current_attempt_id)
             VALUES (?1,1,1,'running','fixture','[]','report','direct',0,'[]',
                 'fixture-project',?1,1,0,0,'{}',?2,?2,?3)",
            params![runtime.task, at, runtime.attempt_id],
        )
        .unwrap();
        tx.execute(
            "INSERT INTO task_attempts(task_id,gen,attempt_id,authorized_rev,role,n,status,
                 budget_charge,native_work,deadline_ms,route_binding_json,created_at,updated_at)
             VALUES (?1,1,?2,1,'executor',1,'running','spent','observed',?3,'{}',?3,?3)",
            params![runtime.task, runtime.attempt_id, at],
        )
        .unwrap();
        tx.execute(
            "INSERT INTO task_runtime_intents(op_id,task_id,rev,gen,attempt_id,kind,
                 state,scope_json,created_at,updated_at,source_state)
             VALUES (?1,?2,1,1,?3,'start','applied',?4,?5,?5,'open')",
            params![
                runtime.op_id,
                runtime.task,
                runtime.attempt_id,
                serde_json::to_string(&runtime).unwrap(),
                at,
            ],
        )
        .unwrap();
        tx.commit().unwrap();
    }
}

/// Count the retained native event after source ACK-loss recovery.
#[cfg(feature = "test-support")]
pub fn count_task_source_events(path: &Path, runtime: &CommandScope, native_id: &str) -> i64 {
    let db = Connection::open(path).unwrap();
    db.query_row(
        "SELECT count(*) FROM events WHERE task_id=?1 AND native_id=?2",
        params![runtime.task, native_id],
        |row| row.get(0),
    ).unwrap()
}

#[cfg(test)]
mod tests {
    #[cfg(test)]
    #[test]
    fn owner_inbox_keeps_other_tasks_during_routing_publication() {
        use eliot_core::api::{
            AccountDefinition, RouteDefinition, RoutesDefinition, SUPPORTED_HARNESSES, SettingsSection,
            TaskGateDecisionRequest, WorkflowDefinition,
        };
        use crate::{OwnerInboxPage, ProjectRegistrationInput, ProjectionReaders, SettingsRouteUpdate, Store};
        use rusqlite::{Connection, params};
        use serde_json::json;

        super::register_test_harness_metadata();
        let id = || ulid::Ulid::generate().to_string();
        let root = std::env::temp_dir().join(format!("swarm-routing-read-{}", id()));
        std::fs::create_dir(&root).unwrap();
        let path = root.join("eliot.db");
        let at = 100_i64;
        let mut store = Store::open(&path).unwrap();
        let mut workflow = WorkflowDefinition::default();
        workflow.gate.claim = "owner".into();
        let harness = SUPPORTED_HARNESSES[0];
        let routes = RoutesDefinition {
            account: [("fixture".into(), AccountDefinition { max_live: 1, reserve: 0 })].into(),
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
                Some(SettingsRouteUpdate { expected_rev: 0, definition: routes }),
                false,
                None,
            )
            .unwrap();
        let project = "fixture-project";
        let checkout = root.to_string_lossy().into_owned();
        store.upsert_project_registration("owner", &ProjectRegistrationInput {
            id: project.into(),
            checkout: checkout.clone(),
            repo_common_dir: checkout,
            git: None,
            profiles: vec!["fixture".into()],
            actions: vec![],
        }, at).unwrap();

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
            "qualification":{"version":"1","target":{
                "route_id":"fixture","harness":harness,"model":"fixture","account_id":"fixture",
                "process_profile_id":"fixture","process_profile_rev":"fixture",
                "credential_selector":null,"executable":null
            }},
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
                ).unwrap();
                db.execute(
                    "INSERT INTO export_pending(task_id,rev,definition) VALUES (?1,1,'{}')",
                    [task],
                ).unwrap();
            }
        }
        let readers = ProjectionReaders::new(path);
        readers.bind_task_routing(&store, Ok(Default::default())).unwrap();
        let read = || {
            readers.read_with_task_routing(|snapshot| {
                snapshot.owner_projection_from_snapshot(at, &Default::default(), Some(OwnerInboxPage {
                    after: None,
                    aged_only: false,
                    limit: 20,
                }))
            }).unwrap().items
        };
        let before = read();
        let revision = store.prepare_settings_history(
            None, &"a".repeat(64), &[SettingsSection::Routing], "owner", at, None,
        ).unwrap();
        let during = read();
        let select = |items: Vec<eliot_core::api::OwnerInboxItem>, task: &str| {
            items.into_iter().find(|item| item.subject == format!("task:{task}")).unwrap()
        };
        assert_eq!(select(before.clone(), &neighbor), select(during.clone(), &neighbor));
        assert_ne!(select(before, &affected).detail.as_deref(), Some("Executor route could not be verified."));
        let item = select(during, &affected);
        assert_eq!(item.detail.as_deref(), Some("Executor route could not be verified."));
        assert!(item.choices.iter().any(|choice| choice.method == "task.get"));
        assert!(!item.choices.iter().any(|choice| choice.method == "task.gate.decide"));
        let error = store.decide_task_gate("owner", &TaskGateDecisionRequest {
            id: id(),
            task_id: affected,
            expected_rev: 1,
            gate_id,
            reject: None,
        }, &Default::default(), at).err().expect("writer must reject while routing is pending");
        assert_eq!(error.code, eliot_core::ErrorCode::Conflict, "{error:?}");
        assert_eq!(error.failure_where.as_deref(), Some("settings.task_routing.input"));
        assert!(revision > 0);
        drop(readers);
        drop(store);
        let _ = std::fs::remove_dir_all(&root);
    }

    #[cfg(test)]
    #[test]
    fn owner_inbox_does_not_schedule_parked_start() {
        use crate::{OwnerInboxPage, ProjectRegistrationInput, Store};
        use rusqlite::{Connection, params};
        use serde_json::json;

        super::register_test_harness_metadata();
        let id = || ulid::Ulid::generate().to_string();
        let root = std::env::temp_dir().join(format!("swarm-parked-start-{}", id()));
        std::fs::create_dir(&root).unwrap();
        let path = root.join("eliot.db");
        let at = 100_i64;
        let due = at + 2_000;
        let mut store = Store::open(&path).unwrap();
        let project = "fixture-project";
        let checkout = root.to_string_lossy().into_owned();
        store.upsert_project_registration("owner", &ProjectRegistrationInput {
            id: project.into(),
            checkout: checkout.clone(),
            repo_common_dir: checkout,
            git: None,
            profiles: vec![],
            actions: vec![],
        }, at).unwrap();

        let parked = id();
        let parked_attempt = id();
        let stopping = id();
        let stopping_attempt = id();
        let custody = format!("task-custody:{parked_attempt}");
        let detail = "Runtime journal frame format or sequence is invalid";
        let parked_counters = json!({"waits": {(custody.clone()): {
            "value": {
                "reason": "task_custody_unproven", "next_at_ms": null,
                "next_step": detail, "owner_action": null
            },
            "since": at
        }}});
        {
            let db = Connection::open(&path).unwrap();
            for (task, attempt, kind, attempt_status, diagnosis, parked_wait, counters) in [
                (&parked, &parked_attempt, "start", "starting", detail, true, parked_counters),
                (&stopping, &stopping_attempt, "stop", "stopping", "Runtime is still draining", false, json!({})),
            ] {
                let op = id();
                db.execute(
                    "INSERT INTO tasks(id,rev,gen,status,request,scope,kind,mode,review,depends,
                         project_id,budget_root_id,creation_workflow_rev,attempts_left,wall_left_ms,
                         counters,created_at,updated_at,current_attempt_id)
                     VALUES (?1,1,1,'claimed','fixture','[]','report','direct',0,'[]',
                         ?2,?1,1,0,0,?3,?4,?4,?5)",
                    params![task, project, counters.to_string(), at, attempt],
                ).unwrap();
                db.execute(
                    "INSERT INTO export_pending(task_id,rev,definition) VALUES (?1,1,'{}')",
                    [task],
                ).unwrap();
                db.execute(
                    "INSERT INTO task_attempts(task_id,gen,attempt_id,authorized_rev,role,n,status,
                         budget_charge,native_work,deadline_ms,route_binding_json,created_at,updated_at)
                     VALUES (?1,1,?2,1,'executor',1,?3,'reserved','unknown',?4,'{}',?5,?5)",
                    params![task, attempt, attempt_status, due, at],
                ).unwrap();
                let reason = json!({"reason": null, "wait": {
                    "detail": diagnosis, "failures": 1, "retry_at_ms": due, "owner_wait": parked_wait
                }});
                let scope = json!({"task": task, "rev": 1, "gen": 1, "op_id": op, "attempt_id": attempt});
                db.execute(
                    "INSERT INTO task_runtime_intents(op_id,task_id,rev,gen,attempt_id,kind,reason,
                         state,scope_json,created_at,updated_at)
                     VALUES (?1,?2,1,1,?3,?4,?5,'unknown',?6,?7,?7)",
                    params![op, task, attempt, kind, reason.to_string(), scope.to_string(), at],
                ).unwrap();
            }
        }
        let result = store.owner_projection_from_snapshot(at, &Default::default(), Some(OwnerInboxPage {
            after: None,
            aged_only: false,
            limit: 20,
        })).unwrap();
        let custody = result.items.iter().find(|item| item.subject == custody).unwrap();
        let custody_wait = custody.wait.as_ref().unwrap();
        assert_eq!(custody_wait.next_at_ms, None);
        assert_eq!(custody_wait.next_step, detail);
        assert!(!result.items.iter().any(|item| item.subject == format!("task:{parked}")));
        let live_stop = result.items.iter().find(|item| item.subject == format!("task:{stopping}")).unwrap();
        assert_eq!(live_stop.detail.as_deref(), Some("Runtime is still draining"));
        assert_eq!(live_stop.wait.as_ref().unwrap().next_at_ms, Some(due));
        drop(store);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[cfg(test)]
    #[test]
    fn owner_inbox_projects_only_live_task_stall_envelopes() {
        use eliot_core::{api::OwnerInboxKind, limits::NATIVE_PROGRESS_STALLED_REASON};
        use crate::{OwnerInboxPage, ProjectRegistrationInput, Store};
        use rusqlite::{Connection, params};
        use serde_json::json;

        super::register_test_harness_metadata();
        let id = || ulid::Ulid::generate().to_string();
        let root = std::env::temp_dir().join(format!("swarm-task-stalls-{}", id()));
        std::fs::create_dir(&root).unwrap();
        let path = root.join("eliot.db");
        let at = 100_i64;
        let mut store = Store::open(&path).unwrap();
        let project = "fixture-project";
        let checkout = root.to_string_lossy().into_owned();
        store.upsert_project_registration("owner", &ProjectRegistrationInput {
            id: project.into(),
            checkout: checkout.clone(),
            repo_common_dir: checkout,
            git: None,
            profiles: vec![],
            actions: vec![],
        }, at).unwrap();

        let task = id();
        let attempt = id();
        let runtime = id();
        let turn_subject = format!("turn-stall:task:{runtime}:turn:1");
        let check = id();
        let stale = id();
        let check_subject = format!("task-check-stall:{check}");
        let db = Connection::open(&path).unwrap();
        db.execute(
            "INSERT INTO tasks(id,rev,gen,status,request,scope,kind,mode,review,depends,
                 project_id,budget_root_id,creation_workflow_rev,attempts_left,wall_left_ms,
                 counters,created_at,updated_at,current_attempt_id)
             VALUES (?1,2,1,'running','fixture','[]','report','direct',0,'[]',
                 ?2,?1,1,0,0,'{}',?3,?3,?4)",
            params![task, project, at, attempt],
        ).unwrap();
        db.execute(
            "INSERT INTO export_pending(task_id,rev,parent_rev,definition)
             VALUES (?1,1,NULL,'{}'),(?1,2,1,'{}')",
            [&task],
        ).unwrap();
        db.execute(
            "INSERT INTO task_attempts(task_id,gen,attempt_id,authorized_rev,role,n,status,
                 budget_charge,native_work,deadline_ms,route_binding_json,created_at,updated_at)
             VALUES (?1,1,?2,2,'executor',1,'running','spent','observed',?3,'{}',?3,?3)",
            params![task, attempt, at],
        ).unwrap();
        db.execute(
            "INSERT INTO task_runtime_intents(op_id,task_id,rev,gen,attempt_id,kind,
                 state,scope_json,created_at,updated_at,source_state)
             VALUES (?1,?2,2,1,?3,'start','applied','{}',?4,?4,'open')",
            params![runtime, task, attempt, at],
        ).unwrap();
        for (check_run, rev) in [(&check, 2), (&stale, 1)] {
            db.execute(
                "INSERT INTO check_runs(id,task_id,rev,gen,attempt_id,subject_key,check_id,
                     attempt_n,status,command,started_at)
                 VALUES (?1,?2,?3,1,?4,'fixture','probe',1,'running','{}',?5)",
                params![check_run, task, rev, attempt, at],
            ).unwrap();
            store.record_task_check_stall(check_run, "probe", 60_000, 0, 0, 0, 0, at).unwrap();
        }
        // Seed a retained turn Envelope; the check Envelopes above use the real writer.
        let evidence = json!({"reason":NATIVE_PROGRESS_STALLED_REASON,
            "next_step":"No native activity for 60 seconds.", "next_at_ms":null,"owner_action":null});
        db.execute(
            "INSERT INTO messages(delivery_id,sender,recipient,recipient_generation,
                 thread,mode,text,content_digest,admitted_at,wake)
             VALUES (?1,'swarm',0,0,?2,'queue',?3,zeroblob(32),?4,0)",
            params![format!("{}/owner", id()), turn_subject, evidence.to_string(), at],
        ).unwrap();

        let read = |store: &Store| store.owner_projection_from_snapshot(at, &Default::default(),
            Some(OwnerInboxPage { after: None, aged_only: false, limit: 20 })).unwrap();
        let projection = read(&store);
        assert_eq!(projection.tasks_without_progress, 1);
        assert_eq!(store.owner_projection_from_snapshot(at, &Default::default(), None)
            .unwrap().tasks_without_progress, 1);
        let items = projection.items;
        let mut stalls: Vec<_> = items.iter()
            .filter(|item| item.reason == NATIVE_PROGRESS_STALLED_REASON).collect();
        stalls.sort_by(|left, right| left.subject.cmp(&right.subject));
        assert_eq!(stalls.iter().map(|item| item.subject.as_str()).collect::<Vec<_>>(),
            vec![check_subject.as_str(), turn_subject.as_str()]);
        for item in stalls {
            assert_eq!(item.kind, OwnerInboxKind::TaskWait);
            assert!(!item.blocks_work);
            assert_eq!(item.choices.len(), 1);
            assert_eq!(item.choices[0].method, "task.get");
            assert_eq!(item.choices[0].args["task_id"], json!(task));
        }
        store.clear_task_check_stall(&check, at + 1).unwrap();
        db.execute("UPDATE task_runtime_intents SET source_state='closed' WHERE op_id=?1",
            [&runtime]).unwrap();
        let projection = read(&store);
        assert_eq!(projection.tasks_without_progress, 0);
        assert!(!projection.items.iter().any(|item| item.reason == NATIVE_PROGRESS_STALLED_REASON));
        drop(db);
        drop(store);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[cfg(test)]
    #[test]
    fn first_start_index_preserves_runtime_history() {
        use crate::{ProjectRegistrationInput, Store};
        use rusqlite::{Connection, params};

        super::register_test_harness_metadata();
        let root = std::env::temp_dir().join(format!("swarm-start-index-{}", ulid::Ulid::generate()));
        std::fs::create_dir_all(&root).unwrap();
        let path = root.join("eliot.db");
        let mut store = Store::open(&path).unwrap();
        let checkout = root.to_string_lossy().into_owned();
        store.upsert_project_registration("owner", &ProjectRegistrationInput {
            id: "fixture-project".into(),
            checkout: checkout.clone(),
            repo_common_dir: checkout,
            git: None,
            profiles: vec![],
            actions: vec![],
        }, 10).unwrap();
        drop(store);
        let db = Connection::open(&path).unwrap();
        // Recreate the previous schema on this isolated copy; 227 only adds the index.
        db.execute_batch("BEGIN; DROP INDEX task_runtime_intents_first_start;
            DELETE FROM schema_migrations WHERE version=227; COMMIT;").unwrap();
        let task = ulid::Ulid::generate().to_string();
        let attempt = ulid::Ulid::generate().to_string();
        db.execute("INSERT INTO tasks(id,rev,gen,status,request,scope,kind,mode,review,depends,
            project_id,budget_root_id,creation_workflow_rev,attempts_left,wall_left_ms,
            counters,created_at,updated_at,current_attempt_id)
            VALUES (?1,2,1,'done','fixture','[]','change','direct',0,'[]',
                'fixture-project',?1,1,0,0,'{}',10,10,?2)", params![task, attempt]).unwrap();
        db.execute("INSERT INTO export_pending(task_id,rev,parent_rev,definition)
            VALUES (?1,1,NULL,'{}'),(?1,2,1,'{}')", [&task]).unwrap();
        db.execute("INSERT INTO task_attempts(task_id,gen,attempt_id,authorized_rev,role,n,status,
            budget_charge,native_work,deadline_ms,route_binding_json,created_at,updated_at)
            VALUES (?1,1,?2,2,'executor',1,'stopped','spent','observed',10,'{}',10,10)",
            params![task, attempt]).unwrap();
        for (op, rev, at, kind) in [
            ("a-later-rev", 2, 10, "start"),
            ("z-later-id", 1, 10, "start"),
            ("b-first", 1, 10, "start"),
            ("a-later-time", 1, 11, "start"),
            ("a-earlier-stop", 1, 9, "stop"),
        ] {
            db.execute("INSERT INTO task_runtime_intents(op_id,task_id,rev,gen,attempt_id,kind,
                state,scope_json,created_at,updated_at)
                VALUES (?1,?2,?3,1,?4,?5,'applied','{}',?6,?6)",
                params![op, task, rev, attempt, kind, at]).unwrap();
        }
        let lookup = "SELECT op_id FROM task_runtime_intents WHERE task_id=?1 AND gen=1
            AND attempt_id=?2 AND kind='start' ORDER BY created_at,rev,op_id LIMIT 1";
        let first = |db: &Connection| {
            db.query_row(lookup, params![task, attempt], |row| row.get::<_, String>(0)).unwrap()
        };
        assert_eq!(first(&db), "b-first");
        drop(db);
        drop(Store::open(&path).unwrap());

        let db = Connection::open(&path).unwrap();
        assert_eq!(first(&db), "b-first");
        let version: i64 = db.query_row("SELECT max(version) FROM schema_migrations", [], |r| r.get(0)).unwrap();
        assert_eq!(version, 227);
        {
            let mut stmt = db.prepare(&format!("EXPLAIN QUERY PLAN {lookup}")).unwrap();
            let plan = stmt.query_map(params![task, attempt], |r| r.get::<_, String>(3)).unwrap()
                .collect::<rusqlite::Result<Vec<_>>>().unwrap();
            assert!(plan.iter().any(|line| line.contains("task_runtime_intents_first_start")), "{plan:?}");
            assert!(!plan.iter().any(|line| line.contains("USE TEMP B-TREE")), "{plan:?}");
        }
        drop(db);
        std::fs::remove_dir_all(root).unwrap();
    }


    #[cfg(test)]
    #[test]
    fn context_expiry_probe_only_observes_due_unclaimed_next_input() {
        super::register_test_harness_metadata();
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
                    id, turn, serde_json::json!({"point": point, "expires_at_ms": deadline}).to_string(),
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
        super::register_test_harness_metadata();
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
        assert!(writer.release_expired_provider_holds(100, 64).unwrap().is_empty());
        assert!(reader.has_expired_provider_holds(101).unwrap());
        drop(db);
        drop(reader);
        drop(writer);
        std::fs::remove_file(path).unwrap();
    }
}
