cat >> crates/eliot-store/src/lib.rs <<'RUST'

#[cfg(feature = "provider-clock-test-fixture")]
impl Store {
    pub fn scratch_seed_planned_start(&mut self, scope: &eliot_core::CommandScope, at: i64, fanout: usize) {
        use rusqlite::params;
        let namespace = self.custody_namespace().unwrap();
        let tx = self.connection.transaction().unwrap();
        tx.execute(
            "INSERT INTO tasks(id,rev,gen,status,request,scope,kind,mode,review,depends,
                 project_id,budget_root_id,creation_workflow_rev,attempts_left,wall_left_ms,
                 counters,created_at,updated_at,current_attempt_id)
             VALUES (?1,1,1,'claimed','fixture','[]','report','direct',0,'[]',
                 'fixture-project',?1,1,0,0,'{}',?3,?3,?2)",
            params![scope.task,scope.attempt_id,at],
        ).unwrap();
        tx.execute(
            "INSERT INTO task_attempts(task_id,gen,attempt_id,authorized_rev,role,n,status,
                 budget_charge,native_work,deadline_ms,route_binding_json,created_at,updated_at)
             VALUES (?1,1,?2,1,'executor',1,'starting','reserved','unknown',?3,'{}',?3,?3)",
            params![scope.task,scope.attempt_id,at],
        ).unwrap();
        tx.execute(
            "INSERT OR IGNORE INTO task_attempt_custody(task_id,gen,attempt_id,custody_namespace,updated_at)
             VALUES (?1,1,?2,?3,?4)", params![scope.task,scope.attempt_id,namespace,at],
        ).unwrap();
        tx.execute(
            "INSERT INTO task_runtime_intents(op_id,task_id,rev,gen,attempt_id,kind,state,scope_json,created_at,updated_at)
             VALUES (?1,?2,1,1,?3,'start','planned',?4,?5,?5)",
            params![scope.op_id,scope.task,scope.attempt_id,serde_json::to_string(scope).unwrap(),at],
        ).unwrap();
        for _ in 0..fanout {
            let key = ulid::Ulid::generate().to_string();
            tx.execute(
                "INSERT INTO tasks(id,rev,gen,status,held_reason,request,scope,kind,mode,review,
                    depends,project_id,budget_root_id,creation_workflow_rev,attempts_left,wall_left_ms,
                    counters,created_at,updated_at,plan_ready)
                 VALUES (?1,1,0,'held','children','fixture','[]','report','aggregate',0,
                     '[]','other-project',?1,1,0,0,'{}',?2,?2,0)",
                params![key,at],
            ).unwrap();
        }
        tx.commit().unwrap();
    }
}

RUST
python3 - <<'PY'
from pathlib import Path
p = Path('crates/eliot-daemon/src/router/command/task_execution/controller.rs')
s = p.read_text()
def edit(marker, new):
    global s
    assert s.count(marker) == 1, marker
    s = s.replace(marker, new)
edit('                initial = false;', '                initial = false;\n                #[cfg(test)]\n                scratch_signal("boot", None);')
candidate = 'let mut dependency_read = JoinSet::new();' in s
before = '            let (next, in_flight) = self\n                .read_task_wakes'
membership = 'dependencies.accounts' if candidate else 'wakes.accounts'
edit(before, '            #[cfg(test)]\n            if let Some(key) = queue.ready.iter().next() {\n                scratch_signal(if ' + membership + '.contains("fixture-account") { "mixed" } else { "exact" }, Some(key));\n            }\n' + before)
if candidate:
    before = '                dependency_read.spawn(async move {'
    edit(before, before + '''
                    #[cfg(test)]
                    if deps.accounts.contains("fixture-account") && scratch_signal("dependency_enter", None) {
                        SCRATCH_DEPENDENCY_RELEASE.notified().await;
                    }''')
    before = '                    for key in keys {'
    edit(before, '                    #[cfg(test)]\n                    scratch_signal("dependency_exit", None);\n' + before)
else:
    before = '        let (keys, parents, deadlines, in_flight, through, worktrees) = self'
    edit(before, '''        #[cfg(test)]
        let scratch_mixed = wakes.accounts.contains("fixture-account") && scratch_signal("dependency_enter", None);
        #[cfg(test)]
        if scratch_mixed {
            SCRATCH_DEPENDENCY_RELEASE.notified().await;
        }
''' + before)
    before = '        if let Some(bindings) = worktrees {'
    edit(before, '        #[cfg(test)]\n        if scratch_mixed { scratch_signal("dependency_exit", None); }\n' + before)
before = '                let worker = reconciles.spawn(async move {'
edit(before, before + '''
                    #[cfg(test)]
                    scratch_signal("reconcile", Some(&task));''')
before = '                                let worker = workers.spawn(async move {'
edit(before, before + '''
                                    #[cfg(test)]
                                    if scratch_is_scope(&work) { return std::future::pending::<Result<bool>>().await; }
                          #[cfg(test)]
                          panic!("runner must never dispatch a native effect");''')
before = '                                dispatches.insert(worker.id(), (key.clone(), dispatch));'
edit(before, before + '''
                                #[cfg(test)]
                                if scratch_signal("dispatch", Some(&key)) { assert!(scratch_is_scope(&dispatches[&worker.id()].1)); }''')
p.write_text(s)

PY
cat >> crates/eliot-daemon/src/router/command/task_execution/controller.rs <<'RUST'

#[cfg(test)]
static SCRATCH_DEPENDENCY_RELEASE: tokio::sync::Notify = tokio::sync::Notify::const_new();

#[cfg(test)]
static SCRATCH_DISPATCH: std::sync::Mutex<Option<(CommandScope, tokio::sync::mpsc::UnboundedSender<&'static str>)>> =
    std::sync::Mutex::new(None);

#[cfg(test)]
fn scratch_signal(point: &'static str, task: Option<&str>) -> bool {
    let guard = SCRATCH_DISPATCH.lock().unwrap();
    let Some((expected, signal)) = guard.as_ref() else { return false; };
    if task.is_some_and(|task| task != expected.task) { return false; }
    let _ = signal.send(point);
    true
}

#[cfg(test)]
#[tokio::test]
async fn scratch_exact_dispatch_coalesced_account() {
    use crate::rpc_latency::StoreLock;
    use eliot_core::Event;
    use eliot_core::api::{AccountDefinition, RouteDefinition, RoutesDefinition, SUPPORTED_HARNESSES};
    use eliot_store::{ProjectionReaders, ProjectRegistrationInput, SettingsRouteUpdate, Store};
    use std::sync::Arc;

    crate::register_test_harness_metadata();
    let id = || ulid::Ulid::generate().to_string();
    let mut results: std::collections::BTreeMap<(usize, bool), Vec<u128>> = Default::default();
    for (fanout, mixed) in (0..5).flat_map(|i| if i%2==0 {
        [(0,false),(1000,true),(1000,false),(0,true)]
    } else {
        [(0,true),(1000,false),(1000,true),(0,false)]
    }) {
        let root = std::env::temp_dir().join(format!("swarm-wake-dispatch-{}", id()));
        std::fs::create_dir(&root).unwrap();
        let path = root.join("eliot.db");
        let at = now_ms();
        let mut db = Store::open(&path).unwrap();
        db.upsert_project_registration("owner", &ProjectRegistrationInput {
            id: "fixture-project".into(), checkout: root.to_string_lossy().into_owned(),
            repo_common_dir: root.to_string_lossy().into_owned(), git: None,
            profiles: vec![], actions: vec![],
        }, at).unwrap();
        let mut routes = RoutesDefinition {
            account: [("fixture-account".into(), AccountDefinition { max_live: 1, reserve: 0 })].into(),
            route: vec![RouteDefinition {
                id: "fixture-route".into(), harness: SUPPORTED_HARNESSES[0].into(),
                model: "fixture".into(), family: "fixture".into(), account: "fixture-account".into(),
                priority: 0, fallback: vec![], price: serde_json::json!("unknown"),
                verified_version: "1".into(), legacy_profile: None,
            }],
            ..RoutesDefinition::default()
        };
        let mut other_route = routes.route[0].clone();
        other_route.id = "other-route".into();
        other_route.model = "other-model".into();
        other_route.account = "other-account".into();
        let other_profile = other_route.qualification_profile().to_owned();
        assert_ne!(routes.route[0].qualification_profile(), other_profile);
        routes.account.insert("other-account".into(), AccountDefinition {max_live: 1, reserve: 0});
        routes.route.push(other_route);
        db.bootstrap_definitions(Some(&eliot_core::api::WorkflowDefinition::default()),
            Some(SettingsRouteUpdate { expected_rev: 0, definition: routes }), false, None).unwrap();
        let other_root = root.join("other-checkout");
        std::fs::create_dir_all(&other_root).unwrap();
        let checkout = other_root.to_string_lossy().into_owned();
        db.upsert_project_registration("owner", &ProjectRegistrationInput {
            id: "other-project".into(), checkout: checkout.clone(), repo_common_dir: checkout,
            git: None, profiles: vec![other_profile], actions: vec![],
        }, at).unwrap();
        let store = Arc::new(StoreLock::new(db, ProjectionReaders::new(path.clone())));
        let bus = Bus::new(64);
        let (router, workspaces) = Router::new(root, id(), store, bus.clone(),
            crate::config::MailConfig::default(), &crate::config::DaemonConfig::default(), None).unwrap();
        let scope = CommandScope { task: id(), rev: 1, r#gen: 1, op_id: id(), attempt_id: id() };
        let (signal, mut observed) = tokio::sync::mpsc::unbounded_channel();
        *SCRATCH_DISPATCH.lock().unwrap() = Some((scope.clone(), signal));
        let (end, shutdown) = tokio::sync::watch::channel(false);
        let (admit, _inventory) = tokio::sync::mpsc::channel(1);
        let controller_bus = bus.clone();
        let running = tokio::spawn(async move {
            router.run_task_controller(&workspaces, &controller_bus, shutdown, admit).await
        });
        assert_eq!(tokio::time::timeout(Duration::from_secs(10), observed.recv()).await.unwrap(), Some("boot"));
        let mut seed = Store::open(&path).unwrap();
        seed.scratch_seed_planned_start(&scope, at, fanout);
        let check = ProjectionReaders::new(path.clone());
        let empty = std::collections::HashSet::new();
        let wake = |account: &str| check.read(|s| s.task_dependency_keys(
            &std::collections::HashSet::from([account.to_owned()]), &empty, &empty, &empty, false)).unwrap();
        assert!(wake("fixture-account").is_empty());
        assert_eq!(wake("other-account").len(), fanout);
        let initial = seed.task_runtime_dispatch(&scope.task, now_ms(), |_| true).unwrap().unwrap();
        assert_eq!(initial.0, scope);
        assert!(!initial.1);
        drop(seed);
        let event = |kind: &str, data| Event {
            seq: 0, ts: at, kind: kind.into(), agent: None, subject: None, generation: None,
            source: "controller-fixture".into(), native_id: None, data, cause: None,
        };
        let mut batch = vec![event("task.start_planned", serde_json::json!({"task_id":scope.task}))];
        if mixed { batch.push(event("capacity.released", serde_json::json!({"account_id":"fixture-account"}))); }
        let started = std::time::Instant::now();
        bus.publish(&batch);
        let candidate = std::env::var("SWARM_ORDER_CANDIDATE").as_deref() == Ok("1");
        let mut ordered = Vec::new();
        while !ordered.contains(&"dispatch") {
            let point = tokio::time::timeout(Duration::from_secs(10), observed.recv()).await.unwrap().unwrap();
            if mixed && !candidate && point == "dependency_enter" {
                assert!(!ordered.contains(&"dispatch"));
                assert!(observed.try_recv().is_err());
                SCRATCH_DEPENDENCY_RELEASE.notify_one();
            }
            ordered.push(point);
        }
        let elapsed = started.elapsed().as_micros();
        if mixed && candidate {
            while !ordered.contains(&"dependency_enter") {
                ordered.push(tokio::time::timeout(Duration::from_secs(10), observed.recv()).await.unwrap().unwrap());
            }
            assert!(!ordered.contains(&"dependency_exit"));
            SCRATCH_DEPENDENCY_RELEASE.notify_one();
            assert_eq!(tokio::time::timeout(Duration::from_secs(10), observed.recv()).await.unwrap(), Some("dependency_exit"));
            ordered.push("dependency_exit");
        }
        results.entry((fanout,mixed)).or_default().push(elapsed);
        end.send_replace(true);
        running.await.unwrap().unwrap();
        *SCRATCH_DISPATCH.lock().unwrap() = None;
        if mixed && !candidate {
            assert_eq!(ordered, ["mixed", "dependency_enter", "dependency_exit", "reconcile", "dispatch"]);
        } else if !mixed {
            assert_eq!(ordered, ["exact", "reconcile", "dispatch"]);
        }
        eprintln!("CONTROLLER_FANOUT rows={fanout} mixed={mixed} bus_to_dispatch_us={elapsed} ordered={ordered:?}");
    }
    for ((rows,mixed), mut values) in results {
        assert_eq!(values.len(),5);
        values.sort_unstable();
        eprintln!("CONTROLLER_FANOUT_MEDIAN rows={rows} mixed={mixed} median_us={} samples_us={values:?}", values[2]);
    }
}

#[cfg(test)]
fn scratch_is_scope(work: &TaskDispatch) -> bool {
    let guard = SCRATCH_DISPATCH.lock().unwrap();
    match (guard.as_ref(), work) {
        (Some((expected, _)), TaskDispatch::Runtime(scope, false, ..)) => scope == expected,
        _ => false,
    }
}

RUST

