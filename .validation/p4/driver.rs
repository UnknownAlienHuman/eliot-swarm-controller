#![cfg(windows)]
use eliot_client::platform::windows::{
    current_process_in_job, filetime_ticks, observed_process_state, open_observed_process,
    run_foreground_executable, create_private_file_new, owned_scope, ProcessHandle,
};
use eliot_core::ProcessState;
use serde_json::json;
use std::{env, ffi::{OsStr, OsString}, fs, net::TcpListener, os::windows::io::AsHandle, path::{Path, PathBuf}, time::Duration};
use swarm_local_model::{endpoint::Endpoint, instance::{Identity, Receipt}, state::State};

struct Scope {
    config: PathBuf,
    endpoint: Endpoint,
    nonce: String,
}

impl Scope {
    fn setup(root: &Path, exe: &Path, name: &str, port: u16) -> Self {
        let nonce = uuid_like_nonce();
        let server = root.join(format!("{name}-server.json"));
        let cfg = root.join(format!("{name}-ext.json"));
        let log = root.join(format!("{name}-log"));
        let alias = format!("inert-{name}");
        fs::write(&server, json!({
            "server":{"host":"127.0.0.1","port":port}, "models":[{"alias":alias,"max-context":4096}],
            "fixture_nonce":nonce, "fixture_lifetime_s":120,
        }).to_string()).unwrap();
        fs::write(&cfg, json!({"backend":"basalt","exe":exe,"config":server,"log_dir":log,
            "swarm_data_dir":root,"load_timeout_s":8}).to_string()).unwrap();
        Self { config:cfg, endpoint:Endpoint::new("127.0.0.1", port).unwrap(), nonce }
    }

    fn command(&self, executable: &Path, root: &Path, action: &str) -> i32 {
        let args: [OsString; 5] = [
            "--config".into(), self.config.as_os_str().to_owned(),
            "--data-dir".into(), root.as_os_str().to_owned(), action.into(),
        ];
        let environment = ["SystemRoot", "Path", "TEMP", "TMP"].into_iter()
            .filter_map(|key| env::var_os(key).map(|value| (key.to_owned(), value))).collect();
        run_foreground_executable(executable, &args, Some(root), environment).unwrap()
    }

    fn receipt(&self, root: &Path) -> Option<Receipt> {
        State::lock(root, &self.config).unwrap().read().unwrap()
    }

    fn observe(&self, root: &Path) -> (Receipt, Identity, ProcessHandle) {
        let record = self.receipt(root).expect("owned launch receipt");
        let (launch, identity) = record.bound_identity(record.binding()).unwrap();
        let observed = owned_scope::Identity {
            launch, pid: identity.pid, birth_filetime: identity.birth,
        };
        let wrong_birth = owned_scope::Identity { birth_filetime: identity.birth + 1, ..observed };
        assert!(owned_scope::ObservedJob::open(wrong_birth).is_err());
        let job = owned_scope::ObservedJob::open(observed).expect("reopen exact Job after launcher exit");
        assert!(!job.is_empty().unwrap());
        let (held, birth, _, _) = open_observed_process(identity.pid).unwrap();
        assert_eq!(filetime_ticks(birth), identity.birth);
        assert!(matches!(observed_process_state(&held).unwrap(), ProcessState::Running));
        (record, identity, held)
    }

    async fn endpoint_matches(&self, id: Identity) {
        let status = self.endpoint.status().await.unwrap();
        assert_eq!(status["fixture_nonce"], self.nonce);
        assert_eq!(status["fixture_pid"], id.pid);
    }
}

async fn restart_in_job(scope: &Scope, exe: &Path, root: &Path) {
    use std::io::Write;
    let launch = ulid::Ulid::generate();
    let log_path = root.join("negative-restart.log");
    let mut intent = create_private_file_new(&root.join("negative-restart.intent")).unwrap();
    let output = create_private_file_new(&log_path).unwrap();
    let input = fs::File::open("NUL").unwrap();
    let env_block = vec![("SystemRoot".to_owned(), env::var_os("SystemRoot").unwrap())];
    let prepared = owned_scope::prepare(launch, exe, &[
        OsStr::new("--config"), scope.config.as_os_str(), OsStr::new("--data-dir"),
        root.as_os_str(), OsStr::new("restart"),
    ], root, env_block, [input.as_handle(), output.as_handle(), output.as_handle()], || {
        writeln!(intent, "{launch}").unwrap();
        intent.sync_all().unwrap();
        Ok(())
    }).unwrap();
    let id = prepared.identity();
    let (held,birth,_,_) = open_observed_process(id.pid).unwrap();
    assert_eq!(filetime_ticks(birth), id.birth_filetime);
    let job = prepared.commit(id).unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(8);
    while matches!(observed_process_state(&held).unwrap(), ProcessState::Running) {
        assert!(tokio::time::Instant::now() < deadline, "in-Job restart did not return");
        tokio::time::sleep_until(deadline.min(tokio::time::Instant::now() + Duration::from_millis(25))).await;
    }
    drop(job);
    drop(output);
    let diagnostic = fs::read_to_string(log_path).unwrap();
    assert!(diagnostic.contains("outside an existing Windows Job"), "{diagnostic}");
}

fn uuid_like_nonce() -> String {
    format!("{:032x}", u128::from(ulid::Ulid::generate()))
}

async fn suite() {
    let inherited = current_process_in_job().unwrap();
    println!("P4-FIXTURE supervisor inherited: {inherited}");
    let mut args = env::args_os().skip(1).map(PathBuf::from);
    let root = args.next().unwrap().canonicalize().unwrap();
    let local = args.next().unwrap().canonicalize().unwrap();
    let inert = args.next().unwrap().canonicalize().unwrap();
    assert!(args.next().is_none());
    let a_port = TcpListener::bind(("127.0.0.1",0)).unwrap();
    let b_port = TcpListener::bind(("127.0.0.1",0)).unwrap();
    let a = Scope::setup(&root, &inert, "a", a_port.local_addr().unwrap().port());
    let b = Scope::setup(&root, &inert, "b", b_port.local_addr().unwrap().port());
    drop(a_port);
    assert_eq!(a.command(&local, &root, "up"), 0);
    let (old_a, a_id, a_handle) = a.observe(&root);
    drop(b_port);
    assert_eq!(b.command(&local, &root, "up"), 0);
    let (old_b, b_id, b_handle) = b.observe(&root);
    assert_ne!(a_id, b_id);
    assert_ne!(old_a.launch().unwrap(), old_b.launch().unwrap());
    assert_eq!(old_a.binding().executable, old_b.binding().executable);
    a.endpoint_matches(a_id).await;
    b.endpoint_matches(b_id).await;
    assert_eq!(a.command(&local, &root, "up"), 1);
    assert_eq!(a.receipt(&root).unwrap(), old_a);
    assert_eq!(a.command(&local, &root, "down"), 0);
    assert!(matches!(observed_process_state(&a_handle).unwrap(), ProcessState::Exited));
    assert!(a.receipt(&root).is_none());
    assert_eq!(b.receipt(&root).unwrap(), old_b);
    assert!(matches!(observed_process_state(&b_handle).unwrap(), ProcessState::Running));
    b.endpoint_matches(b_id).await;
    if inherited {
        assert_eq!(b.command(&local, &root, "restart"), 1);
    } else {
        restart_in_job(&b, &local, &root).await;
    }
    assert_eq!(b.receipt(&root).unwrap(), old_b);
    assert!(matches!(observed_process_state(&b_handle).unwrap(), ProcessState::Running));
    b.endpoint_matches(b_id).await;
    if inherited {
        assert_eq!(b.command(&local, &root, "down"), 0);
        assert!(matches!(observed_process_state(&b_handle).unwrap(), ProcessState::Exited));
    } else {
        assert_eq!(b.command(&local, &root, "restart"), 0);
        assert!(matches!(observed_process_state(&b_handle).unwrap(), ProcessState::Exited));
        let (new_b, new_id, new_handle) = b.observe(&root);
        assert_ne!(old_b.launch().unwrap(), new_b.launch().unwrap());
        assert_ne!(b_id, new_id);
        b.endpoint_matches(new_id).await;
        assert_eq!(b.command(&local, &root, "down"), 0);
        assert!(matches!(observed_process_state(&new_handle).unwrap(), ProcessState::Exited));
    }
    assert!(b.receipt(&root).is_none());
    println!("P4 runtime fixture: same EXE, distinct exact launch receipts, down A preserved B, inherited restart refused untouched");
}

#[tokio::main(flavor="current_thread")]
async fn main() {
    suite().await;
}
