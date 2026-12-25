#![cfg(target_os = "linux")]
use eliot_daemon::operator::binary_sha256;
use serde_json::Value;
use std::{
    fs, io::ErrorKind, path::{Path, PathBuf},
    process::{Child, Command, Output, Stdio},
    thread, time::{Duration, Instant},
};

struct Stand { root: PathBuf, exe: &'static Path, old: Option<Child> }
impl Stand {
    fn command(&self) -> Command {
        let mut command = Command::new(self.exe);
        command.arg("--data-dir").arg(&self.root).stdin(Stdio::null());
        command
    }
    fn cli(&self, args: &[&str]) -> Output {
        self.command().arg("--json").args(args).output().unwrap()
    }
}
impl Drop for Stand {
    fn drop(&mut self) {
        if self.old.is_some() {
            let _ = self.command().args(["daemon", "stop", "--drain"]).output();
            let _ = self.old.as_mut().and_then(|child| child.try_wait().ok());
            if let Ok(log) = fs::read_to_string(self.root.with_extension("log")) {
                eprintln!("predecessor log: {log}");
            }
        }
    }
}
fn json(output: Output, pending_ok: bool) -> Value {
    assert!(output.status.success() || (pending_ok && output.status.code() == Some(6)),
        "{}\nstdout: {}\nstderr: {}", output.status,
        String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
    serde_json::from_slice(&output.stdout).unwrap()
}
fn wait_until(mut ready: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(60);
    while !ready() {
        assert!(Instant::now() < deadline, "timed out waiting for exact fixture process");
        thread::sleep(Duration::from_millis(100));
    }
}
fn process_exe(pid: u64) -> PathBuf { PathBuf::from(format!("/proc/{pid}/exe")) }

fn read_sql(root: &Path, sql: &str) -> Vec<u8> {
    let out = Command::new("sqlite3")
        .args(["-batch", "-bail", "-readonly", "-quote", "-cmd", ".timeout 10000"])
        .arg(root.join("eliot.db"))
        .arg(sql)
        .output()
        .unwrap();
    assert!(out.status.success(), "SQLite: {}", String::from_utf8_lossy(&out.stderr));
    out.stdout
}
fn assert_schema(root: &Path, version: &str, has_checkpoint: &str) {
    let schema = read_sql(root, "SELECT max(version) FROM schema_migrations; \
        SELECT instr(sql,'checkpoint_branch')>0 FROM sqlite_schema \
        WHERE type='table' AND name='integration_steps';");
    let schema = std::str::from_utf8(&schema).unwrap();
    assert_eq!(schema.lines().collect::<Vec<_>>(), [version, has_checkpoint]);
}

#[test]
fn public_update_migrates_schema_and_preserves_native_plan() {
    const SHA: &str = "0dc4111928886d3b6555d630a5f7214b6981211f";
    let exe = Path::new(env!("CARGO_BIN_EXE_swarm"));
    const OLD_SHA: &str = "227931dce9a35f09d7248c8c0b0b5e218268b480";
    let hash = binary_sha256(exe).unwrap();
    let old_exe = std::env::var_os("SWARM_PREVIOUS_EXE").unwrap();
    let old_exe = Path::new(&old_exe);
    let old_hash = binary_sha256(old_exe).unwrap();
    assert_ne!(hash, old_hash);
    let root = std::env::temp_dir().join(format!("swarmupdate-{}", ulid::Ulid::generate()));
    let mut stand = Stand { root, exe, old: None };
    let log = fs::File::create(stand.root.with_extension("log")).unwrap();
    stand.old = Some(Command::new(old_exe).arg("--data-dir").arg(&stand.root)
        .args(["daemon", "--foreground"]).stdin(Stdio::null())
        .stdout(log.try_clone().unwrap()).stderr(log).spawn().unwrap());
    let old = u64::from(stand.old.as_ref().unwrap().id());
    let check_status = |status: &Value, sha: &str, digest: &str| {
        let identity = &status["build_identity"];
        assert_eq!(identity["git_sha"].as_str(), Some(sha));
        assert!(identity["executable_sha256"].as_str().unwrap().eq_ignore_ascii_case(digest));
    };
    wait_until(|| {
        let status = stand.cli(&["status"]);
        if !status.status.success() { return false; }
        check_status(&json(status, false), OLD_SHA, &old_hash);
        true
    });
    assert_eq!(fs::read_link(process_exe(old)).unwrap(), fs::canonicalize(old_exe).unwrap());
    eprintln!("previous_sha={OLD_SHA} previous_exe_sha256={old_hash}");
    assert_schema(&stand.root, "233", "0");
    let manual = json(Command::new(old_exe).arg("--data-dir").arg(&stand.root).arg("--json")
        .args(["cleanup", "plan", "--scope", "all"]).output().unwrap(), false);
    let plan_id = manual["plan_id"].as_str().unwrap();
    assert_eq!(plan_id.parse::<ulid::Ulid>().unwrap().to_string(), plan_id);
    assert_eq!(manual["truncated"], false);
    let sql = format!("SELECT * FROM cleanup_plans WHERE id='{plan_id}';");
    let before_plan = read_sql(&stand.root, &sql);
    assert!(!before_plan.is_empty(), "public CLI plan did not reach Store");
    let update = json(stand.cli(&["daemon", "update", exe.to_str().unwrap(), "--wait-seconds", "60"]), false);
    eprintln!("update={update}");
    assert_eq!(update["state"], "ready");
    assert_eq!(update["previous_pid"].as_u64(), Some(old));
    let new = update["pid"].as_u64().unwrap();
    assert_ne!(old, new);
    assert!(update["sha256"].as_str().unwrap().eq_ignore_ascii_case(&hash));
    assert_eq!(update.get("backup"), Some(&Value::Null));
    assert_eq!(update.get("backup_cleanup_error"), Some(&Value::Null));
    wait_until(|| stand.old.as_mut().unwrap().try_wait().unwrap().is_some());
    assert!(fs::read_link(process_exe(old)).is_err());
    let new_image = fs::read_link(process_exe(new)).unwrap();
    assert!(binary_sha256(&new_image).unwrap().eq_ignore_ascii_case(&hash));

    let restart = update["restart_id"].as_str().unwrap();
    let health = json(stand.cli(&["daemon", "update", "--health-decision", restart]), false);
    eprintln!("health={health}");
    assert_eq!(health["state"], "ready");
    assert_eq!(health["restart_id"], restart);
    assert_eq!(health["candidate_pid"].as_u64(), Some(new));
    let backup = Path::new(health["backup"].as_str().unwrap());
    assert_eq!(backup.parent(), Some(stand.root.as_path()));
    let name = backup.file_name().unwrap().to_str().unwrap();
    let id = name.strip_prefix(".eliot.db.update-").unwrap().strip_suffix(".tmp").unwrap();
    assert_eq!(id.parse::<ulid::Ulid>().unwrap().to_string(), id);
    for name in [name.to_owned(), format!("{name}-wal"), format!("{name}-shm"), format!("{name}-journal"),
        format!("control-backup-{id}.json"), format!("config.toml.update-{id}.json")] {
        assert_eq!(fs::symlink_metadata(stand.root.join(name)).unwrap_err().kind(), ErrorKind::NotFound);
    }
    check_status(&json(stand.cli(&["status"]), false), SHA, &hash);
    assert_schema(&stand.root, "234", "1");
    assert_eq!(read_sql(&stand.root, &sql), before_plan);
    eprintln!("native_migration before=233 after=234 checkpoint_branch=1 retained_cleanup_plan={plan_id}");
    let stop = json(stand.cli(&["daemon", "stop", "--drain"]), true);
    eprintln!("stop={stop}");
    wait_until(|| match fs::read_link(process_exe(new)) {
        Ok(path) => { assert_eq!(path, new_image, "PID was reused"); false }
        Err(error) if error.kind() == ErrorKind::NotFound => true,
        Err(error) => panic!("cannot verify daemon exit: {error}"),
    });
    stand.old = None;
    fs::remove_dir_all(&stand.root).unwrap();
    fs::remove_file(stand.root.with_extension("log")).unwrap();
}
