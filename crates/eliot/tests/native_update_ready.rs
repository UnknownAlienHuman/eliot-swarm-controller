#![cfg(windows)]
use eliot_client::{DataDir, daemon_alive, daemon_info};
use eliot_daemon::operator::running_binary;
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

#[test]
fn public_update_ready_discards_verified_snapshot() {
    const SHA: &str = "6fccddc818da61d8aa9f42ae255e74f0795d990c";
    let exe = Path::new(env!("CARGO_BIN_EXE_swarm"));
    const OLD_SHA: &str = "d563973050faf737eb186d05bd09275c1e63a830";
    let hash = binary_sha256(exe).unwrap();
    let old_exe = std::env::var_os("SWARM_PREVIOUS_EXE").unwrap();
    let old_exe = Path::new(&old_exe);
    let old_hash = binary_sha256(old_exe).unwrap();
    assert_ne!(hash, old_hash);
    let fixture = std::env::temp_dir().join(format!("swarmupdate-{}", ulid::Ulid::generate()));
    let mut stand = Stand { root: fixture, exe, old: None };
    let log = fs::File::create(stand.root.with_extension("log")).unwrap();
    stand.old = Some(Command::new(old_exe).arg("--data-dir").arg(&stand.root)
        .args(["daemon", "--foreground"]).stdin(Stdio::null())
        .stdout(log.try_clone().unwrap()).stderr(log).spawn().unwrap());
    let old_pid = stand.old.as_ref().unwrap().id();
    let check_status = |status: &Value, sha: &str, digest: &str| {
        let identity = &status["build_identity"];
        assert_eq!(identity["git_sha"].as_str(), Some(sha));
        assert!(identity["executable_sha256"].as_str().unwrap().eq_ignore_ascii_case(digest));
    };
    wait_until(|| {
        if let Some(exit) = stand.old.as_mut().unwrap().try_wait().unwrap() {
            panic!("ordinary predecessor launch exited {exit}: {}", fs::read_to_string(stand.root.with_extension("log")).unwrap_or_default());
        }
        let status = stand.cli(&["status"]);
        if !status.status.success() { return false; }
        check_status(&json(status, false), OLD_SHA, &old_hash);
        true
    });
    stand.root = DataDir::open_existing(&stand.root).unwrap().path().to_owned();
    let old = daemon_info(&stand.root).unwrap().unwrap();
    assert_eq!(old.pid, old_pid);
    assert!(old.process_birth.strip_prefix("windows-creation-filetime:").unwrap().parse::<u64>().unwrap() > 0);
    assert!(daemon_alive(&old).unwrap());
    assert!(binary_sha256(&running_binary(&old).unwrap()).unwrap().eq_ignore_ascii_case(&old_hash));
    eprintln!("previous_sha={OLD_SHA} previous_exe_sha256={old_hash}");
    let update = json(Command::new(old_exe).arg("--data-dir").arg(&stand.root).arg("--json")
        .args(["daemon", "update", exe.to_str().unwrap(), "--wait-seconds", "60"]).output().unwrap(), false);
    eprintln!("update={update}");
    assert_eq!(update["state"], "ready");
    assert_eq!(update["previous_pid"].as_u64(), Some(u64::from(old_pid)));
    let reply_pid = update["pid"].as_u64().unwrap();
    assert!(update["sha256"].as_str().unwrap().eq_ignore_ascii_case(&hash));
    assert_eq!(update.get("backup"), Some(&Value::Null));
    assert_eq!(update.get("backup_cleanup_error"), Some(&Value::Null));
    wait_until(|| stand.old.as_mut().unwrap().try_wait().unwrap().is_some());
    assert!(!daemon_alive(&old).unwrap());
    let new = daemon_info(&stand.root).unwrap().unwrap();
    assert_eq!(reply_pid, u64::from(new.pid));
    assert_ne!(old.pid, new.pid);
    assert_ne!(old.process_birth, new.process_birth);
    assert!(new.process_birth.strip_prefix("windows-creation-filetime:").unwrap().parse::<u64>().unwrap() > 0);
    assert!(daemon_alive(&new).unwrap());
    assert!(binary_sha256(&running_binary(&new).unwrap()).unwrap().eq_ignore_ascii_case(&hash));

    let restart = update["restart_id"].as_str().unwrap();
    let health = json(stand.cli(&["daemon", "update", "--health-decision", restart]), false);
    eprintln!("health={health}");
    assert_eq!(health["state"], "ready");
    assert_eq!(health["restart_id"], restart);
    assert_eq!(health["candidate_pid"].as_u64(), Some(u64::from(new.pid)));
    let backup = Path::new(health["backup"].as_str().unwrap());
    assert_eq!(Some(fs::canonicalize(backup.parent().unwrap()).unwrap().as_path()), Some(fs::canonicalize(&stand.root).unwrap().as_path()));
    let name = backup.file_name().unwrap().to_str().unwrap();
    let id = name.strip_prefix(".eliot.db.update-").unwrap().strip_suffix(".tmp").unwrap();
    assert_eq!(id.parse::<ulid::Ulid>().unwrap().to_string(), id);
    for name in [name.to_owned(), format!("{name}-wal"), format!("{name}-shm"), format!("{name}-journal"),
        format!("control-backup-{id}.json"), format!("config.toml.update-{id}.json")] {
        assert_eq!(fs::symlink_metadata(stand.root.join(name)).unwrap_err().kind(), ErrorKind::NotFound);
    }
    check_status(&json(stand.cli(&["status"]), false), SHA, &hash);
    let stop = json(stand.cli(&["daemon", "stop", "--drain"]), true);
    eprintln!("stop={stop}");
    wait_until(|| !daemon_alive(&new).unwrap());
    stand.old = None;
    fs::remove_dir_all(&stand.root).unwrap();
    fs::remove_file(stand.root.with_extension("log")).unwrap();
}
