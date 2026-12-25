#![cfg(target_os = "linux")]
use serde_json::Value;
use std::{fs, path::{Path, PathBuf}, process::{Command, Output}, thread, time::{Duration, Instant}};
const SHA: &str = "6fccddc818da61d8aa9f42ae255e74f0795d990c";
const EXE: &str = env!("CARGO_BIN_EXE_swarm");
fn cli(data: Option<&Path>, args: &[&str]) -> Output {
    let mut cmd = Command::new(EXE);
    cmd.arg("--json");
    if let Some(dir) = data { cmd.arg("--data-dir").arg(dir); }
    cmd.args(args).output().unwrap()
}
fn json(output: Output) -> Value {
    assert!(output.status.success(), "{} stdout={} stderr={}", output.status,
        String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
    serde_json::from_slice(&output.stdout).unwrap()
}
fn birth(pid: u64) -> Option<String> {
    let stat = fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    let mut fields = stat.rsplit_once(')')?.1.split_whitespace();
    if fields.next()? == "Z" { return None; }
    Some(fields.nth(18)?.to_owned())
}
struct Running { data: PathBuf, pid: u64, birth: String }
impl Drop for Running {
    fn drop(&mut self) {
        if birth(self.pid).as_deref() == Some(self.birth.as_str()) {
            let _ = cli(Some(&self.data), &["daemon","stop","--drain"]);
        }
    }
}
fn snapshot(data: &Path) -> Vec<u8> {
    let out = Command::new("sqlite3").args(["-batch","-bail","-readonly","-cmd",".timeout 10000"])
        .arg(data.join("eliot.db")).arg(r#"
            PRAGMA query_only=ON;
            BEGIN;
            SELECT 'plan|'||id AS row FROM cleanup_plans
            UNION ALL SELECT 'apply|'||id FROM writes WHERE method='cleanup.apply'
            UNION ALL SELECT 'event|'||kind||'|'||seq FROM events WHERE kind IN ('cleanup.automatic','cleanup.sweep.decisions')
            UNION ALL SELECT 'notice|'||id FROM commands WHERE verb='notify' AND json_extract(args,'$.title')='Automatic cleanup sweep'
            ORDER BY row;
            COMMIT;
        "#).output().unwrap();
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
    out.stdout
}
#[test]
fn automatic_cleanup_is_quiet_for_a_full_hour() {
    assert!(Command::new("sqlite3").arg("--version").output().unwrap().status.success());
    let root = PathBuf::from(std::env::var_os("RUNNER_TEMP").unwrap())
        .join(format!("quiet-cleanup-{}",ulid::Ulid::generate()));
    let stand = json(cli(None,&["stand","up","--root",root.to_str().unwrap(),"--binary",EXE]));
    assert_eq!(stand["state"],"ready");
    let pid = stand["pid"].as_u64().unwrap();
    let data = PathBuf::from(stand["data_dir"].as_str().unwrap());
    assert!(data.canonicalize().unwrap().starts_with(root.canonicalize().unwrap()));
    let running = Running { data, pid, birth: birth(pid).unwrap() };
    let status = || {
        let s = json(cli(Some(&running.data), &["status"]));
        assert_eq!(s["build_identity"]["git_sha"].as_str(), Some(SHA));
        s["automatic_cleanup"].clone()
    };
    let until = Instant::now() + Duration::from_secs(150);
    let warm = loop {
        let s = status();
        assert_eq!(s["enabled"],true);
        assert!(s["config_error"].is_null());
        if s["last_sweep"]["plan_only"].as_bool() == Some(false) && s["last_sweep"]["error_code"].is_null() { break s; }
        assert!(Instant::now()<until,"no post-DRY sweep: {s}");
        thread::sleep(Duration::from_secs(3));
    };
    let before = snapshot(&running.data);
    let t0 = Instant::now();
    thread::sleep(Duration::from_secs(3601));
    let elapsed = t0.elapsed();
    let after = snapshot(&running.data);
    let last = status();
    assert_eq!(birth(pid).as_deref(),Some(running.birth.as_str()));
    assert!(elapsed >= Duration::from_secs(3600));
    assert_eq!(last["enabled"],true);
    assert!(last["config_error"].is_null());
    assert_eq!(last["last_sweep"]["plan_only"],false);
    assert!(last["last_sweep"]["error_code"].is_null());
    let delta = last["last_sweep"]["finished_at"].as_i64().unwrap()-warm["last_sweep"]["finished_at"].as_i64().unwrap();
    assert!(delta >= 3_000_000,"normal sweeps did not advance: {last}");
    assert_eq!(String::from_utf8_lossy(&after),String::from_utf8_lossy(&before));
    let stop = json(cli(Some(&running.data), &["daemon","stop","--drain"]));
    assert_eq!(stop["state"],"applied");
    let until = Instant::now() + Duration::from_secs(20);
    while birth(pid).as_deref() == Some(running.birth.as_str()) {
        assert!(Instant::now()<until,"same daemon failed to drain");
        thread::sleep(Duration::from_millis(100));
    }
    eprintln!("quiet_cleanup_hour pid={pid} elapsed_s={:.3} sweep_delta_ms={delta} new_plan=0 new_apply=0 new_event=0 new_decision=0 new_notice=0 drain=applied",elapsed.as_secs_f64());
}
