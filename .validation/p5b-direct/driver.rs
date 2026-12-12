use serde_json::{Value, json};
use std::{
    env, fs,
    path::{Path, PathBuf},
    process::Command,
    time::{Duration, Instant},
};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    for (key, expected) in [
        ("GITHUB_ACTIONS", "true"),
        ("RUNNER_ENVIRONMENT", "github-hosted"),
        ("RUNNER_OS", "Windows"),
    ] {
        if env::var(key).as_deref() != Ok(expected) {
            return Err("not an ephemeral Windows runner".into());
        }
    }
    let token = env::var("SWARM_DIAG_TOKEN")?;
    if token.len() != 32 || !token.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err("invalid test nonce".into());
    }
    let temp =
        PathBuf::from(env::var_os("RUNNER_TEMP").ok_or("runner temp missing")?).canonicalize()?;
    let binary = env::current_exe()?.with_file_name("swarm-wmi-inert-child.exe");
    if !binary.canonicalize()?.starts_with(&temp) {
        return Err("inert executable is outside runner temp".into());
    }
    let root = temp.join(format!("swarm-p5b-parity-{token}"));
    let cwd = root.join("work 检验");
    fs::create_dir(&root)?;
    fs::create_dir(&cwd)?;

    const ARGV: &[&str] = &["", "with space", "quote\" and trailing\\", "знач=漢"];
    let mut command = Command::new(&binary);
    command.env_clear().current_dir(&cwd).args(ARGV);
    for key in [
        "SystemRoot",
        "WINDIR",
        "PATH",
        "TEMP",
        "TMP",
        "USERPROFILE",
        "COMSPEC",
        "PATHEXT",
        "GITHUB_ACTIONS",
        "RUNNER_ENVIRONMENT",
        "RUNNER_OS",
        "RUNNER_TEMP",
    ] {
        if let Some(value) = env::var_os(key) {
            command.env(key, value);
        }
    }
    command
        .env("SWARM_PARITY_ROOT", &root)
        .env("SWARM_PARITY_NONCE", &token)
        .env("SWARM_PARITY_KEEP", "знач=漢");
    println!(
        "Starting the exact inert child by CreateProcess only, with canonical cwd and filtered environment; no WMI method call."
    );
    let mut child = command.spawn()?;
    let pid = child.id();
    let waited = Instant::now() + Duration::from_secs(21);
    while child.try_wait()?.is_none() {
        if Instant::now() >= waited {
            return Err("owned diagnostic child did not self-exit".into());
        }
        std::thread::sleep(Duration::from_millis(30));
    }
    let status = child.wait()?;
    println!("Direct inert child exit: {}", status);
    let report = root.join(format!("{token}.json"));
    let evidence: Value = serde_json::from_slice(&fs::read(&report)?)?;
    if !status.success()
        || evidence["nonce"] != token
        || evidence["pid"] != pid
        || evidence["argv"] != json!(ARGV)
        || evidence["kept"] != "знач=漢"
        || !evidence["home"].is_null()
        || !evidence["filtered"].is_null()
        || Path::new(evidence["cwd"].as_str().ok_or("missing cwd")?).canonicalize()?
            != cwd.canonicalize()?
    {
        return Err("direct test did not preserve exact inert inputs".into());
    }
    fs::remove_file(report)?;
    fs::remove_dir(cwd)?;
    fs::remove_dir(root)?;
    println!("Direct fixture inputs and receipt pass; WMI behavior remains untested.");
    Ok(())
}
