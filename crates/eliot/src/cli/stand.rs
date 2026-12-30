//! Create and remove private local stands.

use super::operator::{start_owned_stand, stop_and_drain_stand};
use super::support::{Failure, print_value};
use eliot_client::{daemon_alive, daemon_info};
use eliot_core::api::{DEFAULT_STAND_TTL_MS, MAX_ARTIFACT_TTL_MS};
use eliot_daemon::operator::{
    STAND_MARKER, check_directory_chain, create_stand_root, remove_stand,
};
use serde_json::json;
use std::fs::{self, File};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::process::Stdio;

const MAX_PROFILE_BYTES: u64 = 1024 * 1024;
const MAX_SETTINGS_BYTES: u64 = 128 * 1024;

pub(crate) async fn up(
    root: Option<PathBuf>,
    settings: Option<PathBuf>,
    profile: Vec<String>,
    read_only_copy: Option<PathBuf>,
    binary: Option<PathBuf>,
    ttl: Option<String>,
    json_output: bool,
) -> Result<u8, Failure> {
    let read_only = read_only_copy.is_some();
    if read_only_copy.is_some() {
        eliot_daemon::operator::require_local_store_owner("stand copy")
            .map_err(Failure::for_mutation)?;
        if settings.is_some() || !profile.is_empty() || binary.is_some() {
            return Err(Failure::new(
                2,
                "--read-only-copy cannot be combined with --settings, --profile or --binary",
            ));
        }
    }
    let profiles = if read_only_copy.is_none() {
        select_profiles(settings.as_deref(), &profile)?
    } else {
        None
    };
    let ttl = ttl
        .as_deref()
        .map(eliot_daemon::operator::parse_stand_ttl_ms)
        .transpose()
        .map_err(Failure::for_read)?
        .unwrap_or(DEFAULT_STAND_TTL_MS);
    if ttl > MAX_ARTIFACT_TTL_MS {
        return Err(Failure::new(2, "Stand TTL must not exceed 30 days"));
    }
    let expires_at = eliot_client::startup::daemon_now_ms() as i64 + ttl;
    let root = match root {
        Some(path) => path,
        None => stand_base()?.join(format!("swarm-stand-{}", ulid::Ulid::generate())),
    };
    let root =
        std::path::absolute(root).map_err(|error| io_failure("resolve stand path", error))?;
    let parent = root
        .parent()
        .ok_or_else(|| Failure::new(2, "stand path has no parent directory"))?;
    check_directory_chain(parent).map_err(Failure::for_read)?;
    create_stand_root(&root).map_err(Failure::for_read)?;
    let root = root
        .canonicalize()
        .map_err(|error| io_failure("resolve stand", error))?;
    let marker = root.join(STAND_MARKER);
    let mut marker_file =
        File::create_new(&marker).map_err(|error| io_failure("create stand marker", error))?;
    marker_file
        .write_all(
            json!({"root":root,"expires_at":expires_at})
                .to_string()
                .as_bytes(),
        )
        .and_then(|()| marker_file.sync_all())
        .map_err(|error| io_failure("write stand marker", error))?;

    drop(marker_file);
    let setup = if let Some(source) = read_only_copy {
        let source = std::path::absolute(source)
            .and_then(|path| path.canonicalize())
            .map_err(|error| io_failure("resolve Store copy source", error))?;
        let destination = root.clone();
        tokio::task::spawn_blocking(move || {
            eliot_daemon::operator::copy_stand_read_only(&source, &destination)
        })
        .await
        .map_err(|error| Failure::new(4, format!("Store copy worker failed: {error}")))?
        .map_err(Failure::for_read)
    } else {
        prepare(&root, profiles).await
    };
    if let Err(error) = setup {
        remove_stand(&root).map_err(Failure::for_mutation)?;
        return Err(error);
    }

    let pid = if read_only {
        None
    } else {
        let binary = match binary {
            Some(path) => path,
            None => std::env::current_exe().map_err(|error| io_failure("locate Swarm", error))?,
        };
        let binary = binary
            .canonicalize()
            .map_err(|error| io_failure("resolve stand binary", error))?;
        Some(
            start_owned_stand(&root, &binary)
                .await
                .map_err(|mut failure| {
                    failure.message =
                        format!("{}; stand retained at {}", failure.message, root.display());
                    failure
                })?,
        )
    };
    let payload = json!({
        "state": if read_only { "read_only_copy" } else { "ready" },
        "data_dir": display(&root),
        "workspace": (!read_only).then(|| display(&root.join("repo"))),
        "pid": pid,
        "read_only": read_only,
        "expires_at":expires_at,
    });
    if json_output {
        print_value(&payload, true);
    } else {
        outln!("{}", display(&root));
    }
    Ok(0)
}

pub(crate) async fn down(path: PathBuf, json_output: bool) -> Result<u8, Failure> {
    let root =
        std::path::absolute(path).map_err(|error| io_failure("resolve stand path", error))?;
    eliot_daemon::operator::check_stand(&root).map_err(Failure::for_read)?;
    let daemon = daemon_info(&root).map_err(Failure::for_read)?;
    let pid = if let Some(daemon) = daemon {
        if daemon_alive(&daemon).map_err(Failure::for_read)?
            && let Some(blocker) = stop_and_drain_stand(&root, &daemon).await?
        {
            diag!("Stand required force shutdown: {blocker}");
        }
        Some(daemon.pid)
    } else {
        None
    };
    remove_stand(&root).map_err(Failure::for_mutation)?;
    let payload = json!({"state":"removed", "data_dir":display(&root), "daemon_pid":pid});
    if json_output {
        print_value(&payload, true);
    } else {
        outln!("Removed {}", display(&root));
    }
    Ok(0)
}

fn stand_base() -> Result<PathBuf, Failure> {
    if let Some(path) = std::env::var_os("SWARM_STANDS_ROOT").filter(|value| !value.is_empty()) {
        return Ok(PathBuf::from(path));
    }
    #[cfg(windows)]
    let base = eliot_client::platform::windows::account_profile()
        .map_err(Failure::for_read)?
        .join(".eliot-stands");
    #[cfg(unix)]
    let base = eliot_client::platform::unix::account_home()
        .map_err(Failure::for_read)?
        .join(".local")
        .join("state")
        .join("eliot-stands");
    #[cfg(not(any(windows, unix)))]
    return Err(Failure::new(
        1,
        "private stands are unsupported on this platform",
    ));
    if !base.exists() {
        fs::create_dir_all(&base).map_err(|error| io_failure("create stand directory", error))?;
    }
    check_directory_chain(&base).map_err(Failure::for_read)?;
    Ok(base)
}

async fn prepare(root: &Path, profile: Option<Vec<u8>>) -> Result<(), Failure> {
    let workspace = root.join("repo");
    fs::create_dir(&workspace).map_err(|error| io_failure("create scratch repository", error))?;
    git(&workspace, &["init", "--quiet", "--template="]).await?;
    git(
        &workspace,
        &["config", "--local", "user.name", "Swarm Stand"],
    )
    .await?;
    git(
        &workspace,
        &["config", "--local", "user.email", "stand@eliot.invalid"],
    )
    .await?;
    git(
        &workspace,
        &[
            "-c",
            "commit.gpgSign=false",
            "commit",
            "--quiet",
            "--allow-empty",
            "-m",
            "Initialize scratch repository",
        ],
    )
    .await?;
    if let Some(profile) = profile {
        eliot_daemon::operator::write_stand_config(root, &profile).map_err(Failure::for_read)?;
    }
    Ok(())
}

async fn git(workspace: &Path, args: &[&str]) -> Result<(), Failure> {
    let settings = crate::cli::local_settings::load_cli_settings_default_dir()?;
    #[expect(
        clippy::disallowed_methods,
        reason = "stand setup invokes Git to initialize its scratch repository"
    )]
    #[expect(
        clippy::disallowed_types,
        reason = "stand setup invokes Git to initialize its scratch repository"
    )]
    let mut command = tokio::process::Command::new(settings.git_program());
    #[cfg(windows)]
    eliot_plugin::native_cli::hide_console(&mut command);
    for (name, _) in std::env::vars_os() {
        if name
            .to_string_lossy()
            .to_ascii_uppercase()
            .starts_with("GIT_")
        {
            command.env_remove(name);
        }
    }
    #[cfg(windows)]
    const NULL_DEVICE: &str = "NUL";
    #[cfg(not(windows))]
    const NULL_DEVICE: &str = "/dev/null";
    let output = tokio::time::timeout(
        settings.stand_git_timeout(),
        command
            .current_dir(workspace)
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_CONFIG_GLOBAL", NULL_DEVICE)
            .args(args)
            .stdin(Stdio::null())
            .kill_on_drop(true)
            .output(),
    )
    .await
    .map_err(|_| Failure::new(5, "scratch Git setup timed out"))?
    .map_err(|error| io_failure("run scratch Git setup", error))?;
    if !output.status.success() {
        return Err(Failure::new(
            1,
            format!(
                "scratch Git setup failed: {}",
                String::from_utf8_lossy(&output.stderr).trim()
            ),
        ));
    }
    Ok(())
}

fn select_profiles(settings: Option<&Path>, names: &[String]) -> Result<Option<Vec<u8>>, Failure> {
    if names.is_empty() {
        return if settings.is_some() {
            Err(Failure::new(
                2,
                "--settings requires at least one --profile name",
            ))
        } else {
            Ok(None)
        };
    }
    let legacy_file = (settings.is_none() && names.len() == 1)
        .then(|| Path::new(&names[0]))
        .filter(|path| path.is_file());
    let source_path = settings.map(Path::to_path_buf).unwrap_or_else(|| {
        eliot_daemon::operator::inherited_agent_parent_data_dir()
            .or_else(|| eliot_client::resolve_data_dir(None).ok())
            .unwrap_or_default()
            .join("config.toml")
    });
    let source = read_settings_source(&source_path, settings.is_none())?;
    if source.is_empty() {
        if let Some(path) = legacy_file {
            return read_profile(path).map(Some);
        }
        return Err(Failure::new(
            2,
            "named profiles require an available settings file; omit --profile to use first-run defaults",
        ));
    }
    match eliot_daemon::operator::select_stand_profiles(&source, names) {
        Ok(profiles) => Ok(Some(profiles)),
        Err(_) if let Some(path) = legacy_file => read_profile(path).map(Some),
        Err(error) => Err(Failure::for_read(error)),
    }
}

fn read_settings_source(path: &Path, allow_missing: bool) -> Result<Vec<u8>, Failure> {
    let file = match File::open(path) {
        Ok(file) => file,
        Err(error) if allow_missing && error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(Vec::new());
        }
        Err(error) => return Err(io_failure("open settings file for stand profiles", error)),
    };
    let mut source = Vec::new();
    file.take(MAX_SETTINGS_BYTES + 1)
        .read_to_end(&mut source)
        .map_err(|error| io_failure("read settings file for stand profiles", error))?;
    if source.len() as u64 > MAX_SETTINGS_BYTES {
        return Err(Failure::new(2, "stand settings source exceeds 128 KiB"));
    }
    Ok(source)
}

fn read_profile(path: &Path) -> Result<Vec<u8>, Failure> {
    let mut profile = Vec::new();
    File::open(path)
        .and_then(|file| file.take(MAX_PROFILE_BYTES + 1).read_to_end(&mut profile))
        .map_err(|error| io_failure("read private profile configuration", error))?;
    if profile.len() as u64 > MAX_PROFILE_BYTES {
        return Err(Failure::new(2, "stand profile configuration exceeds 1 MiB"));
    }
    eliot_daemon::operator::validate_stand_profiles(&profile).map_err(Failure::for_read)?;
    Ok(profile)
}

fn display(path: &Path) -> String {
    eliot_core::display_path(&path.to_string_lossy())
}
fn io_failure(context: &str, error: std::io::Error) -> Failure {
    Failure::new(1, format!("{context}: {error}"))
}

pub(crate) async fn list(json: bool) -> Result<u8, Failure> {
    inventory(false, json).await
}
pub(crate) async fn prune(json: bool) -> Result<u8, Failure> {
    inventory(true, json).await
}

async fn inventory(prune: bool, json: bool) -> Result<u8, Failure> {
    let mut rows = Vec::new();
    let base = stand_base()?;
    for entry in fs::read_dir(base)
        .map_err(|e| io_failure("list stands", e))?
        .flatten()
    {
        let path = entry.path();
        if !entry.file_type().is_ok_and(|t| t.is_dir()) {
            continue;
        }
        let Ok(marker) = fs::read(path.join(STAND_MARKER)) else {
            continue;
        };
        let Ok(info) = serde_json::from_slice::<serde_json::Value>(&marker) else {
            continue;
        };
        let Some(expiry) = info["expires_at"].as_i64() else {
            continue;
        };
        let alive = daemon_info(&path)
            .map_err(Failure::for_read)?
            .as_ref()
            .map(daemon_alive)
            .transpose()
            .map_err(Failure::for_read)?
            .unwrap_or(false);
        if prune {
            if !alive && expiry <= eliot_client::startup::daemon_now_ms() as i64 {
                down(path, json).await?;
            }
        } else {
            rows.push(json!({"data_dir":display(&path),"expires_at":expiry,"alive":alive}));
        }
    }
    if !prune {
        print_value(&json!(rows), json);
    }
    Ok(0)
}
