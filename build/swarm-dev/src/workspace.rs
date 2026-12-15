use crate::Result;
use serde::Deserialize;
use std::collections::BTreeSet;
use std::env;
use std::ffi::{OsStr, OsString};
use std::io::{self, Write};
use std::path::{Path, PathBuf};

#[derive(Deserialize)]
pub(crate) struct Metadata {
    pub(crate) workspace_root: PathBuf,
    packages: Vec<Package>,
    workspace_members: BTreeSet<String>,
}

#[derive(Deserialize)]
pub(crate) struct Package {
    id: String,
    pub(crate) name: String,
    pub(crate) manifest_path: PathBuf,
    pub(crate) targets: Vec<Target>,
    dependencies: Vec<Dependency>,
}

impl Metadata {
    pub(crate) fn members(&self) -> impl Iterator<Item = &Package> {
        self.packages
            .iter()
            .filter(|package| self.workspace_members.contains(&package.id))
    }
}

pub(crate) struct Workspace {
    pub(crate) root: PathBuf,
    project_target: Option<PathBuf>,
}

impl Workspace {
    pub(crate) fn discover() -> Result<Self> {
        let current = Self {
            root: env::current_dir()?,
            project_target: None,
        };
        let output = current.capture("git", &["rev-parse", "--show-toplevel"])?;
        let path = output.strip_suffix(b"\n").unwrap_or(&output);
        Ok(Self {
            root: Path::new(git_path(path)?).canonicalize()?,
            project_target: None,
        })
    }

    #[expect(
        clippy::disallowed_types,
        reason = "dev-only Git/Cargo execution owner"
    )]
    fn command(&self, program: &str, args: &[impl AsRef<OsStr>]) -> std::process::Command {
        if self.project_target.is_some() {
            print!("== {program}");
            for arg in args {
                print!(" {}", arg.as_ref().to_string_lossy());
            }
            println!();
        }
        #[expect(clippy::disallowed_methods, reason = "dev-only local Git/Cargo")]
        let mut cmd = std::process::Command::new(program);
        cmd.args(args).current_dir(&self.root);
        if let Some(target) = &self.project_target {
            // Explicitly supply the empty wrapper on Windows too.
            cmd.env("CARGO_TARGET_DIR", target).env("RUSTC_WRAPPER", "");
        }
        cmd
    }

    pub(crate) fn capture(&self, program: &str, args: &[impl AsRef<OsStr>]) -> Result<Vec<u8>> {
        io::stdout().flush()?;
        let output = self.command(program, args).output()?;
        if output.status.success() {
            Ok(output.stdout)
        } else {
            io::stderr().write_all(&output.stderr)?;
            Err(format!("{program} exited {}", output.status).into())
        }
    }

    pub(crate) fn execute(&self, program: &str, args: &[&str]) -> Result<()> {
        let mut command = self.command(program, args);
        io::stdout().flush()?;
        let status = command.status()?;
        if status.success() {
            Ok(())
        } else {
            Err(format!("{program} exited {status}").into())
        }
    }

    pub(crate) fn commit(&self, requested: &OsStr) -> Result<String> {
        let mut revision = requested.to_os_string();
        revision.push("^{commit}");
        let resolved = self.capture(
            "git",
            &[
                OsStr::new("rev-parse"),
                OsStr::new("--verify"),
                OsStr::new("--quiet"),
                OsStr::new("--end-of-options"),
                &revision,
            ],
        )?;
        let oid = std::str::from_utf8(&resolved)?.trim_end();
        if matches!(oid.len(), 40 | 64) && oid.bytes().all(|byte| byte.is_ascii_hexdigit()) {
            Ok(oid.into())
        } else {
            Err("Git did not return a full commit ID".into())
        }
    }

    pub(crate) fn metadata(&self) -> Result<Metadata> {
        let metadata: Metadata = serde_json::from_slice(&self.capture(
            "cargo",
            &["metadata", "--no-deps", "--locked", "--format-version", "1"],
        )?)?;
        // Cargo paths share its root spelling. Windows canonical paths can add a verbatim prefix.
        if metadata.workspace_root.canonicalize()? != self.root {
            return Err("Cargo workspace root differs from the Git root".into());
        }
        if metadata.members().count() != metadata.workspace_members.len() {
            return Err("incomplete Cargo workspace metadata".into());
        }
        Ok(metadata)
    }
}

fn git_path(bytes: &[u8]) -> Result<&OsStr> {
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStrExt;
        Ok(OsStr::from_bytes(bytes))
    }
    #[cfg(not(unix))]
    {
        Ok(OsStr::new(std::str::from_utf8(bytes)?))
    }
}

fn shared(path: &Path) -> bool {
    matches!(
        path.to_str(),
        Some("Cargo.toml" | "Cargo.lock" | "rust-toolchain.toml" | "clippy.toml")
    ) || path.starts_with(".cargo")
        || path.starts_with("build/swarm-dev")
        || (path.parent() == Some(Path::new("build")) && path.extension() == Some(OsStr::new("rs")))
}

fn select(root: &Path, paths: &BTreeSet<PathBuf>, meta: &Metadata) -> Result<BTreeSet<String>> {
    if paths.iter().any(|path| shared(path)) {
        return Ok(meta.members().map(|package| package.name.clone()).collect());
    }
    let packages = meta
        .members()
        .map(|package| {
            Ok((
                package
                    .manifest_path
                    .parent()
                    .ok_or("Cargo metadata manifest has no parent")?
                    .canonicalize()?,
                &package.name,
            ))
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(paths
        .iter()
        .filter(|path| {
            path.components()
                .all(|part| matches!(part, std::path::Component::Normal(_)))
        })
        .filter_map(|path| {
            let path = root.join(path);
            packages
                .iter()
                .filter(|(directory, _)| path.starts_with(directory))
                .max_by_key(|(directory, _)| directory.components().count())
                .map(|(_, name)| (*name).clone())
        })
        .collect())
}

pub(crate) fn project_check(requested: Option<OsString>, build: bool) -> Result<()> {
    let requested = requested
        .or_else(|| env::var_os("ELIOT_TASK_BASE"))
        .filter(|base| !base.is_empty())
        .ok_or("project check: no base commit; pass one or set ELIOT_TASK_BASE")?;
    let mut ws = Workspace::discover()?;
    ws.project_target = Some(
        if let Some(root) = env::var_os("ELIOT_ARTIFACT_ROOT").filter(|value| !value.is_empty()) {
            ws.root.join(root).join("target")
        } else {
            ws.root.join("target/project-check")
        },
    );
    let base = ws.commit(&requested).map_err(|_| {
        format!(
            "project check: not a commit: {}",
            requested.to_string_lossy()
        )
    })?;
    println!("== base: {base}");
    ws.execute("cargo", &["fmt", "--check"])?;
    let tracked = ws.capture(
        "git",
        &["diff", "--no-renames", "--name-only", "-z", &base, "--"],
    )?;
    let untracked = ws.capture("git", &["ls-files", "--others", "--exclude-standard", "-z"])?;
    let paths = tracked
        .split(|byte| *byte == 0)
        .chain(untracked.split(|byte| *byte == 0))
        .filter(|path| !path.is_empty())
        .map(|path| Ok(PathBuf::from(git_path(path)?)))
        .collect::<Result<BTreeSet<_>>>()?;
    let selected = select(&ws.root, &paths, &ws.metadata()?)?;
    if selected.is_empty() {
        println!("== changed Cargo packages: (none)");
        println!("== no changed Cargo packages; build and clippy skipped");
        return Ok(());
    }
    println!(
        "== changed Cargo packages: {}",
        selected.iter().cloned().collect::<Vec<_>>().join(" ")
    );
    for name in &selected {
        if build {
            ws.execute("cargo", &["build", "--locked", "-p", name, "--all-targets"])?;
        }
        ws.execute(
            "cargo",
            &[
                "clippy",
                "--locked",
                "-p",
                name,
                "--all-targets",
                "--",
                "-D",
                "warnings",
            ],
        )?;
    }
    println!("== project check passed");
    Ok(())
}

#[derive(Deserialize)]
pub(crate) struct Target {
    pub(crate) name: String,
    pub(crate) kind: Vec<String>,
    pub(crate) src_path: PathBuf,
}

#[derive(Deserialize)]
struct Dependency {
    name: String,
    kind: Option<String>,
}

pub(crate) fn dependency_violations(meta: &Metadata) -> BTreeSet<String> {
    let local: BTreeSet<_> = meta
        .members()
        .map(|package| package.name.as_str())
        .collect();
    let mut bad = BTreeSet::new();
    for package in meta.members() {
        let name = package.name.as_str();
        let allowed: &[&str] = match name {
            "eliot" | "eliot-core" | "swarm-dev" => &[],
            "eliot-store" | "eliot-plugin" | "eliot-client" => &["eliot-core"],
            "eliot-daemon" => &["eliot-core", "eliot-store", "eliot-plugin", "eliot-client"],
            "swarm-desktop" | "swarm-local" => &["eliot-core", "eliot-client"],
            _ => &["eliot-core", "eliot-plugin"],
        };
        for dependency in &package.dependencies {
            let target = dependency.name.as_str();
            if dependency.kind.as_deref() != Some("dev")
                && local.contains(target)
                && name != "eliot"
                && !allowed.contains(&target)
            {
                bad.insert(format!("запрещено: {name} -> {target}"));
            }
            if target == "rusqlite" && name != "eliot-store" {
                bad.insert(format!(
                    "запрещено: {name} -> {target} (разрешено только eliot-store)"
                ));
            }
        }
    }
    bad
}

pub(crate) fn dependencies() -> Result<()> {
    let meta = Workspace::discover()?.metadata()?;
    let bad = dependency_violations(&meta);
    for edge in &bad {
        println!("{edge}");
    }
    println!(
        "крейтов {}, запрещённых рёбер {}",
        meta.workspace_members.len(),
        bad.len()
    );
    if bad.is_empty() {
        Ok(())
    } else {
        Err("forbidden workspace dependency".into())
    }
}
