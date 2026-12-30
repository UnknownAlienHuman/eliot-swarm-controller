use crate::Result;
use serde::Deserialize;
use std::collections::BTreeSet;
use std::env;
use std::ffi::OsStr;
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
}

impl Workspace {
    pub(crate) fn discover() -> Result<Self> {
        let current = Self {
            root: env::current_dir()?,
        };
        let output = current.capture("git", &["rev-parse", "--show-toplevel"])?;
        let path = output.strip_suffix(b"\n").unwrap_or(&output);
        Ok(Self {
            root: Path::new(git_path(path)?).canonicalize()?,
        })
    }

    #[expect(
        clippy::disallowed_types,
        reason = "dev-only Git/Cargo execution owner"
    )]
    fn command(&self, program: &str, args: &[impl AsRef<OsStr>]) -> std::process::Command {
        #[expect(clippy::disallowed_methods, reason = "dev-only local Git/Cargo")]
        let mut cmd = std::process::Command::new(program);
        cmd.args(args).current_dir(&self.root);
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
