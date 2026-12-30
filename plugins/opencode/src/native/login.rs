//! Store identity for native launches and exact retained-session readback.

use std::{
    ffi::OsStr,
    path::{Path, PathBuf},
};

use eliot_core::{Error, ErrorCode, Result};
use eliot_plugin::native_cli::{BoundedReadLabels, run_bounded_utf8};
use serde_json::Value;
use tokio::time::Instant;

use super::models::ReaderContext;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum SessionStore {
    Isolated,
    Environment,
    LegacyLogin,
    Native,
}

impl SessionStore {
    pub(crate) fn fresh(pass_env: Option<&Value>) -> Self {
        if pass_env
            .and_then(Value::as_array)
            .is_some_and(|names| !names.is_empty())
        {
            Self::Environment
        } else {
            Self::Native
        }
    }

    pub(crate) fn data_home(self, data_dir: &Path) -> Option<&Path> {
        (self != Self::Native).then_some(data_dir)
    }

    pub(crate) fn legacy_database(self, store_root: &Path) -> Result<Option<PathBuf>> {
        if self != Self::LegacyLogin {
            return Ok(None);
        }
        let a = &crate::settings::load()?.archive;
        let database = store_root
            .parent()
            .ok_or_else(scope_unverified)?
            .join(&a.legacy_database_dir)
            .join(&a.legacy_database_subdir)
            .join(&a.legacy_database_file);
        if !database.is_file() {
            return Err(Error::new(
                ErrorCode::NativeScopeUnverified,
                "OpenCode retained session login database is unavailable",
            ));
        }
        Ok(Some(database))
    }

    fn private_scope(self, data_dir: &Path) -> String {
        let a = crate::settings::load_or_defaults().archive;
        let hash = scope_hash(data_dir);
        match self {
            Self::Isolated => format!("{}{hash:016x}", a.isolated_scope_prefix),
            Self::Environment => format!("{}{hash:016x}", a.environment_scope_prefix),
            Self::LegacyLogin => format!("{}{hash:016x}", a.login_scope_prefix),
            Self::Native => unreachable!("native scope also binds the resolved database"),
        }
    }

    pub(crate) fn retained(scope: &str, data_dir: &Path) -> Result<Self> {
        if !data_dir.is_dir() {
            return Err(scope_unverified());
        }
        // The native path is verified with the actual child environment before ACP starts.
        if scope.starts_with(&crate::settings::load()?.archive.native_scope_prefix) {
            return Ok(Self::Native);
        }
        [Self::Isolated, Self::Environment, Self::LegacyLogin]
            .into_iter()
            .find(|store| store.private_scope(data_dir) == scope)
            .ok_or_else(scope_unverified)
    }

    pub(crate) async fn bind_scope(
        self,
        program: &OsStr,
        context: &ReaderContext<'_>,
        data_dir: &Path,
        retained: Option<&str>,
        deadline: Instant,
    ) -> Result<String> {
        if self != Self::Native {
            return Ok(self.private_scope(data_dir));
        }
        let database = Self::resolved_database(program, context, deadline).await?;
        let scope = native_scope(data_dir, &database);
        if retained.is_some_and(|previous| previous != scope || !database.is_file()) {
            return Err(scope_unverified());
        }
        Ok(scope)
    }

    /// A presence query cannot use a newly created database as negative
    /// evidence. Pin ACP to this verified path for every retained store kind.
    pub(crate) async fn presence_database(
        self,
        program: &OsStr,
        context: &ReaderContext<'_>,
        data_dir: &Path,
        retained: &str,
        deadline: Instant,
    ) -> Result<PathBuf> {
        let resolved = Self::resolved_database(program, context, deadline).await?;
        let canonical = |path: &Path| std::fs::canonicalize(path).map_err(|_| scope_unverified());
        let database = canonical(&resolved)?;
        let metadata = std::fs::metadata(&database).map_err(|_| scope_unverified())?;
        if !metadata.is_file() || metadata.len() == 0 {
            return Err(scope_unverified());
        }
        // retained() has already matched the private directory digest.
        let matches = match self {
            Self::Native => native_scope(data_dir, &resolved) == retained,
            Self::LegacyLogin => {
                let expected = context.database.ok_or_else(scope_unverified)?;
                database == canonical(expected)?
            }
            Self::Environment | Self::Isolated => database.starts_with(canonical(data_dir)?),
        };
        if !matches {
            return Err(scope_unverified());
        }
        Ok(database)
    }

    /// Ask the installed OpenCode binary for the database selected by this
    /// exact command environment. The command is read-only and bounded.
    pub(crate) async fn resolved_database(
        program: &OsStr,
        context: &ReaderContext<'_>,
        deadline: Instant,
    ) -> Result<PathBuf> {
        let settings = crate::settings::load()?;
        let mut command = context.command(program);
        command.args(&settings.archive.database_path_args);
        let output = run_bounded_utf8(
            command,
            settings.archive.database_path_max_bytes,
            deadline,
            &BoundedReadLabels {
                start: "OpenCode database path reader could not start",
                deadline: "OpenCode database path reader did not finish before its deadline",
                unreadable: "OpenCode database path was unreadable",
                status: "OpenCode database path was unreadable",
            },
        )
        .await?;
        let path = output.trim();
        if !Path::new(path).is_absolute() || path.lines().count() != 1 {
            return Err(scope_unverified());
        }
        Ok(PathBuf::from(path))
    }
}

fn native_scope(data_dir: &Path, database: &Path) -> String {
    format!(
        "{}{:016x}:{:016x}",
        crate::settings::load_or_defaults()
            .archive
            .native_scope_prefix,
        scope_hash(data_dir),
        scope_hash(database)
    )
}

fn scope_hash(path: &Path) -> u64 {
    let path = path.to_string_lossy();
    let canonical = if cfg!(windows) {
        path.to_lowercase()
    } else {
        path.into_owned()
    };
    eliot_core::fnv1a64(&canonical)
}

fn scope_unverified() -> Error {
    Error::new(
        ErrorCode::NativeScopeUnverified,
        "OpenCode retained session belongs to a different or unavailable native store",
    )
}
