//! Windows-only owned lifecycle. Status and protocol checks are separate.

use super::{
    config::Config,
    endpoint::Health,
    instance::{Binding, Identity, Receipt},
    state::State,
};
use eliot_client::platform::windows::{
    account_profile, check_no_reparse_components, create_private_file_new, current_process_in_job,
    owned_scope::{self, ObservedJob},
};
use eliot_core::{Error, ErrorCode, Result};
use std::{
    env,
    ffi::{OsStr, OsString},
    fs::File,
    os::windows::{ffi::OsStrExt, io::AsHandle},
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

pub struct Lifecycle<'a> {
    config: &'a Config,
    state: State,
}

pub struct Start {
    pub identity: Identity,
    pub log: PathBuf,
}

fn io_failure(action: &str, error: std::io::Error) -> Error {
    Error::new(ErrorCode::PlatformIo, format!("{action}: {error}"))
}

impl<'a> Lifecycle<'a> {
    pub fn lock(config: &'a Config, root: &Path) -> Result<Self> {
        Ok(Self {
            config,
            state: State::lock(root, &config.extension_config)?,
        })
    }

    fn binding(&self) -> Result<Binding> {
        let configured = &self.config.executable;
        let executable = match configured.canonicalize() {
            Ok(path) => path,
            // A removed executable must not prevent stopping a still-bound
            // process when the original explicit path remains the same.
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => configured.clone(),
            Err(error) => return Err(io_failure("resolve Basalt executable", error)),
        };
        let executable = executable.to_str().ok_or_else(|| {
            Error::new(
                ErrorCode::Invalid,
                "local model executable path must have a Unicode spelling",
            )
        })?;
        let executable = PathBuf::from(eliot_core::display_path(executable));
        Ok(Binding {
            executable,
            server_config: self.config.server_config.clone(),
            endpoint: self.config.endpoint.base().as_str().to_owned(),
        })
    }

    pub async fn up(&self) -> Result<Start> {
        require_launch_context()?;
        let previous = self.state.read()?;
        let binding = self.binding()?;
        if let Some(receipt) = previous.as_ref()
            && open(&binding, receipt)?.is_some()
        {
            return Err(Error::new(
                ErrorCode::AlreadyExists,
                "this local model instance is still owned",
            ));
        }
        match self.config.endpoint.health().await {
            Health::Unreachable => {}
            _ => {
                return Err(Error::new(
                    ErrorCode::Busy,
                    "local endpoint is reachable or unconfirmed; no server was started",
                ));
            }
        }
        if !binding.executable.is_file() {
            return Err(Error::new(
                ErrorCode::NotFound,
                "configured Basalt executable was not found",
            ));
        }
        let working = binding
            .executable
            .parent()
            .and_then(Path::parent)
            .map(Path::to_path_buf)
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::Invalid,
                    "Basalt executable has no installation directory",
                )
            })?;
        let environment = server_environment()?;
        check_no_reparse_components(&self.config.log_dir)?;
        std::fs::create_dir_all(&self.config.log_dir)
            .map_err(|e| io_failure("create Basalt log directory", e))?;
        check_no_reparse_components(&self.config.log_dir)?;
        let launch = ulid::Ulid::generate();
        let log_path = self.config.log_dir.join(format!("serve-{launch}.log"));
        let log =
            create_private_file_new(&log_path).map_err(|e| io_failure("open new Basalt log", e))?;
        let input = File::open("NUL").map_err(|e| io_failure("open Basalt null input", e))?;
        let receipt = Receipt::intend(binding, launch)?;
        let prepared = owned_scope::prepare(
            launch,
            &receipt.binding().executable,
            &[
                OsStr::new("serve"),
                OsStr::new("--config"),
                self.config.server_config.as_os_str(),
            ],
            &working,
            &environment,
            [input.as_handle(), log.as_handle(), log.as_handle()],
            || self.state.replace(previous.as_ref(), Some(&receipt)),
        )?;
        let native = prepared.identity();
        let identity = Identity {
            pid: native.pid,
            birth: native.birth_filetime,
        };
        let bound = receipt.prepared(launch, identity)?;
        self.state.replace(Some(&receipt), Some(&bound))?;
        let _job = prepared.commit(native)?;
        let started = bound.started(launch, identity)?;
        self.state.replace(Some(&bound), Some(&started))?;
        Ok(Start {
            identity,
            log: log_path,
        })
    }

    pub fn down(&self) -> Result<()> {
        let receipt = self.state.read()?.ok_or_else(|| {
            Error::new(
                ErrorCode::NotFound,
                "no owned local model instance; external servers are unchanged",
            )
        })?;
        if let Some(job) = open(&self.binding()?, &receipt)? {
            job.stop(Instant::now() + Duration::from_secs(15))?;
        }
        self.state.replace(Some(&receipt), None)
    }

    pub async fn restart(&self) -> Result<Start> {
        require_launch_context()?;
        self.down()?;
        self.up().await
    }
}

fn require_launch_context() -> Result<()> {
    if current_process_in_job()? {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "run the Owner extension outside an existing Windows Job",
        ));
    }
    Ok(())
}

fn open(binding: &Binding, receipt: &Receipt) -> Result<Option<ObservedJob>> {
    let (launch, identity) = receipt.bound_identity(binding)?;
    ObservedJob::open(owned_scope::Identity {
        launch,
        pid: identity.pid,
        birth_filetime: identity.birth,
    })
}

fn server_environment() -> Result<Vec<u16>> {
    // Fixed listed variables only, sorted case-insensitively for CreateProcessW.
    // The actual account profile is for Basalt's cache, not a harness credential.
    let mut entries = [
        "PATH",
        "PATHEXT",
        "SYSTEMDRIVE",
        "SYSTEMROOT",
        "TEMP",
        "TMP",
        "WINDIR",
    ]
    .into_iter()
    .filter_map(|key| env::var_os(key).map(|value| (key, value)))
    .collect::<Vec<(&str, OsString)>>();
    entries.push(("USERPROFILE", account_profile()?.into_os_string()));
    entries.sort_unstable_by_key(|(key, _)| *key);
    let mut output = Vec::new();
    for (key, value) in entries {
        let value: Vec<_> = value.encode_wide().collect();
        if value.contains(&0) {
            return Err(Error::new(
                ErrorCode::Invalid,
                "local model environment contains NUL",
            ));
        }
        output.extend(
            key.encode_utf16()
                .chain([u16::from(b'=')])
                .chain(value)
                .chain([0]),
        );
    }
    output.push(0);
    Ok(output)
}
