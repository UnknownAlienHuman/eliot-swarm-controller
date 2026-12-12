//! One local instance's receipt, never inferred from endpoint replies.
use eliot_core::{Error, ErrorCode, Result};
use serde::{Deserialize, Serialize};
use std::path::PathBuf;

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Binding {
    pub executable: PathBuf,
    pub server_config: PathBuf,
    pub endpoint: String,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Identity {
    pub pid: u32,
    pub birth: u64,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
pub enum Phase {
    Intent,
    Prepared { identity: Identity },
    Started { identity: Identity },
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Receipt {
    launch: String,
    binding: Binding,
    phase: Phase,
}

fn mismatch() -> Error {
    Error::new(
        ErrorCode::Unknown,
        "local model launch receipt did not match; do not start or stop another process",
    )
}

impl Receipt {
    pub fn intend(binding: Binding, launch: ulid::Ulid) -> Result<Self> {
        if !binding.executable.is_absolute()
            || !binding.server_config.is_absolute()
            || binding.endpoint.is_empty()
            || binding.endpoint.len() > 512
        {
            return Err(mismatch());
        }
        Ok(Self {
            launch: launch.to_string(),
            binding,
            phase: Phase::Intent,
        })
    }

    pub fn launch(&self) -> Result<ulid::Ulid> {
        ulid::Ulid::from_string(&self.launch).map_err(|_| mismatch())
    }

    pub fn binding(&self) -> &Binding {
        &self.binding
    }

    pub fn phase(&self) -> Phase {
        self.phase
    }

    pub fn prepared(&self, launch: ulid::Ulid, identity: Identity) -> Result<Self> {
        if self.launch()? != launch
            || self.phase != Phase::Intent
            || identity.pid == 0
            || identity.birth == 0
        {
            return Err(mismatch());
        }
        Ok(Self {
            phase: Phase::Prepared { identity },
            ..self.clone()
        })
    }

    pub fn started(&self, launch: ulid::Ulid, identity: Identity) -> Result<Self> {
        if self.launch()? != launch || self.phase != (Phase::Prepared { identity }) {
            return Err(mismatch());
        }
        Ok(Self {
            phase: Phase::Started { identity },
            ..self.clone()
        })
    }

    /// Can only be used with a separately verified OS-held exact Job. A
    /// pending intent never authorizes opening a process by name or port.
    pub fn bound_identity(&self, binding: &Binding) -> Result<(ulid::Ulid, Identity)> {
        if self.binding() != binding {
            return Err(mismatch());
        }
        match self.phase {
            Phase::Prepared { identity } | Phase::Started { identity }
                if identity.pid != 0 && identity.birth != 0 =>
            {
                Ok((self.launch()?, identity))
            }
            _ => Err(mismatch()),
        }
    }
}
