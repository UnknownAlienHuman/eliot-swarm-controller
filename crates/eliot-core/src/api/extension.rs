//! Accepted owner configuration and the revision-bound extension projection.

use super::{ProcessRestrictions, validate_absolute_setting_path};
use crate::{Error, ErrorCode, Result};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

pub const EXTENSION_CONFIG_SECTIONS: &[&str] = &["extensions", "process_profiles"];

#[derive(schemars::JsonSchema, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ExtensionConfig {
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub extensions: BTreeMap<String, String>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub process_profiles: BTreeMap<String, ProcessProfile>,
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProcessProfile {
    pub executable: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub args: Vec<String>,
    /// Absent means the invoking CLI's working directory.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pass_env: Vec<String>,
    #[serde(default, skip_serializing_if = "ProcessRestrictions::is_empty")]
    pub process_requirements: ProcessRestrictions,
}

fn validate_name(name: &str) -> Result<()> {
    if !(1..=128).contains(&name.len())
        || name.starts_with('-')
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
    {
        return Err(Error::new(
            ErrorCode::Invalid,
            "invalid extension or process profile name",
        ));
    }
    Ok(())
}

impl ProcessProfile {
    fn validate(&self) -> Result<()> {
        validate_absolute_setting_path(&self.executable).map_err(|reason| {
            Error::new(ErrorCode::Invalid, format!("extension executable {reason}"))
        })?;
        if let Some(cwd) = &self.cwd {
            validate_absolute_setting_path(cwd).map_err(|reason| {
                Error::new(ErrorCode::Invalid, format!("extension cwd {reason}"))
            })?;
        }
        if self.args.len() > 64
            || self
                .args
                .iter()
                .any(|arg| arg.len() > 4096 || arg.contains('\0'))
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "invalid extension argv prefix",
            ));
        }
        let mut names = BTreeSet::new();
        if self.pass_env.len() > 64
            || self.pass_env.iter().any(|name| {
                let uppercase = name.to_ascii_uppercase();
                !(1..=256).contains(&name.len())
                    || name.starts_with(|c: char| c.is_ascii_digit())
                    || !name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
                    || uppercase.starts_with("ELIOT_")
                    || uppercase == "SYSTEMROOT"
                    || !names.insert(uppercase)
            })
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "invalid, duplicate or reserved extension environment name",
            ));
        }
        Ok(())
    }

    pub fn validate_foreground(&self) -> Result<()> {
        self.validate()?;
        if !self.process_requirements.is_empty() {
            return Err(Error::new(
                ErrorCode::Unsupported,
                "extension foreground launch cannot provide the required process restrictions",
            ));
        }
        Ok(())
    }
}

impl ExtensionConfig {
    pub fn validate(&self) -> Result<()> {
        if self.extensions.len() > 256 || self.process_profiles.len() > 256 {
            return Err(Error::new(
                ErrorCode::Invalid,
                "too many extensions or process profiles",
            ));
        }
        for (id, profile) in &self.process_profiles {
            validate_name(id)?;
            profile.validate()?;
        }
        for (name, profile_id) in &self.extensions {
            validate_name(name)?;
            if !self.process_profiles.contains_key(profile_id) {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "extension refers to an unknown process profile",
                ));
            }
        }
        Ok(())
    }

    pub fn from_toml(source: &str) -> Result<Self> {
        let definition: Self = toml::from_str(source)
            .map_err(|_| Error::new(ErrorCode::Invalid, "invalid extension configuration TOML"))?;
        definition.validate()?;
        Ok(definition)
    }

    pub fn to_toml(&self) -> Result<String> {
        toml::to_string(self).map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "extension configuration could not be exported",
            )
        })
    }
}

#[derive(schemars::JsonSchema, Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConfigGetRequest {}

#[derive(schemars::JsonSchema, Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConfigGetResponse {
    pub config_rev: i64,
    pub definition: ExtensionConfig,
}

#[derive(schemars::JsonSchema, Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConfigEditRequest {
    pub id: String,
    pub expected_rev: i64,
    pub definition: ExtensionConfig,
}

#[derive(schemars::JsonSchema, Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConfigExtensionRequest {
    pub name: String,
    pub expected_rev: i64,
}

impl ConfigExtensionRequest {
    pub fn validate(&self) -> Result<()> {
        validate_name(&self.name)?;
        if self.expected_rev < 0 {
            return Err(Error::new(
                ErrorCode::Invalid,
                "invalid extension configuration revision",
            ));
        }
        Ok(())
    }
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConfigExtensionResponse {
    pub config_rev: i64,
    pub name: String,
    pub profile_id: String,
    pub profile: ProcessProfile,
}
