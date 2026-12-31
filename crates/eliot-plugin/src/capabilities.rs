//! Shared application of adapter-declared profile and instruction defaults.

use eliot_core::ErrorCode;
use eliot_core::api::harness::{
    AdhocAccess, AdhocLaunchDefaults, AdhocModel, AdhocPermissions, NativeQuotaReadback,
    ProjectInstructionRead, QuotaEvidenceReader, QuotaUsageWindows,
};
use eliot_core::api::native_profile::{
    NativeProfileRefusal, NativeProfileResult, SandboxApprovalPolicy, SandboxPermissions,
};
use eliot_core::{Error, McpPolicy, Result, api::InstructionReadStatus};
use serde_json::{Map, Value};
use std::path::Path;

pub fn leak_str(value: &str) -> &'static str {
    Box::leak(value.to_owned().into_boxed_str())
}

pub fn leak_strs(values: impl IntoIterator<Item = impl AsRef<str>>) -> &'static [&'static str] {
    Box::leak(
        values
            .into_iter()
            .map(|value| leak_str(value.as_ref()))
            .collect::<Vec<_>>()
            .into_boxed_slice(),
    )
}

pub fn leak_one(value: &str) -> &'static [&'static str] {
    Box::leak(vec![leak_str(value)].into_boxed_slice())
}

pub fn check_instruction_path(harness: &str, key: &str, path: &str) -> eliot_core::Result<()> {
    if eliot_core::api::instructions::safe_relative_path(path) {
        return Ok(());
    }
    Err(Error::new(
        ErrorCode::ProfileError,
        format!(
            "config.toml: harness.{harness}.{key}: instruction file path {path:?} is not a safe relative path"
        ),
    ))
}

pub fn duplicate_instruction_error(harness: &str, key: &str, path: &str) -> Error {
    Error::new(
        ErrorCode::ProfileError,
        format!(
            "config.toml: harness.{harness}.{key}: instruction file path {path:?} duplicates another harness path"
        ),
    )
}

pub fn check_other_instruction_path(
    harness: &str,
    key: &str,
    path: &str,
) -> eliot_core::Result<()> {
    if eliot_core::api::HarnessCapabilities::require_registered().is_err() {
        return Ok(());
    }
    for (name, capabilities) in eliot_core::api::HarnessCapabilities::declarations() {
        if *name != harness
            && capabilities
                .instruction_inventory
                .iter()
                .any(|entry| entry.path == path)
        {
            return Err(duplicate_instruction_error(harness, key, path));
        }
    }
    Ok(())
}

pub const fn quota_readback(
    evidence: QuotaEvidenceReader,
    usage_windows: QuotaUsageWindows,
    description: fn(&Value) -> &'static str,
) -> NativeQuotaReadback {
    NativeQuotaReadback {
        evidence,
        usage_windows,
        method: "quota.read",
        adhoc_integration: None,
        runs_profile_command: None,
        description,
        unsupported_note: None,
    }
}

/// Validate the shape of an explicitly pinned standalone native executable.
pub fn absolute_native_command_refusal(cmd: &str) -> Option<&'static str> {
    if !Path::new(cmd).is_absolute() {
        Some("must be an absolute native executable path, not a bare command name")
    } else if cfg!(windows) && !cmd.to_ascii_lowercase().ends_with(".exe") {
        Some("must name the native .exe, not a script wrapper")
    } else {
        None
    }
}

pub const fn sandbox_permissions(
    full_changes_sandbox: bool,
    field: &'static str,
    values: [&'static str; 3],
) -> AdhocPermissions {
    AdhocPermissions::Sandbox {
        full_changes_sandbox,
        field,
        values,
    }
}

pub const fn adhoc_launch(
    permissions: AdhocPermissions,
    installed_profile_mcp: McpPolicy,
) -> AdhocLaunchDefaults {
    AdhocLaunchDefaults {
        permissions,
        model: AdhocModel::NativeDefault,
        mcp: McpPolicy::Inherit,
        pass_env: &[],
        installed_profile_mcp,
    }
}

pub fn apply_adhoc_permissions(
    snapshot: &mut Map<String, Value>,
    access: Option<AdhocAccess>,
    permissions: AdhocPermissions,
) -> Result<()> {
    let full = access == Some(AdhocAccess::Full);
    match permissions {
        AdhocPermissions::Sandbox {
            full_changes_sandbox,
            field,
            values,
        } => {
            let sandbox = if full && full_changes_sandbox {
                SandboxPermissions::DangerFullAccess
            } else {
                SandboxPermissions::default()
            };
            snapshot.insert("permissions".to_owned(), Value::from(sandbox.as_str()));
            snapshot.insert(
                "approval_policy".to_owned(),
                Value::from(SandboxApprovalPolicy::default().as_str()),
            );
            if let Some(access) = access {
                let [ask, auto, full] = values;
                let value = match access {
                    AdhocAccess::Ask => ask,
                    AdhocAccess::Auto => auto,
                    AdhocAccess::Full => full,
                };
                snapshot.insert(field.to_owned(), Value::from(value));
            }
        }
        AdhocPermissions::FullFlag(field) => {
            snapshot.insert(field.to_owned(), Value::Bool(full));
        }
        AdhocPermissions::RefuseFull(refusal) if full => {
            return Err(Error::new(ErrorCode::Unsupported, refusal));
        }
        AdhocPermissions::RefuseFull(_) => {}
    }
    Ok(())
}

pub fn project_instruction_read(
    rules: ProjectInstructionRead,
    path: &str,
    profile: &Value,
    size_bytes: Option<u64>,
) -> (InstructionReadStatus, Option<String>) {
    use InstructionReadStatus::{Documented, NotNative, Partial, Unknown};
    let Some((_, mut status)) = rules.paths.iter().copied().find(|(name, _)| *name == path) else {
        return (Unknown, None);
    };
    if status == Documented
        && let Some(limit) = rules.byte_limit
    {
        status = match limit(profile) {
            0 => NotNative,
            limit if size_bytes.is_some_and(|bytes| bytes > limit) => Partial,
            _ => Documented,
        };
    }
    let version = rules
        .report_version
        .then(|| profile["cmd_version"].as_str().map(str::to_owned))
        .flatten();
    (status, version)
}
pub fn validated_native_choice<'a>(
    field: &'static str,
    value: Option<&'a str>,
    allowed: &[&str],
    refusal: &str,
    code: ErrorCode,
) -> NativeProfileResult<Option<&'a str>> {
    let value = value.map(str::trim);
    if value.is_some_and(|value| !allowed.contains(&value)) {
        return Err(NativeProfileRefusal::new(field, refusal, code));
    }
    Ok(value)
}

pub fn reject_unmapped_native_fields(
    checks: &[(&'static str, bool, &str)],
) -> NativeProfileResult<()> {
    match checks.iter().find(|(_, present, _)| *present) {
        Some((field, _, refusal)) => Err(NativeProfileRefusal::new(
            field,
            *refusal,
            ErrorCode::Unsupported,
        )),
        None => Ok(()),
    }
}
