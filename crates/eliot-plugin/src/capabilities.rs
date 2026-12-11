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
        uses_profile_command: false,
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
