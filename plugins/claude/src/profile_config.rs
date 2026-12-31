//! Named profile settings for this adapter.

use eliot_core::ErrorCode;
use eliot_core::api::native_profile::{
    NativeProfileInput, NativeProfileMapping, NativeProfileResult, ProfileEffort,
    SandboxApprovalPolicy, SandboxPermissions,
};
use eliot_plugin::capabilities::reject_unmapped_native_fields;
use serde_json::{Map as JsonMap, Value};

pub(crate) fn mapping() -> NativeProfileMapping {
    NativeProfileMapping {
        name: "Claude",
        model: None,
        effort: ProfileEffort::Choices {
            allowed: efforts(),
            refusal: effort_refusal(),
        },
        fields,
        route: None,
        mcp_minimal: true,
        mcp_allow: true,
        control_before_mcp: true,
    }
}

use eliot_plugin::capabilities::validated_native_choice;

fn leaked_list(values: Vec<String>) -> &'static [&'static str] {
    let refs: Vec<&'static str> = values
        .into_iter()
        .map(|value| Box::leak(value.into_boxed_str()) as &'static str)
        .collect();
    Box::leak(refs.into_boxed_slice())
}

fn choices(values: &[&str]) -> String {
    match values {
        [] => "no choices".to_owned(),
        [only] => (*only).to_owned(),
        _ => format!(
            "{}, or {}",
            values[..values.len() - 1].join(", "),
            values[values.len() - 1]
        ),
    }
}

pub(crate) fn permission_modes() -> &'static [&'static str] {
    leaked_list(
        crate::settings::load_or_defaults()
            .dictionaries
            .permission_modes,
    )
}

pub(crate) fn efforts() -> &'static [&'static str] {
    leaked_list(crate::settings::load_or_defaults().dictionaries.efforts)
}

pub(crate) fn effort_refusal() -> &'static str {
    Box::leak(format!("unknown Claude effort level ({})", choices(efforts())).into_boxed_str())
}

fn fields(
    entry: &NativeProfileInput<'_>,
    snapshot: &mut JsonMap<String, Value>,
) -> NativeProfileResult<()> {
    // The dictionaries are settings: a mode the owner added under
    // [harness.claude] validates here without a rebuild. On a broken
    // override the original dictionary keeps working and the fallible
    // reads report the bad key.
    let dictionaries = crate::settings::load_or_defaults().dictionaries;
    let mode_names = dictionaries.permission_modes;
    let modes: Vec<&str> = mode_names.iter().map(String::as_str).collect();
    let permission_refusal = format!("unknown Claude permission mode ({})", choices(&modes));
    let permission_mode = validated_native_choice(
        "approval",
        entry.approval.filter(|value| !value.trim().is_empty()),
        &modes,
        &permission_refusal,
        ErrorCode::ProfileError,
    )?;
    reject_unmapped_native_fields(&[(
        "collaboration_mode",
        entry.collaboration_mode.is_some(),
        "the Claude slice has no collaboration preset mapping",
    )])?;
    validated_native_choice(
        "permissions",
        entry.permissions,
        &[SandboxPermissions::WorkspaceWrite.as_str()],
        "the Claude slice runs the CLI-default permission posture",
        ErrorCode::Unsupported,
    )?;
    validated_native_choice(
        "approval_policy",
        entry.approval_policy,
        &[SandboxApprovalPolicy::Never.as_str()],
        "the Claude slice leaves approvals unconnected",
        ErrorCode::Unsupported,
    )?;
    reject_unmapped_native_fields(&[
        (
            "mode",
            entry.mode.is_some() || entry.dangerously_skip_permissions.is_some(),
            "the Claude slice has no mapping for this preset",
        ),
        (
            "auth_integration",
            entry.auth_integration.is_some(),
            "the Claude slice has no mapping for this preset",
        ),
    ])?;
    snapshot.insert(
        "permissions".to_owned(),
        Value::String(SandboxPermissions::WorkspaceWrite.as_str().to_owned()),
    );
    snapshot.insert(
        "approval_policy".to_owned(),
        Value::String(SandboxApprovalPolicy::Never.as_str().to_owned()),
    );
    if let Some(mode) = permission_mode {
        snapshot.insert("permission_mode".to_owned(), Value::String(mode.to_owned()));
    }
    Ok(())
}
