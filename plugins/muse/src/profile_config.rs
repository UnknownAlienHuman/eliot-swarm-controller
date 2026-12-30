//! Named profile settings for this adapter.

use eliot_core::ErrorCode;
use eliot_core::api::native_profile::{
    NativeProfileInput, NativeProfileMapping, NativeProfileResult, ProfileEffort,
    SandboxApprovalPolicy, SandboxPermissions,
};
use eliot_plugin::capabilities::reject_unmapped_native_fields;
use serde_json::{Map as JsonMap, Value};

pub(super) const MAPPING: NativeProfileMapping = NativeProfileMapping {
    name: "Muse",
    model: None,
    effort: ProfileEffort::Freeform,
    fields,
    route: None,
    mcp_minimal: false,
    mcp_allow: false,
    control_before_mcp: false,
};

use eliot_plugin::capabilities::validated_native_choice;

fn fields(
    entry: &NativeProfileInput<'_>,
    snapshot: &mut JsonMap<String, Value>,
) -> NativeProfileResult<()> {
    // The dictionaries are settings: a mode the owner added under
    // [harness.muse] validates here without a rebuild. On a broken
    // override the original dictionary keeps working and the fallible
    // reads report the bad key.
    let dictionaries = crate::settings::load_or_defaults().dictionaries;
    let approvals: Vec<&str> = dictionaries.approvals.iter().map(String::as_str).collect();
    let approval = validated_native_choice(
        "approval",
        entry.approval,
        &approvals,
        "must be allowAll, promptUnmatched, onRequest or denyUnmatched",
        ErrorCode::ProfileError,
    )?;
    reject_unmapped_native_fields(&[(
        "collaboration_mode",
        entry.collaboration_mode.is_some(),
        "the Muse slice has no collaboration preset mapping",
    )])?;
    let permission_values: Vec<&str> = dictionaries
        .permissions
        .iter()
        .map(String::as_str)
        .collect();
    let permissions = validated_native_choice(
        "permissions",
        entry.permissions,
        &permission_values,
        "the Muse slice supports only workspace-write or danger-full-access",
        ErrorCode::Unsupported,
    )?
    .unwrap_or(SandboxPermissions::default().as_str());
    validated_native_choice(
        "approval_policy",
        entry.approval_policy,
        &[SandboxApprovalPolicy::Never.as_str()],
        "the Muse slice leaves approvals unconnected",
        ErrorCode::Unsupported,
    )?;
    reject_unmapped_native_fields(&[
        (
            "mode",
            entry.mode.is_some() || entry.dangerously_skip_permissions.is_some(),
            "the Muse slice has no mapping for this preset",
        ),
        (
            "auth_integration",
            entry.auth_integration.is_some(),
            "the Muse slice has no mapping for this preset",
        ),
    ])?;
    if let Some(approval) = approval {
        snapshot.insert("approval".to_owned(), Value::String(approval.to_owned()));
    }
    snapshot.insert(
        "permissions".to_owned(),
        Value::String(permissions.to_owned()),
    );
    snapshot.insert(
        "approval_policy".to_owned(),
        Value::String(SandboxApprovalPolicy::Never.as_str().to_owned()),
    );
    Ok(())
}
