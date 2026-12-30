//! Named profile settings for this adapter.

use eliot_core::ErrorCode;
use eliot_core::api::native_profile::{
    NativeProfileInput, NativeProfileMapping, NativeProfileResult, ProfileEffort,
};
use eliot_plugin::capabilities::reject_unmapped_native_fields;
use serde_json::{Map as JsonMap, Value};

pub(super) const MAPPING: NativeProfileMapping = NativeProfileMapping {
    name: "Antigravity",
    model: None,
    effort: ProfileEffort::Adapter,
    fields,
    route: None,
    mcp_minimal: true,
    mcp_allow: true,
    control_before_mcp: false,
};

use eliot_plugin::capabilities::validated_native_choice;

/// "must be a, b, or c" for a settings dictionary.
pub(crate) fn must_be(values: &[String]) -> String {
    match values {
        [] => "must be set".to_owned(),
        [only] => format!("must be {only}"),
        _ => format!(
            "must be {}, or {}",
            values[..values.len() - 1].join(", "),
            values[values.len() - 1]
        ),
    }
}

fn fields(
    entry: &NativeProfileInput<'_>,
    snapshot: &mut JsonMap<String, Value>,
) -> NativeProfileResult<()> {
    let dictionaries = crate::settings::load_or_defaults().dictionaries;
    let efforts: Vec<&str> = dictionaries.efforts.iter().map(String::as_str).collect();
    let modes: Vec<&str> = dictionaries.modes.iter().map(String::as_str).collect();
    let effort = validated_native_choice(
        "effort",
        entry.effort,
        &efforts,
        &must_be(&dictionaries.efforts),
        ErrorCode::ProfileError,
    )?;
    let mode = validated_native_choice(
        "mode",
        entry.mode,
        &modes,
        &must_be(&dictionaries.modes),
        ErrorCode::ProfileError,
    )?;
    let no_mapping = "the Antigravity slice has no mapping for this preset";
    reject_unmapped_native_fields(&[
        ("approval", entry.approval.is_some(), no_mapping),
        (
            "collaboration_mode",
            entry.collaboration_mode.is_some(),
            no_mapping,
        ),
        ("permissions", entry.permissions.is_some(), no_mapping),
        (
            "approval_policy",
            entry.approval_policy.is_some(),
            no_mapping,
        ),
        (
            "auth_integration",
            entry.auth_integration.is_some(),
            no_mapping,
        ),
    ])?;
    if let Some(mode) = mode {
        snapshot.insert("mode".to_owned(), Value::String(mode.to_owned()));
    }
    if let Some(effort) = effort {
        snapshot.insert("effort".to_owned(), Value::String(effort.to_owned()));
    }
    snapshot.insert(
        "dangerously_skip_permissions".to_owned(),
        Value::Bool(entry.dangerously_skip_permissions.unwrap_or(false)),
    );
    Ok(())
}
