//! Grok Build on the shared ACP v1 runtime.
#![forbid(unsafe_code)]

pub mod capabilities;
pub mod install;
mod profile;
mod reader;
pub mod settings;

use eliot_core::{Error, ErrorCode, Result};
use eliot_plugin::{
    acp::{
        host,
        vendor::{AcpSettings, AcpVendor, ConfigureTarget, FutureExt, Steer},
    },
    native_transport::NativeLabels,
};
use serde_json::json;

const NAME: &str = "grok-build";
const LABEL: &str = "Grok Build";

static VENDOR: AcpVendor = AcpVendor {
    harness: NAME,
    label: LABEL,
    client_name: "eliot-grok-build",
    labels: NativeLabels {
        short: LABEL,
        server: "Grok Build ACP server",
    },
    id_prefix: "grok",
    effort_in_model_name: false,
    background_open_tools: false,
    text_quota_hint: None,
    runtime_quota: None,
    prompt_failure: reader::prompt_failure,
    owner_rules_meta: |_, _| Ok(None),
    plan: profile::plan,
    resolve_configure_target: |args, current, level| {
        ConfigureTarget::resolve(args, current, level, &settings::load()?.efforts, None)
    },
    model_list: |snapshot| reader::read(snapshot, false).boxed(),
    inventory: None,
    quota_read: Some(|raw| {
        async move {
            let mut params = eliot_plugin::quota::decode(&raw)?;
            params.profile["target_environment"] = params.environment;
            reader::read(params.profile, true).await
        }
        .boxed()
    }),
    native_delete: |_, _| {
        async {
            Err(Error::new(
                ErrorCode::Unsupported,
                "Grok Build does not support ACP session delete",
            ))
        }
        .boxed()
    },
    hooks: None,
    settings: || {
        let settings = settings::load()?;
        Ok(AcpSettings {
            effort_option: settings.effort_option,
            always_checked_efforts: settings.efforts,
            compact_command: None,
            file_edit_tools: settings.file_edit_tools,
            steer_mechanism: Some(Steer {
                method: settings.steer_method,
                supported: |_| true,
                params: |session, text, _| json!({"sessionId": session, "text": text}),
                accepted: |reply| reply["result"]["status"].as_str().map(|s| s == "queued"),
            }),
            steer_turn_refusal: None,
        })
    },
};

pub async fn run() -> Result<()> {
    host::run(&VENDOR).await
}

pub async fn run_attached_grok_build(
    binding: eliot_plugin::peer::journal::Binding,
    requests: tokio::sync::mpsc::Receiver<(eliot_plugin::RpcRequest, eliot_plugin::PeerClient)>,
    daemon: eliot_plugin::peer::RuntimeAttachment,
) -> Result<()> {
    host::run_attached_runtime(&VENDOR, binding, requests, daemon).await
}
