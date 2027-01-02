//! Muse Agent pulls Task prompts from a local ACP bridge, not a provider API.
use eliot_core::{
    Error, ErrorCode, Result, SecretPolicy,
    api::{
        HarnessCapabilities,
        harness::{NativeRoute, ProfileCapabilities},
        native_profile::{NativeProfileMapping, NativeSubagentsPolicy, ProfileEffort},
    },
};
use eliot_plugin::{
    acp::{
        self, InitializeResult, SessionResult,
        mcp::SwarmMcp,
        vendor::{AcpPlan, AcpSettings, AcpVendor, PlanInput},
    },
    harness_settings::{self, Declaration},
    install::{InstallDiscovery, InstallStrategy},
    native_transport::{NativeLabels, NativeLaunch},
    session::{frozen_start_program, frozen_start_workspace},
};
use serde_json::{Value, json};

pub const NAME: &str = "muse-agent";
pub const PICKUP_TIMEOUT: &str = "pickup_timeout";
const LABEL: &str = "Muse Agent";
const DEFAULTS: &str = include_str!("harness-defaults.toml");
pub const DECLARATION: Declaration = Declaration::new::<Settings>(NAME, DEFAULTS);

#[derive(serde::Deserialize)]
pub struct Settings {
    pub mailbox: String,
    pub model: String,
    pub page_lines: std::num::NonZeroUsize,
    pub pickup_timeout_secs: std::num::NonZeroU32,
    pub steer_mechanism: String,
}

pub fn settings() -> Result<Settings> {
    harness_settings::load(NAME, DEFAULTS)
}

pub fn discovery() -> InstallDiscovery {
    InstallDiscovery {
        name: NAME,
        model_hold_revision: None,
        strategy: InstallStrategy::FirstExisting,
        allow_script_wrapper: false,
        ide_hint_subpath: None,
        ide_missing: None,
        // An updated daemon runs from a versioned image without siblings.
        candidates: || {
            std::env::current_exe()
                .map(|exe| vec![exe])
                .map_err(|e| Error::new(ErrorCode::PlatformIo, e.to_string()))
        },
        searched: || vec!["running Swarm executable".into()],
        not_found: |_, _| Error::new(ErrorCode::NotFound, "Swarm executable is unavailable"),
    }
}

pub fn capabilities(_: bool) -> HarnessCapabilities {
    HarnessCapabilities {
        detached_runtime: true,
        agent_runtime_deadlines: true,
        reader_executable_discovery: true,
        native_route: NativeRoute::FixedCredential(NAME),
        documentation_section: Some("docs/swarm/implementation/plugins/muse-agent.md"),
        profile: ProfileCapabilities {
            native_subagents_policy: Some(NativeSubagentsPolicy::allow_by_default()),
            named_profile: Some(NativeProfileMapping {
                name: LABEL,
                model: None,
                effort: ProfileEffort::Choices {
                    allowed: &[],
                    refusal: "Muse Agent has no effort selector",
                },
                fields: |_, _| Ok(()),
                route: None,
                mcp_minimal: true,
                mcp_allow: false,
                control_before_mcp: false,
            }),
            ..Default::default()
        },
        ..Default::default()
    }
}

pub async fn run_attached(
    binding: eliot_plugin::peer::journal::Binding,
    requests: tokio::sync::mpsc::Receiver<(eliot_plugin::RpcRequest, eliot_plugin::PeerClient)>,
    daemon: eliot_plugin::peer::RuntimeAttachment,
) -> Result<()> {
    acp::host::run_attached_runtime(&VENDOR, binding, requests, daemon).await
}

pub static VENDOR: AcpVendor = AcpVendor {
    harness: NAME,
    label: LABEL,
    client_name: "eliot-muse-agent",
    id_prefix: NAME,
    labels: NativeLabels {
        short: LABEL,
        server: "Muse Agent bridge",
    },
    effort_in_model_name: false,
    background_open_tools: false,
    text_quota_hint: None,
    runtime_quota: None,
    quota_read: None,
    inventory: None,
    hooks: None,
    prompt_failure: |error, policy| {
        let restriction = eliot_core::ProviderRestriction {
            kind: eliot_core::ProviderRestrictionKind::Outage,
            retry_after: Some(error["data"]["retry_after"].as_i64()?),
            code: Some(PICKUP_TIMEOUT.into()),
            http_status: None,
        };
        let mut fields = json!({});
        eliot_plugin::session::attach_provider_restriction(&mut fields, restriction, policy);
        eliot_plugin::session::attach_failure_origin(
            &mut fields,
            NAME,
            eliot_core::FailureOrigin::Provider,
            error["message"].as_str()?,
            policy,
        );
        Some(fields)
    },
    owner_rules_meta: |_, _| Ok(None),
    plan,
    resolve_configure_target: |_, _, _| {
        Err(Error::new(
            ErrorCode::Unsupported,
            "Muse Agent has one model",
        ))
    },
    native_delete: |_, _| {
        Box::pin(async {
            Err(Error::new(
                ErrorCode::Unsupported,
                "No provider session to delete",
            ))
        })
    },
    model_list: |_| {
        Box::pin(async {
            let model = settings()?.model;
            Ok(json!({"models":[{"id":model,"display_name":LABEL,"default":true}],"default":model}))
        })
    },
    settings: || {
        Ok(AcpSettings {
            effort_option: String::new(),
            always_checked_efforts: vec![],
            compact_command: None,
            file_edit_tools: vec![],
            steer_mechanism: Some(eliot_plugin::acp::vendor::Steer::standard(
                settings()?.steer_mechanism,
            )),
            steer_turn_refusal: None,
        })
    },
};

struct Plan {
    launch: NativeLaunch,
    policy: SecretPolicy,
    resume: Option<String>,
    mcp: SwarmMcp,
    model: String,
}

fn plan(input: PlanInput<'_>) -> Result<Box<dyn AcpPlan>> {
    let profile = input.profile()?;
    let model = settings()?.model;
    if profile
        .get("model")
        .and_then(Value::as_str)
        .is_some_and(|id| id != model)
    {
        return Err(Error::new(
            ErrorCode::ProfileError,
            format!("Muse Agent model is {model}"),
        ));
    }
    let (env, mcp) = input.environment(profile.get("pass_env"))?;
    let launch = NativeLaunch {
        program: frozen_start_program(profile, LABEL)?,
        args: vec![NAME.into(), "--data-dir".into(), mcp.data_dir().into()],
        cwd: acp::env::without_verbatim_prefix(&frozen_start_workspace(input.params, LABEL)?),
        environment: env.variables,
    };
    Ok(Box::new(Plan {
        launch,
        policy: SecretPolicy::new(env.secrets),
        resume: input.resume()?.map(|s| s.native_ref),
        mcp,
        model,
    }))
}

impl AcpPlan for Plan {
    fn launch(&self) -> &NativeLaunch {
        &self.launch
    }
    fn policy(&self) -> &SecretPolicy {
        &self.policy
    }
    fn scope(&self) -> &str {
        NAME
    }
    fn resume(&self) -> Option<&str> {
        self.resume.as_deref()
    }
    fn mcp(&self) -> Option<&SwarmMcp> {
        Some(&self.mcp)
    }
    fn config_writes(&self) -> Vec<(String, String)> {
        vec![]
    }
    fn mode(&self) -> Option<&str> {
        None
    }
    fn requested(&self) -> Value {
        json!({"model":self.model,"cwd":self.launch.cwd,"transport":"acp"})
    }
    fn effective_target(&self) -> (String, Option<String>) {
        (self.model.clone(), None)
    }
    fn check_session(&self, _: &InitializeResult, session: &SessionResult) -> Result<Value> {
        Ok(json!({"model":self.model,"session_id":session.session_id,"swarm_mcp_offered":true}))
    }
}
