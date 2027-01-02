//! Read-only ACP metadata exchange.

use agent_client_protocol_schema::{
    ClientCapabilities, Implementation, InitializeRequest, InitializeResponse, ProtocolVersion,
};
use eliot_core as core;
use eliot_core::ErrorCode;
use serde_json::Value;

pub(super) async fn discover(init: &crate::InitializeParams, raw: &Value) -> core::Result<Value> {
    use crate::session::{decode, required_native_cmd, target_environment};
    use core::api::DiscoverSubject;
    use serde_json::json;
    let vendor = super::vendor::vendor();
    let inventory = vendor
        .inventory
        .ok_or_else(|| core::Error::new(ErrorCode::Unsupported, "No session inventory"))?;
    let query: crate::DiscoverParams = decode(raw, "Invalid session inventory")?;
    if query.archived {
        return Err(core::Error::new(
            ErrorCode::Unsupported,
            "ACP does not list archived sessions",
        ));
    }
    let env = target_environment(
        Some(&query.target_environment),
        query.profile.get("pass_env"),
        vendor.label,
    )?;
    let (args, scope) = inventory(&env)?;
    let launch = crate::native_transport::NativeLaunch {
        program: required_native_cmd(&query.profile, "Missing native command")?.into(),
        args: args.into_iter().map(Into::into).collect(),
        cwd: super::env::without_verbatim_prefix(std::path::Path::new(&init.instance_dir)),
        environment: env.variables,
    };
    // ACP controls page size. A smaller Swarm page can end inside a native page.
    let (cursor, offset): (Option<String>, usize) = match query.cursor {
        Some(raw) => serde_json::from_str(&raw)
            .map_err(|_| core::Error::invalid_field("cursor", "ACP cursor"))?,
        None => (None, 0),
    };
    let until = tokio::time::Instant::now() + super::host::TIMEOUT;
    let (mut reader, _) = connect(launch, core::SecretPolicy::new(env.secrets), until).await?;
    let params = cursor
        .as_ref()
        .map_or_else(|| json!({}), |c| json!({"cursor":c}));
    let reply = reader.call("session/list", params, until).await;
    reader.close(until).await?;
    let page: agent_client_protocol_schema::ListSessionsResponse =
        decode(&reply?, "Invalid ACP session list")?;
    let end = offset.saturating_add(query.limit);
    let next = if end < page.sessions.len() {
        Some(json!([cursor, end]).to_string())
    } else {
        page.next_cursor.map(|c| json!([c, 0]).to_string())
    };
    let subjects = page
        .sessions
        .into_iter()
        .skip(offset)
        .take(query.limit)
        .map(|row| DiscoverSubject {
            native_ref: row.session_id.to_string(),
            title: row.title,
            workspace: row.cwd.to_str().map(str::to_owned),
            state: "unknown".into(),
            ..Default::default()
        })
        .collect::<Vec<_>>();
    Ok(
        json!({"harness":vendor.harness, "native_scope":scope, "subjects":subjects, "next_cursor":next,
        "coverage":{"kind":"session/list","complete":next.is_none()}}),
    )
}

fn reader_initialize() -> InitializeRequest {
    InitializeRequest::new(ProtocolVersion::V1)
        .client_capabilities(ClientCapabilities::new())
        .client_info(Implementation::new(
            "eliot-reader",
            env!("CARGO_PKG_VERSION"),
        ))
}

/// One dedicated ACP reader. It does not attach to a conversation or send prompts.
pub struct Reader(super::native::AcpProcess);

pub async fn connect(
    launch: crate::native_transport::NativeLaunch,
    policy: core::SecretPolicy,
    until: tokio::time::Instant,
) -> core::Result<(Reader, bool)> {
    let mut process = super::native::AcpProcess::spawn(launch, policy).await?;
    let mut frames = process.take_frames()?;
    tokio::spawn(async move { while frames.recv().await.is_some() {} });
    let reader = Reader(process);
    let unavailable =
        || core::Error::new(ErrorCode::Unsupported, "ACP session inventory unavailable");
    let params = serde_json::to_value(reader_initialize()).map_err(|_| unavailable())?;
    let init = reader.call("initialize", params, until).await?;
    let init: InitializeResponse = serde_json::from_value(init).map_err(|_| unavailable())?;
    if init.protocol_version != ProtocolVersion::V1 {
        return Err(unavailable());
    }
    Ok((
        reader,
        init.agent_capabilities.session_capabilities.list.is_some(),
    ))
}
impl Reader {
    pub async fn call(
        &self,
        method: &str,
        params: Value,
        deadline: tokio::time::Instant,
    ) -> core::Result<Value> {
        self.0.client().call(method, params, deadline).await
    }
    pub async fn close(&mut self, deadline: tokio::time::Instant) -> core::Result<()> {
        self.0.close_gracefully(deadline).await?;
        self.0.drain_output(deadline).await
    }
}
