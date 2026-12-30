//! Claude speaks NDJSON. Let the shared pump route replies while we consume events.
use eliot_core::{Error, ErrorCode, Result, SecretPolicy};
use eliot_plugin::{
    StderrView,
    native_transport::{
        NativeChild, NativeFrameReceiver, NativeLabels, NativeLaunch, NativeWriter, PendingCalls,
        PumpAction, PumpMode, StreamState, encode_frame, spawn_pumped,
    },
};
use serde_json::{Value, json};
use tokio::{
    sync::watch,
    time::{Instant, timeout_at},
};
const LABELS: NativeLabels = NativeLabels {
    short: "Claude",
    server: "Claude",
};
const ID_PREFIX: &str = "claude";

pub(crate) type ClaudeFrame = (Value, bool);
#[derive(Clone)]
pub(crate) struct ClaudeClient {
    writer: NativeWriter,
    pending: PendingCalls,
    stderr: StderrView,
    pub policy: SecretPolicy,
}

pub(crate) struct ClaudeProcess {
    pub transport: NativeChild,
    client: ClaudeClient,
    pub frames: NativeFrameReceiver<ClaudeFrame>,
    pub stream: watch::Receiver<StreamState>,
}
impl ClaudeProcess {
    pub async fn spawn(launch: NativeLaunch, policy: SecretPolicy) -> Result<Self> {
        let (transport, pending, frame_rx, stream_rx) = spawn_pumped(
            launch,
            policy.clone(),
            LABELS,
            ID_PREFIX,
            PumpMode::LosslessBackpressure,
            &[],
            classify_claude_frame,
            None,
            None,
        )
        .await?;
        let client = ClaudeClient {
            writer: transport.writer(),
            pending,
            stderr: transport.stderr_view(),
            policy,
        };

        Ok(Self {
            transport,
            client,
            frames: frame_rx,
            stream: stream_rx,
        })
    }

    pub fn client(&self) -> &ClaudeClient {
        &self.client
    }
    pub async fn terminate(
        &mut self,
        force: bool,
        deadline: Instant,
    ) -> Result<std::process::ExitStatus> {
        self.transport
            .terminate_dropping_input(force, deadline)
            .await
    }
}

impl ClaudeClient {
    pub fn diagnostic_error(&self, error: Error) -> Error {
        eliot_plugin::harness_diagnostic(error, &self.policy, Some(self.stderr.snapshot()))
    }

    pub async fn write(&self, record: Value, deadline: Instant) -> Result<()> {
        self.writer
            .send(encode_frame("Claude", &record)?, deadline)
            .await
    }

    pub async fn respond(&self, id: &str, result: Value, deadline: Instant) -> Result<()> {
        self.write(
            json!({"type":"control_response","response":{
                "subtype":"success","request_id":id,"response":result
            }}),
            deadline,
        )
        .await
    }

    pub async fn control(
        &self,
        subtype: &str,
        mut request: Value,
        deadline: Instant,
    ) -> Result<Value> {
        request["subtype"] = json!(subtype);
        let id = self.pending.mint_id()?;
        let frame = encode_frame(
            "Claude",
            &json!({"type":"control_request","request_id":id,"request":request}),
        )?;
        let (_guard, reply) = self.pending.insert(id, subtype, frame.len());
        self.writer.send(frame, deadline).await?;
        timeout_at(deadline, reply)
            .await
            .ok()
            .and_then(|reply| reply.ok())
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::Unknown,
                    format!("Claude {subtype} did not reply"),
                )
            })?
            .map_err(|error| self.diagnostic_error(error))
    }
}

fn classify_claude_frame(mut value: Value) -> PumpAction<ClaudeFrame> {
    match value["type"].as_str() {
        Some("control_response") => {
            let body = &mut value["response"];
            let Some(id) = body["request_id"].as_str().map(str::to_owned) else {
                return PumpAction::Malformed("Claude control reply omitted request_id".into());
            };
            let result = match body["subtype"].as_str() {
                Some("success") => Ok(body["response"].take()),
                Some("error") => Err(Error::new(
                    ErrorCode::NativeRejected,
                    body["error"].as_str().unwrap_or("Claude refused control"),
                )
                .with_origin(
                    eliot_core::FailureOrigin::Harness,
                    "Claude control_response error",
                )),
                _ => Err(Error::new(
                    ErrorCode::Unknown,
                    "Unexpected Claude control reply",
                )),
            };
            PumpAction::Route { key: id, result }
        }
        Some("stream_event") if value["event"]["type"] != "message_delta" => {
            PumpAction::BestEffort(Box::new(move |gap| (value, gap)))
        }
        Some(_) => PumpAction::Emit((value, false)),
        None => PumpAction::Malformed("Claude record omitted type".into()),
    }
}
