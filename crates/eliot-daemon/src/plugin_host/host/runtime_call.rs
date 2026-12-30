use super::*;
use eliot_plugin::peer::journal::Journal;

/// The only dispatch ticket for a native start, input or stop. Preparing it
/// syncs the original operation and fence. Callers can still recheck a queue
/// deadline or Task authority after the sync and before writing to the peer.
pub(super) struct RuntimeEffect {
    method: &'static str,
    params: Value,
}

impl RuntimeEffect {
    pub(super) async fn prepare(
        journal: &Journal,
        id: &str,
        rev: Option<i64>,
        method: &'static str,
        params: Value,
    ) -> Result<Self> {
        // The manifest handshake is a read, not a journaled native effect.
        if method == "initialize" {
            return Ok(Self { method, params });
        }
        let mut retained;
        let digest_input = if method == "task.start" {
            retained = params.clone();
            if let Some(object) = retained.as_object_mut() {
                object.remove("task_credential");
                object.remove("task_stop_secret");
                object.remove("target_environment");
            }
            &retained
        } else {
            &params
        };
        journal
            .begin(id.to_owned(), rev, method, digest_input)
            .await?;
        // Restore and retention use the durable Task method. The adapter's
        // private RPC drains its source and shuts down the process.
        let method = if method == "task.stop" {
            "shutdown"
        } else {
            method
        };
        Ok(Self { method, params })
    }

    pub(super) async fn dispatch(self, client: &PluginClient) -> Result<Value> {
        client.runtime_call(self.method, self.params).await
    }

    pub(super) fn into_request(self) -> (&'static str, Value) {
        (self.method, self.params)
    }
}

impl PluginClient {
    /// Bound the transport acknowledgement only. A deadline is never an
    /// absence, process exit, or terminal turn receipt.
    pub(super) async fn runtime_call(&self, method: &str, params: Value) -> Result<Value> {
        let budget = match method {
            "agent.start" | "agent.start.continue" | "task.start" => rpc_deadline() * 3,
            "agent.stop" | "shutdown" => return self.call(method, params).await, // Stop owns its drain budget.
            "agent.command" if params["verb"] != "send" => return self.call(method, params).await,
            _ => rpc_deadline(),
        };
        let until = Instant::now() + budget;
        let expired = || {
            Error::new(
                ErrorCode::Unknown,
                format!("{method} acknowledgement timed out"),
            )
        };
        tokio::select! {
            biased;
            () = sleep_until(until) => Err(expired()),
            result = self.call(method, params) => if Instant::now() < until { result } else { Err(expired()) },
        }
    }
}

pub(super) async fn read_runtime_start(
    client: &PluginClient,
    binding: &eliot_plugin::peer::journal::Binding,
) -> Result<Value> {
    let params = serde_json::to_value(binding)
        .map_err(|_| Error::new(ErrorCode::Internal, "encode retained Runtime start binding"))?;
    let result = client
        .runtime_call("runtime.start_readback", params)
        .await?;
    if result["native_ref"].as_str().is_none_or(str::is_empty)
        || result["native_scope"].as_str().is_none_or(str::is_empty)
    {
        return Err(Error::new(
            ErrorCode::NativeReadback,
            "Runtime has no retained native session for the original start",
        ));
    }
    Ok(result)
}
