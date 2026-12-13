use super::*;

impl PluginClient {
    /// Bound the transport acknowledgement only. A deadline is never an
    /// absence, process exit, or terminal turn receipt.
    pub(super) async fn runtime_call(&self, method: &str, params: Value) -> Result<Value> {
        let budget = match method {
            "agent.start" | "agent.start.continue" | "task.start" => RPC_DEADLINE * 3,
            "shutdown" => return self.call(method, params).await, // Stop owns its drain budget.
            "agent.command" if params["verb"] != "send" => return self.call(method, params).await,
            _ => RPC_DEADLINE,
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
