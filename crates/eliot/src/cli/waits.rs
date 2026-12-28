use super::operator::stand_owner_call_typed;
use super::support::Failure;
use eliot_client::{
    CommandWait, CommandWaitObservation, check_wait_command_binding, wait_slices, wait_turn_binding,
};
pub(super) use eliot_client::{
    retryable_wait_read, wait_pause as pause, wait_retry_jitter as retry_jitter,
};
use eliot_core::api::{Checked, CommandGetRequest, SwarmWaitRequest, SwarmWaitResponse};
use eliot_core::{Command, CommandState, ContextWaitRequest, ErrorCode};
use serde::{Serialize, de::DeserializeOwned};
use serde_json::json;
use std::path::Path;
use tokio::time::Instant;

#[derive(Clone, Copy)]
pub(super) enum WaitClient<'a> {
    Caller(&'a Path),
    StandOwner(&'a Path),
    UpdateOwner(&'a Path),
}

impl WaitClient<'_> {
    async fn call<P: Serialize, R: DeserializeOwned>(
        self,
        method: &str,
        params: &P,
    ) -> eliot_core::Result<R> {
        match self {
            Self::Caller(path) | Self::UpdateOwner(path) => {
                eliot_client::client_call_typed(path, method, params).await
            }
            Self::StandOwner(path) => stand_owner_call_typed(path, method, params).await,
        }
    }

    pub(super) async fn wait_set(
        self,
        request: SwarmWaitRequest,
        deadline: Instant,
    ) -> Result<Option<SwarmWaitResponse>, Failure> {
        let mut bindings = vec![None; request.commands.len()];
        request.validate().map_err(Failure::for_read)?;
        wait_slices(
            deadline,
            |wait_ms| {
                let mut request = request.clone();
                request.wait_ms = wait_ms;
                async move { self.call(SwarmWaitRequest::METHOD, &request).await }
            },
            |reply: &SwarmWaitResponse| {
                request
                    .validate_response(reply)
                    .map_err(Failure::readback)?;
                for (binding, entry) in bindings.iter_mut().zip(&reply.results) {
                    check_wait_command_binding(binding, entry).map_err(wait_failure)?;
                }
                for (turn, entry) in request.turns.iter().zip(&reply.results[bindings.len()..]) {
                    if wait_turn_binding(entry).is_some_and(|observed| observed != *turn) {
                        return Err(binding_mismatch());
                    }
                }
                if let [entry] = reply.results.as_slice()
                    && !matches!(entry.status.as_str(), "not_found" | "not_visible")
                {
                    super::render::observe(&json!({"state": entry.status}));
                }
                Ok(reply.completed || reply.mail_wake || request.mailbox)
            },
            Failure::readback,
        )
        .await
    }

    pub(super) async fn command(self, id: &str, deadline: Instant) -> Result<Command, Failure> {
        let mut wait = CommandWait::new(id).map_err(Failure::readback)?;
        let command = wait
            .read(
                deadline,
                |request| async move { self.call(SwarmWaitRequest::METHOD, &request).await },
                |request| async move { self.call(CommandGetRequest::METHOD, &request).await },
                |observation| match observation {
                    CommandWaitObservation::Snapshot(state) => {
                        super::render::observe(&json!({"state": state}));
                    }
                    CommandWaitObservation::Exact(state) => {
                        super::render::observe(&json!({"state": state}));
                    }
                },
            )
            .await
            .map_err(wait_failure)?;
        command.ok_or_else(|| {
            let observation = match wait.last() {
                Some(CommandWaitObservation::Exact(state)) => {
                    format!(
                        "exact command row: {}; settlement still open",
                        state.as_str()
                    )
                }
                Some(CommandWaitObservation::Snapshot(status)) => {
                    format!("wait snapshot: {status}; exact command settlement unconfirmed")
                }
                None if wait.awaiting_exact() => "no exact command read".to_owned(),
                None => "no validated snapshot".to_owned(),
            };
            unsettled(&format!("command {id}"), &observation)
        })
    }

    pub(super) async fn command_readback<T>(
        self,
        query: &CommandGetRequest,
        deadline: Instant,
        mut settled: impl FnMut(Command) -> Result<Option<T>, Failure>,
    ) -> Result<T, Failure> {
        let subject = format!("command {}", query.id);
        let mut observation = "no exact command read";
        let mut retry_owner_peer = matches!(self, Self::UpdateOwner(_));
        loop {
            let result = wait_read(
                self.call(CommandGetRequest::METHOD, query),
                deadline,
                &subject,
                observation,
            )
            .await;
            let command = match result {
                Err(error)
                    if retry_owner_peer
                        && error.wire.as_deref().is_some_and(owner_peer_refused) =>
                {
                    retry_owner_peer = false;
                    pause(deadline).await;
                    continue;
                }
                result => result?,
            };
            query
                .validate_response(&command)
                .map_err(Failure::readback)?;
            super::render::observe(&json!({"state": command.state}));
            if let Some(result) = settled(command)? {
                return Ok(result);
            }
            observation = "exact command settlement still open";
            pause(deadline).await;
        }
    }

    pub(super) async fn inject(self, id: String, deadline: Instant) -> Result<Command, Failure> {
        let query = CommandGetRequest::new(&id);
        let reply = wait_slices(
            deadline,
            |wait_ms| {
                let request = ContextWaitRequest {
                    id: id.clone(),
                    wait_ms,
                };
                async move { self.call("inject.wait", &request).await }
            },
            |command: &Command| {
                query
                    .validate_response(command)
                    .map_err(Failure::readback)?;
                if command.verb != "inject" {
                    return Err(binding_mismatch());
                }
                Ok(injection_reportable(command))
            },
            Failure::readback,
        )
        .await?;
        reply.ok_or_else(|| unsettled(&format!("command {}", query.id), "no validated snapshot"))
    }
}

fn owner_peer_refused(error: &eliot_core::Error) -> bool {
    error.code == ErrorCode::NotAllowed
        && (matches!(
            error.failure_where.as_deref(),
            Some(
                "owner.peer.capture"
                    | "owner.peer.inspect"
                    | "owner.peer.job_closed"
                    | "owner.peer.membership"
            )
        ) || error.message.as_str()
            == "The daemon could not verify this local client process; Owner access was refused.")
}

fn injection_reportable(command: &Command) -> bool {
    command.state.is_terminal()
        || command.state == CommandState::Unknown
        || command
            .outcome
            .as_ref()
            .is_some_and(|outcome| outcome["delivery"] == "moved" || outcome["moved"] == true)
}

pub(super) async fn wait_read<T>(
    call: impl Future<Output = eliot_core::Result<T>>,
    deadline: Instant,
    subject: &str,
    observation: &str,
) -> Result<T, Failure> {
    eliot_client::wait_read(deadline, call)
        .await
        .map_err(Failure::readback)?
        .ok_or_else(|| unsettled(subject, observation))
}

pub(super) fn unsettled(subject: &str, observation: &str) -> Failure {
    Failure::new(
        4,
        format!(
            "{subject} outcome is unknown at the wait deadline (last observation: {observation})"
        ),
    )
}

fn wait_failure(error: eliot_core::Error) -> Failure {
    if error.failure_where.as_deref() == Some("client.wait.binding") {
        binding_mismatch()
    } else {
        Failure::readback(error)
    }
}

fn binding_mismatch() -> Failure {
    Failure::new(
        4,
        "unknown: read response does not match the requested binding",
    )
}
