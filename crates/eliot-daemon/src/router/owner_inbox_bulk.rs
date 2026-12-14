use super::recovery::OwnerBoot;
use super::{
    Principal, Router, RpcParams, RpcReply, SubmissionContext,
    contains_known_secret_including_keys, require_owner,
};
use crate::common::OrJsonError;
use eliot_core::ErrorCode;
use eliot_core::{
    CommandState, Error, Result,
    api::{
        CommandSubmitResponse, OwnerBulkDecideRequest, OwnerBulkDecideResponse,
        OwnerBulkDecisionApplied, OwnerBulkDecisionFailed, OwnerBulkDecisionSkipped,
        OwnerDecideRequest, OwnerDecideResponse, OwnerInboxItemRef,
    },
};
use serde_json::json;
use sha2::{Digest, Sha256};
use ulid::Ulid;

impl Router {
    pub(super) async fn owner_decide_bulk(
        &self,
        params: RpcParams<'_, OwnerBulkDecideRequest>,
        principal: &Principal,
        context: SubmissionContext<'_>,
    ) -> Result<RpcReply<OwnerBulkDecideResponse>> {
        self.apply_owner_batch(params, principal, context, None)
            .await
    }

    pub(super) async fn apply_owner_batch(
        &self,
        params: RpcParams<'_, OwnerBulkDecideRequest>,
        principal: &Principal,
        context: SubmissionContext<'_>,
        mut boot: Option<&mut OwnerBoot>,
    ) -> Result<RpcReply<OwnerBulkDecideResponse>> {
        require_owner(principal)?;
        if contains_known_secret_including_keys(params.as_value(), &self.inner.secrets) {
            return Err(Error::new(
                ErrorCode::SecretInPayload,
                "owner decision batch contains a known credential",
            ));
        }
        let request: OwnerBulkDecideRequest = params.decode()?;
        request.validate()?;

        let (decisions, expired) = if request.decisions.is_empty() && request.items.is_empty() {
            let id = request.id.clone();
            let bound = self
                .read_snapshot(move |store| store.owner_decision_batch(&id, super::now_ms()))
                .await?;
            (bound, false)
        } else {
            let (payload, submitted) = if request.items.is_empty() {
                (json!({"decisions": &request.decisions}), request.decisions)
            } else {
                let payload = json!({"items": &request.items});
                let decisions = request
                    .items
                    .into_iter()
                    .map(|item| {
                        Ok(OwnerDecideRequest {
                            id: per_item_mutation_id(&request.id, &item)?,
                            item,
                            choice: "recommended".to_owned(),
                            args: None,
                        })
                    })
                    .collect::<Result<Vec<_>>>()?;
                (payload, decisions)
            };
            let mut store = self.inner.store.lock().await;
            match store.bind_owner_decision_batch(
                &request.id,
                &payload,
                &submitted,
                super::now_ms(),
            ) {
                Ok(bound) => (bound, false),
                // A retained command can outlive its batch. Follow its receipt
                // without admitting any new work under an expired reservation.
                Err(error) if request.readback && error.code == ErrorCode::IdExpired => {
                    (submitted, true)
                }
                Err(error) => return Err(error),
            }
        };
        let mut result = OwnerBulkDecideResponse::default();
        let mut retry = false;
        for decision in decisions {
            let item = decision.item.clone();
            let mutation_id = decision.id.clone();
            let read = decision.clone();
            let at_boot = boot.is_some();
            let receipt = self
                .read_snapshot(move |store| {
                    let receipt = store.read_owner_decision(&read, super::now_ms())?;
                    let scope = if at_boot && receipt.is_none() {
                        OwnerBoot::scope(store, &read.item)?
                    } else {
                        None
                    };
                    Ok((receipt, scope))
                })
                .await;
            let retained = matches!(receipt, Ok((Some(_), _)));
            let response = match receipt {
                Err(error) => Err(error),
                Ok((Some(value), _)) => Ok(value),
                Ok((None, _)) if expired => {
                    Err(Error::new(ErrorCode::IdExpired, "Batch ID expired."))
                }
                Ok((None, scope)) => {
                    if let Some(boot) = boot.as_deref_mut()
                        && boot.defer(self, scope)
                    {
                        retry = true;
                        continue;
                    }
                    let params = serde_json::to_value(&decision).or_json_error(
                        ErrorCode::Internal,
                        "owner decision could not be encoded",
                    )?;
                    self.owner_decide(RpcParams::new(&params), principal, context)
                        .await
                        .map(RpcReply::into_value)
                }
            };
            match response {
                Ok(value) => match serde_json::from_value::<OwnerDecideResponse>(value) {
                    Ok(response) => {
                        if let Some(state) = response.result.as_ref().and_then(|value| {
                            value["auth_state"].as_str().or_else(|| {
                                matches!(decision.choice.as_str(), "sign_in" | "sign_in_provider")
                                    .then(|| value["status"].as_str())
                                    .flatten()
                            })
                        }) {
                            let code = format!("auth_{state}");
                            if matches!(state, "failed" | "unsupported" | "unavailable" | "unknown")
                            {
                                result.failed.push(OwnerBulkDecisionFailed {
                                    item,
                                    mutation_id,
                                    code,
                                    message: format!("Harness sign-in state: {state}."),
                                    uncertain: matches!(state, "unknown" | "unavailable"),
                                });
                            } else {
                                result.applied.push(OwnerBulkDecisionApplied {
                                    item,
                                    mutation_id,
                                    outcome: code,
                                    pending: matches!(state, "queued" | "claimed" | "open"),
                                });
                            }
                            continue;
                        }
                        let submit_ack = response.result.as_ref().and_then(|value| {
                            serde_json::from_value::<CommandSubmitResponse>(value.clone()).ok()
                        });
                        let pending = response.result.as_ref().is_some_and(|value| {
                            value["pending"].as_bool() == Some(true)
                                || value["edit_disposition"].as_str() == Some("accepted_pending")
                                || (decision.choice == "cancel_task"
                                    && value["status"].as_str().is_some()
                                    && value["status"].as_str() != Some("cancelled")
                                    && !retained)
                        });
                        match submit_ack.map(|ack| ack.state) {
                            Some(CommandState::Rejected) => {
                                result.failed.push(OwnerBulkDecisionFailed {
                                    item,
                                    mutation_id,
                                    code: "command_rejected".to_owned(),
                                    message: "recommended command submission was rejected"
                                        .to_owned(),
                                    uncertain: false,
                                });
                            }
                            Some(CommandState::Failed) => {
                                result.failed.push(OwnerBulkDecisionFailed {
                                    item,
                                    mutation_id,
                                    code: "command_failed".to_owned(),
                                    message: "recommended command execution failed".to_owned(),
                                    uncertain: false,
                                });
                            }
                            Some(CommandState::Cancelled) => {
                                result.failed.push(OwnerBulkDecisionFailed {
                                    item,
                                    mutation_id,
                                    code: "command_cancelled".to_owned(),
                                    message: "recommended command was cancelled".to_owned(),
                                    uncertain: false,
                                });
                            }
                            Some(CommandState::Unknown) => {
                                result.failed.push(OwnerBulkDecisionFailed {
                                    item,
                                    mutation_id,
                                    code: "unknown".to_owned(),
                                    message:
                                        "recommended command submission has an unknown outcome"
                                            .to_owned(),
                                    uncertain: true,
                                });
                            }
                            Some(state) => result.applied.push(OwnerBulkDecisionApplied {
                                item,
                                mutation_id,
                                outcome: state.as_str().to_owned(),
                                pending: !state.is_terminal(),
                            }),
                            None => result.applied.push(OwnerBulkDecisionApplied {
                                item,
                                mutation_id,
                                outcome: decision_outcome(&response, pending).to_owned(),
                                pending,
                            }),
                        }
                    }
                    Err(_) => result.failed.push(OwnerBulkDecisionFailed {
                        item,
                        mutation_id,
                        code: "internal".to_owned(),
                        message: "owner.decide returned an invalid response".to_owned(),
                        uncertain: true,
                    }),
                },
                Err(error) if error.code == ErrorCode::StaleItem => {
                    result.skipped.push(OwnerBulkDecisionSkipped {
                        item,
                        mutation_id,
                        reason: "item_changed_or_removed".to_owned(),
                    });
                }
                Err(error)
                    if error.code == ErrorCode::Invalid
                        && error.message.as_str() == "choice is unavailable for this item" =>
                {
                    result.skipped.push(OwnerBulkDecisionSkipped {
                        item,
                        mutation_id,
                        reason: "no_recommendation".to_owned(),
                    });
                }
                Err(error) => {
                    // Update quiesce is transient. Recovery reads the same
                    // decision ID before retrying admission after reopen.
                    retry |= error.code.is_transient();
                    result.failed.push(failed_error(item, mutation_id, error));
                }
            }
        }
        if !expired && !retry {
            self.inner
                .store
                .lock()
                .await
                .retire_owner_batch(&request.id)?;
        }
        RpcReply::encode_internal(result, "owner decision batch could not be encoded")
    }
}

fn decision_outcome(response: &OwnerDecideResponse, pending: bool) -> &'static str {
    if pending {
        "accepted_pending"
    } else if response.snoozed {
        "snoozed"
    } else if let Some(result) = &response.result
        && result["edit_disposition"].as_str() == Some("suppressed_by_cancel")
    {
        "suppressed_by_cancel"
    } else {
        "applied"
    }
}

fn per_item_mutation_id(batch_id: &str, item: &OwnerInboxItemRef) -> Result<String> {
    let batch = Ulid::from_string(batch_id).map_err(|_| Error::invalid_mutation_id())?;
    let mut digest = Sha256::new();
    digest.update(b"owner.decide.bulk.v1\0");
    digest.update(batch_id.as_bytes());
    digest.update([0]);
    digest.update(item.kind.as_str().as_bytes());
    digest.update([0]);
    digest.update(item.subject.as_bytes());
    digest.update([0]);
    digest.update(item.revision.as_bytes());
    let digest = digest.finalize();
    let mut randomness = [0_u8; 16];
    randomness[6..].copy_from_slice(&digest[..10]);
    let mut id = Ulid::from_parts(batch.timestamp_ms(), u128::from_be_bytes(randomness));
    if id == batch {
        randomness[15] ^= 1;
        id = Ulid::from_parts(batch.timestamp_ms(), u128::from_be_bytes(randomness));
    }
    Ok(id.to_string())
}

fn failed_error(
    item: OwnerInboxItemRef,
    mutation_id: String,
    error: Error,
) -> OwnerBulkDecisionFailed {
    let uncertain = !matches!(
        error.code,
        ErrorCode::BadState
            | ErrorCode::Busy
            | ErrorCode::Conflict
            | ErrorCode::FrameTooLarge
            | ErrorCode::IdConflict
            | ErrorCode::Invalid
            | ErrorCode::NativeNotDispatched
            | ErrorCode::NotAllowed
            | ErrorCode::NotFound
            | ErrorCode::SecretInPayload
            | ErrorCode::StaleItem
            | ErrorCode::StaleRevision
            | ErrorCode::TransitionNotAllowed
    );
    OwnerBulkDecisionFailed {
        item,
        mutation_id,
        code: bounded_text(error.code.as_str(), 64),
        message: if error.code == ErrorCode::IdExpired {
            "Decision history expired. Review the current item before choosing again.".to_owned()
        } else {
            bounded_text(&error.message, 256)
        },
        uncertain,
    }
}

fn bounded_text(value: &str, max_bytes: usize) -> String {
    let mut end = 0;
    for (index, character) in value.char_indices() {
        let next = index + character.len_utf8();
        if next > max_bytes {
            break;
        }
        end = next;
    }
    value[..end].to_owned()
}
