use crate::rpc_latency::StoreLock;
use eliot_core::api::TaskControlResponse;

impl StoreLock {
    pub(crate) fn enrich_stop(&self, mut response: TaskControlResponse) -> TaskControlResponse {
        // Enrich only the durable reply, including on replay.
        if response.pending {
            response.next_step = Some("Swarm will finish reconciliation before applying the pause. Check task.get section detail for the outcome.".into());
        } else if response.held_reason.as_deref() == Some("blocked:owner_stop") {
            match self.read(|store| store.task_current_stop(&response.task_id)) {
                Ok(Some(stop)) => {
                    response.stop_status = Some(stop.status);
                    if stop.proof_at_ms.is_none() {
                        response.next_step = Some(
                            "Check task.get section detail for Stop proof before resuming.".into(),
                        );
                    }
                }
                Ok(None) => {}
                Err(_) => {
                    response.next_step = Some("Stop status is unavailable. Check task.get section detail for custody proof before resuming.".into());
                }
            }
        }
        response
    }
}
