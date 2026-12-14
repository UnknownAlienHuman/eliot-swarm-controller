use super::*;
use crate::rpc_latency::StoreChecks as _;
use eliot_core::AttentionStep;

impl Router {
    /// A proven process exit can reopen the same retained native session
    /// once. Nothing from the lost generation is submitted as new input. The
    /// attention step is claimed in the admission transaction, so a refused or
    /// failed admission leaves no claim and a later pass retries.
    pub(super) async fn resume_after_process_loss(
        &self,
        agent: &str,
        generation: i64,
        event_seq: i64,
        incident_id: &str,
    ) -> Result<()> {
        if !self.inner.attention.agent_lost.enabled
            || self.inner.mode.load(Ordering::SeqCst) != MODE_OPEN
        {
            return Ok(());
        }
        let mut request = SubmitCommand::new(ulid::Ulid::generate().to_string(), "resume");
        request.target = Some(agent.to_owned());
        request.expected_generation = Some(generation);
        let PreparedSubmission {
            request, workspace, ..
        } = self.prepare_submission(request, &Principal::Owner).await?;
        let admission = {
            let mut store = self.inner.store.admission().await;
            if !store.process_loss_resume_evidence(agent, generation, event_seq)? {
                return Ok(());
            }
            let preflight = self.preflight_command_submission(
                &store,
                "owner",
                &request,
                SubmissionContext::default(),
            )?;
            if preflight.retained.is_some() {
                return Ok(());
            }
            let reaction = AttentionStep {
                incident_id: incident_id.to_owned(),
                step: "resume_after_process_loss".to_owned(),
                outcome: "unknown".to_owned(),
                command_id: Some(request.id.clone()),
                turn_id: None,
            };
            let Some((admission, event)) = store.submit_claimed_attention_command(
                "owner",
                request,
                workspace,
                preflight.restart_send.as_deref(),
                agent,
                generation,
                &reaction,
                now_ms(),
            )?
            else {
                return Ok(());
            };
            self.publish_locked(&admission.events);
            self.publish_locked(&[event]);
            admission
        };
        if admission.is_new && command_needs_worker(&admission.command) {
            self.schedule_admission(&admission);
        }
        self.signal_progress();
        Ok(())
    }
}
