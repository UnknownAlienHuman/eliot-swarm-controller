use super::*;
use eliot_core::AttentionStep;

impl Router {
    /// Claim the Resume and any linked continuation together. A refused
    /// admission leaves no claim and a later pass retries.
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
        let request = self
            .inner
            .store
            .read(|store| store.process_loss_resume_request(agent, generation, event_seq))?;
        let PreparedSubmission {
            request, workspace, ..
        } = self.prepare_submission(request, &Principal::Owner).await?;
        let admission = {
            let mut store = self.inner.store.admission().await;
            if !store
                .read()?
                .process_loss_resume_evidence(agent, generation, event_seq)?
            {
                return Ok(());
            }
            let preflight = self.preflight_command_submission(
                store.read()?,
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
            let Some((admission, event)) = store.write(|s, now| {
                s.submit_claimed_attention_command(
                    "owner",
                    request,
                    workspace,
                    preflight.restart_send.as_deref(),
                    agent,
                    generation,
                    &reaction,
                    now,
                )
            })?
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
