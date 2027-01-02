use super::*;

impl Router {
    /// Claim the Resume and any linked continuation together. A refused
    /// admission leaves no claim and a later pass retries.
    pub(super) async fn resume_after_process_loss(
        &self,
        agent: &str,
        generation: i64,
        event_seq: i64,
    ) -> Result<()> {
        if !self.attention_config().agent_lost.enabled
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
            let preflight =
                self.preflight_command_submission(store.read()?, "owner", &request, None)?;
            if preflight.is_some() {
                return Ok(());
            }
            let admission = store.write(|s, now| {
                s.submit_with_context("owner", request, workspace, Default::default(), now)
            })?;
            self.publish_locked(&admission.events);
            admission
        };
        if admission.is_new && command_needs_worker(&admission.command) {
            self.schedule_admission(&admission);
        }
        self.signal_progress();
        Ok(())
    }
}
