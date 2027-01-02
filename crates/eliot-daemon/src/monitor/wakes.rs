//! A wake keeps the exact Windows process handle for its exit code.
use super::*;

#[derive(Default)]
pub(super) struct WakeHints(Mutex<HashSet<String>>);

impl Monitoring {
    pub(crate) fn note_armed_wake(&self, id: String) {
        self.inner.wakes.0.lock_recover().insert(id);
    }

    pub(crate) fn take_wake_hints(&self, recheck: &mut HashSet<String>) {
        recheck.extend(self.inner.wakes.0.lock_recover().drain());
    }

    /// Open a query handle to the exact identity. The caller installs it only
    /// after the wake commits; dropping it closes the handle.
    pub(crate) async fn pin_background_process(
        &self,
        identity: &ProcessIdentity,
    ) -> Option<crate::platform::PinnedProcess> {
        let identity = identity.clone();
        tokio::task::spawn_blocking(move || crate::platform::pin_process(&identity))
            .await
            .ok()
            .flatten()
    }

    pub(crate) fn install_background_wake_pin(
        &self,
        agent: &str,
        generation: i64,
        identity: &ProcessIdentity,
        pinned: crate::platform::PinnedProcess,
    ) {
        if let Some(target) = self.target(agent, generation) {
            *target.pinned_wake.lock_recover() = Some((identity.clone(), pinned));
        }
    }

    pub(crate) fn take_exit_code(&self, wake: &eliot_store::BackgroundWakeRecord) -> Option<i32> {
        let target = self.target(&wake.agent, wake.generation)?;
        let (identity, pin) = target.pinned_wake.lock_recover().take()?;
        (identity == wake.process)
            .then(|| pin.poll_exit().1)
            .flatten()
    }
}
