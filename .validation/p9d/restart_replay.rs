
#[cfg(test)]
mod restart_preparation_replay_fixture {
    use super::*;
    use eliot_core::api::{HarnessCapabilities, InstructionInventoryPath, SUPPORTED_HARNESSES, register_harness_capabilities};
    use eliot_core::api::native_profile::NativeSubagentsPolicy;
    use std::sync::Once;

    struct Scratch(std::path::PathBuf);
    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn fixture() -> (Router, Scratch) {
        static CAPS: Once = Once::new();
        CAPS.call_once(|| {
            register_harness_capabilities(SUPPORTED_HARNESSES.iter().map(|&harness| {
                let mut caps = HarnessCapabilities::default();
                caps.documentation_section = Some("synthetic Store fixture");
                if harness == SUPPORTED_HARNESSES[0] {
                    caps.instruction_inventory = &[InstructionInventoryPath {
                        path: "AGENTS.md", inventory_rank: 0, primary_rank: 0,
                    }];
                }
                caps.profile.native_subagents_policy = Some(NativeSubagentsPolicy::deny_by_default());
                (harness, caps)
            })).unwrap();
        });
        let root = Scratch(std::env::temp_dir().join(format!("swarm-restart-fixture-{}", ulid::Ulid::generate())));
        std::fs::create_dir(&root.0).unwrap();
        let store = eliot_store::Store::open(&root.0.join("eliot.db")).unwrap();
        let (router, _) = Router::new(
            root.0.clone(),
            "synthetic-owner-token".into(),
            Arc::new(crate::rpc_latency::StoreLock::new(store)),
            Bus::new(16),
            crate::config::MailConfig::default(),
            &crate::config::DaemonConfig::default(),
            None,
        ).unwrap();
        (router, root)
    }

    fn request(mode: ShutdownMode) -> DaemonShutdownRequest {
        DaemonShutdownRequest::new(ulid::Ulid::generate().to_string(), mode)
    }

    async fn prepare(router: &Router, command: &DaemonShutdownRequest) -> Value {
        router.restart_shutdown(command.clone(), &Principal::Owner).await.unwrap().into_value()
    }

    async fn check_unchanged_receipt(router: &Router, id: &str, prior: Value) {
        let receipt = router.inner.store.lock().await.record_write(
            id,
            "owner",
            "daemon.shutdown",
            &json!({"mode": ShutdownMode::PrepareRestart, "restart_id":null, "backup":false}),
            &json!({"not_the_original":true}),
            now_ms(),
        ).unwrap();
        assert!(!receipt.is_new);
        assert_eq!(receipt.result, prior);
    }

    #[tokio::test]
    async fn cancelled_replay_is_refused_while_fresh_id_can_acquire() {
        let (router, _root) = fixture();
        let first = request(ShutdownMode::PrepareRestart);
        let prior = prepare(&router, &first).await;
        let lease = router.inner.restart_lease.lock_recover().as_ref().unwrap().expires;
        assert_eq!(prepare(&router, &first).await, prior);
        assert_eq!(router.inner.restart_lease.lock_recover().as_ref().unwrap().expires, lease);
        let mut cancel = request(ShutdownMode::CancelRestart);
        cancel.restart_id = Some(first.id.clone());
        router.restart_shutdown(cancel, &Principal::Owner).await.unwrap();
        assert!(router.inner.restart_lease.lock_recover().is_none());
        let stale = router.restart_shutdown(first.clone(), &Principal::Owner).await;
        assert!(stale.is_err(), "cancelled preparation replay must not report applied");
        assert_eq!(stale.err().unwrap().code, ErrorCode::BadState);
        check_unchanged_receipt(&router, &first.id, prior).await;
        let next = request(ShutdownMode::PrepareRestart);
        assert_eq!(prepare(&router, &next).await["state"], "applied");
        assert_eq!(router.inner.restart_lease.lock_recover().as_ref().unwrap().id, next.id);
    }

    #[tokio::test]
    async fn expired_matching_lease_cannot_make_retained_preparation_live() {
        let (router, _root) = fixture();
        let first = request(ShutdownMode::PrepareRestart);
        let prior = prepare(&router, &first).await;
        let expiry = tokio::time::Instant::now();
        router.inner.restart_lease.lock_recover().as_mut().unwrap().expires = expiry;
        let stale = router.restart_shutdown(first.clone(), &Principal::Owner).await;
        assert!(stale.is_err(), "expired preparation replay must not report applied");
        assert_eq!(stale.err().unwrap().code, ErrorCode::BadState);
        assert_eq!(router.inner.restart_lease.lock_recover().as_ref().unwrap().expires, expiry);
        check_unchanged_receipt(&router, &first.id, prior).await;
    }
}
