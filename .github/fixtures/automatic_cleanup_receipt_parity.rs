
#[cfg(test)]
#[tokio::test]
async fn automatic_cleanup_receipt_publication_ignores_blocked() {
    use crate::{bus::Bus, rpc_latency::StoreLock};
    use eliot_core::api::CleanupCandidate;
    use eliot_store::{ProjectionReaders, Store};
    use std::{path::PathBuf, sync::Arc};

    crate::register_test_harness_metadata();
    struct Scratch(PathBuf);
    impl Drop for Scratch {
        fn drop(&mut self) { let _ = std::fs::remove_dir_all(&self.0); }
    }
    let root = Scratch(std::env::temp_dir().join(format!("swarm-auto-receipts-{}", ulid::Ulid::generate())));
    std::fs::create_dir_all(&root.0).unwrap();
    let path = root.0.join("eliot.db");
    let store = Arc::new(StoreLock::new(Store::open(&path).unwrap(), ProjectionReaders::new(path)));
    let bus = Bus::new(64);
    let mut events = bus.subscribe();
    let (router, _workspaces) = Router::new(
        root.0.clone(), ulid::Ulid::generate().to_string(), Arc::clone(&store), bus,
        crate::config::MailConfig::default(), &crate::config::DaemonConfig::default(), None,
    ).unwrap();
    let candidate = |id: &str, verdict: &str, state: &str, reason: &str| -> CleanupCandidate {
        serde_json::from_value(json!({"artifact":{"id":id,"agent":"a1","generation":1,
            "project":"p","tree":[],"path":id,"kind":"temp","purpose":"fixture",
            "identity":id,"created_at":0,"state":state},"bytes":7,"verdict":verdict,"reason":reason})).unwrap()
    };
    let mut plan = CleanupPlan {
        plan_id: ulid::Ulid::generate().to_string(), created_at: 0,
        items: vec![candidate("blocked","blocked","registered","dirty"),
            candidate("removed","safe","registered","expired"),
            candidate("absent","safe","removed","expired"),
            candidate("skipped","safe","registered","expired"),
            candidate("missing","safe","registered","expired"),
            candidate("failed","safe","registered","expired")],
        worktree_caches: vec![], held_worktrees: vec![], inventory_issues: vec![],
        continuation: None, truncated: false,
    };
    let row = |id: &str, outcome: &str, reason: Option<&str>, bytes| {
        json!({"artifact_id":id,"outcome":outcome,"reason":reason,"bytes_reclaimed":bytes})
    };
    let response: CleanupApplyResponse = serde_json::from_value(json!({"plan_id":plan.plan_id,
        "items":[row("unrelated","failed",Some("foreign"),0),
                 row("removed","removed",None,7),
                 row("removed","failed",Some("duplicate_must_not_win"),0),
                 row("absent","removed",Some("already_absent"),0),
                 row("blocked","failed",Some("foreign"),0),
                 row("skipped","skipped",Some("not_selected"),0),
                 row("failed","failed",Some("refused"),0)], "bytes_reclaimed":7})).unwrap();
    let (page, removed_now) = router.record_automatic_cleanup(&plan, Some(&response), true, false).await.unwrap();
    assert_eq!((page.planned,page.removed,page.kept,page.unknown,removed_now),(5,2,3,1,1));
    let event = events.try_recv().unwrap();
    assert_eq!(event.kind,"cleanup.automatic");
    assert_eq!(event.data["plan_id"],plan.plan_id);
    let items = event.data["items"].as_array().unwrap();
    assert_eq!(items.len(),2);
    assert_eq!(items[0]["artifact_id"],"removed");
    assert_eq!(items[0]["outcome"],"removed");
    assert_eq!(items[0]["bytes_reclaimed"],7);
    assert_eq!(items[1]["artifact_id"],"failed");
    assert_eq!(items[1]["outcome"],"failed");
    assert_eq!(items[1]["reason"],"refused");
    plan.items.truncate(1);
    for _ in 0..2 {
        let (page, removed_now) = router.record_automatic_cleanup(&plan, Some(&response), true, false).await.unwrap();
        assert_eq!((page.kept,removed_now),(1,0));
        assert!(matches!(events.try_recv(), Err(tokio::sync::broadcast::error::TryRecvError::Empty)));
    }
    eprintln!("automatic_cleanup_receipt_parity planned=5 removed=2 kept=3 unknown=1 removed_now=1 event_items=2 repeat_events=0");
}
