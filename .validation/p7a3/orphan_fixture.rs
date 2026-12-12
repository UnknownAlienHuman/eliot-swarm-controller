
#[cfg(all(test, unix))]
mod p7a3_orphan_fixture {
    use super::*;
    use super::core::api::{HarnessCapabilities, InstructionInventoryPath, SUPPORTED_HARNESSES, register_harness_capabilities};
    use super::core::api::native_profile::NativeSubagentsPolicy;
    use std::sync::Once;


    const ROOT: &str = "/tmp/swarm-p7a3-fixture/owned";
    const OTHER: &str = "/tmp/swarm-p7a3-fixture/unrelated";

    fn open() -> Store {
        static CAPABILITIES: Once = Once::new();
        CAPABILITIES.call_once(|| {
            register_harness_capabilities(SUPPORTED_HARNESSES.iter().map(|&harness| {
                let mut caps = HarnessCapabilities::default();
                caps.documentation_section = Some("synthetic store fixture");
                if harness == SUPPORTED_HARNESSES[0] {
                    caps.instruction_inventory = &[InstructionInventoryPath {
                        path: "AGENTS.md", inventory_rank: 0, primary_rank: 0,
                    }];
                }
                caps.profile.native_subagents_policy = Some(NativeSubagentsPolicy::deny_by_default());
                (harness, caps)
            })).unwrap();
        });
        let store = Store::open(Path::new(":memory:")).unwrap();
        store
    }

    fn fence(db: &Connection, root: &str, owner: i64, command: Option<&str>) {
        db.execute(
            "INSERT INTO switch_checkout_owners
             (checkout_key,checkout_root,agent,generation,switch_command,updated_at)
             VALUES(?1,?2,?3,2,?4,1)",
            params![core::workspace_path_key(root), root, owner, command],
        ).unwrap();
    }

    fn receipt(db: &Connection, principal: &str, data: Value) {
        db.execute(
            "INSERT INTO writes(id,principal,method,payload_digest,result,created_at)
             VALUES(?1,?2,'agent.delete',zeroblob(32),?3,2)",
            params![ulid::Ulid::generate().to_string(), principal, data.to_string()],
        ).unwrap();
    }

    fn exists(db: &Connection, root: &str) -> bool {
        checkout_fence(db, &core::workspace_path_key(root)).unwrap().is_some()
    }

    #[test]
    fn exact_completed_owner_root_releases_only_its_key_and_rolls_back() {
        let mut store = open();
        fence(&store.connection, ROOT, 7, None);
        fence(&store.connection, OTHER, 7, None);
        receipt(&store.connection, "owner", json!({"agent":"a7","deleted":true,"affected":2}));
        let key = core::workspace_path_key(ROOT);
        let tx = store.connection.transaction().unwrap();
        retire_deleted_root_checkout_fence_tx(&tx, ROOT, &key).unwrap();
        assert!(!exists(&tx, ROOT));
        assert!(exists(&tx, OTHER));
        tx.rollback().unwrap();
        assert!(exists(&store.connection, ROOT));
        let tx = store.connection.transaction().unwrap();
        retire_deleted_root_checkout_fence_tx(&tx, ROOT, &key).unwrap();
        tx.commit().unwrap();
        assert!(!exists(&store.connection, ROOT));
        assert!(exists(&store.connection, OTHER));
    }

    #[test]
    fn absent_agent_and_nonfinal_or_wrong_root_receipts_are_not_proof() {
        let mut store = open();
        fence(&store.connection, ROOT, 7, None);
        for (actor, outcome) in [
            ("owner", json!({"agent":"a8","deleted":true,"affected":5})),
            ("owner", json!({"agent":"a7","deleted":false,"affected":1})),
            ("owner", json!({"agent":"a7","deleted":1,"affected":1})),
            ("owner", json!({"__eliot_agent_delete":{"state":"pending"}})),
            ("agent:a7", json!({"agent":"a7","deleted":true,"affected":1})),
        ] {
            receipt(&store.connection, actor, outcome);
        }
        let key = core::workspace_path_key(ROOT);
        let tx = store.connection.transaction().unwrap();
        retire_deleted_root_checkout_fence_tx(&tx, ROOT, &key).unwrap();
        tx.commit().unwrap();
        assert!(exists(&store.connection, ROOT));
    }

    #[test]
    fn exact_receipt_does_not_override_unknown_writer_or_active_claim() {
        let mut store = open();
        fence(&store.connection, ROOT, 7, None);
        receipt(&store.connection, "owner", json!({"agent":"a7","deleted":true,"affected":1}));
        store.connection.execute(
            "INSERT INTO processes(host_boot_id,pid,start_time,owner,role,state,updated_at)
             VALUES('fixture',1700,15,'workspace:a7#1','setup','unknown',2)", [],
        ).unwrap();
        let key = core::workspace_path_key(ROOT);
        let tx = store.connection.transaction().unwrap();
        retire_deleted_root_checkout_fence_tx(&tx, ROOT, &key).unwrap();
        tx.commit().unwrap();
        assert!(exists(&store.connection, ROOT));
        store.connection.execute("DELETE FROM processes WHERE host_boot_id='fixture'", []).unwrap();
        fence(&store.connection, OTHER, 7, Some("01ARZ3NDEKTSV4RRFFQ69G5FAV"));
        let tx = store.connection.transaction().unwrap();
        retire_deleted_root_checkout_fence_tx(&tx, ROOT, &key).unwrap();
        tx.commit().unwrap();
        assert!(exists(&store.connection, ROOT));
        assert!(exists(&store.connection, OTHER));
    }
}
