
#[cfg(all(test, unix))]
mod p7b_setup_source_fixture {
    use super::*;
    use super::core::api::{HarnessCapabilities, InstructionInventoryPath, SUPPORTED_HARNESSES, register_harness_capabilities};
    use super::core::api::native_profile::NativeSubagentsPolicy;
    use std::sync::Once;


    const START: &str = "01ARZ3NDEKTSV4RRFFQ69G5FAV";
    const SOURCE: &str = "01ARZ3NDEKTSV4RRFFQ69G5FAW";

    fn fixture(input: &str) -> Store {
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

        let setup = json!([{
            "program":{"canonical_path":"/tmp/p7b-fixture-tool","size":5,"sha256":"a".repeat(64)},
            "args":[{"kind":"file","value":{"canonical_path":input,"size":5,"sha256":"b".repeat(64)}}],
            "timeout_ms":1000
        }]);
        store.connection.execute_batch(
            "INSERT INTO agents(id,generation,project,harness,profile,workspace,state,created_at,updated_at)
             VALUES(1,0,'p','codex','fixture','/tmp/p7b-fixture/work','created',0,0),
                   (2,1,'p','codex','fixture','/tmp/p7b-fixture/input','stopped',0,0);"
        ).unwrap();
        for (id, agent, generation, state) in [(START, 1, 0, "accepted"), (SOURCE, 2, 1, "applied")] {
            store.connection.execute(
                "INSERT INTO commands(id,principal,method,payload_digest,target,generation,verb,args,state,created_at,updated_at)
                 VALUES(?1,'owner','command.submit',zeroblob(32),?2,?3,'launch','{}',?4,0,0)",
                params![id, agent, generation, state],
            ).unwrap();
        }
        for (agent, id, path, frozen, phase) in [
            (1, START, "/tmp/p7b-fixture/work", setup.to_string(), "setup_ready"),
            (2, SOURCE, "/tmp/p7b-fixture/input", "[]".to_owned(), "ready"),
        ] {
            store.connection.execute(
                "INSERT INTO workspaces(agent,target_generation,start_command_id,project,repo_path,repo_common_dir,requested_branch,base_oid,worktree_path,frozen_setup,phase,setup_index,outcome,updated_at)
                VALUES(?1,1,?2,'p','/tmp/p7b-fixture/repo','/tmp/p7b-fixture/repo/.git',?6,'0000000000000000000000000000000000000000',?3,?4,?5,0,NULL,0)",
                params![agent, id, path, frozen, phase, format!("fixture-{agent}")],
            ).unwrap();
        }
        store
    }

    #[test]
    fn removed_source_refuses_setup_and_settles_known_no_spawn() {
        let mut store = fixture("/tmp/p7b-fixture/input/data");
        store.connection.execute("UPDATE workspaces SET phase='removing' WHERE agent=2", []).unwrap();
        let change = store.begin_workspace_setup(START, 1, 0, 10).unwrap();
        assert_eq!(change.value.phase, WorkspacePhase::Failed);
        assert_eq!(change.value.setup_index, 0);
        assert_eq!(change.value.outcome.unwrap()["result"]["state"], "not_started");
        let retained = load_workspace(&store.connection, 1).unwrap().unwrap();
        assert_eq!(retained.phase, WorkspacePhase::Failed);
        assert_eq!(retained.outcome.unwrap()["result"]["code"], "setup_source_not_ready");
        let state: String = store.connection.query_row("SELECT state FROM commands WHERE id=?1", [START], |row| row.get(0)).unwrap();
        assert_eq!(state, "failed");
        let counts: (i64, i64) = store.connection.query_row(
            "SELECT (SELECT COUNT(*) FROM processes), (SELECT COUNT(*) FROM events WHERE agent=1 AND kind='workspace.setup_running')",
            [], |row| Ok((row.get(0)?, row.get(1)?)),
        ).unwrap();
        assert_eq!(counts, (0,0));
    }

    #[test]
    fn setup_can_read_its_exact_own_checkout_but_cannot_repeat_begin() {
        let mut store = fixture("/tmp/p7b-fixture/work/data");
        let change = store.begin_workspace_setup(START, 1, 0, 10).unwrap();
        assert_eq!(change.value.phase, WorkspacePhase::SetupRunning);
        assert_eq!(change.value.setup_index, 0);
        assert_eq!(store.begin_workspace_setup(START, 1, 0, 11).err().unwrap().code, ErrorCode::Unknown);
        assert_eq!(load_workspace(&store.connection,1).unwrap().unwrap().phase, WorkspacePhase::SetupRunning);
    }

    #[test]
    fn cancellation_wins_even_if_source_is_unready() {
        let mut store = fixture("/tmp/p7b-fixture/input/data");
        store.connection.execute("UPDATE workspaces SET phase='removing' WHERE agent=2", []).unwrap();
        store.connection.execute("UPDATE workspaces SET outcome='{\"cancel_requested\":true}' WHERE agent=1", []).unwrap();
        assert_eq!(store.begin_workspace_setup(START,1,0,10).err().unwrap().code, ErrorCode::BadState);
        let retained = load_workspace(&store.connection, 1).unwrap().unwrap();
        assert_eq!(retained.phase, WorkspacePhase::SetupReady);
        assert_eq!(retained.outcome.unwrap()["cancel_requested"], true);
        let state: String = store.connection.query_row("SELECT state FROM commands WHERE id=?1", [START], |row| row.get(0)).unwrap();
        assert_eq!(state, "accepted");
    }
}
