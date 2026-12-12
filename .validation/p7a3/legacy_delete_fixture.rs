// Append to eliot-store/src/switch.rs in a private test checkout.
#[cfg(test)]
mod legacy_checkout_test {
    use super::*;
    use std::path::Path;
    use std::sync::Once;

    #[test]
    fn delete_prunes_only_a_positively_proven_legacy_root_checkout() {
        use eliot_core::api::{HarnessCapabilities, InstructionInventoryPath, SUPPORTED_HARNESSES, register_harness_capabilities};
        use eliot_core::api::native_profile::NativeSubagentsPolicy;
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

        for (drained, matching_cwd, remains) in [
            (true, true, false),
            (false, true, true),
            (true, false, true),
        ] {
            let mut store = Store::open(Path::new(":memory:")).unwrap();
            let root = std::env::temp_dir().join("eliot-p7a3-donor-repo");
            let cwd = root.join("nested");
            let unrelated = root.with_extension("other");
            let root = root.to_str().unwrap();
            let cwd = cwd.to_str().unwrap();
            let unrelated = unrelated.to_str().unwrap();
            let root_key = core::workspace_path_key(root);
            let other_key = core::workspace_path_key(unrelated);
            let switch = Ulid::generate();
            let now = switch.timestamp_ms() as i64;
            let switch = switch.to_string();
            let stop = Ulid::generate().to_string();
            let request = SwitchRequest {
                id: switch.clone(),
                from: "a1".into(),
                from_generation: 1,
                task_command: String::new(),
                commands: Vec::new(),
                launch: SwitchLaunch {
                    harness: Some("codex".into()),
                    ..SwitchLaunch::default()
                },
            };
            let mut args = serde_json::to_value(request).unwrap();
            args[SOURCE_STOP_COMMAND] = json!(stop);
            args[SOURCE_CHECKOUT] = json!(if matching_cwd { cwd } else { root });
            args[SOURCE_CHECKOUT_ROOT] = json!(root);
            args[SOURCE_CHECKOUT_KEY] = json!(root_key.as_ref());
            let db = &store.connection;
            db.execute(
                "INSERT INTO agents(id,generation,project,harness,profile,workspace,state,created_at,updated_at)
                 VALUES(1,1,'','codex','test',?1,'stopped',?2,?2)",
                params![cwd, now],
            ).unwrap();
            db.execute(
                "INSERT INTO commands(id,principal,method,payload_digest,verb,args,state,created_at,updated_at)
                 VALUES(?1,'owner','swarm.switch',zeroblob(32),'switch',?2,'rejected',?3,?3)",
                params![switch, args.to_string(), now],
            ).unwrap();
            db.execute(
                "INSERT INTO commands(id,principal,method,payload_digest,target,generation,parent_command,link_kind,ordinal,verb,args,state,created_at,updated_at)
                 VALUES(?1,'owner','command.submit',zeroblob(32),1,1,?2,'switch',3,'stop','{}','applied',?3,?3)",
                params![stop, switch, now],
            ).unwrap();
            for (key, path) in [(&root_key, root), (&other_key, unrelated)] {
                db.execute(
                    "INSERT INTO switch_checkout_owners(checkout_key,checkout_root,agent,generation,updated_at)
                     VALUES(?1,?2,1,1,?3)", params![key.as_ref(), path, now],
                ).unwrap();
            }
            db.execute(
                "INSERT INTO processes(host_boot_id,pid,start_time,owner,role,state,exit_code,updated_at)
                 VALUES('fixture',42,1,'agent:a1#1','plugin','exited',0,?1)", [now],
            ).unwrap();
            db.execute(
                "INSERT INTO source_state(agent,generation,source,state,health,updated_at)
                 VALUES(1,1,'os','closed','ok',?1),(1,1,'stream','closed','ok',?1)", [now],
            ).unwrap();
            if drained {
                db.execute("INSERT INTO owned_exits(agent,generation,proven_at) VALUES(1,1,?1)", [now]).unwrap();
            }
            let delete = Ulid::generate().to_string();
            let (_, expected) = store.inspect_agent_delete(&delete, "a1", None, now).unwrap();
            store.reserve_agent_delete(&delete, "a1", None, &expected, now).unwrap();
            let outcome = store.finish_agent_delete(&delete, "a1", None, &expected, now).unwrap();
            assert!(outcome.deleted);
            assert!(load_agent_by_num(&store.connection, 1).unwrap().is_none());
            assert_eq!(checkout_fence(&store.connection, root_key.as_ref()).unwrap().is_some(), remains, "legacy fence result: drained={drained} matching_cwd={matching_cwd}");
            assert!(checkout_fence(&store.connection, other_key.as_ref()).unwrap().is_some());
        }
    }
}
