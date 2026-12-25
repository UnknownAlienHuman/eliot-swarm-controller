
#[cfg(test)]
mod recovery_no_work_control {
    use super::*;
    use eliot_core::api::{AccountDefinition, HarnessCapabilities, RouteDefinition, RouteQualification, RoutesDefinition, SUPPORTED_HARNESSES, WorkflowDefinition};
    use std::sync::{Arc, atomic::{AtomicUsize, Ordering}};

    #[test]
    fn cold_retained_probe_scope_recovery_cost() {
        let harness = SUPPORTED_HARNESSES[0];
        use eliot_core::api::{harness::ProfileCapabilities, instructions::InstructionInventoryPath, native_profile::NativeSubagentsPolicy};
        const INVENTORY: &[InstructionInventoryPath] = &[InstructionInventoryPath { path: "AGENTS.md", inventory_rank: 0, primary_rank: 0 }];
        eliot_core::api::register_harness_capabilities(SUPPORTED_HARNESSES.iter().map(|&name|
            (name, HarnessCapabilities { provider_probe: name == harness, documentation_section: Some("test"), instruction_inventory: if name == harness { INVENTORY } else { &[] }, profile: ProfileCapabilities { native_subagents_policy: Some(NativeSubagentsPolicy::deny_by_default()), ..Default::default() }, ..Default::default() })
        )).unwrap();
        let dir = std::env::temp_dir().join(format!("hold-recovery-{}", ulid::Ulid::generate()));
        std::fs::create_dir(&dir).unwrap();
        let path = dir.join("store.db");
        let mut writer = Store::open(&path).unwrap();
        let routes = (0..128).map(|i| RouteDefinition {
            id: format!("fixture-{i}"), harness: harness.into(), model: "fixture-model".into(),
            family: "fixture-family".into(), account: "fixture-account".into(),
            priority: i, fallback: vec![], price: json!("unknown"),
            verified_version:"1".into(), legacy_profile:None,
        }).collect::<Vec<_>>();
        writer.bootstrap_definitions(Some(&WorkflowDefinition::default()),
            Some(crate::SettingsRouteUpdate { expected_rev:0,
                definition: RoutesDefinition {
                    account: [("fixture-account".into(), AccountDefinition { max_live: 1, reserve: 0 })].into(),
                    route: routes.clone(), ..Default::default()
                }
            }), false, None).unwrap();
        let seed = Connection::open(&path).unwrap();
        let qualification = |route: &RouteDefinition, checked_at_ms| {
            serde_json::from_value::<RouteQualification>(json!({
                "binding": {"target":{
                    "route_id":route.id,"harness":harness,"model":route.model,"account_id":route.account,
                    "process_profile_id":route.qualification_profile(),"process_profile_rev":"fixture-rev",
                    "credential_selector":null,"executable":null
                },"version":"1"},"checked_at_ms":checked_at_ms,"refusal":null
            })).unwrap()
        };
        let qualifying = qualification(&routes[0], 1);
        assert!(qualifying.binding.target.matches_route(&routes[0]));
        let scope = qualifying.binding.accepted_route(1).unwrap().scope().unwrap();
        assert!(scope.starts_with("route:"), "{scope}");
        seed.execute("INSERT INTO provider_holds
            (scope,kind,retry_after,next_probe_at,state,updated_at,held_since,source,task_only)
            VALUES (?1,'rate_limit',10000,10000,'held',10,10,NULL,1)", [&scope]).unwrap();
        for route in &routes {
            let q = qualification(route, 1);
            seed.execute("INSERT INTO route_qualifications(request_id,route_id,target,result)
                VALUES (?1,?1,?2,?3)", params![route.id,
                serde_json::to_string(&q.binding.target).unwrap(), serde_json::to_string(&q).unwrap()]).unwrap();
        }
        let mut reader = Store::open_read_only(&path).unwrap();
        let cost = Arc::new(AtomicUsize::new(0));
        let hook = Arc::clone(&cost);
        reader.connection.progress_handler(1, Some(move || {
            hook.fetch_add(1, Ordering::Relaxed);
            false
        }));
        for now in [100, 101, 102] {
            cost.store(0, Ordering::Relaxed);
            assert!(reader.provider_hold_recovery(now).unwrap().is_none());
            println!("HOLD_RECOVERY_WORK now={now} routes={} callbacks={}", routes.len(), cost.load(Ordering::Relaxed));
        }
        // Keep current routes fixed and add settled results for old routes
        // without a matching Hold. The retired route lookup still does work.
        for i in 0..2048 {
            let mut historical = routes[0].clone();
            historical.id = format!("old-{i}");
            let q = qualification(&historical, i);
            seed.execute("INSERT INTO route_qualifications(request_id,route_id,target,result)
                VALUES (?1,?1,?2,?3)", params![historical.id,
                serde_json::to_string(&q.binding.target).unwrap(), serde_json::to_string(&q).unwrap()]).unwrap();
        }
        cost.store(0, Ordering::Relaxed);
        assert!(reader.provider_hold_recovery(103).unwrap().is_none());
        println!("HOLD_RECOVERY_WORK now=103 routes={} history=2048 callbacks={}", routes.len(), cost.load(Ordering::Relaxed));

        // Keep exact probe-target classification observable for an otherwise
        // orphaned due Hold. Qualified route skips the owner notice.
        seed.execute("UPDATE provider_holds SET retry_after=NULL, next_probe_at=100 WHERE scope=?1", [&scope]).unwrap();
        assert!(reader.provider_hold_recovery(100).unwrap().is_none());
        // A real ordinary qualification refusal supersedes a formerly good
        // result without publishing a qualification event.
        let id = ulid::Ulid::generate();
        let at = id.timestamp_ms() as i64;
        let request = eliot_core::api::RouteQualifyRequest { id: id.to_string(), route_id: routes[0].id.clone() };
        let mut refusal = qualification(&routes[0], at);
        refusal.refusal = Some(eliot_core::api::RouteQualificationRefusal::NoStageTwoMinimum);
        assert!(writer.request_route_qualification(&request, None, &refusal.binding.target, at).unwrap().is_none());
        assert!(reader.provider_hold_recovery(100).unwrap().is_none(), "pending qualification must not shadow settled success");
        let (settled, event) = writer.finish_route_qualification(&request, None, refusal).unwrap();
        assert!(settled.refusal.is_some() && event.is_none(), "ordinary refusal settles without an event");
        assert_eq!(reader.route_qualification_receipt(&request, None).unwrap(), Some(settled));
        println!("HOLD_RECOVERY_ORDINARY_REFUSAL settled_without_event");
        let plan = reader.provider_hold_recovery(100).unwrap().expect("missing target");
        let events = writer.prepare_provider_hold_recovery(&plan, 100).unwrap();
        assert!(events.iter().any(|e| e.kind == "provider.hold_recovery_needs_owner"
            && e.data["reason"] == "probe_target_unavailable" && e.data["scope"] == scope));
        assert!(reader.provider_hold_recovery(101).unwrap().is_none());
        let mut retired_route = routes[0].clone();
        retired_route.id = "old-0".into();
        let historical = qualification(&retired_route, 0);
        let retired_scope = historical.binding.accepted_route(1).unwrap().scope().unwrap();
        seed.execute("INSERT INTO provider_holds
            (scope,kind,retry_after,next_probe_at,state,updated_at,held_since,source,task_only)
            VALUES (?1,'rate_limit',10000,10000,'held',10,10,NULL,1)", [&retired_scope]).unwrap();
        seed.execute("INSERT INTO provider_holds
            (scope,kind,state,updated_at,held_since,probe_profile,task_only)
            VALUES ('account-id:fixture-account','outage','held',10,10,'fixture-0',0)", []).unwrap();
        cost.store(0, Ordering::Relaxed);
        let plan = reader.provider_hold_recovery(104).unwrap().expect("retired and restorable work");
        println!("HOLD_RECOVERY_WORK now=104 routes={} history=2048 work=positive callbacks={}", routes.len(), cost.load(Ordering::Relaxed));
        let events = writer.prepare_provider_hold_recovery(&plan, 104).unwrap();
        assert!(events.iter().any(|e| e.kind == "provider.hold_cleared"
            && e.data["reason"] == "route_retired" && e.data["scope"] == retired_scope));
        assert!(events.iter().any(|e| e.kind == "provider.hold_probe_scheduled"
            && e.data["reason"] == "retained_outage" && e.data["scope"] == "account-id:fixture-account"));
        assert!(reader.provider_hold_recovery(105).unwrap().is_none());
        println!("HOLD_RECOVERY_CONTROLS qualified=none unqualified=noticed retired=cleared outage=scheduled");
        drop(seed);
        drop(reader);
        drop(writer);
        std::fs::remove_dir_all(dir).unwrap();
    }
}

