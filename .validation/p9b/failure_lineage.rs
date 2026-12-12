
#[cfg(test)]
mod task_failure_trigger_lineage_fixture {
    use super::*;
    use eliot_core::api::{HarnessCapabilities, InstructionInventoryPath, SUPPORTED_HARNESSES, register_harness_capabilities};
    use eliot_core::api::native_profile::NativeSubagentsPolicy;
    use std::sync::Once;

    fn failure_family(kind: &str) {
        static CAPS: Once = Once::new();
        CAPS.call_once(|| {
            register_harness_capabilities(SUPPORTED_HARNESSES.iter().map(|&harness| {
                let mut caps = HarnessCapabilities::default();
                caps.documentation_section = Some("synthetic Store fixture");
                if harness == SUPPORTED_HARNESSES[0] {
                    caps.instruction_inventory = &[InstructionInventoryPath {
                        path:"AGENTS.md", inventory_rank:0, primary_rank:0,
                    }];
                }
                caps.profile.native_subagents_policy = Some(NativeSubagentsPolicy::deny_by_default());
                (harness,caps)
            })).unwrap();
        });
        let mut store = Store::open(std::path::Path::new(":memory:")).unwrap();
        let tx = store.connection.transaction().unwrap();
        let task = "01ARZ3NDEKTSV4RRFFQ69G5FAV";
        let external = "01ARZ3NDEKTSV4RRFFQ69G5FAW";
        tx.execute(
            "INSERT INTO tasks(id,rev,status,request,scope,kind,mode,review,depends,project_id,
                  budget_root_id,creation_workflow_rev,attempts_left,wall_left_ms,usd_left,
                  counters,created_at,updated_at)
             VALUES (?1,1,'ready','controlled fixture','[]','change','direct',0,'[]','',?1,1,0,0,NULL,'{}',1,1)",
            [task],
        ).unwrap();
        let cause = eliot_core::EventCause {
            command_id:task.into(), rule:None, depth:0,
            trigger_path:vec!["trigger-a".into(), "trigger-b".into()], remote_call:None,
        };
        let born = json!({"id":task,"task_id":task,"_trigger_origin":cause});
        crate::tasks::insert_task_admission_tx(
            &tx,task,"trigger","task.create",&[7_u8;32],task,&born,1,
        ).unwrap();
        let data = json!({"scope":{"task":task}, "detail":"synthetic failed observation"});
        let old = insert_task_event(&tx,2,kind,data.clone()).unwrap();
        assert_eq!(event_trigger_path(&tx,old.seq).err().map(|e|e.code),Some(ErrorCode::HistoryGap),
          "untagged trigger-origin failure must not reserve another firing: {kind}");
        let new = insert_task_lineage_event(&tx,3,kind,task,data).unwrap();
        let path = event_trigger_path(&tx,new.seq).unwrap();
        assert_eq!(path,cause.trigger_path);
        assert!(!can_follow(&path,"trigger-a") && !can_follow(&path,"trigger-b"));
        assert!(can_follow(&path,"trigger-independent"));
        let other=insert_task_event(&tx,4,kind,json!({"scope":{"task":external}})).unwrap();
        assert!(event_trigger_path(&tx,other.seq).unwrap().is_empty());
    }
    #[test]
    fn false_done_failure_keeps_trigger_ancestry() { failure_family("task.false_done"); }
    #[test]
    fn unavailable_result_keeps_trigger_ancestry() { failure_family("task.result_unavailable"); }
}
