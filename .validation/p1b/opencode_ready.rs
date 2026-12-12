
#[cfg(test)]
mod fresh_ready_dispatch_fixture {
    use super::*;

    #[tokio::test]
    async fn admitted_ready_response_loss_still_allows_same_mailbox_stop_control() {
        let actor = EventActor::spawn(2, EventStatus::default(), |mut controls, _status| async move {
            match controls.recv().await.unwrap() {
                Control::Ready { native_scope, session_id, effective, reply } => {
                    assert_eq!(native_scope, "fixture-scope");
                    assert_eq!(session_id, "fixture-session");
                    assert_eq!(effective, Value::Null);
                    drop(reply);
                }
                _ => panic!("expected one ready dispatch"),
            }
            match controls.recv().await.unwrap() {
                Control::BeginStop { reply } => { let _ = reply.send(Ok(())); }
                _ => panic!("did not receive Stop on the retained event mailbox"),
            }
        });
        let handle = EventHandle { actor };
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(3),
            handle.ready_with_dispatch("fixture-scope".into(), "fixture-session".into(), Value::Null),
        ).await.expect("finite test");
        assert_eq!(result.unwrap_err().code, ErrorCode::Unknown);
        assert!(!handle.actor.watch().borrow().ready);
        tokio::time::timeout(std::time::Duration::from_secs(3), handle.begin_stop())
            .await.expect("finite Stop control").unwrap();
    }

    #[tokio::test]
    async fn known_inner_failure_is_not_a_lost_reply() {
        let actor = EventActor::spawn(2, EventStatus::default(), |mut controls, _status| async move {
            match controls.recv().await.unwrap() {
                Control::Ready { reply, .. } => {
                    let _ = reply.send(Err(Error::new(ErrorCode::Unknown, "fixture verdict")));
                }
                _ => panic!("expected ready dispatch"),
            }
        });
        let handle = EventHandle { actor };
        let read = tokio::time::timeout(
            std::time::Duration::from_secs(3),
            handle.ready_with_dispatch("fixture-scope".into(), "fixture-session".into(), Value::Null),
        ).await.expect("finite test");
        let verdict = read.expect("control reply was delivered").unwrap_err();
        assert_eq!(verdict.code, ErrorCode::Unknown);
        assert_eq!(verdict.message.as_str(), "fixture verdict");
    }

    #[tokio::test]
    async fn closed_mailbox_is_proven_not_dispatched() {
        let (closed, observed) = oneshot::channel();
        let actor = EventActor::spawn(2, EventStatus::default(), |controls, _status| async move {
            drop(controls);
            let _ = closed.send(());
        });
        tokio::time::timeout(std::time::Duration::from_secs(3), observed).await.unwrap().unwrap();
        let handle = EventHandle { actor };
        let result = handle.ready_with_dispatch("fixture-scope".into(), "fixture-session".into(), Value::Null).await;
        assert_eq!(result.unwrap_err().code, ErrorCode::NativeNotDispatched);
    }
}
