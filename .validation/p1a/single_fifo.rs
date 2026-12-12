#[cfg(test)]
mod sole_agent_fifo_fixture {
    use super::*;
    use eliot_core::{ExecutionScope, NativeEvent, SecretPolicy};
    use std::time::Duration;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    fn batch(kind: &str, native_id: &str, data: Value) -> SourceBatch {
        SourceBatch {
            batch_id: ulid::Ulid::generate().to_string(),
            agent_id: "a1".into(),
            generation: 1,
            source: "stream".into(),
            events: vec![NativeEvent {
                kind: kind.into(),
                native_id: native_id.into(),
                data,
                ts: None,
            }],
            cursor: Some(native_id.into()),
        }
    }

    async fn ordered_reconnect_with_control(mismatched: bool, end: bool) {
        let binding = journal::Binding {
            scope: ExecutionScope::AgentGeneration {
                agent_id: "a1".into(),
                generation: 1,
            },
            start_op_id: ulid::Ulid::generate().to_string(),
            start_rev: None,
        };
        struct Cleanup(std::path::PathBuf);
        impl Drop for Cleanup {
            fn drop(&mut self) {
                let _ = std::fs::remove_file(&self.0);
            }
        }
        let path = Cleanup(binding.path(&std::env::temp_dir()).unwrap());
        let journal = journal::Journal::open(path.0.clone(), binding, true)
            .await
            .unwrap()
            .unwrap();
        let (p1, h1) = tokio::io::duplex(64 * 1024);
        let (p2, h2) = tokio::io::duplex(64 * 1024);
        let (r1, w1) = tokio::io::split(p1);
        let (r2, w2) = tokio::io::split(p2);
        let mut peer1 = Peer::from_io(r1, w1);
        let mut peer2 = Peer::from_io(r2, w2);
        let client1 = peer1.client();
        let client2 = peer2.client();
        let read1 = tokio::spawn(async move { peer1.next_request().await });
        let read2 = tokio::spawn(async move { peer2.next_request().await });
        let (attached, w) = watch::channel(None);
        let mut sink = CommitSink::new(client1.clone(), "fixture-credential");
        sink.bind_agent_journal(journal.clone(), w, SecretPolicy::default());
        let _progress = sink
            .start_agent_publication_if_empty(Duration::from_secs(4))
            .await
            .unwrap();

        for id in ["first", "second"] {
            let retained = tokio::time::timeout(
                Duration::from_secs(2),
                sink.retain_agent_commentary(
                    batch(
                        "message.completed",
                        id,
                        json!({"phase":"commentary","text":id}),
                    ),
                    Instant::now() + Duration::from_secs(4),
                ),
            )
            .await
            .expect("commentary must not wait for offline Store")
            .unwrap();
            assert!(retained);
        }
        let frozen = journal.pending().await.unwrap();
        assert_eq!(frozen.len(), 2);
        assert!(frozen[0].0 < frozen[1].0);
        let barrier = if end {
            batch("session.ended", "control", json!({"session_id":"s1"}))
        } else {
            batch(
                "request.opened",
                "control",
                json!({"request_id":"r1","turn_id":"t1"}),
            )
        };
        let control = sink.commit(barrier, Instant::now() + Duration::from_secs(8));
        tokio::pin!(control);
        assert!(
            tokio::time::timeout(Duration::from_millis(60), &mut control)
                .await
                .is_err()
        );
        attached.send_replace(Some(client1.clone()));

        let (seen_tx, seen_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        let worker = tokio::spawn(async move {
            let mut gate = Some((seen_tx, release_rx));
            let mut first = BufReader::new(h1);
            let mut line = String::new();
            first.read_line(&mut line).await.unwrap();
            let initial: RpcRequest = serde_json::from_str(&line).unwrap();
            assert_eq!(initial.method, "events.put");
            assert_eq!(initial.params["cursor"], "first");
            client1.retire();
            attached.send_replace(Some(client2));

            let mut second = BufReader::new(h2);
            for (i, id) in ["first", "second", "control"].into_iter().enumerate() {
                line.clear();
                second.read_line(&mut line).await.unwrap();
                let wire: RpcRequest = serde_json::from_str(&line).unwrap();
                assert_eq!(wire.method, "events.put");
                assert_eq!(wire.params["cursor"], id);
                if i == 0 {
                    assert_eq!(wire.params, initial.params);
                }
                let mut params = wire.params;
                let obj = params.as_object_mut().unwrap();
                assert_eq!(obj.remove("credential").unwrap(), "fixture-credential");
                let seq = obj
                    .remove("runtime_source_frame")
                    .unwrap()
                    .as_u64()
                    .unwrap();
                let digest = journal::digest(&params).unwrap();
                if i < 2 {
                    assert_eq!((seq, digest), (frozen[i].0, frozen[i].1));
                }
                let mut ack = json!({"first_seq": i+1, "last_seq": i+1,
                                     "cursor": id, "batch_digest": digest});
                if id == "control" && end {
                    assert_eq!(params["events"][0]["kind"], "session.ended");
                    let (seen, release) = gate.take().unwrap();
                    seen.send(()).unwrap();
                    release.await.unwrap();
                }
                if id == "control" && !end {
                    ack["permission_refusal"] = json!({
                        "agent_id":"a1", "generation": if mismatched { 2 } else { 1 },
                        "request_id":"r1","turn_id":"t1","message":"fixture refusal"
                    });
                }
                second
                    .get_mut()
                    .write_all(
                        format!(
                            "{}\n",
                            serde_json::to_string(&RpcResponse::success(wire.id, ack)).unwrap()
                        )
                        .as_bytes(),
                    )
                    .await
                    .unwrap();
            }
        });
        if end {
            tokio::time::timeout(Duration::from_secs(5), seen_rx)
                .await
                .unwrap()
                .unwrap();
            assert!(
                tokio::time::timeout(Duration::from_millis(60), &mut control)
                    .await
                    .is_err()
            );
            release_tx.send(()).unwrap();
        }
        let result = tokio::time::timeout(Duration::from_secs(9), &mut control)
            .await
            .expect("worker drains in bounded fixture time");
        worker.await.unwrap();
        let pending = journal.pending().await.unwrap();
        if mismatched {
            assert_eq!(
                result.unwrap_err().message.as_ref(),
                "native event acknowledgement binding is invalid"
            );
            assert_eq!(pending.len(), 1);
        } else {
            let ack = result.unwrap();
            if end {
                assert_eq!(ack.cursor.as_deref(), Some("control"));
                assert!(ack.permission_refusal.is_none());
            } else {
                assert_eq!(ack.permission_refusal.unwrap().request_id, "r1");
            }
            assert!(pending.is_empty());
        }
        read1.abort();
        read2.abort();
    }

    #[tokio::test]
    async fn offline_commentary_drains_in_order_before_exact_control_ack() {
        ordered_reconnect_with_control(false, false).await;
    }

    #[tokio::test]
    async fn offline_commentary_does_not_authorize_foreign_control_ack() {
        ordered_reconnect_with_control(true, false).await;
    }

    #[tokio::test]
    async fn session_end_waits_for_its_own_receipt_after_offline_comments() {
        ordered_reconnect_with_control(false, true).await;
    }

    #[tokio::test]
    async fn reopened_legacy_pending_control_keeps_original_publication_path() {
        struct Scratch(std::path::PathBuf);
        impl Drop for Scratch {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }
        let root = Scratch(
            std::env::temp_dir().join(format!("swarm-agent-fifo-{}", ulid::Ulid::generate())),
        );
        std::fs::create_dir(&root.0).unwrap();
        let binding = journal::Binding {
            scope: ExecutionScope::AgentGeneration {
                agent_id: "a1".into(),
                generation: 1,
            },
            start_op_id: ulid::Ulid::generate().to_string(),
            start_rev: None,
        };
        let path = binding.path(&root.0).unwrap();
        let first = journal::Journal::open(path.clone(), binding.clone(), true)
            .await
            .unwrap()
            .unwrap();
        let routed = batch(
            "request.opened",
            "older-control",
            json!({"request_id":"r1","turn_id":"t1"}),
        );
        let digest = journal::digest(&batch_params(&routed).unwrap()).unwrap();
        let frame = first.retain_agent_source(routed, digest).await.unwrap();
        drop(first);
        let bytes = std::fs::read(&path).unwrap();
        let reopened = journal::Journal::open(path.clone(), binding, true)
            .await
            .unwrap()
            .unwrap();
        let (native, host) = tokio::io::duplex(16 * 1024);
        let (read, write) = tokio::io::split(native);
        let peer = Peer::from_io(read, write);
        let (_attached, daemon) = watch::channel(Some(peer.client()));
        let mut sink = CommitSink::new(peer.client(), "fixture-credential");
        sink.bind_agent_journal(reopened.clone(), daemon, SecretPolicy::default());
        assert!(
            sink.start_agent_publication_if_empty(Duration::from_secs(2))
                .await
                .is_none()
        );
        assert!(sink.agent_publication.is_none());
        assert_eq!(std::fs::read(path).unwrap(), bytes);
        let retained = reopened.pending().await.unwrap();
        assert_eq!(retained.len(), 1);
        assert_eq!((retained[0].0, retained[0].1), (frame, digest));
        let mut host = BufReader::new(host);
        assert!(
            tokio::time::timeout(
                Duration::from_millis(60),
                host.read_line(&mut String::new())
            )
            .await
            .is_err()
        );
    }
}
