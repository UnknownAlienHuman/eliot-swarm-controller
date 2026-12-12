
#[cfg(test)]
mod retained_agent_split_fixture {
    use super::*;
    use eliot_core::{ExecutionScope, NativeEvent, SecretPolicy};
    use std::time::Duration;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    #[tokio::test]
    async fn local_retain_needs_no_attachment_and_wire_retry_uses_exact_frame() {
        let scope = ExecutionScope::AgentGeneration {
            agent_id: "a1".to_owned(),
            generation: 1,
        };
        let binding = journal::Binding {
            scope: scope.clone(),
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
        let (attached, daemon) = watch::channel(None);
        let source = AgentJournalSource {
            journal: journal.clone(),
            daemon,
            policy: SecretPolicy::default(),
        };
        let (frame, digest, params) = tokio::time::timeout(
            Duration::from_secs(3),
            CommitSink::retain_producer_agent_batch(
                &source,
                SourceBatch {
                    batch_id: ulid::Ulid::generate().to_string(),
                    agent_id: "a1".into(),
                    generation: 1,
                    source: "stream".into(),
                    events: vec![NativeEvent {
                        kind: "message.completed".into(),
                        native_id: "fixture-event".into(),
                        data: json!({"text": "inert commentary", "phase": "commentary"}),
                        ts: None,
                    }],
                    cursor: Some("c1".into()),
                },
            ),
        )
        .await
        .expect("retain cannot require a peer")
        .unwrap();
        assert!(
            journal
                .proves_agent_source(frame, digest, scope.clone(), scope)
                .await
                .unwrap()
        );

        let (p1, h1) = tokio::io::duplex(64 * 1024);
        let (p2, h2) = tokio::io::duplex(64 * 1024);
        let (r1, w1) = tokio::io::split(p1);
        let (r2, w2) = tokio::io::split(p2);
        let mut peer1 = Peer::from_io(r1, w1);
        let mut peer2 = Peer::from_io(r2, w2);
        let client1 = peer1.client();
        let client2 = peer2.client();
        let sink = CommitSink::new(client1.clone(), "fixture-credential");
        let read1 = tokio::spawn(async move { peer1.next_request().await });
        let read2 = tokio::spawn(async move { peer2.next_request().await });
        let publisher = sink.publish_producer_agent_batch(
            &source,
            frame,
            digest,
            params.clone(),
            Instant::now() + Duration::from_secs(4),
        );
        tokio::pin!(publisher);
        assert!(
            tokio::time::timeout(Duration::from_millis(25), &mut publisher)
                .await
                .is_err()
        );
        attached.send_replace(Some(client1.clone()));

        let host = tokio::spawn(async move {
            let mut first = BufReader::new(h1);
            let mut line = String::new();
            first.read_line(&mut line).await.unwrap();
            let a: RpcRequest = serde_json::from_str(&line).unwrap();
            assert_eq!(a.method, "events.put");
            client1.retire(); // The first attempt sent but its ACK was lost.
            attached.send_replace(Some(client2));
            let mut second = BufReader::new(h2);
            line.clear();
            second.read_line(&mut line).await.unwrap();
            let b: RpcRequest = serde_json::from_str(&line).unwrap();
            assert_eq!(b.method, "events.put");
            assert_eq!(a.params, b.params);
            let mut wire = b.params;
            let fields = wire.as_object_mut().unwrap();
            assert_eq!(fields.remove("credential").unwrap(), "fixture-credential");
            assert_eq!(fields.remove("runtime_source_frame").unwrap(), frame);
            assert_eq!(wire, params);
            assert_eq!(journal::digest(&wire).unwrap(), digest);
            let ack = json!({"first_seq":42,"last_seq":42,"cursor":"c1","batch_digest":digest});
            second
                .get_mut()
                .write_all(
                    format!(
                        "{}\n",
                        serde_json::to_string(&RpcResponse::success(b.id, ack)).unwrap()
                    )
                    .as_bytes(),
                )
                .await
                .unwrap();
        });
        let ack = tokio::time::timeout(Duration::from_secs(8), &mut publisher)
            .await
            .expect("bounded retry proof")
            .unwrap();
        host.await.unwrap();
        assert_eq!(journal.pending().await.unwrap().len(), 1);
        journal.ack(frame, digest, &ack).await.unwrap();
        assert!(journal.pending().await.unwrap().is_empty());
        read1.abort();
        read2.abort();
    }
}
