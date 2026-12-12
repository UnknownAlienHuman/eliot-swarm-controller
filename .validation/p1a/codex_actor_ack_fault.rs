
#[cfg(all(test, target_os = "linux"))]
mod detached_agent_actor_fifo_fixture {
    use super::*;
    use crate::native::{NativeLaunch, NativeProcess};
    use eliot_core::ExecutionScope;
    use eliot_plugin::{Peer, RpcRequest, RpcResponse, peer::journal};
    use std::time::Duration;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    struct Scratch(std::path::PathBuf);
    impl Drop for Scratch {
        fn drop(&mut self) { let _ = std::fs::remove_dir_all(&self.0); }
    }

    async fn actor_stop_on_commentary_fifo(malformed: bool) {
        let root = Scratch(std::env::temp_dir().join(format!("swarm-codex-actor-{}", ulid::Ulid::generate())));
        std::fs::create_dir(&root.0).unwrap();
        let scope = ExecutionScope::AgentGeneration{agent_id:"a1".into(), generation:1};
        let binding = journal::Binding {
            scope,
            start_op_id: ulid::Ulid::generate().to_string(),
            start_rev: None,
        };
        let j = journal::Journal::open(binding.path(&root.0).unwrap(), binding, true)
            .await.unwrap().unwrap();
        let (dev, server) = tokio::io::duplex(65536);
        let (read, write) = tokio::io::split(dev);
        let mut peer = Peer::from_io(read, write);
        let host = peer.client();
        let pump = tokio::spawn(async move { peer.next_request().await });
        let (attach, detached) = watch::channel(None);
        // A pipe echoer only: no Codex CLI, model, credential, or native RPC account.
        let mut native = NativeProcess::spawn_backpressured(NativeLaunch {
            program: "/bin/cat".into(),
            args: Vec::new(),
            cwd: root.0.clone(),
            environment: Vec::new(),
        }, SecretPolicy::default()).await.unwrap();
        let frames = native.take_frames().unwrap();
        let stream = native.stream_state();
        let client = native.client();
        let mut processor = EventProcessor::new(client.clone(), host.clone(), EventConfig {
            credential:"synthetic-owner-token".into(),
            agent_id:"a1".into(),
            generation:1,
            secrets:Vec::new(),
            native_scope:"synthetic-native-scope".into(),
            codex_home:None,
            publish_account_quota:false,
            deadline_activity:None,
            runtime_source:Some((j.clone(),detached)),
        });
        // Start from an owned ready/turn projection; this test exercises the
        // native reader, source publication and planned Stop, not fresh start.
        processor.status.ready = true;
        processor.status.thread_id = Some("thread-1".into());
        processor.status.active_turn_id = Some("turn-1".into());
        processor.status.active_command_id = Some(ulid::Ulid::generate().to_string());
        let initial = processor.status.clone();
        let actor = EventActor::spawn(CONTROL_QUEUE, initial, |rx, tx| async move {
            run(frames, stream, processor, rx, tx).await;
        });
        let handle = EventHandle{actor};
        for id in ["comment-1","comment-2"] {
            client.notify("item/completed", Some(json!({
                "completedAtMs":1,
                "threadId":"thread-1",
                "turnId":"turn-1",
                "item":{"type":"agentMessage","id":id,"text":id,"phase":"commentary"}
            })), Instant::now()+Duration::from_secs(2)).await.unwrap();
        }
        tokio::time::timeout(Duration::from_secs(3),async {
            while j.pending().await.unwrap().len() != 2 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }).await.expect("Codex actor must retain two commentary facts without an attached Store");
        assert!(!handle.status().stopped);
        tokio::time::timeout(Duration::from_secs(2),handle.begin_stop()).await.unwrap().unwrap();
        // Match the adapter's normal terminate_session: drop stdin, wait
        // for exact process exit, then await the native output tail.
        assert!(native.transport.close_gracefully(
            Instant::now()+Duration::from_secs(3), true
        ).await.expect("inert child must exit gracefully").success());
        native.await_output_drained(Instant::now()+Duration::from_secs(3))
            .await.expect("inert child's native output tail must drain");

        let (end_seen, seen) = oneshot::channel();
        let (end_release, release) = oneshot::channel();
        let fake = tokio::spawn(async move {
            let mut io = BufReader::new(server);
            let mut last = Some((end_seen,release));
            for (i,kind) in ["message.completed","message.completed","session.ended"].into_iter().enumerate() {
                let mut line = String::new();
                assert_ne!(io.read_line(&mut line).await.unwrap(),0);
                let rpc: RpcRequest = serde_json::from_str(&line).unwrap();
                assert_eq!(rpc.method,"events.put");
                let mut params = rpc.params;
                let object = params.as_object_mut().unwrap();
                object.remove("credential");
                object.remove("runtime_source_frame");
                assert_eq!(params["events"][0]["kind"],kind);
                if i < 2 { assert_eq!(params["events"][0]["data"]["text"],format!("comment-{}",i+1)); }
                let digest = journal::digest(&params).unwrap();
                let seq = i+1;
                if kind == "session.ended" {
                    let (seen,release) = last.take().unwrap();
                    seen.send(()).unwrap();
                    release.await.unwrap();
                }
                let reply = RpcResponse::success(rpc.id,json!({
                    "first_seq":seq,"last_seq":if malformed && i == 0 {seq+1} else {seq},
                    "cursor":params["cursor"],"batch_digest":digest
                }));
                let buf = format!("{}\n",serde_json::to_string(&reply).unwrap());
                io.get_mut().write_all(buf.as_bytes()).await.unwrap();
                if malformed && i == 0 {
                    let (seen,release) = last.take().unwrap();
                    seen.send(()).unwrap();
                    release.await.unwrap();
                    return;
                }
            }
        });
        let stop = handle.end_stop();
        tokio::pin!(stop);
        assert!(tokio::time::timeout(Duration::from_millis(60), &mut stop).await.is_err());
        if malformed {
            tokio::time::timeout(Duration::from_secs(3), async {
                while j.pending().await.unwrap().len() != 3 {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }).await.expect("Stop must retain its own unacknowledged frame");
        }
        attach.send_replace(Some(host));
        tokio::time::timeout(Duration::from_secs(5),seen).await.unwrap_or_else(|_| {
            let state = handle.status();
            panic!("session.ended absent: drained={} stopped={} source_unknown={} batch_unknown={} failure={:?}",
                state.native_drained, state.stopped, state.source_unknown, state.batch_unknown, state.failure);
        }).unwrap();
        if malformed {
            let failed = tokio::time::timeout(Duration::from_secs(5), &mut stop)
                .await.expect("Stop must not hang on an earlier malformed ACK").unwrap_err();
            assert_eq!(failed.code, ErrorCode::Unknown);
            assert!(!handle.status().stopped);
            assert_eq!(j.pending().await.unwrap().len(), 3);
            end_release.send(()).unwrap();
            fake.await.unwrap();
            pump.abort();
            return;
        }
        assert!(tokio::time::timeout(Duration::from_millis(60), &mut stop).await.is_err());
        assert!(!handle.status().stopped);
        end_release.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(5), &mut stop).await.unwrap().unwrap();
        let mut status = handle.actor.watch().clone();
        tokio::time::timeout(Duration::from_secs(2), status.wait_for(|s| s.stopped)).await.unwrap().unwrap();
        assert!(j.pending().await.unwrap().is_empty());
        fake.await.unwrap();
        tokio::time::timeout(Duration::from_secs(2),handle.close()).await.unwrap();
        pump.abort();
    }

    #[tokio::test]
    async fn actor_reads_two_comments_offline_and_stop_waits_for_its_own_receipt() {
        actor_stop_on_commentary_fifo(false).await;
    }

    #[tokio::test]
    async fn actor_stop_is_unknown_after_wrong_ack_for_prior_comment() {
        actor_stop_on_commentary_fifo(true).await;
    }
}
