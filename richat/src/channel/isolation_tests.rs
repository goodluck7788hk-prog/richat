use {
    super::*,
    agave_geyser_plugin_interface::geyser_plugin_interface::ReplicaAccountInfoV3,
    futures::task::noop_waker,
    prost::Message as _,
    richat_plugin_agave::{
        channel::Sender as PluginSender,
        config::ConfigChannel as PluginChannel,
        protobuf::{ProtobufEncoder, ProtobufMessage},
    },
    richat_proto::geyser::{SubscribeUpdate, subscribe_update::UpdateOneof},
    richat_shared::transports::grpc::{ConfigGrpcServer, GrpcServer},
    std::net::TcpListener,
    std::sync::mpsc,
};

fn channel(capacity: usize, max_bytes: usize) -> (Messages, Sender) {
    let (mut messages, threads) = Messages::new(
        MessageParserEncoding::Prost,
        ConfigChannelInner {
            max_messages: capacity,
            max_bytes,
            storage: None,
        },
        true,
        true,
        true,
        CancellationToken::new(),
    )
    .unwrap();
    assert!(threads.is_empty());
    let (sender, _) = messages.to_sender(1).unwrap();
    (messages, sender)
}

fn push_account(plugin: &PluginSender, version: u64, data: &[u8]) {
    let account = ReplicaAccountInfoV3 {
        pubkey: &[1; 32],
        lamports: version,
        owner: &[2; 32],
        executable: false,
        rent_epoch: 0,
        data,
        write_version: version,
        txn: None,
    };
    plugin.push(
        ProtobufMessage::Account {
            slot: 100,
            account: &account,
            bank_id: Some(11),
        },
        ProtobufEncoder::Raw,
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn real_plugin_ingestion_survives_a_paused_native_encoder() {
    paused_encoder_with_real_plugin(MessageParserEncoding::Prost, 4 * 1024 * 1024, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn limited_plugin_ingestion_survives_a_paused_native_encoder() {
    paused_encoder_with_real_plugin(MessageParserEncoding::Limited, 4 * 1024 * 1024, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn byte_eviction_does_not_couple_native_encoding_to_real_plugin_ingestion() {
    paused_encoder_with_real_plugin(MessageParserEncoding::Prost, 768 * 1024, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "paced local stress workload; run explicitly under an external deadline"]
async fn paced_plugin_ingestion_survives_a_paused_native_encoder() {
    paused_encoder_with_real_plugin(MessageParserEncoding::Prost, 4 * 1024 * 1024, true).await;
}

async fn paused_encoder_with_real_plugin(
    parser: MessageParserEncoding,
    max_bytes: usize,
    paced: bool,
) {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let plugin = PluginSender::new(
        PluginChannel {
            max_messages: 32,
            max_bytes: 32 * 1024 * 1024,
            ..Default::default()
        },
        Arc::new(richat_metrics::MaybeRecorder::Noop),
    );
    let shutdown = CancellationToken::new();
    let _cancel_on_drop = shutdown.clone().drop_guard();
    let address = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap();
    let server = GrpcServer::spawn(
        ConfigGrpcServer {
            endpoint: address,
            ..Default::default()
        },
        plugin.clone(),
        || {},
        || {},
        crate::version::VERSION,
        shutdown.clone(),
    )
    .await
    .unwrap();
    let server_task = tokio::spawn(server);
    let (mut messages, _) = Messages::new(
        parser,
        ConfigChannelInner {
            max_messages: 4,
            max_bytes,
            storage: None,
        },
        true,
        true,
        true,
        shutdown.clone(),
    )
    .unwrap();
    let head = messages.get_next_index(CommitmentLevel::Processed);
    let (mut sender, replay) = messages.to_sender(1).unwrap();
    let source_config =
        serde_json::from_value::<crate::config::ConfigChannelSource>(serde_json::json!({
            "transport": "grpc",
            "name": "isolation-test",
            "source": "richat",
            "endpoint": format!("http://{address}"),
            "parser": match parser {
                MessageParserEncoding::Prost => "prost",
                MessageParserEncoding::Limited => "limited",
            },
            "channel_size": 1,
            "http2_adaptive_window": false,
            "initial_connection_window_size": 1_048_576,
            "initial_stream_window_size": 1_048_576
        }))
        .unwrap();
    let (ready_tx, ready_rx) = mpsc::channel();
    let (published_tx, published_rx) = mpsc::channel();
    let (result_tx, result_rx) = mpsc::channel();
    let source_shutdown = shutdown.clone();
    let source = std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let result = runtime.block_on(async move {
            let mut subscriptions =
                crate::source::Subscriptions::new(vec![source_config], replay).await?;
            ready_tx.send(())?;
            loop {
                tokio::select! {
                    () = source_shutdown.cancelled() => return Ok::<(), anyhow::Error>(()),
                    message = subscriptions.next() => {
                        let (name, message) = message
                            .ok_or_else(|| anyhow::anyhow!("source finished"))??;
                        let version = match &message {
                            Message::Account(account) => account.write_version(),
                            _ => continue,
                        };
                        sender.push(DedupMode::Disabled, name, message)?;
                        published_tx.send(version)?;
                    }
                }
            }
        });
        result_tx
            .send(result.map_err(|error| format!("{error:?}")))
            .unwrap();
    });
    ready_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    let payload = vec![7; 512 * 1024];
    push_account(&plugin, 1, &payload);
    assert_eq!(
        published_rx.recv_timeout(Duration::from_secs(5)).unwrap(),
        1
    );
    let (entered_tx, entered_rx) = mpsc::channel();
    let (resume_tx, resume_rx) = mpsc::channel();
    let mut native = ReceiverAsync {
        shared: Arc::clone(&messages.shared_processed),
        head,
        finished: false,
        enable_notifications_accounts: true,
        enable_notifications_transactions: true,
        enable_notifications_entries: true,
        before_wait: None,
        before_encode: Some((entered_tx, resume_rx)),
    };
    let native_reader = std::thread::spawn(move || {
        let result = native.recv_ref(&noop_waker());
        (native, result)
    });
    entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    let paced_producer = paced.then(|| {
        let plugin = plugin.clone();
        let payload = payload.clone();
        std::thread::spawn(move || {
            for version in 2..=129 {
                push_account(&plugin, version, &payload);
                std::thread::sleep(Duration::from_millis(20));
            }
        })
    });
    let fast = messages.to_receiver();
    let mut stalled_at = None;
    let mut source_failure = None;
    let mut fast_complete = true;
    for version in 2..=if paced { 129 } else { 256 } {
        if !paced {
            push_account(&plugin, version, &payload);
        }
        match published_rx.recv_timeout(Duration::from_secs(2)) {
            Ok(published) if published == version => {}
            Err(mpsc::RecvTimeoutError::Timeout) => {
                stalled_at = Some(version);
                if !paced {
                    for overflow in version + 1..=version + 128 {
                        push_account(&plugin, overflow, &payload);
                    }
                }
                break;
            }
            observation => {
                source_failure = Some(format!("expected version {version}, got {observation:?}"));
                break;
            }
        }
        let message = fast.try_recv(CommitmentLevel::Processed, head + version - 1);
        if !matches!(message, Ok(Some(ParsedMessage::Account(account))) if account.write_version() == version)
        {
            fast_complete = false;
            break;
        }
    }
    if let Some(producer) = paced_producer {
        producer.join().unwrap();
    }
    resume_tx.send(()).unwrap();
    let (mut native, encoded) = native_reader.join().unwrap();
    let upstream_result = if stalled_at.is_some() {
        result_rx.recv_timeout(Duration::from_secs(5)).ok()
    } else {
        None
    };
    shutdown.cancel();
    source.join().unwrap();
    let source_result = upstream_result.or_else(|| result_rx.try_recv().ok());
    tokio::time::timeout(Duration::from_secs(5), server_task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let encoded = encoded.unwrap().unwrap();
    let update = SubscribeUpdate::decode(encoded.as_slice()).unwrap();
    let Some(UpdateOneof::Account(account)) = update.update_oneof else {
        panic!("expected the originally acquired account");
    };
    assert_eq!(account.bank_id, Some(11));
    let account = account.account.unwrap();
    assert_eq!(account.write_version, 1);
    assert_eq!(account.data, payload);
    assert_eq!(native.recv_ref(&noop_waker()), Err(RecvError::Lagged));
    assert!(
        source_failure.is_none(),
        "source observation failed: {source_failure:?}"
    );
    assert!(
        stalled_at.is_none(),
        "native encoding stalled source at {stalled_at:?}; upstream result after continuing production: {source_result:?}"
    );
    assert_eq!(source_result, Some(Ok(())));
    assert!(
        fast_complete,
        "the healthy reader missed an input account version"
    );
}

fn push_slot(sender: &mut Sender, slot: Slot) {
    sender
        .push(
            DedupMode::Disabled,
            "isolation-test",
            Message::Slot(MessageSlot::Prost {
                slot,
                parent: None,
                status: SlotStatus::SlotCreatedBank,
                dead_error: None,
                bank_id: None,
                created_at: Default::default(),
                size: 32,
            }),
        )
        .unwrap();
}

#[test]
fn paused_native_encoding_does_not_hold_the_ring_slot_or_stop_the_producer() {
    paused_encoding_isolated(4, 4 * 1024 * 1024);
}

#[test]
fn paused_native_encoding_does_not_stop_byte_eviction() {
    paused_encoding_isolated(64, 64);
}

fn paused_encoding_isolated(capacity: usize, max_bytes: usize) {
    let (messages, mut sender) = channel(capacity, max_bytes);
    let head = messages.get_next_index(CommitmentLevel::Processed);
    push_slot(&mut sender, 1);
    let (entered_tx, entered_rx) = mpsc::channel();
    let (resume_tx, resume_rx) = mpsc::channel();
    let mut receiver = ReceiverAsync {
        shared: Arc::clone(&messages.shared_processed),
        head,
        finished: false,
        enable_notifications_accounts: true,
        enable_notifications_transactions: true,
        enable_notifications_entries: true,
        before_wait: None,
        before_encode: Some((entered_tx, resume_rx)),
    };
    let native_reader = std::thread::spawn(move || receiver.recv_ref(&noop_waker()));
    entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    let slot_unlocked = messages.shared_processed.buffer[messages.shared_processed.get_idx(head)]
        .try_lock()
        .is_ok();
    let (finished_tx, finished_rx) = mpsc::channel();
    let producer = std::thread::spawn(move || {
        for slot in 2..=64 {
            push_slot(&mut sender, slot);
        }
        finished_tx.send(()).unwrap();
    });
    let producer_finished = finished_rx.recv_timeout(Duration::from_secs(2)).is_ok();
    resume_tx.send(()).unwrap();
    let encoded = native_reader.join().unwrap().unwrap().unwrap();
    producer.join().unwrap();
    assert!(!encoded.is_empty());
    assert!(
        slot_unlocked,
        "native encoding retained the shared ring-slot mutex"
    );
    assert!(
        producer_finished,
        "native encoding blocked source publication on ring wrap"
    );
}
