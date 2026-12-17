//! Producer restart and ring overrun at the daemon checkpoint, over real transports.
use {
    super::*,
    agave_geyser_plugin_interface::geyser_plugin_interface::{
        ReplicaAccountInfoV3, SlotStatus as PluginStatus,
    },
    richat_plugin_agave::{
        channel::Sender as PluginSender,
        config::ConfigChannel as PluginConfig,
        protobuf::{ProtobufEncoder, ProtobufMessage},
    },
    richat_shared::transports::quic::{ConfigQuicServer, QuicServer},
    std::sync::atomic::{AtomicUsize, Ordering},
    tokio::task::JoinSet,
};

#[derive(Clone, Copy, Debug)]
enum Protocol {
    Native,
    Quic,
}

fn plugin(max_messages: usize) -> PluginSender {
    PluginSender::new(
        PluginConfig {
            max_messages,
            max_bytes: 1_048_576,
            ..Default::default()
        },
        Arc::new(richat_metrics::MaybeRecorder::Noop),
    )
}

fn publish_slot(plugin: &PluginSender, number: Slot) {
    plugin.push(
        ProtobufMessage::Slot {
            slot: number,
            parent: None,
            status: &PluginStatus::Processed,
            bank_id: None,
        },
        ProtobufEncoder::Raw,
    );
}

fn publish_account(plugin: &PluginSender, number: Slot, version: u64) {
    let account = ReplicaAccountInfoV3 {
        pubkey: &[1; 32],
        lamports: version,
        owner: &[2; 32],
        executable: false,
        rent_epoch: 0,
        data: &[3; 8],
        write_version: version,
        txn: None,
    };
    plugin.push(
        ProtobufMessage::Account {
            slot: number,
            bank_id: None,
            account: &account,
        },
        ProtobufEncoder::Raw,
    );
}

#[derive(Clone)]
struct BurstingPlugin {
    plugin: PluginSender,
    requests: Arc<Mutex<Vec<Option<Slot>>>>,
    lagged: Arc<AtomicUsize>,
}

impl Subscribe for BurstingPlugin {
    fn subscribe(
        &self,
        requested: Option<Slot>,
        filter: Option<RichatFilter>,
    ) -> Result<RecvStream, TransportSubscribeError> {
        let mut requests = self.requests.lock().unwrap();
        requests.push(requested);
        let first = requests.len() == 1;
        drop(requests);
        let stream = self.plugin.subscribe(requested, filter)?;
        // Overwrite the subscribed cursor before the transport can poll it.
        if first {
            for number in 104..=120 {
                publish_slot(&self.plugin, number);
            }
        }
        let lagged = self.lagged.clone();
        Ok(stream
            .inspect(move |item| {
                if matches!(item, Err(RecvError::Lagged)) {
                    lagged.fetch_add(1, Ordering::Relaxed);
                }
            })
            .boxed())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn actual_plugin_overrun_then_rejected_replay_fails_without_downstream_clients() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let shutdown = CancellationToken::new();
    let _cancel_on_drop = shutdown.clone().drop_guard();
    let plugin = plugin(4);
    for number in 100..=103 {
        publish_slot(&plugin, number);
    }
    let upstream = BurstingPlugin {
        plugin,
        requests: Arc::new(Mutex::new(Vec::new())),
        lagged: Arc::new(AtomicUsize::new(0)),
    };
    let address = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap();
    let server = GrpcServer::spawn(
        ConfigGrpcServer {
            endpoint: address,
            ..Default::default()
        },
        upstream.clone(),
        || {},
        || {},
        VERSION,
        shutdown.clone(),
    )
    .await
    .unwrap();
    let server_task = tokio::spawn(server);
    let config = config(format!("http://{address}"), MessageParserEncoding::Prost);
    let (mut messages, threads) = Messages::new(
        MessageParserEncoding::Prost,
        config.config,
        false,
        false,
        false,
        shutdown.clone(),
    )
    .unwrap();
    assert!(threads.is_empty());
    let (_, replay) = messages.to_sender(1).unwrap();
    replay.store(101);
    let mut subscriptions = Subscriptions::new(config.sources, replay.clone())
        .await
        .unwrap();
    let result = timeout(Duration::from_secs(5), subscriptions.next()).await;
    drop(subscriptions);
    assert_eq!(upstream.lagged.load(Ordering::Relaxed), 1);
    shutdown.cancel();
    timeout(Duration::from_secs(5), server_task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(matches!(
        result.unwrap(),
        Some(Err(ReceiveError::ReplayFailed))
    ));
    assert_eq!(replay.load(), Some(101));
    assert_eq!(
        *upstream.requests.lock().unwrap(),
        vec![Some(101), Some(101)]
    );
}

#[derive(Clone)]
struct RestartablePlugin {
    current: Arc<Mutex<PluginSender>>,
    requests: Arc<Mutex<Vec<Option<Slot>>>>,
}
impl Subscribe for RestartablePlugin {
    fn subscribe(
        &self,
        slot: Option<Slot>,
        filter: Option<RichatFilter>,
    ) -> Result<RecvStream, TransportSubscribeError> {
        self.requests.lock().unwrap().push(slot);
        self.current.lock().unwrap().subscribe(slot, filter)
    }
}

#[derive(Clone, Copy)]
enum Finish {
    Replay,
    Gap,
    Evicted,
    NonmonotonicEviction,
    Cancel,
}

async fn restart_below_checkpoint(protocol: Protocol, channel_size: usize, finish: Finish) {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let shutdown = CancellationToken::new();
    let _guard = shutdown.clone().drop_guard();
    // JoinSet aborts owned servers even if an assertion fails.
    let mut tasks = JoinSet::new();
    let previous = plugin(64);
    publish_slot(&previous, 101);
    publish_account(&previous, 101, 7);
    let upstream = RestartablePlugin {
        current: Arc::new(Mutex::new(previous.clone())),
        requests: Arc::new(Mutex::new(vec![])),
    };
    let address = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap();
    let mut config = config(format!("http://{address}"), MessageParserEncoding::Prost);
    let ConfigChannelSource::Grpc { general, .. } = &mut config.sources[0] else {
        unreachable!()
    };
    general.channel_size = channel_size;
    general.reconnect.as_mut().unwrap().initial_interval = Duration::from_millis(20);
    general.reconnect.as_mut().unwrap().max_interval = Duration::from_millis(40);
    if matches!(protocol, Protocol::Quic) {
        let address = std::net::UdpSocket::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap();
        let server: ConfigQuicServer = serde_json::from_value(serde_json::json!({"endpoint":address.to_string(),"tls_config":{"self_signed_alt_names":["localhost"]}})).unwrap();
        tasks.spawn(
            QuicServer::spawn(
                server,
                upstream.clone(),
                || {},
                || {},
                VERSION,
                shutdown.clone(),
            )
            .await
            .unwrap(),
        );
        config.sources[0] = ConfigChannelSource::Quic {
            general: general.clone(),
            config: ConfigQuicClient {
                endpoint: address.to_string(),
                local_addr: "127.0.0.1:0".parse().unwrap(),
                insecure: true,
                server_name: Some("localhost".to_owned()),
                ..Default::default()
            },
        };
    } else {
        tasks.spawn(
            GrpcServer::spawn(
                ConfigGrpcServer {
                    endpoint: address,
                    ..Default::default()
                },
                upstream.clone(),
                || {},
                || {},
                VERSION,
                shutdown.clone(),
            )
            .await
            .unwrap(),
        );
    }
    let mode = config.dedup_mode();
    assert_eq!(mode, DedupMode::SingleSource);
    let (mut messages, threads) = Messages::new(
        MessageParserEncoding::Prost,
        config.config,
        false,
        false,
        false,
        shutdown.clone(),
    )
    .unwrap();
    assert!(threads.is_empty());
    let head = messages.get_current_tail(CommitmentLevel::Processed) + 1;
    let (mut sender, replay) = messages.to_sender(1).unwrap();
    replay.store(101);
    let mut subscriptions = Subscriptions::new(config.sources, replay.clone())
        .await
        .unwrap();
    for _ in 0..2 {
        let (name, message) = timeout(Duration::from_secs(3), subscriptions.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        sender.push(mode, name, message).unwrap();
    }
    let recovering = plugin(64);
    publish_slot(&recovering, 100);
    *upstream.current.lock().unwrap() = recovering.clone();
    previous.close();
    if matches!(protocol, Protocol::Native) {
        let mut client = ConfigGrpcClient {
            endpoint: format!("http://{address}"),
            ..Default::default()
        }
        .connect()
        .await
        .unwrap();
        let status = client
            .subscribe_richat(GrpcSubscribeRequest {
                replay_from_slot: Some(101),
                filter: None,
            })
            .await
            .err()
            .expect("future request must not silently jump to live");
        assert_eq!(status.code(), Code::Unavailable);
        assert!(!is_grpc_replay_rejected(&status));
    }
    let before_retries = upstream.requests.lock().unwrap().len();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while upstream.requests.lock().unwrap().len() < before_retries + 2 {
        let waiting = timeout(Duration::from_millis(50), subscriptions.next()).await;
        assert!(
            waiting.is_err(),
            "future checkpoint must wait with the source alive ({protocol:?}): {waiting:?}"
        );
        assert!(
            tokio::time::Instant::now() < deadline,
            "source stopped retrying"
        );
    }
    assert_eq!(replay.load(), Some(101));
    let count = upstream.requests.lock().unwrap().len();
    assert!(
        (3..=12).contains(&count),
        "must retry with backoff: {count}"
    );
    assert!(
        upstream
            .requests
            .lock()
            .unwrap()
            .iter()
            .all(|value| *value == Some(101))
    );
    if !matches!(finish, Finish::Replay) {
        match finish {
            Finish::Gap => publish_slot(&recovering, 102),
            Finish::Evicted => {
                // Starting with 100, evict 100 and 101. The late 101 then
                // displaces 99, so this eviction alone cannot erase its new
                // index. Only the retained eviction boundary rejects it.
                let recovering = upstream.current.lock().unwrap();
                for slot in [101, 99].into_iter().chain(102..=164) {
                    publish_slot(&recovering, slot);
                }
                publish_account(&recovering, 101, 9);
                // Check the next complete slot here. The transport below must reject 101.
                assert!(recovering.subscribe(Some(102), None).is_ok());
            }
            Finish::NonmonotonicEviction => {
                publish_slot(&recovering, 101);
                for _ in 0..64 {
                    publish_slot(&recovering, 99);
                }
                publish_slot(&recovering, 100);
            }
            Finish::Cancel => {}
            Finish::Replay => unreachable!(),
        }
        if !matches!(finish, Finish::Cancel) {
            assert!(matches!(
                timeout(Duration::from_secs(3), subscriptions.next())
                    .await
                    .unwrap(),
                Some(Err(ReceiveError::ReplayFailed))
            ));
            assert_eq!(replay.load(), Some(101), "never skip lost history");
        }
        drop(subscriptions);
        let stopped_at = upstream.requests.lock().unwrap().len();
        sleep(Duration::from_millis(100)).await;
        assert_eq!(
            upstream.requests.lock().unwrap().len(),
            stopped_at,
            "abandoned source is still reconnecting"
        );
        shutdown.cancel();
        timeout(Duration::from_secs(3), async {
            while let Some(result) = tasks.join_next().await {
                result.unwrap().unwrap();
            }
        })
        .await
        .unwrap();
        return;
    }
    publish_slot(&recovering, 101);
    publish_account(&recovering, 101, 7); // replay duplicate of the previous process
    publish_account(&recovering, 101, 8); // new update, same pubkey
    publish_slot(&recovering, 102);
    for _ in 0..4 {
        let (name, message) = timeout(Duration::from_secs(3), subscriptions.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        sender.push(mode, name, message).unwrap();
    }
    let receiver = messages.to_receiver();
    let mut cursor = head;
    let mut accounts = vec![];
    while let Some(message) = receiver
        .try_recv(CommitmentLevel::Processed, cursor)
        .unwrap()
    {
        if let Some(UpdateOneof::Account(value)) = encoded(&message).update_oneof {
            let account = value.account.unwrap();
            accounts.push((value.slot, account.write_version, account.lamports));
        }
        cursor += 1;
    }
    assert_eq!(
        accounts,
        vec![(101, 7, 7), (101, 8, 8)],
        "no missing or duplicated account updates"
    );
    assert_eq!(replay.load(), Some(101));
    assert!(
        upstream
            .requests
            .lock()
            .unwrap()
            .iter()
            .all(|value| *value == Some(101))
    );
    drop(subscriptions);
    shutdown.cancel();
    timeout(Duration::from_secs(3), async {
        while let Some(result) = tasks.join_next().await {
            result.unwrap().unwrap();
        }
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn future_replay_native_producer_restart_preserves_checkpoint_and_dedup() {
    restart_below_checkpoint(Protocol::Native, 1, Finish::Replay).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn future_replay_native_zero_fifo_waits_without_deadlock() {
    restart_below_checkpoint(Protocol::Native, 0, Finish::Replay).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn future_replay_quic_uses_compatible_retry_and_preserves_checkpoint() {
    restart_below_checkpoint(Protocol::Quic, 1, Finish::Replay).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn future_replay_that_becomes_a_numeric_gap_is_fatal() {
    restart_below_checkpoint(Protocol::Native, 1, Finish::Gap).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn future_replay_that_is_evicted_before_retry_is_fatal() {
    restart_below_checkpoint(Protocol::Native, 1, Finish::Evicted).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn future_replay_quic_rejects_late_suffix_after_eviction() {
    restart_below_checkpoint(Protocol::Quic, 1, Finish::Evicted).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn future_replay_nonmonotonic_eviction_is_still_fatal() {
    restart_below_checkpoint(Protocol::Native, 1, Finish::NonmonotonicEviction).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn future_replay_waiting_source_is_cancelled_without_background_retry() {
    restart_below_checkpoint(Protocol::Native, 1, Finish::Cancel).await;
}

// Dragon's Mouth acknowledges headers before reading the subscription, unlike
// the native plugin RPC. Exercise its in-stream retry code with a protocol peer.
#[derive(Clone)]
struct TemporaryMouth {
    requests: Arc<Mutex<Vec<Option<Slot>>>>,
}

#[tonic::async_trait]
impl richat_shared::transports::grpc::geyser_gen::geyser_server::Geyser for TemporaryMouth {
    type SubscribeStream = BoxStream<'static, Result<Arc<Vec<u8>>, tonic::Status>>;
    async fn subscribe(
        &self,
        request: tonic::Request<tonic::Streaming<GrpcSubscribeRequest>>,
    ) -> Result<tonic::Response<Self::SubscribeStream>, tonic::Status> {
        let requests = self.requests.clone();
        Ok(tonic::Response::new(
            stream::once(async move {
                let request = request.into_inner().message().await?.unwrap();
                let mut seen = requests.lock().unwrap();
                seen.push(request.replay_from_slot);
                if seen.len() < 3 {
                    Err(tonic::Status::unavailable(
                        "slot 101 is not ready yet; latest available slot: 100",
                    ))
                } else {
                    Ok(Arc::new(
                        slot(101, SlotStatus::SlotProcessed).encode_to_vec(),
                    ))
                }
            })
            .chain(stream::pending())
            .boxed(),
        ))
    }
    async fn get_version(
        &self,
        _: tonic::Request<richat_proto::geyser::GetVersionRequest>,
    ) -> Result<tonic::Response<richat_proto::geyser::GetVersionResponse>, tonic::Status> {
        Ok(tonic::Response::new(
            richat_proto::geyser::GetVersionResponse {
                version: VERSION.create_grpc_version_info().json(),
            },
        ))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn future_replay_dragons_mouth_stream_unavailable_keeps_checkpoint() {
    use richat_shared::transports::grpc::geyser_gen::geyser_server::GeyserServer;
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    for channel_size in [0, 1] {
        let shutdown = CancellationToken::new();
        let _guard = shutdown.clone().drop_guard();
        let mut tasks = JoinSet::new();
        let requests = Arc::new(Mutex::new(vec![]));
        let address = TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap();
        let (incoming, mut builder) = ConfigGrpcServer {
            endpoint: address,
            ..Default::default()
        }
        .create_server_builder()
        .unwrap();
        tasks.spawn(
            builder
                .add_service(GeyserServer::new(TemporaryMouth {
                    requests: requests.clone(),
                }))
                .serve_with_incoming_shutdown(incoming, shutdown.clone().cancelled_owned()),
        );
        let mut config = config(format!("http://{address}"), MessageParserEncoding::Prost);
        let ConfigChannelSource::Grpc {
            general, source, ..
        } = &mut config.sources[0]
        else {
            unreachable!()
        };
        general.channel_size = channel_size;
        *source = ConfigGrpcClientSource::DragonsMouth;
        let (mut messages, _) = Messages::new(
            MessageParserEncoding::Prost,
            config.config,
            false,
            false,
            false,
            shutdown.clone(),
        )
        .unwrap();
        let (_, replay) = messages.to_sender(1).unwrap();
        replay.store(101);
        let mut subscriptions = Subscriptions::new(config.sources, replay.clone())
            .await
            .unwrap();
        let (_, message) = timeout(Duration::from_secs(3), subscriptions.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(matches!(message, Message::Slot(message) if message.slot()==101));
        assert_eq!(*requests.lock().unwrap(), vec![Some(101); 3]);
        assert_eq!(replay.load(), Some(101));
        drop(subscriptions);
        shutdown.cancel();
        timeout(Duration::from_secs(3), async {
            while let Some(result) = tasks.join_next().await {
                result.unwrap().unwrap();
            }
        })
        .await
        .unwrap();
    }
}
