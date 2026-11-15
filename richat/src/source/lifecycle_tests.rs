//! Source ownership regressions against real native/Dragon's Mouth transports.
//! No dependency patches, global subscriber, external network or release hooks.
use {
    super::{
        incident_20261107::{WireProgress, relay_connection},
        *,
    },
    crate::evidence::Timing,
    std::sync::atomic::Ordering,
    tokio::{
        net::TcpListener as AsyncTcpListener,
        sync::mpsc,
        task::{AbortHandle, JoinSet},
    },
};

#[derive(Clone, Copy)]
enum Protocol {
    Native,
    DragonsMouth,
}

struct ControlledUpstream(Mutex<Option<mpsc::UnboundedReceiver<Arc<Vec<u8>>>>>);

impl Subscribe for ControlledUpstream {
    fn subscribe(
        &self,
        _: Option<Slot>,
        _: Option<RichatFilter>,
    ) -> Result<RecvStream, TransportSubscribeError> {
        let rx = self
            .0
            .lock()
            .unwrap()
            .take()
            .expect("unexpected resubscription");
        Ok(stream::unfold(rx, |mut rx| async {
            rx.recv().await.map(|message| (Ok(message), rx))
        })
        .boxed())
    }
}

struct Fixture {
    source: ConfigChannelSource,
    publish: Option<Box<dyn FnMut(Slot) + Send>>,
    client_wire: Arc<WireProgress>,
    server_wire: Arc<WireProgress>,
    relay: AbortHandle,
    tasks: JoinSet<anyhow::Result<()>>,
    shutdown: CancellationToken,
}

impl Fixture {
    async fn start(protocol: Protocol) -> Self {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let shutdown = CancellationToken::new();
        let address = TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap();
        let mut tasks = JoinSet::new();
        let publish: Box<dyn FnMut(Slot) + Send> = match protocol {
            Protocol::Native => {
                let (tx, rx) = mpsc::unbounded_channel();
                let server = GrpcServer::spawn(
                    ConfigGrpcServer {
                        endpoint: address,
                        ..Default::default()
                    },
                    ControlledUpstream(Mutex::new(Some(rx))),
                    || {},
                    || {},
                    VERSION,
                    shutdown.clone(),
                )
                .await
                .unwrap();
                tasks.spawn(async move { server.await.map_err(anyhow::Error::from) });
                Box::new(move |value| {
                    tx.send(Arc::new(
                        slot(value, SlotStatus::SlotProcessed).encode_to_vec(),
                    ))
                    .unwrap();
                })
            }
            Protocol::DragonsMouth => {
                let (mut messages, threads) = Messages::new(
                    MessageParserEncoding::Prost,
                    ConfigChannelInner {
                        max_messages: 128,
                        max_bytes: 1_048_576,
                        storage: None,
                    },
                    false,
                    true,
                    false,
                    shutdown.clone(),
                )
                .unwrap();
                assert!(threads.is_empty());
                let (mut sender, _) = messages.to_sender(1).unwrap();
                let mut config = ConfigAppsGrpc::default();
                config.server.endpoint = address;
                config.unary.enabled = false;
                config.workers.messages_cached_max = 16;
                let server = FanoutServer::spawn(config, messages, shutdown.clone()).unwrap();
                tasks.spawn(async move { server.await.map_err(anyhow::Error::from) });
                Box::new(move |value| {
                    let message = Message::parse(
                        slot(value, SlotStatus::SlotProcessed)
                            .encode_to_vec()
                            .into(),
                        MessageParserEncoding::Prost,
                    )
                    .unwrap();
                    sender
                        .push(DedupMode::SingleSource, "lifecycle-upstream", message)
                        .unwrap();
                })
            }
        };
        let listener = AsyncTcpListener::bind("127.0.0.1:0").await.unwrap();
        let relay_address = listener.local_addr().unwrap();
        let client_wire = Arc::new(WireProgress::default());
        let server_wire = Arc::new(WireProgress::default());
        let relay = tasks.spawn(relay_connection(
            listener,
            address,
            client_wire.clone(),
            server_wire.clone(),
            shutdown.clone(),
        ));
        let source = serde_json::from_value(serde_json::json!({
            "transport": "grpc",
            "source": match protocol { Protocol::Native => "richat", Protocol::DragonsMouth => "dragons_mouth" },
            "name": "lifecycle", "parser": "prost", "channel_size": 1,
            "endpoint": format!("http://{relay_address}"),
            "http2_adaptive_window": false,
            "http2_keep_alive_interval": "100ms", "keep_alive_timeout": "1s",
            "keep_alive_while_idle": false,
        })).unwrap();
        Self {
            source,
            publish: Some(publish),
            client_wire,
            server_wire,
            relay,
            tasks,
            shutdown,
        }
    }

    fn send(&mut self, value: Slot) {
        self.publish.as_mut().unwrap()(value);
    }

    async fn wait_closed(&self) -> bool {
        timeout(Duration::from_secs(3), async {
            while !self.relay.is_finished() {
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .is_ok()
    }

    async fn stop(mut self) {
        self.shutdown.cancel();
        timeout(Duration::from_secs(5), async {
            while let Some(task) = self.tasks.join_next().await {
                match task.expect("fixture task panicked") {
                    Ok(()) => {}
                    Err(error)
                        if error.downcast_ref::<std::io::Error>().is_some_and(|io| {
                            matches!(
                                io.kind(),
                                std::io::ErrorKind::UnexpectedEof
                                    | std::io::ErrorKind::ConnectionReset
                                    | std::io::ErrorKind::BrokenPipe
                            )
                        }) => {}
                    Err(error) => panic!("fixture failed: {error:#}"),
                }
            }
        })
        .await
        .expect("fixture tasks did not stop");
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        // Unwinding still cancels the fixture and aborts only its owned tasks.
        self.shutdown.cancel();
        self.tasks.abort_all();
    }
}

// Dragon's Mouth installs its filter asynchronously after response headers.
// Establish delivery before taking the idle baseline; do not time the handshake.
async fn establish_delivery(fixture: &mut Fixture, receiver: &SourceReceiver) {
    establish_delivery_with(|value| fixture.send(value), receiver).await;
}

async fn establish_delivery_with(mut send: impl FnMut(Slot), receiver: &SourceReceiver) {
    for value in 100..120 {
        send(value);
        let drained = timeout(Duration::from_millis(100), async {
            loop {
                let (_, message) = receiver.recv().await.unwrap().unwrap();
                assert!((100..=value).contains(&message.slot()));
                if message.slot() == value {
                    break;
                }
            }
        })
        .await;
        if drained.is_ok() {
            // Every sent marker up to the newest one has now been consumed.
            return;
        }
    }
    panic!("source never delivered a fixture record");
}

#[tokio::test]
async fn readiness_drains_delayed_markers_before_idle_baseline() {
    let (tx, rx) = kanal::unbounded_async();
    let receiver = SourceReceiver { rx, task: None };
    let mut sent = Vec::new();
    establish_delivery_with(
        |value| {
            sent.push(value);
            // The first response arrives only after the second marker is sent.
            if value == 101 {
                for delivered in [100, 101] {
                    let message = Message::parse(
                        slot(delivered, SlotStatus::SlotProcessed)
                            .encode_to_vec()
                            .into(),
                        MessageParserEncoding::Prost,
                    )
                    .unwrap();
                    assert!(tx.try_send(Ok(("lifecycle", message))).unwrap());
                }
            }
        },
        &receiver,
    )
    .await;
    assert_eq!(sent, [100, 101]);
    assert!(
        receiver.rx.try_recv().unwrap().is_none(),
        "readiness left a sent marker outstanding"
    );
}

async fn keepalive_after_setup(protocol: Protocol) {
    let mut fixture = Fixture::start(protocol).await;
    let (config, general) = SubscriptionConfig::new(fixture.source.clone());
    let receiver = Subscription::subscribe("lifecycle", config, &general, None, None)
        .await
        .unwrap();
    establish_delivery(&mut fixture, &receiver).await;
    // Count subsequent PING/ACKs, not an incidental handshake-time ping.
    let before_ping = fixture.client_wire.pings.load(Ordering::Relaxed);
    let before_ack = fixture.server_wire.ping_acks.load(Ordering::Relaxed);
    let progressed = timeout(Duration::from_secs(2), async {
        while fixture.client_wire.pings.load(Ordering::Relaxed) < before_ping + 2
            || fixture.server_wire.ping_acks.load(Ordering::Relaxed) < before_ack + 2
        {
            assert!(
                !fixture.relay.is_finished(),
                "connection closed while source was alive"
            );
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .is_ok();
    assert!(
        !fixture.relay.is_finished(),
        "connection closed before source cancellation"
    );
    drop(receiver);
    let closed = fixture.wait_closed().await;
    fixture.stop().await;
    assert!(
        progressed,
        "source dropped its client: no post-setup PING/ACK progress"
    );
    assert!(closed, "source cancellation leaked a connection");
}

async fn cancellation(protocol: Protocol, full_fifo: bool) {
    let mut fixture = Fixture::start(protocol).await;
    let (config, general) = SubscriptionConfig::new(fixture.source.clone());
    let recorder = Recorder::new(true);
    let evidence = recorder.source("lifecycle", 1).unwrap();
    let receiver = Subscription::subscribe_instrumented(
        "lifecycle",
        config,
        &general,
        None,
        None,
        Some(evidence.clone()),
    )
    .await
    .unwrap();
    establish_delivery(&mut fixture, &receiver).await;
    if full_fifo {
        for value in 130..134 {
            fixture.send(value);
        }
        // Observe an actual pending FIFO send using the existing evidence API.
        timeout(Duration::from_secs(3), async {
            while !evidence
                .observation()
                .ingress_operation
                .is_some_and(|op| op.timing == Timing::Enqueue as usize)
            {
                sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("did not establish a full-FIFO wait");
    }
    assert!(!fixture.relay.is_finished());
    drop(receiver);
    let closed = fixture.wait_closed().await;
    fixture.stop().await;
    assert!(
        closed,
        "dropping the receiver left an idle ingress task/connection alive"
    );
}

async fn end_releases_client(protocol: Protocol, eof: bool) {
    let mut fixture = Fixture::start(protocol).await;
    let (config, general) = SubscriptionConfig::new(fixture.source.clone());
    let receiver = Subscription::subscribe(
        "lifecycle",
        config,
        &general,
        (!eof).then_some(Duration::from_millis(200)),
        None,
    )
    .await
    .unwrap();
    establish_delivery(&mut fixture, &receiver).await;
    if eof {
        drop(fixture.publish.take());
    } else {
        assert!(matches!(
            timeout(Duration::from_secs(2), receiver.recv())
                .await
                .unwrap()
                .unwrap(),
            Err(ReceiveError::Idle(_))
        ));
    }
    assert!(
        timeout(Duration::from_secs(2), receiver.recv())
            .await
            .unwrap()
            .is_err()
    );
    // The receiver stays alive; the completed task must release its own client.
    let closed = fixture.wait_closed().await;
    fixture.stop().await;
    assert!(closed, "finished receiver task retained its connection");
    drop(receiver);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn native_source_retains_post_setup_keepalive() {
    keepalive_after_setup(Protocol::Native).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dragons_mouth_source_retains_post_setup_keepalive() {
    keepalive_after_setup(Protocol::DragonsMouth).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn native_idle_source_drop_closes_connection() {
    cancellation(Protocol::Native, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dragons_mouth_idle_source_drop_closes_connection() {
    cancellation(Protocol::DragonsMouth, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn native_full_fifo_source_drop_closes_connection() {
    cancellation(Protocol::Native, true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dragons_mouth_full_fifo_source_drop_closes_connection() {
    cancellation(Protocol::DragonsMouth, true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn completed_source_releases_client_before_receiver_drop() {
    end_releases_client(Protocol::Native, true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn idle_timeout_releases_client_before_receiver_drop() {
    end_releases_client(Protocol::Native, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dragons_mouth_idle_timeout_releases_client_before_receiver_drop() {
    end_releases_client(Protocol::DragonsMouth, false).await;
}
