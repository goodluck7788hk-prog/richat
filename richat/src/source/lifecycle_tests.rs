//! Source ownership regressions against real native/Dragon's Mouth transports.
//! No dependency patches, global subscriber, external network or release hooks.
use {
    super::*,
    std::sync::atomic::{AtomicUsize, Ordering},
    tokio::{
        io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
        net::{TcpListener as AsyncTcpListener, TcpStream},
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
    let pending = Arc::new(tokio::sync::Notify::new());
    let receiver = FIFO_SEND_PENDING
        .scope(
            pending.clone(),
            Subscription::subscribe("lifecycle", config, &general, None, None),
        )
        .await
        .unwrap();
    establish_delivery(&mut fixture, &receiver).await;
    // Keep the channel open so disconnecting the last reader cannot rescue
    // a blocked send if SourceReceiver stops aborting the ingress task.
    let held = full_fifo.then(|| receiver.rx.clone());
    if full_fifo {
        let blocked = pending.notified();
        fixture.send(130);
        fixture.send(131);
        timeout(Duration::from_secs(3), blocked)
            .await
            .expect("second FIFO send never returned Pending");
        assert!(receiver.rx.is_full());
    }
    assert!(!fixture.relay.is_finished());
    drop(receiver);
    let closed = fixture.wait_closed().await;
    if let Some(rx) = held {
        assert!(
            rx.is_disconnected(),
            "blocked FIFO sender survived cancellation"
        );
    }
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

// Loopback test peer. Count only PING/ACK to verify keepalive after setup.
#[derive(Default)]
struct WireProgress {
    pings: AtomicUsize,
    ping_acks: AtomicUsize,
}

async fn relay_frames(
    mut reader: impl AsyncRead + Unpin,
    mut writer: impl AsyncWrite + Unpin,
    progress: Arc<WireProgress>,
) -> anyhow::Result<()> {
    loop {
        let mut header = [0; 9];
        reader.read_exact(&mut header).await?;
        let length = u32::from_be_bytes([0, header[0], header[1], header[2]]) as usize;
        if header[3] == 6 {
            anyhow::ensure!(length == 8);
            let count = if header[4] & 1 == 0 {
                &progress.pings
            } else {
                &progress.ping_acks
            };
            count.fetch_add(1, Ordering::Relaxed);
        }
        writer.write_all(&header).await?;
        let mut data = (&mut reader).take(length as u64);
        anyhow::ensure!(tokio::io::copy(&mut data, &mut writer).await? == length as u64);
    }
}
async fn relay_connection(
    listener: AsyncTcpListener,
    upstream: std::net::SocketAddr,
    client_progress: Arc<WireProgress>,
    server_progress: Arc<WireProgress>,
    shutdown: CancellationToken,
) -> anyhow::Result<()> {
    let relay = async {
        let (mut client, _) = listener.accept().await?;
        let mut server = TcpStream::connect(upstream).await?;
        client.set_nodelay(true)?;
        server.set_nodelay(true)?;
        let mut preface = [0; 24];
        client.read_exact(&mut preface).await?;
        anyhow::ensure!(&preface == b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n");
        server.write_all(&preface).await?;
        let (client_read, client_write) = client.into_split();
        let (server_read, server_write) = server.into_split();
        tokio::try_join!(
            relay_frames(client_read, server_write, client_progress),
            relay_frames(server_read, client_write, server_progress)
        )?;
        Ok::<(), anyhow::Error>(())
    };
    tokio::select! {
        biased;
        () = shutdown.cancelled() => Ok(()),
        result = relay => result,
    }
}
