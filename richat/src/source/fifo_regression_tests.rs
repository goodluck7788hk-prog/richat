use {
    super::*,
    richat_shared::transports::{
        RecvItem,
        quic::{ConfigQuicServer, QuicServer},
    },
    std::{
        net::{SocketAddr, UdpSocket},
        pin::Pin,
        sync::atomic::{AtomicUsize, Ordering},
        task::{Context, Poll},
    },
    tokio::sync::{Notify, mpsc},
};

async fn assert_ordered_grpc_delivery(records: usize, fifo: usize) -> anyhow::Result<()> {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let shutdown = CancellationToken::new();
    let _guard = shutdown.clone().drop_guard();
    let expected: Vec<_> = (100..100 + records as u64).collect();
    let upstream = ReplayUpstream {
        batches: Arc::new(Mutex::new(VecDeque::from([expected
            .iter()
            .map(|value| slot(*value, SlotStatus::SlotProcessed))
            .collect()]))),
        requests: Arc::new(Mutex::new(Vec::new())),
        reject_replay: false,
        shutdown: shutdown.clone(),
    };
    let address = TcpListener::bind("127.0.0.1:0")?.local_addr()?;
    let server = GrpcServer::spawn(
        ConfigGrpcServer {
            endpoint: address,
            ..Default::default()
        },
        upstream,
        || {},
        || {},
        VERSION,
        shutdown.clone(),
    )
    .await?;
    let server_task = tokio::spawn(server);
    let mut config = config(format!("http://{address}"), MessageParserEncoding::Prost);
    for source in &mut config.sources {
        if let ConfigChannelSource::Grpc { general, .. } = source {
            general.channel_size = fifo;
        }
    }
    config.config.max_messages = (records + 1).next_power_of_two();
    let (mut messages, threads) = Messages::new(
        MessageParserEncoding::Prost,
        config.config,
        false,
        true,
        false,
        shutdown.clone(),
    )?;
    assert!(threads.is_empty());
    let (mut publisher, replay) = messages.to_sender(1)?;
    let mut subscriptions = Subscriptions::new(config.sources, replay).await?;
    timeout(Duration::from_secs(10), async {
        for expected_slot in expected {
            let (name, message) = subscriptions.next().await.unwrap()?;
            assert_eq!(message.slot(), expected_slot);
            publisher.push(false, name, message)?;
        }
        Ok::<(), anyhow::Error>(())
    })
    .await??;
    drop(subscriptions);
    shutdown.cancel();
    timeout(Duration::from_secs(5), server_task).await???;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn grpc_stream_preserves_order_across_bounded_fifo() {
    assert_ordered_grpc_delivery(2_100, 1).await.unwrap();
    assert_ordered_grpc_delivery(32_768, 16_384).await.unwrap();
}

async fn assert_idle_upstream_closes(reconnect: bool) -> anyhow::Result<()> {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let shutdown = CancellationToken::new();
    let _guard = shutdown.clone().drop_guard();
    let disconnected = Arc::new(tokio::sync::Notify::new());
    let on_disconnect = Arc::clone(&disconnected);
    let upstream = ReplayUpstream {
        batches: Arc::new(Mutex::new(VecDeque::from([vec![slot(
            100,
            SlotStatus::SlotProcessed,
        )]]))),
        requests: Arc::new(Mutex::new(Vec::new())),
        reject_replay: false,
        shutdown: shutdown.clone(),
    };
    let address = TcpListener::bind("127.0.0.1:0")?.local_addr()?;
    let server_task = tokio::spawn(
        GrpcServer::spawn(
            ConfigGrpcServer {
                endpoint: address,
                ..Default::default()
            },
            upstream,
            || {},
            move || on_disconnect.notify_one(),
            VERSION,
            shutdown.clone(),
        )
        .await?,
    );
    let mut config = config(format!("http://{address}"), MessageParserEncoding::Prost);
    if let ConfigChannelSource::Grpc { general, .. } = &mut config.sources[0] {
        if !reconnect {
            general.reconnect = None;
        }
    }
    let (mut messages, _) = Messages::new(
        MessageParserEncoding::Prost,
        config.config,
        false,
        true,
        false,
        shutdown.clone(),
    )?;
    let (_, replay) = messages.to_sender(1)?;
    let mut subscriptions = Subscriptions::new(config.sources, replay).await?;
    let (_, message) = timeout(Duration::from_secs(3), subscriptions.next())
        .await?
        .expect("subscription must stay open")?;
    assert_eq!(message.slot(), 100);

    if reconnect {
        let (removed, added) = subscriptions.prepare_reload(vec![]).await?;
        assert_eq!(removed, ["reconnecting-test"]);
        subscriptions.apply_reload(removed, added);
        assert!(subscriptions.next().await.is_none());
    } else {
        drop(subscriptions);
    }
    // There is no second notification and idle_timeout is unset. The upstream
    // must observe the subscription closing before server shutdown.
    let closed = timeout(Duration::from_secs(2), disconnected.notified()).await;
    shutdown.cancel();
    timeout(Duration::from_secs(3), server_task).await???;
    closed.expect("idle upstream stream survived the loss of its consumer");
    Ok(())
}

#[tokio::test]
async fn dropping_a_source_closes_its_idle_upstream_stream() -> anyhow::Result<()> {
    assert_idle_upstream_closes(false).await
}

#[tokio::test]
async fn removing_a_reconnecting_source_closes_its_idle_upstream_stream() -> anyhow::Result<()> {
    assert_idle_upstream_closes(true).await
}

#[test]
fn legacy_source_evidence_key_preserves_reconnect_config() {
    let config: crate::config::Config = serde_json::from_value(serde_json::json!({
        "source_evidence": true,
        "channel": {
            "sources": [{
                "name": "plugin-grpc",
                "transport": "grpc",
                "source": "richat",
                "endpoint": "http://127.0.0.1:31004",
                "parser": "prost",
                "reconnect": {}
            }]
        }
    }))
    .unwrap();
    assert_eq!(config.channel.dedup_mode(), DedupMode::SingleSource);
    config.channel.ensure_sources_have_reconnect().unwrap();
}

struct QuicIdleStream {
    rx: mpsc::UnboundedReceiver<Result<RecvItem, RecvError>>,
    idle: Arc<Notify>,
    drops: Arc<AtomicUsize>,
}

impl futures::Stream for QuicIdleStream {
    type Item = Result<RecvItem, RecvError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let result = self.rx.poll_recv(cx);
        if result.is_pending() {
            self.idle.notify_one();
        }
        result
    }
}

impl Drop for QuicIdleStream {
    fn drop(&mut self) {
        self.drops.fetch_add(1, Ordering::SeqCst);
    }
}

#[derive(Clone)]
struct QuicIdleUpstream(Arc<Mutex<Option<QuicIdleStream>>>);

impl Subscribe for QuicIdleUpstream {
    fn subscribe(
        &self,
        from_slot: Option<Slot>,
        _filter: Option<RichatFilter>,
    ) -> Result<RecvStream, TransportSubscribeError> {
        if let Some(slot) = from_slot {
            return Err(TransportSubscribeError::SlotEvicted { slot });
        }
        self.0
            .lock()
            .unwrap()
            .take()
            .map(StreamExt::boxed)
            .ok_or(TransportSubscribeError::NotInitialized)
    }
}

#[derive(Clone, Copy)]
enum QuicIdleEnd {
    ClientDrop,
    Shutdown,
    ServerDrop,
}

fn quic_loopback_config(address: SocketAddr) -> ConfigQuicServer {
    serde_json::from_value(serde_json::json!({
        "endpoint": address,
        "tls_config": { "self_signed_alt_names": ["localhost"] },
        // Cleanup must be driven by connection lifetime, not an idle timeout.
        "max_idle_timeout": null
    }))
    .unwrap()
}

fn quic_loopback_client(address: SocketAddr, local_addr: SocketAddr) -> ConfigQuicClient {
    ConfigQuicClient {
        endpoint: address.to_string(),
        local_addr,
        server_name: Some("localhost".into()),
        insecure: true,
        max_idle_timeout: None,
        recv_streams: 1,
        ..Default::default()
    }
}

async fn assert_quic_socket_released(address: SocketAddr) {
    // Quinn briefly keeps the UDP socket during connection draining. Rebinding
    // proves eventual release without relying on runtime teardown to clean up.
    timeout(Duration::from_secs(3), async {
        loop {
            match UdpSocket::bind(address) {
                Ok(socket) => break drop(socket),
                Err(error) if error.kind() == std::io::ErrorKind::AddrInUse => {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                Err(error) => panic!("failed to rebind QUIC socket {address}: {error}"),
            }
        }
    })
    .await
    .expect("QUIC socket survived connection/server cleanup");
}

#[derive(Clone)]
struct QuicReplayPeer {
    requests: mpsc::UnboundedSender<(Option<Slot>, mpsc::UnboundedSender<RecvItem>)>,
}

impl Subscribe for QuicReplayPeer {
    fn subscribe(
        &self,
        from_slot: Option<Slot>,
        _: Option<RichatFilter>,
    ) -> Result<RecvStream, TransportSubscribeError> {
        let (tx, rx) = mpsc::unbounded_channel();
        self.requests.send((from_slot, tx)).unwrap();
        Ok(stream::unfold(rx, |mut rx| async {
            rx.recv().await.map(|message| (Ok(message), rx))
        })
        .boxed())
    }
}

async fn quic_setup(
    recv_streams: u32,
    idle_timeout: Option<Duration>,
    stall_after: Option<u32>,
) -> anyhow::Result<()> {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let shutdown = CancellationToken::new();
    let _guard = shutdown.clone().drop_guard();
    let address = UdpSocket::bind("127.0.0.1:0")?.local_addr()?;
    let (requests, mut attempts) = mpsc::unbounded_channel();
    let server = QuicServer::spawn(
        quic_loopback_config(address),
        QuicReplayPeer { requests },
        || {},
        || {},
        VERSION,
        shutdown.clone(),
    )
    .await?;
    let mut channel = config(String::new(), MessageParserEncoding::Prost);
    let (_, mut general) = SubscriptionConfig::new(channel.sources.pop().unwrap());
    general.reconnect = Some(ConfigChannelSourceReconnect {
        idle_timeout,
        initial_interval: Duration::from_millis(80),
        max_interval: Duration::from_millis(320),
        multiplier: 2.0,
    });
    let source = ConfigChannelSource::Quic {
        general,
        config: ConfigQuicClient {
            recv_streams,
            ..quic_loopback_client(address, "127.0.0.1:0".parse()?)
        },
    };
    let (mut messages, _) = Messages::new(
        MessageParserEncoding::Prost,
        channel.config,
        false,
        false,
        false,
        shutdown.clone(),
    )?;
    let (_, replay) = messages.to_sender(1)?;
    replay.store(101);
    let mut subscriptions = Subscriptions::new(vec![source], replay.clone()).await?;
    let start = tokio::time::Instant::now();
    let peer = async {
        let (first, mut active) = attempts.recv().await.unwrap();
        assert_eq!(first, Some(101));
        let record =
            |i: u32| Arc::new(slot(101 + u64::from(i), SlotStatus::SlotProcessed).encode_to_vec());
        let gap = Duration::from_millis(60);
        let mut sent = 0;
        if let Some(count) = stall_after {
            for i in 0..count {
                sleep(gap).await;
                active.send(record(i)).unwrap();
            }
            // Both transport idle timers are off. Leave the next uni stream
            // unwritten so only the source's setup timeout can trigger a retry.
            if let Some(limit) = idle_timeout {
                timeout(Duration::from_secs(2), active.closed())
                    .await
                    .expect("setup timeout did not release the stalled subscription");
                let (second, retry) = attempts.recv().await.unwrap();
                assert_eq!(second, Some(101));
                assert!(
                    start.elapsed() >= gap * count + limit + Duration::from_millis(80),
                    "skipped idle interval after progress or retry backoff"
                );
                active = retry;
            } else {
                assert!(
                    timeout(Duration::from_millis(250), active.closed())
                        .await
                        .is_err(),
                    "idle timeout must be opt-in"
                );
                sent = count;
            }
        }
        // Each of the first N records makes a different uni stream visible.
        for i in sent..recv_streams {
            if i > sent {
                sleep(gap).await;
            }
            active
                .send(record(i))
                .expect("disconnected during progress");
        }
        active
    };
    let receive = async {
        for i in 0..recv_streams {
            let (_, message) = subscriptions.next().await.unwrap().unwrap();
            assert_eq!(message.slot(), 101 + u64::from(i));
        }
    };
    let ((), active) = timeout(Duration::from_secs(4), async {
        tokio::join!(receive, peer)
    })
    .await?;
    assert!(attempts.try_recv().is_err(), "unexpected retry");
    assert_eq!(replay.load(), Some(101));
    drop(subscriptions);
    timeout(Duration::from_secs(2), active.closed()).await?;
    shutdown.cancel();
    timeout(Duration::from_secs(3), server).await??;
    assert_quic_socket_released(address).await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn quic_first_packet_timeout_releases_and_retries_checkpoint() -> anyhow::Result<()> {
    quic_setup(1, Some(Duration::from_millis(100)), Some(0)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn quic_first_packet_without_idle_timeout_keeps_subscription() -> anyhow::Result<()> {
    quic_setup(1, None, Some(0)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn quic_multistream_progress_refreshes_setup_timeout() -> anyhow::Result<()> {
    quic_setup(3, Some(Duration::from_millis(100)), None).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn quic_multistream_stall_retries_original_checkpoint() -> anyhow::Result<()> {
    quic_setup(3, Some(Duration::from_millis(100)), Some(1)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn quic_multistream_without_idle_timeout_keeps_partial_subscription() -> anyhow::Result<()> {
    quic_setup(3, None, Some(1)).await
}

async fn assert_quic_idle_cleanup(end: QuicIdleEnd, first_data: bool) -> anyhow::Result<()> {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let shutdown = CancellationToken::new();
    let _guard = shutdown.clone().drop_guard();
    let idle = Arc::new(Notify::new());
    let drops = Arc::new(AtomicUsize::new(0));
    let (tx, rx) = mpsc::unbounded_channel();
    let upstream = QuicIdleUpstream(Arc::new(Mutex::new(Some(QuicIdleStream {
        rx,
        idle: Arc::clone(&idle),
        drops: Arc::clone(&drops),
    }))));
    let (on_new, mut opened) = mpsc::unbounded_channel();
    let (on_drop, mut closed) = mpsc::unbounded_channel();
    let address = UdpSocket::bind("127.0.0.1:0")?.local_addr()?;
    let mut server = Some(Box::pin(
        QuicServer::spawn(
            quic_loopback_config(address),
            upstream,
            move || {
                let _ = on_new.send(());
            },
            move || {
                let _ = on_drop.send(());
            },
            VERSION,
            shutdown.clone(),
        )
        .await?,
    ));
    let client_address = UdpSocket::bind("127.0.0.1:0")?.local_addr()?;
    if first_data {
        tx.send(Ok(Arc::new(vec![1, 2, 3])))?;
    }
    let client = timeout(
        Duration::from_secs(3),
        quic_loopback_client(address, client_address).connect(),
    )
    .await??;
    let mut subscribe = Some(Box::pin(client.subscribe(None, None)));
    let mut stream = None;
    if first_data {
        let mut received = timeout(Duration::from_secs(3), subscribe.take().unwrap()).await??;
        assert_eq!(
            timeout(Duration::from_secs(3), received.next())
                .await?
                .unwrap()?,
            [1, 2, 3]
        );
        stream = Some(received);
        timeout(Duration::from_secs(3), idle.notified()).await?;
    } else {
        // QUIC only advertises a uni stream on its first write. The actual
        // client's subscribe future is therefore still waiting for that stream.
        timeout(Duration::from_secs(3), async {
            tokio::select! {
                result = subscribe.as_mut().unwrap() => {
                    panic!("subscription finished before its first data: {result:?}");
                }
                () = idle.notified() => {}
            }
        })
        .await?;
    }
    assert_eq!(
        timeout(Duration::from_secs(3), opened.recv()).await?,
        Some(())
    );
    assert!(!tx.is_closed());
    assert!(closed.try_recv().is_err());

    match end {
        QuicIdleEnd::ClientDrop => {
            drop(subscribe.take());
            drop(stream.take());
        }
        QuicIdleEnd::Shutdown => {
            shutdown.cancel();
            timeout(Duration::from_secs(3), server.take().unwrap()).await??;
            assert!(
                tx.is_closed(),
                "server returned before its subscription was released"
            );
        }
        QuicIdleEnd::ServerDrop => drop(server.take()),
    }

    // Keep tx alive and send nothing else: neither new data nor EOF may rescue
    // a handler stranded in rx.next(). These asserts precede client/server cleanup.
    timeout(Duration::from_secs(2), tx.closed())
        .await
        .expect("idle QUIC subscription survived disconnect/cancellation");
    assert_eq!(
        timeout(Duration::from_secs(2), closed.recv()).await?,
        Some(())
    );
    assert_eq!(drops.load(Ordering::SeqCst), 1);
    drop(subscribe);
    drop(stream);
    if let Some(server) = server {
        shutdown.cancel();
        timeout(Duration::from_secs(3), server).await??;
    }
    // EOF, not just one callback, proves no detached task retains a callback
    // clone; Some(()) here would instead reveal a duplicate callback.
    assert_eq!(timeout(Duration::from_secs(2), closed.recv()).await?, None);
    assert_eq!(timeout(Duration::from_secs(2), opened.recv()).await?, None);
    assert_quic_socket_released(address).await;
    assert_quic_socket_released(client_address).await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn quic_idle_client_drop_before_first_data() -> anyhow::Result<()> {
    assert_quic_idle_cleanup(QuicIdleEnd::ClientDrop, false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn quic_idle_client_drop_after_first_data() -> anyhow::Result<()> {
    assert_quic_idle_cleanup(QuicIdleEnd::ClientDrop, true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn quic_idle_shutdown_before_first_data() -> anyhow::Result<()> {
    assert_quic_idle_cleanup(QuicIdleEnd::Shutdown, false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn quic_idle_shutdown_after_first_data() -> anyhow::Result<()> {
    assert_quic_idle_cleanup(QuicIdleEnd::Shutdown, true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn quic_idle_server_drop_before_first_data() -> anyhow::Result<()> {
    assert_quic_idle_cleanup(QuicIdleEnd::ServerDrop, false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn quic_idle_server_drop_after_first_data() -> anyhow::Result<()> {
    assert_quic_idle_cleanup(QuicIdleEnd::ServerDrop, true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn quic_idle_rejected_subscribe_delivers_error_and_releases_handler() -> anyhow::Result<()> {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let shutdown = CancellationToken::new();
    let _guard = shutdown.clone().drop_guard();
    let (on_new, mut opened) = mpsc::unbounded_channel();
    let (on_drop, mut closed) = mpsc::unbounded_channel();
    let address = UdpSocket::bind("127.0.0.1:0")?.local_addr()?;
    let server = QuicServer::spawn(
        quic_loopback_config(address),
        QuicIdleUpstream(Arc::new(Mutex::new(None))),
        move || {
            let _ = on_new.send(());
        },
        move || {
            let _ = on_drop.send(());
        },
        VERSION,
        shutdown.clone(),
    )
    .await?;
    for replay in [None, Some(5)] {
        let client_address = UdpSocket::bind("127.0.0.1:0")?.local_addr()?;
        let result = timeout(Duration::from_secs(3), async {
            quic_loopback_client(address, client_address)
                .connect()
                .await
                .unwrap()
                .subscribe(replay, None)
                .await
        })
        .await?;
        assert!(matches!(
            (replay, result),
            (
                None,
                Err(richat_client::error::SubscribeError::NotInitialized)
            ) | (
                Some(5),
                Err(richat_client::error::SubscribeError::ReplayUnavailable)
            )
        ));
        assert_eq!(
            timeout(Duration::from_secs(2), opened.recv()).await?,
            Some(())
        );
        assert_eq!(
            timeout(Duration::from_secs(2), closed.recv()).await?,
            Some(())
        );
        assert_quic_socket_released(client_address).await;
    }
    shutdown.cancel();
    timeout(Duration::from_secs(3), server).await??;
    assert_eq!(timeout(Duration::from_secs(2), opened.recv()).await?, None);
    assert_eq!(timeout(Duration::from_secs(2), closed.recv()).await?, None);
    assert_quic_socket_released(address).await;
    Ok(())
}
