use {
    super::*,
    crate::evidence::{Count, Observation, Recorder, Timing},
    agave_geyser_plugin_interface::geyser_plugin_interface::ReplicaAccountInfoV3,
    anyhow::ensure,
    richat_plugin_agave::{
        channel::Sender as PluginSender,
        config::ConfigChannel as PluginChannel,
        protobuf::{ProtobufEncoder, ProtobufMessage},
    },
    solana_account::ReadableAccount,
    std::{
        sync::atomic::{AtomicUsize, Ordering},
        time::Instant,
    },
    tokio::{
        io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
        net::{TcpListener as AsyncTcpListener, TcpStream},
        task::JoinSet,
    },
};

async fn publication_hold(held_index: usize) -> anyhow::Result<()> {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let shutdown = CancellationToken::new();
    let _cancel_on_drop = shutdown.clone().drop_guard();
    let expected: Vec<_> = (100..2200).collect();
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
    let mut tasks = JoinSet::new();
    tasks.spawn(async move {
        server.await?;
        Ok::<(), anyhow::Error>(())
    });
    let recorder = Recorder::new(true);
    let heartbeat = recorder.clone();
    let heartbeat_shutdown = shutdown.clone();
    tasks.spawn(async move {
        heartbeat.heartbeat(heartbeat_shutdown).await;
        Ok(())
    });
    let source: ConfigChannelSource = serde_json::from_str(
        &serde_json::json!({
            "transport": "grpc", "source": "richat", "name": "publication-calibration",
            "parser": "prost", "endpoint": format!("http://{address}"),
            "channel_size": 16384
        })
        .to_string(),
    )?;
    let (mut messages, _) = Messages::new(
        MessageParserEncoding::Prost,
        ConfigChannelInner {
            max_messages: 4096,
            max_bytes: 16 * 1024 * 1024,
            storage: None,
        },
        false,
        true,
        false,
        shutdown.clone(),
    )?;
    let output_head = messages.get_next_index(CommitmentLevel::Processed);
    let output = messages.to_receiver();
    let (mut publisher, replay) = messages.to_sender(1)?;
    let mut subscriptions =
        Subscriptions::new_with_evidence(vec![source], replay, recorder.clone()).await?;
    let mut received = Vec::new();
    let result = timeout(Duration::from_secs(10), async {
        for index in 0..expected.len() {
            let (name, message) = subscriptions.next().await.context("source ended")??;
            received.push(message.slot());
            if index == held_index {
                let trace = subscriptions.streams[0].evidence.as_ref().unwrap().clone();
                let observer_recorder = recorder.clone();
                let (entered_tx, entered_rx) = std::sync::mpsc::sync_channel(1);
                let (released_tx, released_rx) = std::sync::mpsc::sync_channel(1);
                let observer = std::thread::spawn(move || {
                    let observed = (|| {
                        entered_rx.recv_timeout(Duration::from_secs(2))?;
                        let deadline = Instant::now() + Duration::from_secs(2);
                        loop {
                            let observation = trace.observation();
                            if observation.ingress.is_some_and(|snapshot| {
                                snapshot.counts[Count::Enqueued as usize] >= 2048
                            }) {
                                break;
                            }
                            ensure!(Instant::now() < deadline, "ingress did not drain upstream");
                            std::thread::sleep(Duration::from_millis(1));
                        }
                        let mut observations = Vec::new();
                        observer_recorder.sample();
                        for index in 0..3 {
                            std::thread::sleep(Duration::from_millis(if index == 0 {
                                1100
                            } else {
                                30
                            }));
                            observer_recorder.sample();
                            observations.push(trace.observation());
                        }
                        Ok::<Vec<Observation>, anyhow::Error>(observations)
                    })();
                    let _ = released_tx.send(());
                    observed
                });
                let held = subscriptions.publish_with(|| {
                    entered_tx.send(())?;
                    released_rx.recv_timeout(Duration::from_secs(4))?;
                    publisher.push(DedupMode::SingleSource, name, message)
                });
                let observations = observer
                    .join()
                    .map_err(|_| anyhow::anyhow!("observer panicked"))??;
                held?;
                ensure!(
                    crate::evidence::tests::queued_events(&recorder)
                        .iter()
                        .any(|event| { event["reason"] == "publish_stage_stalled" })
                );
                for observation in observations {
                    let expanded = serde_json::to_value(&observation)?;
                    ensure!(expanded["publisher_progress"]["phase"] == "publish");
                    ensure!(expanded["publisher_progress"]["record"] == held_index + 1);
                    ensure!(observation.ingress_operation_available);
                    ensure!(observation.publisher_operation_available);
                    ensure!(observation.ingress_operation.is_none());
                    ensure!(
                        observation
                            .publisher_operation
                            .map(|operation| operation.timing)
                            == (held_index == 1024).then_some(Timing::Publish as usize)
                    );
                    ensure!(observation.ingress.unwrap().counts[Count::Enqueued as usize] == 2048);
                    ensure!(
                        observation.publisher.unwrap().counts[Count::PublishReturns as usize]
                            == 1024
                    );
                    ensure!(observation.source_heartbeat_at_ns > 0);
                    ensure!(
                        observation
                            .sampled_at_ns
                            .saturating_sub(observation.source_heartbeat_at_ns)
                            < 1_500_000_000
                    );
                }
            } else {
                subscriptions
                    .publish_with(|| publisher.push(DedupMode::SingleSource, name, message))?;
            }
        }
        ensure!(received == expected);
        for (offset, expected_slot) in expected.iter().enumerate() {
            let message = output
                .try_recv(CommitmentLevel::Processed, output_head + offset as u64)?
                .context("published output missing")?;
            ensure!(message.slot() == *expected_slot);
        }
        ensure!(
            output
                .try_recv(
                    CommitmentLevel::Processed,
                    output_head + expected.len() as u64
                )?
                .is_none()
        );
        Ok::<(), anyhow::Error>(())
    })
    .await;
    drop(subscriptions);
    shutdown.cancel();
    timeout(Duration::from_secs(5), async {
        while let Some(task) = tasks.join_next().await {
            task??;
        }
        Ok::<(), anyhow::Error>(())
    })
    .await??;
    result??;
    ensure!(recorder.live_sources() == 0);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unsampled_publication_can_stall_with_flat_counters_and_empty_operations() {
    publication_hold(1025).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sampled_publication_remains_visible_with_the_same_unfilled_fifo() {
    publication_hold(1024).await.unwrap();
}

#[derive(Default, Debug)]
pub(super) struct WireProgress {
    initial_stream_window: Mutex<Option<u32>>,
    largest_stream_window: AtomicUsize,
    pub(super) pings: AtomicUsize,
    pub(super) ping_acks: AtomicUsize,
    window_updates: AtomicUsize,
    data_bytes: AtomicUsize,
}

async fn relay_frames(
    mut reader: impl AsyncRead + Unpin,
    mut writer: impl AsyncWrite + Unpin,
    progress: Arc<WireProgress>,
) -> anyhow::Result<()> {
    loop {
        let mut header = [0; 9];
        reader.read_exact(&mut header).await?;
        let length =
            ((header[0] as usize) << 16) | ((header[1] as usize) << 8) | header[2] as usize;
        let mut payload = vec![0; length];
        reader.read_exact(&mut payload).await?;
        match header[3] {
            0 => {
                progress.data_bytes.fetch_add(length, Ordering::Relaxed);
            }
            4 if header[4] & 1 == 0 => {
                ensure!(length % 6 == 0, "invalid SETTINGS length");
                let window = payload
                    .chunks_exact(6)
                    .find(|setting| setting[0..2] == [0, 4])
                    .map(|setting| u32::from_be_bytes(setting[2..6].try_into().unwrap()));
                progress
                    .initial_stream_window
                    .lock()
                    .unwrap()
                    .get_or_insert(window.unwrap_or(65_535));
                if let Some(window) = window {
                    progress
                        .largest_stream_window
                        .fetch_max(window as usize, Ordering::Relaxed);
                }
            }
            6 => {
                ensure!(length == 8, "invalid PING length");
                if header[4] & 1 == 0 {
                    progress.pings.fetch_add(1, Ordering::Relaxed);
                } else {
                    progress.ping_acks.fetch_add(1, Ordering::Relaxed);
                }
            }
            8 => {
                progress.window_updates.fetch_add(1, Ordering::Relaxed);
            }
            _ => {}
        }
        writer.write_all(&header).await?;
        writer.write_all(&payload).await?;
    }
}

pub(super) async fn relay_connection(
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
        ensure!(&preface == b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n");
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

async fn idle_ping_control(retain_client: bool, while_idle: bool) -> anyhow::Result<usize> {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let shutdown = CancellationToken::new();
    let _cancel_on_drop = shutdown.clone().drop_guard();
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
    let listener = AsyncTcpListener::bind("127.0.0.1:0").await?;
    let relay_address = listener.local_addr()?;
    let client_progress = Arc::new(WireProgress::default());
    let server_progress = Arc::new(WireProgress::default());
    let mut tasks = JoinSet::new();
    tasks.spawn(async move {
        server.await?;
        Ok::<(), anyhow::Error>(())
    });
    tasks.spawn(relay_connection(
        listener,
        address,
        client_progress.clone(),
        server_progress.clone(),
        shutdown.clone(),
    ));
    let mut connection = Some(
        ConfigGrpcClient {
            endpoint: format!("http://{relay_address}"),
            http2_adaptive_window: Some(false),
            http2_keep_alive_interval: Some(Duration::from_millis(100)),
            keep_alive_timeout: Some(Duration::from_secs(1)),
            keep_alive_while_idle: while_idle,
            ..Default::default()
        }
        .connect()
        .await?,
    );
    let mut stream = connection
        .as_mut()
        .unwrap()
        .subscribe_richat(GrpcSubscribeRequest {
            replay_from_slot: None,
            filter: None,
        })
        .await?;
    ensure!(
        timeout(Duration::from_secs(2), stream.next())
            .await?
            .context("stream ended")?
            .is_ok()
    );
    if !retain_client {
        drop(connection.take());
    }
    let waiting = timeout(Duration::from_millis(450), stream.next()).await;
    let pings = client_progress.pings.load(Ordering::Relaxed);
    let acks = server_progress.ping_acks.load(Ordering::Relaxed);
    eprintln!(
        "retain_client={retain_client}, while_idle={while_idle}, idle PING={pings}, ACK={acks}"
    );
    shutdown.cancel();
    drop(stream);
    drop(connection);
    timeout(Duration::from_secs(5), async {
        while let Some(task) = tasks.join_next().await {
            task??;
        }
        Ok::<(), anyhow::Error>(())
    })
    .await??;
    ensure!(
        waiting.is_err(),
        "idle stream unexpectedly ended or produced data"
    );
    ensure!(pings == 0 || acks > 0, "no matching PING ACK");
    Ok(pings)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn native_client_drop_suppresses_keepalive_unless_idle_pings_are_enabled() {
    assert_eq!(idle_ping_control(false, false).await.unwrap(), 0);
    assert!(idle_ping_control(true, false).await.unwrap() > 0);
    assert!(idle_ping_control(false, true).await.unwrap() > 0);
}

fn account_bytes(index: usize) -> usize {
    if index == 1 || index % 512 == 0 {
        9 * 1024 * 1024
    } else {
        2048
    }
}

async fn native_idle_bursts(adaptive: bool, while_idle: bool) -> anyhow::Result<()> {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let shutdown = CancellationToken::new();
    let _cancel_on_drop = shutdown.clone().drop_guard();
    let plugin = PluginSender::new(
        PluginChannel {
            max_messages: 65_536,
            max_bytes: 512 * 1024 * 1024,
            ..Default::default()
        },
        Arc::new(richat_metrics::MaybeRecorder::Noop),
    );
    let address = TcpListener::bind("127.0.0.1:0")?.local_addr()?;
    let server = GrpcServer::spawn(
        ConfigGrpcServer {
            endpoint: address,
            max_decoding_message_size: 16 * 1024 * 1024,
            ..Default::default()
        },
        plugin.clone(),
        || {},
        || {},
        VERSION,
        shutdown.clone(),
    )
    .await?;
    let mut tasks = JoinSet::new();
    tasks.spawn(async move {
        server.await?;
        Ok::<(), anyhow::Error>(())
    });
    let listener = AsyncTcpListener::bind("127.0.0.1:0").await?;
    let relay_address = listener.local_addr()?;
    let client_progress = Arc::new(WireProgress::default());
    let server_progress = Arc::new(WireProgress::default());
    tasks.spawn(relay_connection(
        listener,
        address,
        client_progress.clone(),
        server_progress.clone(),
        shutdown.clone(),
    ));
    let source: ConfigChannelSource = serde_json::from_str(
        &serde_json::json!({
            "transport": "grpc", "source": "richat", "name": "idle-burst-calibration",
            "parser": "prost", "endpoint": format!("http://{relay_address}"),
            "channel_size": 16384, "http2_adaptive_window": adaptive,
            "initial_connection_window_size": 64 * 1024 * 1024,
            "initial_stream_window_size": 16 * 1024 * 1024,
            "max_decoding_message_size": "16MiB",
            "http2_keep_alive_interval": "30s", "keep_alive_timeout": "10s",
            "keep_alive_while_idle": while_idle
        })
        .to_string(),
    )?;
    let (mut messages, _) = Messages::new(
        MessageParserEncoding::Prost,
        ConfigChannelInner {
            max_messages: 65_536,
            max_bytes: 512 * 1024 * 1024,
            storage: None,
        },
        false,
        true,
        false,
        shutdown.clone(),
    )?;
    let output_head = messages.get_next_index(CommitmentLevel::Processed);
    let output = messages.to_receiver();
    let (mut publisher, replay) = messages.to_sender(1)?;
    let recorder = Recorder::new(true);
    let mut subscriptions =
        Subscriptions::new_with_evidence(vec![source], replay, recorder.clone()).await?;
    let produced = Arc::new(AtomicUsize::new(0));
    let mut published = 0;
    let started = Instant::now();
    let result = timeout(Duration::from_secs(110), async {
        for burst in 0..3 {
            let producer = plugin.clone();
            let producer_progress = produced.clone();
            tasks.spawn(async move {
                let small = vec![7; 2048];
                let large = vec![9; 9 * 1024 * 1024];
                for index in (burst * 2048 + 1)..=((burst + 1) * 2048) {
                    let payload = if account_bytes(index) > small.len() {
                        &large
                    } else {
                        &small
                    };
                    let account = ReplicaAccountInfoV3 {
                        pubkey: &[1; 32],
                        owner: &[2; 32],
                        lamports: index as u64,
                        executable: false,
                        rent_epoch: 0,
                        data: payload,
                        write_version: index as u64,
                        txn: None,
                    };
                    producer.push(
                        ProtobufMessage::Account {
                            slot: 100,
                            account: &account,
                            bank_id: Some(11),
                        },
                        ProtobufEncoder::Raw,
                    );
                    producer_progress.fetch_add(1, Ordering::Relaxed);
                    if index % 32 == 0 {
                        tokio::task::yield_now().await;
                    }
                }
                Ok(())
            });
            timeout(Duration::from_secs(15), async {
                for expected in (burst * 2048 + 1)..=((burst + 1) * 2048) {
                    let (name, message) = subscriptions.next().await.context("source ended")??;
                    let Message::Account(account) = &message else {
                        anyhow::bail!("unexpected input");
                    };
                    ensure!(account.write_version() == expected as u64);
                    ensure!(account.data().len() == account_bytes(expected));
                    ensure!(message.bank_id() == Some(11));
                    subscriptions.publish_with(|| {
                        publisher.push(DedupMode::SingleSource, name, message)
                    })?;
                    published += 1;
                }
                Ok::<(), anyhow::Error>(())
            })
            .await.context("native ingress stopped within a burst")??;
            if burst < 2 {
                sleep(Duration::from_millis(250)).await;
                let pings_before = client_progress.pings.load(Ordering::Relaxed);
                let acks_before = server_progress.ping_acks.load(Ordering::Relaxed);
                sleep(Duration::from_secs(35)).await;
                let pings_after = client_progress.pings.load(Ordering::Relaxed);
                let acks_after = server_progress.ping_acks.load(Ordering::Relaxed);
                if while_idle {
                    ensure!(pings_after > pings_before, "no client PING during idle control");
                    ensure!(acks_after > acks_before, "no server PING ACK during idle control");
                } else {
                    ensure!(pings_after == pings_before, "client lifetime control unexpectedly sent idle PING");
                }
                eprintln!("adaptive={adaptive}, while_idle={while_idle}, idle={burst}, PING={pings_before}->{pings_after}, ACK={acks_before}->{acks_after}");
            }
        }
        ensure!(*client_progress.initial_stream_window.lock().unwrap() == Some(if adaptive { 65_535 } else { 16 * 1024 * 1024 }));
        ensure!(client_progress.window_updates.load(Ordering::Relaxed) > 0);
        if adaptive {
            ensure!(client_progress.largest_stream_window.load(Ordering::Relaxed) > 65_535, "BDP did not grow the initial window");
        }
        ensure!(produced.load(Ordering::Relaxed) == 6144);
        ensure!(published == 6144);
        for offset in 0..6144 {
            let Some(ParsedMessage::Account(account)) =
                output.try_recv(CommitmentLevel::Processed, output_head + offset as u64)?
            else {
                anyhow::bail!("published account missing at {offset}");
            };
            let index = offset + 1;
            ensure!(account.write_version() == index as u64);
            ensure!(account.data().len() == account_bytes(index));
            let expected_byte = if account_bytes(index) > 2048 { 9 } else { 7 };
            ensure!(account.data().iter().all(|byte| *byte == expected_byte));
        }
        ensure!(output.try_recv(CommitmentLevel::Processed, output_head + 6144)?.is_none());
        Ok::<(), anyhow::Error>(())
    })
    .await;
    eprintln!(
        "adaptive={adaptive}, while_idle={while_idle}, elapsed={:.3}s, produced={}, published={published}, client={client_progress:?}, server={server_progress:?}, result={result:?}",
        started.elapsed().as_secs_f64(),
        produced.load(Ordering::Relaxed)
    );
    shutdown.cancel();
    drop(subscriptions);
    timeout(Duration::from_secs(5), async {
        while let Some(task) = tasks.join_next().await {
            task??;
        }
        Ok::<(), anyhow::Error>(())
    })
    .await??;
    result??;
    timeout(Duration::from_secs(2), async {
        while recorder.live_sources() != 0 {
            sleep(Duration::from_millis(1)).await;
        }
    })
    .await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "two real 30s idle cycles in three transport controls; use an external deadline"]
async fn native_idle_bursts_compare_windows_and_client_lifetime_keepalive() {
    for (adaptive, while_idle) in [(false, false), (true, false), (true, true)] {
        native_idle_bursts(adaptive, while_idle).await.unwrap();
    }
}
