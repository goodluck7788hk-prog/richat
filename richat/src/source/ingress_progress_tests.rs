use {
    super::*,
    agave_geyser_plugin_interface::geyser_plugin_interface::ReplicaAccountInfoV3,
    anyhow::ensure,
    richat_plugin_agave::{
        channel::Sender as PluginSender,
        config::ConfigChannel as PluginChannel,
        protobuf::{ProtobufEncoder, ProtobufMessage},
    },
    solana_account::ReadableAccount,
    std::{
        sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
        thread,
        time::Instant,
    },
    tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener as AsyncTcpListener,
        sync::oneshot,
    },
};

async fn initial_stream_window(adaptive: bool) -> anyhow::Result<u32> {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let listener = AsyncTcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let shutdown = CancellationToken::new();
    let _cancel_on_drop = shutdown.clone().drop_guard();
    let server_shutdown = shutdown.clone();
    let (settings_tx, settings_rx) = oneshot::channel();
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await?;
        let mut preface = [0; 24];
        socket.read_exact(&mut preface).await?;
        ensure!(&preface == b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n");
        socket.write_all(&[0, 0, 0, 4, 0, 0, 0, 0, 0]).await?;
        let mut header = [0; 9];
        socket.read_exact(&mut header).await?;
        ensure!(header[3] == 4 && header[4] == 0);
        let length =
            ((header[0] as usize) << 16) | ((header[1] as usize) << 8) | header[2] as usize;
        ensure!(length <= 256 && length % 6 == 0);
        let mut payload = vec![0; length];
        socket.read_exact(&mut payload).await?;
        let window = payload
            .chunks_exact(6)
            .find(|setting| setting[0..2] == [0, 4])
            .map(|setting| u32::from_be_bytes(setting[2..6].try_into().unwrap()))
            .unwrap_or(65_535);
        socket.write_all(&[0, 0, 0, 4, 1, 0, 0, 0, 0]).await?;
        let _ = settings_tx.send(window);
        server_shutdown.cancelled().await;
        Ok::<(), anyhow::Error>(())
    });
    let connection = timeout(
        Duration::from_secs(3),
        ConfigGrpcClient {
            endpoint: format!("http://{address}"),
            http2_adaptive_window: Some(adaptive),
            initial_stream_window_size: Some(16 * 1024 * 1024),
            initial_connection_window_size: Some(64 * 1024 * 1024),
            ..Default::default()
        }
        .connect(),
    )
    .await;
    let settings = timeout(Duration::from_secs(3), settings_rx).await;
    shutdown.cancel();
    server.abort();
    let _ = server.await;
    connection.context("client handshake timed out")??;
    Ok(settings.context("no SETTINGS observed")??)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn adaptive_window_overrides_the_configured_initial_stream_window_on_the_wire() {
    assert_eq!(initial_stream_window(true).await.unwrap(), 65_535);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fixed_window_preserves_the_configured_initial_stream_window_on_the_wire() {
    assert_eq!(
        initial_stream_window(false).await.unwrap(),
        16 * 1024 * 1024
    );
}

#[derive(Default)]
struct Progress {
    produced: AtomicUsize,
    plugin_polled: AtomicUsize,
    lagged: AtomicUsize,
    fifo_peak: AtomicUsize,
    published: AtomicUsize,
    max_plugin_poll_ns: AtomicU64,
    max_push_ns: AtomicU64,
    max_heartbeat_gap_ns: AtomicU64,
}

struct StopOnDrop(Arc<AtomicBool>);

impl Drop for StopOnDrop {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

#[derive(Clone)]
struct ObservedPlugin {
    plugin: PluginSender,
    progress: Arc<Progress>,
}

impl Subscribe for ObservedPlugin {
    fn subscribe(
        &self,
        from_slot: Option<Slot>,
        filter: Option<RichatFilter>,
    ) -> Result<RecvStream, TransportSubscribeError> {
        Ok(ObservedStream {
            inner: self.plugin.subscribe(from_slot, filter)?,
            progress: self.progress.clone(),
        }
        .boxed())
    }
}

struct ObservedStream {
    inner: RecvStream,
    progress: Arc<Progress>,
}

impl Stream for ObservedStream {
    type Item = Result<Arc<Vec<u8>>, RecvError>;

    fn poll_next(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let current = self.get_mut();
        let started = Instant::now();
        let result = current.inner.as_mut().poll_next(context);
        current
            .progress
            .max_plugin_poll_ns
            .fetch_max(started.elapsed().as_nanos() as u64, Ordering::Relaxed);
        match &result {
            Poll::Ready(Some(Ok(_))) => {
                current
                    .progress
                    .plugin_polled
                    .fetch_add(1, Ordering::Relaxed);
            }
            Poll::Ready(Some(Err(RecvError::Lagged))) => {
                current.progress.lagged.fetch_add(1, Ordering::Relaxed);
            }
            _ => {}
        }
        result
    }
}

#[derive(Clone, Copy, Debug)]
struct Scenario {
    workers: usize,
    producers: usize,
    fifo: usize,
    adaptive: bool,
    count: usize,
    small_bytes: usize,
    large_every: usize,
    fill_fifo: bool,
}

fn payload_size(scenario: Scenario, index: usize) -> usize {
    if scenario.large_every != 0 && index % scenario.large_every == 0 {
        9 * 1024 * 1024
    } else {
        scenario.small_bytes
    }
}

fn run_scenario(scenario: Scenario) -> anyhow::Result<()> {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let shutdown = CancellationToken::new();
    let _cancel_on_drop = shutdown.clone().drop_guard();
    let stop = Arc::new(AtomicBool::new(false));
    let _stop_on_drop = StopOnDrop(stop.clone());
    let progress = Arc::new(Progress::default());
    let plugin = PluginSender::new(
        PluginChannel {
            max_messages: 131_072,
            max_bytes: 512 * 1024 * 1024,
            ..Default::default()
        },
        Arc::new(richat_metrics::MaybeRecorder::Noop),
    );
    let address = TcpListener::bind("127.0.0.1:0")?.local_addr()?;
    let plugin_runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?;
    let plugin_task = plugin_runtime.block_on(async {
        let server = GrpcServer::spawn(
            ConfigGrpcServer {
                endpoint: address,
                ..Default::default()
            },
            ObservedPlugin {
                plugin: plugin.clone(),
                progress: progress.clone(),
            },
            || {},
            || {},
            VERSION,
            shutdown.clone(),
        )
        .await?;
        Ok::<_, anyhow::Error>(tokio::spawn(server))
    })?;
    let source_runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(scenario.workers)
        .enable_all()
        .build()?;
    let (mut messages, threads) = Messages::new(
        MessageParserEncoding::Prost,
        ConfigChannelInner {
            max_messages: 131_072,
            max_bytes: 512 * 1024 * 1024,
            storage: None,
        },
        false,
        true,
        false,
        shutdown.clone(),
    )?;
    ensure!(threads.is_empty());
    let (mut publisher, _) = messages.to_sender(1)?;
    let output_head = messages.get_next_index(CommitmentLevel::Processed);
    let output = messages.to_receiver();
    let mut expected_versions = Vec::with_capacity(scenario.count);
    let mut producer = None;
    let mut sampler = None;
    let started = Instant::now();
    let result = source_runtime.block_on(async {
        let source_json = serde_json::json!({
            "transport": "grpc", "source": "richat", "name": "ingress-progress",
            "parser": "prost", "endpoint": format!("http://{address}"),
            "channel_size": scenario.fifo,
            "http2_adaptive_window": scenario.adaptive,
            "initial_connection_window_size": 64 * 1024 * 1024,
            "initial_stream_window_size": 16 * 1024 * 1024,
            "max_decoding_message_size": "16MiB"
        }).to_string();
        let source: ConfigChannelSource = serde_json::from_str(&source_json)?;
        let (subscription, general) = SubscriptionConfig::new(source);
        let receiver = Subscription::subscribe("ingress-progress", subscription, &general, None, None).await?;
        let sampler_receiver = receiver.rx.clone();
        let sampler_stop = stop.clone();
        let sampler_progress = progress.clone();
        sampler = Some(thread::spawn(move || {
            while !sampler_stop.load(Ordering::Relaxed) {
                sampler_progress.fifo_peak.fetch_max(sampler_receiver.len(), Ordering::Relaxed);
                thread::sleep(Duration::from_millis(1));
            }
        }));
        let heartbeat_shutdown = shutdown.clone();
        let heartbeat_progress = progress.clone();
        tokio::spawn(async move {
            let mut previous = Instant::now();
            loop {
                tokio::select! {
                    () = heartbeat_shutdown.cancelled() => break,
                    () = sleep(Duration::from_millis(2)) => {
                        heartbeat_progress.max_heartbeat_gap_ns.fetch_max(previous.elapsed().as_nanos() as u64, Ordering::Relaxed);
                        previous = Instant::now();
                    }
                }
            }
        });
        let producer_stop = stop.clone();
        let producer_progress = progress.clone();
        producer = Some(thread::spawn(move || {
            let small = vec![7; scenario.small_bytes];
            let large = if scenario.large_every != 0 { vec![9; 9 * 1024 * 1024] } else { vec![] };
            thread::scope(|scope| {
                for writer in 0..scenario.producers {
                    let plugin = &plugin;
                    let progress = &producer_progress;
                    let stop = &producer_stop;
                    let small = &small;
                    let large = &large;
                    scope.spawn(move || {
                        for index in ((writer + 1)..=scenario.count).step_by(scenario.producers) {
                            if stop.load(Ordering::Relaxed) { break; }
                            let payload = if scenario.large_every != 0 && index % scenario.large_every == 0 { large.as_slice() } else { small.as_slice() };
                            let account = ReplicaAccountInfoV3 {
                                pubkey: &[1; 32], owner: &[2; 32], lamports: index as u64,
                                executable: false, rent_epoch: 0, data: payload,
                                write_version: index as u64, txn: None,
                            };
                            plugin.push(ProtobufMessage::Account { slot: 100, account: &account, bank_id: Some(11) }, ProtobufEncoder::Raw);
                            progress.produced.fetch_add(1, Ordering::Relaxed);
                        }
                    });
                }
            });
        }));
        timeout(Duration::from_secs(35), async {
            if scenario.fill_fifo {
                while receiver.rx.len() != scenario.fifo {
                    sleep(Duration::from_millis(1)).await;
                }
                let before = progress.plugin_polled.load(Ordering::Relaxed);
                sleep(Duration::from_millis(100)).await;
                let buffered = progress.plugin_polled.load(Ordering::Relaxed);
                sleep(Duration::from_millis(100)).await;
                let plateau = progress.plugin_polled.load(Ordering::Relaxed);
                eprintln!("calibration: full FIFO={}, plugin polls {} -> {} -> {}, produced={}", receiver.rx.len(), before, buffered, plateau, progress.produced.load(Ordering::Relaxed));
                ensure!(receiver.rx.len() == scenario.fifo);
                ensure!(buffered == plateau, "HTTP/2 send side did not reach its backpressure plateau");
                ensure!(progress.produced.load(Ordering::Relaxed) > plateau, "no unpolled input remained during calibration");
            }
            let mut seen = vec![false; scenario.count + 1];
            for ordinal in 1..=scenario.count {
                let (name, message) = receiver.recv().await.context("source FIFO closed")??;
                let Message::Account(account) = &message else { anyhow::bail!("unexpected input"); };
                let index = account.write_version() as usize;
                ensure!(index > 0 && index <= scenario.count && !seen[index]);
                seen[index] = true;
                if scenario.producers == 1 { ensure!(index == ordinal); }
                ensure!(account.data().len() == payload_size(scenario, index));
                let expected = if scenario.large_every != 0 && index % scenario.large_every == 0 { 9 } else { 7 };
                ensure!(account.data().first() == Some(&expected) && account.data().last() == Some(&expected));
                let push_started = Instant::now();
                publisher.push(DedupMode::SingleSource, name, message)?;
                progress.max_push_ns.fetch_max(push_started.elapsed().as_nanos() as u64, Ordering::Relaxed);
                expected_versions.push(index as u64);
                progress.published.store(ordinal, Ordering::Relaxed);
            }
            Ok::<(), anyhow::Error>(())
        }).await.context("ingress stopped making progress")?
    });
    let ingress_elapsed = started.elapsed();
    stop.store(true, Ordering::Relaxed);
    shutdown.cancel();
    if let Some(producer) = producer {
        producer
            .join()
            .map_err(|_| anyhow::anyhow!("producer panicked"))?;
    }
    if let Some(sampler) = sampler {
        sampler
            .join()
            .map_err(|_| anyhow::anyhow!("sampler panicked"))?;
    }
    source_runtime.shutdown_timeout(Duration::from_secs(2));
    let server_result =
        plugin_runtime.block_on(async { timeout(Duration::from_secs(5), plugin_task).await });
    eprintln!(
        "{scenario:?}: elapsed={:.3}s, produced={}, plugin_polled={}, published={}, fifo_peak={}, lagged={}, max_poll={:.3}ms, max_push={:.3}ms, heartbeat_gap={:.3}ms, result={result:?}",
        ingress_elapsed.as_secs_f64(),
        progress.produced.load(Ordering::Relaxed),
        progress.plugin_polled.load(Ordering::Relaxed),
        progress.published.load(Ordering::Relaxed),
        progress.fifo_peak.load(Ordering::Relaxed),
        progress.lagged.load(Ordering::Relaxed),
        progress.max_plugin_poll_ns.load(Ordering::Relaxed) as f64 / 1e6,
        progress.max_push_ns.load(Ordering::Relaxed) as f64 / 1e6,
        progress.max_heartbeat_gap_ns.load(Ordering::Relaxed) as f64 / 1e6
    );
    result?;
    server_result???;
    ensure!(progress.produced.load(Ordering::Relaxed) == scenario.count);
    ensure!(progress.plugin_polled.load(Ordering::Relaxed) == scenario.count);
    ensure!(progress.lagged.load(Ordering::Relaxed) == 0);
    for (offset, expected) in expected_versions.iter().enumerate() {
        let Some(ParsedMessage::Account(account)) =
            output.try_recv(CommitmentLevel::Processed, output_head + offset as u64)?
        else {
            anyhow::bail!("publisher output missing at {offset}");
        };
        ensure!(account.write_version() == *expected);
    }
    ensure!(
        output
            .try_recv(
                CommitmentLevel::Processed,
                output_head + scenario.count as u64
            )?
            .is_none()
    );
    plugin_runtime.shutdown_timeout(Duration::from_secs(2));
    Ok(())
}

#[test]
#[ignore = "stage-counted local pressure matrix; run under an external deadline"]
fn small_record_bursts_preserve_ingress_under_window_and_worker_controls() {
    for workers in [1, 4] {
        for adaptive in [false, true] {
            run_scenario(Scenario {
                workers,
                producers: 1,
                fifo: 16_384,
                adaptive,
                count: 49_152,
                small_bytes: 128,
                large_every: 0,
                fill_fifo: false,
            })
            .unwrap();
        }
    }
    run_scenario(Scenario {
        workers: 1,
        producers: 1,
        fifo: 1,
        adaptive: true,
        count: 49_152,
        small_bytes: 128,
        large_every: 0,
        fill_fifo: false,
    })
    .unwrap();
}

#[test]
#[ignore = "large-message ingress pressure; run under an external deadline"]
fn messages_larger_than_initial_window_preserve_ingress_without_forced_consumer_pause() {
    for workers in [1, 4] {
        for adaptive in [false, true] {
            run_scenario(Scenario {
                workers,
                producers: 1,
                fifo: 16_384,
                adaptive,
                count: 4_096,
                small_bytes: 128,
                large_every: 512,
                fill_fifo: false,
            })
            .unwrap();
        }
    }
}

#[test]
#[ignore = "intentional FIFO-fill calibration, not historical trigger reproduction"]
fn full_fifo_applies_upstream_backpressure_then_recovers_all_input() {
    run_scenario(Scenario {
        workers: 1,
        producers: 1,
        fifo: 16_384,
        adaptive: false,
        count: 32_768,
        small_bytes: 8_192,
        large_every: 0,
        fill_fifo: true,
    })
    .unwrap();
}

#[test]
#[ignore = "concurrent callback ingress pressure; run under an external deadline"]
fn concurrent_callbacks_preserve_ingress_without_retention_pressure() {
    for workers in [1, 4] {
        run_scenario(Scenario {
            workers,
            producers: 24,
            fifo: 16_384,
            adaptive: true,
            count: 49_152,
            small_bytes: 128,
            large_every: 0,
            fill_fifo: false,
        })
        .unwrap();
    }
}
