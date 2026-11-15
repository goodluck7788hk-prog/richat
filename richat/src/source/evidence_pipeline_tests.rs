use {
    super::*,
    crate::evidence::{Count, Recorder, Timing},
};

async fn run_fixture(enabled: bool, hold_publisher: bool) -> anyhow::Result<Vec<u64>> {
    run_sized_fixture(enabled, hold_publisher, 2100, 1).await
}

async fn run_sized_fixture(
    enabled: bool,
    hold_publisher: bool,
    records: usize,
    fifo: usize,
) -> anyhow::Result<Vec<u64>> {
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
        config.config.clone(),
        false,
        true,
        false,
        shutdown.clone(),
    )?;
    assert!(threads.is_empty());
    let (mut publisher, replay) = messages.to_sender(1)?;
    let recorder = Recorder::new(enabled);
    let mut subscriptions =
        Subscriptions::new_with_evidence(config.sources, replay, recorder.clone()).await?;
    let mut received = Vec::new();
    timeout(Duration::from_secs(10), async {
        for (index, _) in expected.iter().enumerate() {
            let (source_name, message) = subscriptions.next().await.unwrap().unwrap();
            let value = message.slot();
            if hold_publisher && index == 1024 {
                let trace = subscriptions.streams[0].evidence.as_ref().unwrap().clone();
                let (observed_tx, observed_rx) = std::sync::mpsc::sync_channel(1);
                let observer =
                    std::thread::spawn(move || {
                        let deadline = std::time::Instant::now() + Duration::from_secs(3);
                        loop {
                            let observation = trace.observation();
                            if observation.publisher_operation.is_some_and(|operation| {
                                operation.timing == Timing::Publish as usize
                            }) && observation.ingress_operation.is_some_and(|operation| {
                                operation.timing == Timing::Enqueue as usize
                            }) {
                                observed_tx.send(observation).unwrap();
                                break;
                            }
                            if std::time::Instant::now() >= deadline {
                                break;
                            }
                            std::thread::sleep(Duration::from_millis(1));
                        }
                    });
                subscriptions
                    .publish_with(|| {
                        let observation = observed_rx.recv_timeout(Duration::from_secs(4));
                        observer.join().unwrap();
                        let observation = observation
                            .expect("publisher hold did not expose the actual pending handoff");
                        assert_eq!(
                            observation.publisher.unwrap().counts[Count::PublishReturns as usize],
                            1024
                        );
                        received.push(value);
                        publisher.push(false, source_name, message)
                    })
                    .unwrap();
            } else {
                subscriptions
                    .publish_with(|| {
                        received.push(value);
                        publisher.push(false, source_name, message)
                    })
                    .unwrap();
            }
        }
    })
    .await?;
    if enabled {
        let trace = subscriptions.streams[0].evidence.as_ref().unwrap();
        let observation = trace.observation();
        assert_eq!(
            observation.publisher.unwrap().counts[Count::PublishReturns as usize],
            records as u64 / 1024 * 1024
        );
        assert!(
            observation.ingress.unwrap().counts[Count::Enqueued as usize]
                >= records as u64 / 1024 * 1024
        );
        recorder.sample();
        assert!(!trace.history().is_empty());
    } else {
        assert_eq!(recorder.live_sources(), 0);
    }
    drop(subscriptions);
    shutdown.cancel();
    timeout(Duration::from_secs(5), server_task).await???;
    timeout(Duration::from_secs(2), async {
        while recorder.live_sources() != 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await?;
    recorder.sample();
    assert_eq!(recorder.live_sources(), 0);
    assert_eq!(received, expected);
    Ok(received)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn actual_grpc_input_is_identical_with_evidence_enabled_and_disabled() {
    assert_eq!(
        run_fixture(false, false).await.unwrap(),
        run_fixture(true, false).await.unwrap()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_minute_evidence_preserves_a_real_stream_larger_than_the_fifo() {
    let disabled = run_sized_fixture(false, false, 32768, 16384).await.unwrap();
    let enabled = run_sized_fixture(true, false, 32768, 16384).await.unwrap();
    assert_eq!(disabled, enabled);
    assert_eq!(enabled.len(), 32768);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_grpc_fifo_backpressure_is_distinguished_from_held_publication() {
    run_fixture(true, true).await.unwrap();
}

#[test]
fn publisher_hold_remains_visible_to_an_independent_sampler() {
    let recorder = Recorder::new(true);
    let trace = recorder.source("held-publisher", 1).unwrap();
    let mut probe = trace.publisher();
    let started = probe.start(Timing::Publish);
    probe.count(Count::Dequeued, 1);
    probe.count(Count::PublishAttempts, 1);
    let other = recorder.clone();
    std::thread::spawn(move || other.sample()).join().unwrap();
    let sampled = trace.history();
    assert_eq!(
        sampled[0].publisher_operation.unwrap().timing,
        Timing::Publish as usize
    );
    assert!(sampled[0].publisher.is_none());
    probe.finish(Timing::Publish, started);
}

#[test]
fn replay_evidence_retains_only_known_numeric_bounds_not_raw_status_text() {
    let status =
        tonic::Status::invalid_argument("first available slot: 12345 token=must-not-appear");
    let summary = replay_status_evidence(&status);
    assert_eq!(summary.first_available_slot, Some(12345));
    let encoded = serde_json::to_string(&summary).unwrap();
    assert!(!encoded.contains("must-not-appear"));
    assert!(!encoded.contains("token="));
    assert_eq!(
        replay_status_evidence(&tonic::Status::internal("from_slot is not supported")).kind,
        "replay_unsupported"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dropping_idle_subscription_closes_upstream_with_or_without_evidence() {
    for (enabled, reconnect) in [(false, false), (false, true), (true, false), (true, true)] {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let shutdown = CancellationToken::new();
        let _guard = shutdown.clone().drop_guard();
        let upstream = ReplayUpstream {
            batches: Arc::new(Mutex::new(VecDeque::from([vec![slot(
                100,
                SlotStatus::SlotProcessed,
            )]]))),
            requests: Arc::new(Mutex::new(Vec::new())),
            reject_replay: false,
            shutdown: shutdown.clone(),
        };
        let active = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let opened = active.clone();
        let closed = active.clone();
        let address = TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap();
        let server = GrpcServer::spawn(
            ConfigGrpcServer {
                endpoint: address,
                ..Default::default()
            },
            upstream,
            move || {
                opened.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            },
            move || {
                closed.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
            },
            VERSION,
            shutdown.clone(),
        )
        .await
        .unwrap();
        let task = tokio::spawn(server);
        let mut config = config(format!("http://{address}"), MessageParserEncoding::Prost);
        if !reconnect {
            for source in &mut config.sources {
                if let ConfigChannelSource::Grpc { general, .. } = source {
                    general.reconnect = None;
                }
            }
        }
        let (mut messages, _) = Messages::new(
            MessageParserEncoding::Prost,
            config.config,
            false,
            true,
            false,
            shutdown.clone(),
        )
        .unwrap();
        let (_publisher, replay) = messages.to_sender(1).unwrap();
        let recorder = Recorder::new(enabled);
        let mut subscriptions =
            Subscriptions::new_with_evidence(config.sources, replay, recorder.clone())
                .await
                .unwrap();
        timeout(Duration::from_secs(2), subscriptions.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(active.load(std::sync::atomic::Ordering::SeqCst), 1);
        drop(subscriptions);
        assert_eq!(
            recorder.live_sources(),
            0,
            "removed subscription retained its diagnostic registration"
        );
        let closed_on_drop = timeout(Duration::from_secs(2), async {
            while active.load(std::sync::atomic::Ordering::SeqCst) != 0 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .is_ok();
        shutdown.cancel();
        timeout(Duration::from_secs(5), task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(
            closed_on_drop,
            "idle source task leaked: evidence={enabled}, reconnect={reconnect}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "finite local debug timing control, not a release performance certification"]
async fn debug_evidence_enabled_disabled_timing_controls() {
    let mut disabled = Vec::new();
    let mut enabled = Vec::new();
    for round in 0..3 {
        let order = if round % 2 == 0 {
            [false, true]
        } else {
            [true, false]
        };
        for active in order {
            let started = std::time::Instant::now();
            let received = run_fixture(active, false).await.unwrap();
            assert_eq!(received.len(), 2100);
            let elapsed = started.elapsed().as_secs_f64();
            if active {
                enabled.push(elapsed);
            } else {
                disabled.push(elapsed);
            }
        }
    }
    disabled.sort_by(f64::total_cmp);
    enabled.sort_by(f64::total_cmp);
    eprintln!(
        "debug control 2100 real gRPC business frames/run: disabled={disabled:?}s enabled={enabled:?}s median_ratio={} (not Linux release throughput or P99)",
        enabled[1] / disabled[1]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn direct_subscribe_refusal_records_generation_and_available_bound_without_reconnect() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let shutdown = CancellationToken::new();
    let _guard = shutdown.clone().drop_guard();
    let upstream = ReplayUpstream {
        batches: Arc::new(Mutex::new(VecDeque::new())),
        requests: Arc::new(Mutex::new(Vec::new())),
        reject_replay: true,
        shutdown: shutdown.clone(),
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
        upstream,
        || {},
        || {},
        VERSION,
        shutdown.clone(),
    )
    .await
    .unwrap();
    let task = tokio::spawn(server);
    let mut config = config(format!("http://{address}"), MessageParserEncoding::Prost);
    let (connection, mut general) = SubscriptionConfig::new(config.sources.pop().unwrap());
    general.reconnect = None;
    let recorder = Recorder::new(true);
    let trace = recorder.source("direct-reject", 1).unwrap();
    let result = Subscription::subscribe_instrumented(
        "direct-reject",
        connection,
        &general,
        None,
        Some(42),
        Some(trace),
    )
    .await;
    assert!(matches!(result, Err(SubscribeError::SubscribeGrpc(_))));
    let events = crate::evidence::tests::queued_events(&recorder);
    assert_eq!(events.len(), 1);
    assert_eq!(events[0]["reason"], "subscribe_replay_rejected");
    assert_eq!(events[0]["requested_slot"], 42);
    assert_eq!(events[0]["rejection"]["first_available_slot"], 101);
    assert!(events[0]["event_generation"].as_u64().unwrap() > 0);
    shutdown.cancel();
    timeout(Duration::from_secs(5), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

#[test]
fn quic_replay_refusal_preserves_the_numeric_bound_in_evidence() {
    let error = SubscribeError::Subscribe(
        richat_client::error::SubscribeError::ReplayFromSlotNotAvailable(123),
    );
    let evidence = subscribe_error_evidence(&error);
    assert_eq!(evidence.first_available_slot, Some(123));
    assert_eq!(evidence.kind, "slot_not_available");
    assert_eq!(evidence.grpc_code, None);
}
