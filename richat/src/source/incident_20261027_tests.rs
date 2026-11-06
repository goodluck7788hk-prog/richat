use {
    super::*,
    agave_geyser_plugin_interface::geyser_plugin_interface::SlotStatus as PluginSlotStatus,
    richat_plugin_agave::{
        channel::Sender as PluginSender,
        config::ConfigChannel as PluginChannel,
        protobuf::{ProtobufEncoder, ProtobufMessage},
    },
    richat_shared::transports::SubscribeError as PluginSubscribeError,
    std::sync::atomic::{AtomicUsize, Ordering},
};

fn publish_plugin_slot(plugin: &PluginSender, number: Slot) {
    plugin.push(
        ProtobufMessage::Slot {
            slot: number,
            parent: None,
            status: &PluginSlotStatus::Processed,
            bank_id: None,
        },
        ProtobufEncoder::Raw,
    );
}

async fn rejected_checkpoint(published: &[Slot], finalized: Slot, capacity: usize) {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let shutdown = CancellationToken::new();
    let _cancel_on_drop = shutdown.clone().drop_guard();
    let plugin = PluginSender::new(
        PluginChannel {
            max_messages: capacity,
            max_bytes: 1024 * 1024,
            ..Default::default()
        },
        Arc::new(richat_metrics::MaybeRecorder::Noop),
    );
    for number in published {
        publish_plugin_slot(&plugin, *number);
    }
    let retained = &published[published.len().saturating_sub(capacity)..];
    let checkpoint = finalized + 1;
    assert!(matches!(
        plugin.subscribe(Some(checkpoint), None),
        Err(PluginSubscribeError::SlotNotAvailable { first_available })
            if first_available == retained[0]
    ));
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
        VERSION,
        shutdown.clone(),
    )
    .await
    .unwrap();
    let server_task = tokio::spawn(server);
    let config = config(format!("http://{address}"), MessageParserEncoding::Prost);
    let (mut messages, threads) = Messages::new(
        MessageParserEncoding::Prost,
        config.config.clone(),
        false,
        true,
        false,
        shutdown.clone(),
    )
    .unwrap();
    assert!(threads.is_empty());
    let (mut sender, replay) = messages.to_sender(1).unwrap();
    let finalized_message = Message::parse(
        slot(finalized, SlotStatus::SlotFinalized)
            .encode_to_vec()
            .into(),
        MessageParserEncoding::Prost,
    )
    .unwrap();
    sender
        .push(
            DedupMode::SingleSource,
            "reconnecting-test",
            finalized_message,
        )
        .unwrap();
    assert_eq!(replay.load(), Some(checkpoint));
    let mut subscriptions = Subscriptions::new(config.sources, replay).await.unwrap();
    let result = timeout(Duration::from_secs(5), subscriptions.next()).await;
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
    for number in retained {
        assert!(plugin.subscribe(Some(*number), None).is_ok());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn gap_checkpoint_is_fatal_even_with_history_on_both_sides() {
    rejected_checkpoint(&[100, 102, 103], 100, 64).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn future_checkpoint_is_fatal_without_any_evicted_history() {
    rejected_checkpoint(&[100], 100, 64).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn expired_checkpoint_is_distinct_from_a_gap_or_future_checkpoint() {
    rejected_checkpoint(&(100..=112).collect::<Vec<_>>(), 100, 4).await;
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
    ) -> Result<RecvStream, PluginSubscribeError> {
        let mut requests = self.requests.lock().unwrap();
        requests.push(requested);
        let first = requests.len() == 1;
        drop(requests);
        let stream = self.plugin.subscribe(requested, filter)?;
        if first {
            for number in 104..=120 {
                publish_plugin_slot(&self.plugin, number);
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
    let plugin = PluginSender::new(
        PluginChannel {
            max_messages: 4,
            max_bytes: 1024 * 1024,
            ..Default::default()
        },
        Arc::new(richat_metrics::MaybeRecorder::Noop),
    );
    for number in 100..=103 {
        publish_plugin_slot(&plugin, number);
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
    let mut subscriptions = Subscriptions::new(config.sources, replay).await.unwrap();
    let result = timeout(Duration::from_secs(5), subscriptions.next()).await;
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
    assert_eq!(upstream.lagged.load(Ordering::Relaxed), 1);
    assert_eq!(
        *upstream.requests.lock().unwrap(),
        vec![Some(101), Some(101)]
    );
}

#[test]
fn restarting_without_storage_discards_the_previous_replay_checkpoint() {
    let config = ConfigChannelInner {
        max_messages: 64,
        max_bytes: 1024 * 1024,
        storage: None,
    };
    let shutdown = CancellationToken::new();
    let (mut previous, _) = Messages::new(
        MessageParserEncoding::Prost,
        config.clone(),
        false,
        false,
        false,
        shutdown.clone(),
    )
    .unwrap();
    let (_, previous_replay) = previous.to_sender(1).unwrap();
    previous_replay.store(101);
    let (mut restarted, _) = Messages::new(
        MessageParserEncoding::Prost,
        config,
        false,
        false,
        false,
        shutdown,
    )
    .unwrap();
    let (_, restarted_replay) = restarted.to_sender(1).unwrap();
    assert_eq!(previous_replay.load(), Some(101));
    assert_eq!(restarted_replay.load(), None);
}
