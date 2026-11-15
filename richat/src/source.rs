use {
    crate::{
        channel::GlobalReplayFromSlot,
        config::{
            ConfigChannelSource, ConfigChannelSourceGeneral, ConfigChannelSourceReconnect,
            ConfigGrpcClientSource,
        },
        evidence::{Count, Phase, Recorder, Rejection, Source, Timing, WeakSource, Writer},
    },
    anyhow::Context as _,
    futures::{
        future::try_join_all,
        stream::{BoxStream, Stream, StreamExt, try_unfold},
    },
    maplit::hashmap,
    richat_client::{
        grpc::{ConfigGrpcClient, GrpcClientBuilderError},
        quic::{ConfigQuicClient, QuicConnectError},
    },
    richat_filter::message::{Message, MessageParseError},
    richat_proto::{
        geyser::{
            CommitmentLevel as CommitmentLevelProto, SubscribeRequest,
            SubscribeRequestFilterAccounts, SubscribeRequestFilterBlockFooter,
            SubscribeRequestFilterBlocksMeta, SubscribeRequestFilterEntry,
            SubscribeRequestFilterSlots, SubscribeRequestFilterTransactions,
        },
        richat::{GrpcSubscribeRequest, RichatFilter},
    },
    solana_clock::Slot,
    std::{
        collections::{HashMap, HashSet},
        fmt,
        pin::Pin,
        sync::{LazyLock, Mutex},
        task::{Context, Poll},
    },
    thiserror::Error,
    tokio::time::{Duration, sleep},
    tonic::Code,
    tracing::{error, info, warn},
};

#[derive(Debug, Error)]
enum ConnectError {
    #[error(transparent)]
    Quic(QuicConnectError),
    #[error(transparent)]
    Grpc(GrpcClientBuilderError),
}

#[derive(Debug, Error)]
enum SubscribeError {
    #[error(transparent)]
    Connect(#[from] ConnectError),
    #[error(transparent)]
    Subscribe(#[from] richat_client::error::SubscribeError),
    #[error(transparent)]
    SubscribeGrpc(#[from] tonic::Status),
}

#[derive(Debug, Error)]
pub enum ReceiveError {
    #[error(transparent)]
    Receive(#[from] richat_client::error::ReceiveError),
    #[error(transparent)]
    Parse(#[from] MessageParseError),
    #[error("replay from the requested slot is not available from any source")]
    ReplayFailed,
    #[error("source sent nothing for {0:?}")]
    Idle(Duration),
}

#[derive(Debug, Clone)]
enum SubscriptionConfig {
    Quic {
        config: ConfigQuicClient,
    },
    Grpc {
        source: ConfigGrpcClientSource,
        config: ConfigGrpcClient,
    },
}

impl SubscriptionConfig {
    fn new(config: ConfigChannelSource) -> (Self, ConfigChannelSourceGeneral) {
        match config {
            ConfigChannelSource::Quic { general, config } => (Self::Quic { config }, general),
            ConfigChannelSource::Grpc {
                general,
                source,
                config,
            } => (Self::Grpc { source, config }, general),
        }
    }
}

impl SubscribeError {
    /// Returns `true` when the upstream rejected the replay slot because it
    /// is too old. Covers Quic, Richat-native gRPC, and Dragons Mouth error
    /// paths at subscribe time.
    fn is_replay_slot_not_available(&self) -> bool {
        match self {
            Self::Subscribe(richat_client::error::SubscribeError::ReplayFromSlotNotAvailable(
                _,
            )) => true,
            Self::SubscribeGrpc(status) => is_grpc_replay_rejected(status),
            _ => false,
        }
    }
}

/// Check whether a gRPC status indicates that the requested replay slot is
/// not available.
fn is_grpc_replay_rejected(status: &tonic::Status) -> bool {
    match status.code() {
        // richat plugin: first available slot: {first_available}
        // richat grpc: failed to get replay position for slot {replay_from_slot}
        Code::InvalidArgument => {
            let msg = status.message();
            msg.contains("first available slot")
                || msg.contains("failed to get replay position for slot")
        }
        // dragons mouth (richat-native / older yellowstone-grpc):
        //   Internal "broadcast from {from_slot} is not available, last available: {first_available}"
        // dragons mouth (yellowstone-grpc v14, replay_stored_slots == 0):
        //   Internal "from_slot is not supported"
        Code::Internal => {
            let msg = status.message();
            msg.contains("is not available, last available")
                || msg.contains("from_slot is not supported")
        }
        // dragons mouth (yellowstone-grpc v14, requested slot older than the replay buffer):
        //   OutOfRange "broadcast from {from_slot} is not available, last available: {slot}"
        Code::OutOfRange => {
            let msg = status.message();
            msg.contains("is not available, last available")
        }
        // laserstream
        Code::DataLoss => true,
        _ => false,
    }
}

fn replay_status_evidence(status: &tonic::Status) -> Rejection {
    let message = status.message();
    let first_available_slot = ["first available slot:", "last available:"]
        .iter()
        .find_map(|prefix| {
            message.split_once(prefix).and_then(|(_, suffix)| {
                suffix
                    .trim_start()
                    .split(|character: char| !character.is_ascii_digit())
                    .next()?
                    .parse()
                    .ok()
            })
        });
    Rejection {
        kind: if message.contains("from_slot is not supported") {
            "replay_unsupported"
        } else if message.contains("not initialized") {
            "not_initialized"
        } else if is_grpc_replay_rejected(status) {
            "slot_not_available"
        } else {
            "other_status"
        },
        grpc_code: Some(status.code() as i32),
        first_available_slot,
    }
}

fn subscribe_error_evidence(error: &SubscribeError) -> Rejection {
    match error {
        SubscribeError::SubscribeGrpc(status) => replay_status_evidence(status),
        SubscribeError::Subscribe(
            richat_client::error::SubscribeError::ReplayFromSlotNotAvailable(first),
        ) => Rejection {
            kind: "slot_not_available",
            grpc_code: None,
            first_available_slot: Some(*first),
        },
        _ => Rejection {
            kind: "connect_or_subscribe_error",
            grpc_code: None,
            first_available_slot: None,
        },
    }
}

#[derive(Debug)]
struct Backoff {
    current_interval: Duration,
    initial_interval: Duration,
    max_interval: Duration,
    multiplier: f64,
}

impl Backoff {
    const fn new(config: ConfigChannelSourceReconnect) -> Self {
        Self {
            current_interval: config.initial_interval,
            initial_interval: config.initial_interval,
            max_interval: config.max_interval,
            multiplier: config.multiplier,
        }
    }

    async fn sleep(&mut self) {
        sleep(self.current_interval).await;
        self.current_interval = self
            .current_interval
            .mul_f64(self.multiplier)
            .min(self.max_interval);
    }

    const fn reset(&mut self) {
        self.current_interval = self.initial_interval;
    }
}

type SubscriptionMessage = Result<(&'static str, Message), ReceiveError>;

struct SourceReceiver {
    rx: kanal::AsyncReceiver<SubscriptionMessage>,
    task: Option<tokio::task::JoinHandle<()>>,
}

impl SourceReceiver {
    #[inline]
    fn recv(&self) -> kanal::ReceiveFuture<'_, SubscriptionMessage> {
        self.rx.recv()
    }
}

impl Drop for SourceReceiver {
    fn drop(&mut self) {
        // Closing the FIFO alone cannot wake a task waiting on a silent upstream.
        if let Some(task) = &self.task {
            task.abort();
        }
    }
}

pub type PreparedReloadResult = anyhow::Result<(Vec<&'static str>, Vec<Subscription>)>;

pub struct Subscription {
    name: &'static str,
    config: ConfigChannelSource,
    stream: BoxStream<'static, SubscriptionMessage>,
    evidence: Option<Source>,
    publisher_probe: Option<Writer>,
}

impl fmt::Debug for Subscription {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Subscription")
            .field("name", &self.name)
            .finish()
    }
}

impl Subscription {
    async fn new(
        source_config: ConfigChannelSource,
        global_replay_from_slot: GlobalReplayFromSlot,
        recorder: Recorder,
    ) -> anyhow::Result<Self> {
        let (subscription_config, mut config) = SubscriptionConfig::new(source_config.clone());
        let name = Self::get_static_name(&config.name);
        let evidence = recorder.source(name, config.channel_size);
        let publisher_probe = evidence.as_ref().map(Source::publisher);
        let connection_evidence = evidence.clone();

        let stream = if let Some(reconnect) = config.reconnect.take() {
            let idle_timeout = reconnect.idle_timeout;
            Self::reconnecting_stream(
                name,
                Backoff::new(reconnect),
                global_replay_from_slot,
                move |requested| {
                    let subscription_config = subscription_config.clone();
                    let config = config.clone();
                    let evidence = connection_evidence.clone();
                    async move {
                        Self::subscribe_instrumented(
                            name,
                            subscription_config,
                            &config,
                            idle_timeout,
                            requested,
                            evidence,
                        )
                        .await
                    }
                },
            )
        } else {
            let rx = Self::subscribe_instrumented(
                name,
                subscription_config,
                &config,
                None,
                global_replay_from_slot.load(),
                evidence.clone(),
            )
            .await?;
            futures::stream::unfold(
                rx,
                |rx| async move { rx.recv().await.ok().map(|msg| (msg, rx)) },
            )
            .boxed()
        };

        Ok(Self {
            name,
            config: source_config,
            stream,
            evidence,
            publisher_probe,
        })
    }

    fn reconnecting_stream<Subscribe, SubscribeFuture>(
        name: &'static str,
        backoff: Backoff,
        replay: GlobalReplayFromSlot,
        subscribe: Subscribe,
    ) -> BoxStream<'static, SubscriptionMessage>
    where
        Subscribe: Fn(Option<Slot>) -> SubscribeFuture + Send + 'static,
        SubscribeFuture: Future<Output = Result<SourceReceiver, SubscribeError>> + Send,
    {
        struct State<Subscribe> {
            backoff: Backoff,
            replay: GlobalReplayFromSlot,
            subscribe: Subscribe,
            stream: Option<(SourceReceiver, Option<Slot>)>,
        }

        try_unfold(
            State {
                backoff,
                replay,
                subscribe,
                stream: None,
            },
            move |mut state| async move {
                loop {
                    if let Some((stream, requested)) = state.stream.as_mut() {
                        match stream.recv().await {
                            Ok(Ok((name, message))) => {
                                state.backoff.reset();
                                return Ok(Some(((name, message), state)));
                            }
                            Ok(Err(ReceiveError::ReplayFailed)) => {
                                if state.replay.report_replay_failed_at(name, *requested) {
                                    return Err(ReceiveError::ReplayFailed);
                                }
                                error!(name, "failed to replay, waiting for other sources");
                            }
                            Ok(Err(error)) => {
                                error!(name, ?error, "failed to receive")
                            }
                            Err(_) => {
                                error!(name, "stream is finished")
                            }
                        }
                        state.stream = None;
                        state.backoff.sleep().await;
                    } else {
                        let requested = state.replay.load();
                        match (state.subscribe)(requested).await {
                            Ok(stream) => {
                                state.stream = Some((stream, requested));
                            }
                            Err(error) => {
                                if error.is_replay_slot_not_available() {
                                    if state.replay.report_replay_failed_at(name, requested) {
                                        return Err(ReceiveError::ReplayFailed);
                                    }
                                    error!(name, "failed to replay at subscribe time, waiting for other sources");
                                } else {
                                    error!(name, ?error, "failed to connect");
                                }
                                state.backoff.sleep().await;
                            }
                        }
                    }
                }
            },
        )
        .boxed()
    }

    fn get_static_name(name: &str) -> &'static str {
        static NAMES: LazyLock<Mutex<HashSet<&'static str>>> =
            LazyLock::new(|| Mutex::new(HashSet::new()));
        let mut set = NAMES.lock().expect("poisoned");
        if let Some(&name) = set.get(name) {
            name
        } else {
            let name: &'static str = name.to_owned().leak();
            set.insert(name);
            name
        }
    }

    #[cfg(test)]
    async fn subscribe(
        name: &'static str,
        config: SubscriptionConfig,
        general: &ConfigChannelSourceGeneral,
        idle_timeout: Option<Duration>,
        replay_from_slot: Option<Slot>,
    ) -> Result<SourceReceiver, SubscribeError> {
        Self::subscribe_instrumented(name, config, general, idle_timeout, replay_from_slot, None)
            .await
    }

    async fn subscribe_instrumented(
        name: &'static str,
        config: SubscriptionConfig,
        general: &ConfigChannelSourceGeneral,
        idle_timeout: Option<Duration>,
        replay_from_slot: Option<Slot>,
        evidence: Option<Source>,
    ) -> Result<SourceReceiver, SubscribeError> {
        let (tx, rx) = kanal::bounded_async(general.channel_size);
        let mut probe = evidence
            .as_ref()
            .map(|evidence| evidence.ingress(replay_from_slot));
        let mut grpc_connection = None;

        let stream_result: Result<_, SubscribeError> = async {
            let stream = match config {
                SubscriptionConfig::Quic { config } => {
                    let connection = config.connect().await.map_err(ConnectError::Quic)?;
                    let filter = Self::create_richat_filter(general.disable_accounts);
                    match connection.subscribe(replay_from_slot, filter).await {
                        Ok(stream) => {
                            info!(name, version = stream.get_version(), "connected");
                            stream.boxed()
                        }
                        Err(richat_client::error::SubscribeError::ReplayFromSlotNotAvailable(
                            first,
                        )) => {
                            if let Some(probe) = probe.as_mut() {
                                probe.flush();
                            }
                            if let Some(evidence) = evidence.as_ref() {
                                evidence.emit_ingress(
                                    "subscribe_replay_rejected",
                                    replay_from_slot,
                                    Some(Rejection {
                                        kind: "slot_not_available",
                                        grpc_code: None,
                                        first_available_slot: Some(first),
                                    }),
                                    probe.as_ref(),
                                );
                            }
                            let _ = tx.send(Err(ReceiveError::ReplayFailed)).await;
                            return Ok(None);
                        }
                        Err(error) => return Err(error.into()),
                    }
                }
                SubscriptionConfig::Grpc { source, config } => {
                    let mut connection = config.connect().await.map_err(ConnectError::Grpc)?;
                    let stream = match source {
                        ConfigGrpcClientSource::DragonsMouth => {
                            let version = connection
                                .get_version()
                                .await
                                .map_err(|error| ConnectError::Grpc(error.into()))?;
                            info!(name, version = version.version, "connected");
                            connection
                                .subscribe_dragons_mouth_once(Self::create_dragons_mouth_filter(
                                    general.disable_accounts,
                                    general.block_footer,
                                    general.entry_update_parent,
                                    replay_from_slot,
                                ))
                                .await?
                                .boxed()
                        }
                        ConfigGrpcClientSource::Richat => connection
                            .subscribe_richat(GrpcSubscribeRequest {
                                replay_from_slot,
                                filter: Self::create_richat_filter(general.disable_accounts),
                            })
                            .await?
                            .boxed(),
                    };
                    grpc_connection = Some(connection);
                    stream
                }
            };
            Ok(Some(stream))
        }
        .await;
        let mut stream = match stream_result {
            Ok(Some(stream)) => stream,
            Ok(None) => return Ok(SourceReceiver { rx, task: None }),
            Err(error) => {
                if let Some(probe) = probe.as_mut() {
                    probe.flush();
                }
                if let Some(evidence) = evidence.as_ref() {
                    evidence.emit_ingress(
                        if error.is_replay_slot_not_available() {
                            "subscribe_replay_rejected"
                        } else {
                            "subscribe_failed"
                        },
                        replay_from_slot,
                        Some(subscribe_error_evidence(&error)),
                        probe.as_ref(),
                    );
                }
                return Err(error);
            }
        };
        info!(name, "subscribed");

        let parser = general.parser;
        let evidence = evidence.as_ref().map(Source::downgrade);
        let task = tokio::spawn(async move {
            // The response stream alone does not keep configured idle H2 PINGs
            // active. One client per source, released on task exit or abortion.
            let _connection = grpc_connection;
            loop {
                let sampled = probe.as_ref().is_some_and(Writer::sample_due);
                if let Some(probe) = probe.as_ref() {
                    probe.mark(Phase::Receive);
                }
                let receiving = probe
                    .as_mut()
                    .filter(|_| sampled)
                    .map(|probe| probe.start(Timing::Receive));
                let next = match idle_timeout {
                    Some(idle_timeout) => {
                        match tokio::time::timeout(idle_timeout, stream.next()).await {
                            Ok(next) => next,
                            Err(_) => {
                                if let Some(probe) = probe.as_mut() {
                                    probe.flush();
                                }
                                if let Some(evidence) =
                                    evidence.as_ref().and_then(WeakSource::upgrade)
                                {
                                    evidence.emit_ingress(
                                        "receive_idle",
                                        replay_from_slot,
                                        None,
                                        probe.as_ref(),
                                    );
                                }
                                let _ = tx.send(Err(ReceiveError::Idle(idle_timeout))).await;
                                break;
                            }
                        }
                    }
                    None => stream.next().await,
                };
                if let (Some(probe), Some(started)) = (probe.as_mut(), receiving) {
                    probe.finish(Timing::Receive, started);
                }
                let message = match next {
                    Some(Ok(data)) => {
                        if let Some(probe) = probe.as_mut() {
                            probe.count(Count::Frames, 1);
                            probe.count(Count::Bytes, data.len() as u64);
                            probe.mark(Phase::Parse);
                        }
                        let parsing = probe
                            .as_mut()
                            .filter(|_| sampled)
                            .map(|probe| probe.start(Timing::Parse));
                        let parsed = Message::parse(data.into(), parser);
                        if let (Some(probe), Some(started)) = (probe.as_mut(), parsing) {
                            probe.finish(Timing::Parse, started);
                        }
                        match parsed {
                            Ok(message) => {
                                if let Some(probe) = probe.as_mut() {
                                    probe.count(Count::Parsed, 1);
                                }
                                Ok((name, message))
                            }
                            Err(MessageParseError::InvalidUpdateMessage("Ping")) => {
                                if let Some(probe) = probe.as_mut() {
                                    probe.count(Count::Control, 1);
                                    probe.flush_batch();
                                }
                                continue;
                            }
                            Err(error) => {
                                if let Some(probe) = probe.as_mut() {
                                    probe.count(Count::ParseErrors, 1);
                                    probe.flush();
                                }
                                if let Some(evidence) =
                                    evidence.as_ref().and_then(WeakSource::upgrade)
                                {
                                    evidence.emit_ingress(
                                        "parse_failed",
                                        replay_from_slot,
                                        None,
                                        probe.as_ref(),
                                    );
                                }
                                Err(error.into())
                            }
                        }
                    }
                    Some(Err(error)) => {
                        if let Some(probe) = probe.as_mut() {
                            probe.flush();
                        }
                        if let Some(evidence) = evidence.as_ref().and_then(WeakSource::upgrade) {
                            let reason = match &error {
                                richat_client::error::ReceiveError::Lagged => "upstream_lagged",
                                richat_client::error::ReceiveError::Status(status)
                                    if status.code() == Code::OutOfRange
                                        && status.message() == "lagged" =>
                                {
                                    "upstream_lagged"
                                }
                                richat_client::error::ReceiveError::Status(status)
                                    if is_grpc_replay_rejected(status) =>
                                {
                                    "stream_replay_rejected"
                                }
                                _ => "upstream_receive_error",
                            };
                            let rejection = match &error {
                                richat_client::error::ReceiveError::Status(status) => {
                                    Some(replay_status_evidence(status))
                                }
                                _ => None,
                            };
                            evidence.emit_ingress(
                                reason,
                                replay_from_slot,
                                rejection,
                                probe.as_ref(),
                            );
                        }
                        if matches!(
                            &error,
                            richat_client::error::ReceiveError::Status(status) if is_grpc_replay_rejected(status)
                        ) {
                            Err(ReceiveError::ReplayFailed)
                        } else {
                            Err(error.into())
                        }
                    }
                    None => {
                        if let Some(probe) = probe.as_mut() {
                            probe.flush();
                        }
                        if let Some(evidence) = evidence.as_ref().and_then(WeakSource::upgrade) {
                            evidence.emit_ingress(
                                "upstream_finished",
                                replay_from_slot,
                                None,
                                probe.as_ref(),
                            );
                        }
                        break;
                    }
                };

                let business = message.is_ok();
                if let Some(probe) = probe.as_ref() {
                    probe.mark(Phase::Enqueue);
                }
                let mut enqueueing = probe
                    .as_mut()
                    .filter(|_| sampled)
                    .map(|probe| probe.start(Timing::Enqueue));
                let sent = if probe.is_some() {
                    let mut sending = std::pin::pin!(tx.send(message));
                    std::future::poll_fn(|context| {
                        let result = sending.as_mut().poll(context);
                        if result.is_pending() && enqueueing.is_none() {
                            if let Some(probe) = probe.as_mut() {
                                enqueueing = Some(probe.start(Timing::Enqueue));
                            }
                        }
                        result
                    })
                    .await
                } else {
                    tx.send(message).await
                };
                if let (Some(probe), Some(started)) = (probe.as_mut(), enqueueing) {
                    probe.finish(Timing::Enqueue, started);
                }
                if sent.is_err() {
                    break;
                }
                if let Some(probe) = probe.as_mut() {
                    if business {
                        probe.count(Count::Enqueued, 1);
                    }
                    probe.flush_batch();
                }
            }
        });

        Ok(SourceReceiver {
            rx,
            task: Some(task),
        })
    }

    const fn create_richat_filter(disable_accounts: bool) -> Option<RichatFilter> {
        Some(RichatFilter {
            disable_accounts,
            disable_transactions: false,
            disable_entries: false,
        })
    }

    fn create_dragons_mouth_filter(
        disable_accounts: bool,
        block_footer: bool,
        entry_update_parent: bool,
        from_slot: Option<Slot>,
    ) -> SubscribeRequest {
        SubscribeRequest {
            block_footer: if block_footer {
                hashmap! { "".to_owned() => SubscribeRequestFilterBlockFooter {
                    include_certificates: Some(true),
                } }
            } else {
                HashMap::new()
            },
            accounts: if disable_accounts {
                HashMap::new()
            } else {
                hashmap! { "".to_owned() => SubscribeRequestFilterAccounts::default() }
            },
            slots: hashmap! { "".to_owned() => SubscribeRequestFilterSlots {
                filter_by_commitment: Some(false),
                interslot_updates: Some(true),
            } },
            transactions: hashmap! { "".to_owned() => SubscribeRequestFilterTransactions::default() },
            transactions_status: HashMap::new(),
            blocks: HashMap::new(),
            blocks_meta: hashmap! { "".to_owned() => SubscribeRequestFilterBlocksMeta::default() },
            entry: hashmap! { "".to_owned() => SubscribeRequestFilterEntry {
                include_update_parent: entry_update_parent.then_some(true),
            } },
            commitment: Some(CommitmentLevelProto::Processed as i32),
            accounts_data_slice: vec![],
            ping: None,
            from_slot,
        }
    }
}

pub struct Subscriptions {
    global_replay_from_slot: GlobalReplayFromSlot,
    streams: Vec<Subscription>,
    last_polled: usize,
    recorder: Recorder,
}

impl fmt::Debug for Subscriptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Subscriptions")
            .field("streams", &self.streams.len())
            .field("last_polled", &self.last_polled)
            .finish()
    }
}

impl Subscriptions {
    pub async fn new(
        sources: Vec<ConfigChannelSource>,
        global_replay_from_slot: GlobalReplayFromSlot,
    ) -> anyhow::Result<Self> {
        Self::new_with_evidence(sources, global_replay_from_slot, Recorder::new(false)).await
    }

    pub async fn new_with_evidence(
        sources: Vec<ConfigChannelSource>,
        global_replay_from_slot: GlobalReplayFromSlot,
        recorder: Recorder,
    ) -> anyhow::Result<Self> {
        let streams =
            Self::create_subscriptions(sources, &global_replay_from_slot, &recorder).await?;

        Ok(Self {
            global_replay_from_slot,
            streams,
            last_polled: 0,
            recorder,
        })
    }

    async fn create_subscriptions(
        sources: impl IntoIterator<Item = ConfigChannelSource>,
        global_replay_from_slot: &GlobalReplayFromSlot,
        recorder: &Recorder,
    ) -> anyhow::Result<Vec<Subscription>> {
        try_join_all(sources.into_iter().map(|config| {
            let global_replay_from_slot = global_replay_from_slot.clone();
            let recorder = recorder.clone();
            async move {
                Subscription::new(config, global_replay_from_slot, recorder)
                    .await
                    .context("failed to subscribe")
            }
        }))
        .await
    }

    pub fn get_last_polled_name(&self) -> &'static str {
        self.streams[self.last_polled].name
    }

    pub fn publish_with(
        &mut self,
        publish: impl FnOnce() -> anyhow::Result<()>,
    ) -> anyhow::Result<()> {
        let subscription = &mut self.streams[self.last_polled];
        let Some(probe) = subscription.publisher_probe.as_mut() else {
            return publish();
        };
        let sampled = probe.sample_due();
        probe.count(Count::Dequeued, 1);
        probe.count(Count::PublishAttempts, 1);
        probe.mark(Phase::Publish);
        let started = sampled.then(|| probe.start(Timing::Publish));
        let result = publish();
        probe.mark(Phase::Idle);
        if let Some(started) = started {
            probe.finish(Timing::Publish, started);
        }
        if result.is_ok() {
            probe.count(Count::PublishReturns, 1);
        } else {
            probe.count(Count::PublishErrors, 1);
            probe.flush();
        }
        probe.flush_batch();
        result
    }

    pub fn record_failure(&mut self, reason: &'static str) {
        let Some(subscription) = self.streams.get_mut(self.last_polled) else {
            return;
        };
        if let Some(probe) = subscription.publisher_probe.as_mut() {
            probe.flush();
        }
        if let Some(evidence) = subscription.evidence.as_ref() {
            evidence.emit(reason, self.global_replay_from_slot.load(), None);
        }
    }

    /// Prepare reload by computing changes and creating subscriptions.
    /// Returns a future that resolves to names to remove and new streams to add.
    pub fn prepare_reload(
        &self,
        new_sources: Vec<ConfigChannelSource>,
    ) -> impl Future<Output = PreparedReloadResult> + use<> {
        // collect streams for removal
        let to_remove: Vec<&'static str> = self
            .streams
            .iter()
            .filter(|stream| {
                let matching = new_sources
                    .iter()
                    .find(|new_source_config| stream.name == new_source_config.name());
                match matching {
                    None => true,
                    Some(new_source_config) if &stream.config != new_source_config => true,
                    Some(_) => false,
                }
            })
            .map(|stream| stream.name)
            .collect();

        // collect sources to add
        let sources_to_add: Vec<ConfigChannelSource> = new_sources
            .into_iter()
            .filter(|new_source_config| {
                let name = Subscription::get_static_name(new_source_config.name());
                match self.streams.iter().find(|s| s.name == name) {
                    Some(stream) => &stream.config != new_source_config,
                    None => true,
                }
            })
            .collect();

        let global_replay_from_slot = self.global_replay_from_slot.clone();
        let recorder = self.recorder.clone();
        async move {
            Self::create_subscriptions(sources_to_add, &global_replay_from_slot, &recorder)
                .await
                .map(|new_streams| (to_remove, new_streams))
        }
    }

    /// Apply the result of `prepare_reload` to update subscriptions.
    pub fn apply_reload(&mut self, to_remove: Vec<&'static str>, new_streams: Vec<Subscription>) {
        for name in to_remove {
            info!(name, "removing subscription");
            self.streams.retain(|stream| stream.name != name);
        }

        for stream in new_streams {
            info!(name = stream.name, "adding subscription");
            self.streams.push(stream);
        }

        self.global_replay_from_slot
            .update_sources(self.streams.len());

        self.last_polled = 0;
    }
}

impl Stream for Subscriptions {
    type Item = SubscriptionMessage;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.streams.is_empty() {
            return Poll::Ready(None);
        }

        let init_index = self.last_polled;
        loop {
            self.last_polled = (self.last_polled + 1) % self.streams.len();
            let index = self.last_polled;

            match self.streams[index].stream.poll_next_unpin(cx) {
                Poll::Ready(Some(value)) => return Poll::Ready(Some(value)),
                Poll::Ready(None) => {
                    return if self.streams[index].config.exclude_on_finish() {
                        self.last_polled = 0;
                        let removed = self.streams.remove(index);
                        warn!(name = removed.name, "source stream finished, removing");
                        self.global_replay_from_slot
                            .update_sources(self.streams.len());
                        self.poll_next(cx)
                    } else {
                        Poll::Ready(None)
                    };
                }
                Poll::Pending => {
                    if index == init_index {
                        return Poll::Pending;
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests;
