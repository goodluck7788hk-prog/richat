use {
    super::{GrpcServer, backlog::BacklogMetrics},
    crate::{
        channel::{DedupMode, Messages},
        config::{ConfigChannelInner, ConfigChannelSource},
        grpc::config::ConfigAppsGrpc,
        source::Subscriptions,
    },
    agave_geyser_plugin_interface::{
        geyser_plugin_interface::{
            ReplicaAccountInfoV3, ReplicaBlockInfoV5, ReplicaTransactionInfoV4,
            SlotStatus as PluginSlotStatus,
        },
        transaction_status_meta::{RewardsAndNumPartitions, TransactionStatusMeta},
    },
    anyhow::{Context as _, ensure},
    futures::{SinkExt, StreamExt, channel::mpsc},
    prost::Message as _,
    richat_client::grpc::geyser_gen::geyser_client::GeyserClient,
    richat_filter::message::{Message, MessageParserEncoding},
    richat_plugin_agave::{
        channel::Sender as PluginSender,
        config::ConfigChannel as PluginChannel,
        protobuf::{ProtobufEncoder, ProtobufMessage},
    },
    richat_proto::geyser::{
        CommitmentLevel, GetLatestBlockhashRequest, SubscribeRequest,
        SubscribeRequestFilterAccounts, SubscribeRequestFilterTransactions, SubscribeRequestPing,
        SubscribeUpdate, subscribe_update::UpdateOneof,
    },
    richat_shared::{
        jsonrpc::helpers::X_SUBSCRIPTION_ID,
        transports::grpc::{ConfigGrpcServer, GrpcServer as PluginGrpcServer},
    },
    solana_message::{MessageHeader, VersionedMessage},
    solana_pubkey::Pubkey,
    solana_signature::Signature,
    solana_transaction::versioned::VersionedTransaction,
    solana_transaction_error::TransactionError,
    std::{net::TcpListener, sync::Arc, thread, time::Duration},
    tokio::{sync::oneshot, time::timeout},
    tokio_util::sync::CancellationToken,
    tonic::{
        Code, Streaming,
        codec::CompressionEncoding,
        transport::{Channel, Endpoint},
    },
};

const VERSIONS: u64 = 256;
const PAYLOAD_SIZE: usize = 512 * 1024;
const OUTPUT_BUDGET: usize = 1024 * 1024;
const BLOCKHASH: &str = "11111111111111111111111111111111";

#[derive(Clone, Copy)]
enum InputMode {
    Accounts,
    FinalizingAccountsBurst,
    SyntheticTransactionsZstd,
}

impl InputMode {
    fn publish(self, plugin: &PluginSender, version: u64, payload: &[u8]) {
        match self {
            Self::Accounts => publish_account(plugin, version, payload),
            Self::FinalizingAccountsBurst => {
                let slot = Self::account_slot(version);
                publish_account_at(plugin, version, payload, slot);
                if version % 16 == 0 {
                    publish_block_meta_at(plugin, slot, slot - 2);
                    plugin.push(
                        ProtobufMessage::Slot {
                            slot,
                            parent: Some(slot - 2),
                            status: &PluginSlotStatus::Rooted,
                            bank_id: Some(11),
                        },
                        ProtobufEncoder::Raw,
                    );
                }
            }
            Self::SyntheticTransactionsZstd => publish_transaction(plugin, version, payload),
        }
    }

    fn check(self, update: SubscribeUpdate, version: u64, payload: &[u8]) -> anyhow::Result<()> {
        match self {
            Self::Accounts => check_account(update, version, payload),
            Self::FinalizingAccountsBurst => {
                check_account_at(update, version, payload, Self::account_slot(version))
            }
            Self::SyntheticTransactionsZstd => check_transaction(update, version, payload),
        }
    }

    const fn zstd(self) -> bool {
        matches!(self, Self::SyntheticTransactionsZstd)
    }

    const fn account_slot(version: u64) -> u64 {
        100 + ((version - 1) / 16) * 2
    }

    const fn producer_delay(self) -> Duration {
        match self {
            Self::FinalizingAccountsBurst => Duration::from_millis(2),
            _ => Duration::from_millis(20),
        }
    }
}

struct DmouthClient {
    rpc: GeyserClient<Channel>,
    requests: mpsc::UnboundedSender<SubscribeRequest>,
    response: Streaming<Vec<u8>>,
    input: InputMode,
}

impl DmouthClient {
    async fn connect(
        address: std::net::SocketAddr,
        name: &str,
        input: InputMode,
    ) -> anyhow::Result<Self> {
        let channel = Endpoint::from_shared(format!("http://{address}"))?
            .http2_adaptive_window(false)
            .initial_connection_window_size(64 * 1024)
            .initial_stream_window_size(64 * 1024)
            .tcp_nodelay(true)
            .connect()
            .await?;
        let mut rpc = GeyserClient::new(channel).max_decoding_message_size(2 * 1024 * 1024);
        if input.zstd() {
            rpc = rpc
                .accept_compressed(CompressionEncoding::Zstd)
                .send_compressed(CompressionEncoding::Zstd);
        }
        let (requests, incoming) = mpsc::unbounded();
        let mut request = tonic::Request::new(incoming);
        request
            .metadata_mut()
            .insert(X_SUBSCRIPTION_ID, name.parse()?);
        let response = rpc.subscribe(request).await?;
        if input.zstd() {
            ensure!(
                response
                    .metadata()
                    .get("grpc-encoding")
                    .and_then(|value| value.to_str().ok())
                    == Some("zstd"),
                "Dmouth response did not negotiate zstd"
            );
        }
        let response = response.into_inner();
        let mut client = Self {
            rpc,
            requests,
            response,
            input,
        };
        client.set_filter("all", 0).await?;
        Ok(client)
    }

    async fn set_filter(&mut self, name: &str, ping_id: i32) -> anyhow::Result<()> {
        self.requests
            .send(SubscribeRequest {
                accounts: [(name.to_owned(), SubscribeRequestFilterAccounts::default())]
                    .into_iter()
                    .collect(),
                transactions: [(
                    name.to_owned(),
                    SubscribeRequestFilterTransactions::default(),
                )]
                .into_iter()
                .collect(),
                commitment: Some(CommitmentLevel::Processed as i32),
                ..Default::default()
            })
            .await?;
        self.requests
            .send(SubscribeRequest {
                ping: Some(SubscribeRequestPing { id: ping_id }),
                ..Default::default()
            })
            .await?;
        loop {
            let update = self.next_update().await?;
            match update.update_oneof {
                Some(UpdateOneof::Pong(pong)) if pong.id == ping_id => return Ok(()),
                Some(UpdateOneof::Ping(_)) => {}
                other => anyhow::bail!("unexpected update while applying filter: {other:?}"),
            }
        }
    }

    async fn next_update(&mut self) -> anyhow::Result<SubscribeUpdate> {
        let data = self
            .response
            .message()
            .await?
            .context("Dmouth response ended")?;
        Ok(SubscribeUpdate::decode(data.as_slice())?)
    }

    async fn expect_input(
        &mut self,
        version: u64,
        filter: &str,
        payload: &[u8],
    ) -> anyhow::Result<()> {
        loop {
            let update = self.next_update().await?;
            if matches!(update.update_oneof, Some(UpdateOneof::Ping(_))) {
                continue;
            }
            ensure!(
                update.filters == [filter],
                "wrong filter at version {version}"
            );
            self.input.check(update, version, payload)?;
            return Ok(());
        }
    }

    async fn expect_backpressured_prefix(&mut self, payload: &[u8]) -> anyhow::Result<()> {
        let mut received = 0;
        loop {
            match self.response.message().await {
                Ok(Some(data)) => {
                    let update = SubscribeUpdate::decode(data.as_slice())?;
                    if matches!(update.update_oneof, Some(UpdateOneof::Ping(_))) {
                        continue;
                    }
                    received += 1;
                    ensure!(
                        received < VERSIONS,
                        "unread response never fell behind retention"
                    );
                    self.input.check(update, received, payload)?;
                }
                Err(error) => {
                    ensure!(
                        error.code() == Code::DataLoss && error.message() == "lagged",
                        "unexpected slow-client status after {received} records: {error}"
                    );
                    ensure!(
                        received > 0,
                        "slow response lost its entire accepted prefix"
                    );
                    return Ok(());
                }
                Ok(None) => anyhow::bail!("slow response ended without its lagged status"),
            }
        }
    }
}

fn check_account(update: SubscribeUpdate, version: u64, payload: &[u8]) -> anyhow::Result<()> {
    check_account_at(update, version, payload, 100)
}

fn check_account_at(
    update: SubscribeUpdate,
    version: u64,
    payload: &[u8],
    slot: u64,
) -> anyhow::Result<()> {
    let Some(UpdateOneof::Account(update)) = update.update_oneof else {
        anyhow::bail!("expected account version {version}");
    };
    ensure!(update.slot == slot && update.bank_id == Some(11) && !update.is_startup);
    let account = update.account.context("account info missing")?;
    ensure!(
        account.write_version == version,
        "expected version {version}, got {}",
        account.write_version
    );
    ensure!(account.lamports == version && account.pubkey == [1; 32] && account.owner == [2; 32]);
    ensure!(
        account.data == payload,
        "payload changed at version {version}"
    );
    Ok(())
}

fn transaction_signature(version: u64) -> Signature {
    let mut bytes = [9; 64];
    bytes[..8].copy_from_slice(&version.to_le_bytes());
    Signature::from(bytes)
}

fn check_transaction(update: SubscribeUpdate, version: u64, payload: &[u8]) -> anyhow::Result<()> {
    let Some(UpdateOneof::Transaction(update)) = update.update_oneof else {
        anyhow::bail!("expected transaction version {version}");
    };
    ensure!(update.slot == 100 && update.bank_id == 11);
    let info = update.transaction.context("transaction info missing")?;
    let signature = transaction_signature(version).as_ref().to_vec();
    ensure!(info.index + 1 == version && info.signature == signature && !info.is_vote);
    let transaction = info.transaction.context("transaction missing")?;
    ensure!(transaction.signatures == [signature]);
    let message = transaction.message.context("transaction message missing")?;
    ensure!(!message.versioned && message.account_keys == [vec![1; 32]]);
    ensure!(
        message
            .header
            .context("transaction header missing")?
            .num_required_signatures
            == 1
    );
    let meta = info.meta.context("transaction status missing")?;
    ensure!(meta.err.is_some() == (version % 2 == 0));
    if let Some(error) = meta.err {
        ensure!(
            richat_proto::convert_from::create_tx_error(Some(&error))
                == Ok(Some(TransactionError::AccountNotFound))
        );
    }
    ensure!(meta.fee == 5_000 && meta.compute_units_consumed == Some(123));
    ensure!(meta.pre_balances == [10_000] && meta.post_balances == [5_000]);
    ensure!(meta.log_messages.len() == 1 && meta.log_messages[0].as_bytes() == payload);
    Ok(())
}

fn publish_transaction(plugin: &PluginSender, version: u64, payload: &[u8]) {
    let signature = transaction_signature(version);
    let transaction = VersionedTransaction {
        signatures: vec![signature],
        message: VersionedMessage::Legacy(solana_message::Message {
            header: MessageHeader {
                num_required_signatures: 1,
                ..Default::default()
            },
            account_keys: vec![Pubkey::new_from_array([1; 32])],
            ..Default::default()
        }),
    };
    let status = if version % 2 == 0 {
        Err(TransactionError::AccountNotFound)
    } else {
        Ok(())
    };
    let log_messages = [std::str::from_utf8(payload).expect("ASCII fixture")];
    let loaded_addresses = Default::default();
    let meta = TransactionStatusMeta {
        status: status.as_ref().map(|_| ()),
        fee: 5_000,
        pre_balances: &[10_000],
        post_balances: &[5_000],
        inner_instructions: None,
        log_messages: Some(&log_messages),
        pre_token_balances: None,
        post_token_balances: None,
        rewards: None,
        loaded_addresses: &loaded_addresses,
        return_data: None,
        compute_units_consumed: Some(123),
        cost_units: None,
    };
    let replica = ReplicaTransactionInfoV4 {
        signature: &signature,
        message_hash: transaction.message.recent_blockhash(),
        is_vote: false,
        transaction: &transaction,
        transaction_status_meta: &meta,
        index: (version - 1) as usize,
    };
    plugin.push(
        ProtobufMessage::Transaction {
            slot: 100,
            transaction: &replica,
            bank_id: 11,
        },
        ProtobufEncoder::Raw,
    );
}

fn synthetic_ascii_payload() -> Vec<u8> {
    let mut state = 0x4829_01ae_f375_6bcdu64;
    (0..PAYLOAD_SIZE)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            33 + (state % 94) as u8
        })
        .collect()
}

fn publish_account(plugin: &PluginSender, version: u64, payload: &[u8]) {
    publish_account_at(plugin, version, payload, 100);
}

fn publish_account_at(plugin: &PluginSender, version: u64, payload: &[u8], slot: u64) {
    let account = ReplicaAccountInfoV3 {
        pubkey: &[1; 32],
        lamports: version,
        owner: &[2; 32],
        executable: false,
        rent_epoch: 0,
        data: payload,
        write_version: version,
        txn: None,
    };
    plugin.push(
        ProtobufMessage::Account {
            slot,
            account: &account,
            bank_id: Some(11),
        },
        ProtobufEncoder::Raw,
    );
}

fn publish_block_meta(plugin: &PluginSender) {
    publish_block_meta_at(plugin, 100, 99);
}

fn publish_block_meta_at(plugin: &PluginSender, slot: u64, parent_slot: u64) {
    let rewards = RewardsAndNumPartitions {
        rewards: &[],
        num_partitions: None,
    };
    let blockinfo = ReplicaBlockInfoV5 {
        parent_slot,
        parent_blockhash: BLOCKHASH,
        slot,
        blockhash: BLOCKHASH,
        rewards: &rewards,
        block_time: None,
        block_height: Some(77),
        executed_transaction_count: 0,
        entry_count: 0,
    };
    plugin.push(
        ProtobufMessage::BlockMeta {
            blockinfo: &blockinfo,
            bank_id: 11,
        },
        ProtobufEncoder::Raw,
    );
    plugin.push(
        ProtobufMessage::Slot {
            slot,
            parent: Some(parent_slot),
            status: &PluginSlotStatus::Confirmed,
            bank_id: Some(11),
        },
        ProtobufEncoder::Raw,
    );
}

fn loopback_address() -> std::io::Result<std::net::SocketAddr> {
    TcpListener::bind("127.0.0.1:0")?.local_addr()
}

fn backpressured_lags(backlog: &BacklogMetrics) -> Option<Vec<u64>> {
    let mut output = String::new();
    backlog.append_to(&mut output);
    (0..10)
        .map(|index| {
            let label = format!("x_subscription_id=\"slow-{index}\"");
            let value = |metric: &str| {
                output
                    .lines()
                    .find(|line| line.starts_with(metric) && line.contains(&label))?
                    .rsplit_once(' ')?
                    .1
                    .parse::<u64>()
                    .ok()
            };
            let pending = value("grpc_subscribe_pending_bytes{")?;
            let lag = value("grpc_subscribe_lag_messages{")?;
            (pending > OUTPUT_BUDGET as u64
                && pending <= (OUTPUT_BUDGET + PAYLOAD_SIZE + 4096) as u64
                && lag >= 32)
                .then_some(lag)
        })
        .collect()
}

async fn finish_thread<T: Send + 'static>(
    handle: thread::JoinHandle<anyhow::Result<T>>,
) -> anyhow::Result<T> {
    timeout(Duration::from_secs(8), async move {
        while !handle.is_finished() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        handle
            .join()
            .map_err(|_| anyhow::anyhow!("fixture thread panicked"))?
    })
    .await
    .context("fixture thread did not stop after cancellation")?
}

async fn pressure(
    parser: MessageParserEncoding,
    update_and_disconnect: bool,
    unary: bool,
    independently_paced: bool,
    input: InputMode,
) -> anyhow::Result<()> {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let shutdown = CancellationToken::new();
    let _cancel_on_drop = shutdown.clone().drop_guard();
    let plugin = PluginSender::new(
        PluginChannel {
            max_messages: 32,
            max_bytes: 32 * 1024 * 1024,
            ..Default::default()
        },
        Arc::new(richat_metrics::MaybeRecorder::Noop),
    );
    let plugin_address = loopback_address()?;
    let plugin_server = PluginGrpcServer::spawn(
        ConfigGrpcServer {
            endpoint: plugin_address,
            ..Default::default()
        },
        plugin.clone(),
        || {},
        || {},
        crate::version::VERSION,
        shutdown.clone(),
    )
    .await?;
    let plugin_task = tokio::spawn(plugin_server);
    let (mut messages, threads) = Messages::new(
        parser,
        ConfigChannelInner {
            max_messages: 128,
            max_bytes: 128 * 1024 * 1024,
            storage: None,
        },
        false,
        true,
        false,
        shutdown.clone(),
    )?;
    ensure!(threads.is_empty());
    let (mut sender, replay) = messages.to_sender(1)?;
    let backlog = BacklogMetrics::new(messages.clone());
    let apps_backlog = backlog.clone();
    let dmouth_address = loopback_address()?;
    let (apps_ready_tx, apps_ready_rx) = oneshot::channel();
    let apps_shutdown = shutdown.clone();
    let apps = thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .thread_name("dmouthTestApps")
            .enable_all()
            .build()?;
        runtime.block_on(async move {
            let mut config = ConfigAppsGrpc::default();
            config.server.endpoint = dmouth_address;
            config.server.server_http2_adaptive_window = Some(false);
            config.server.server_initial_connection_window_size = Some(64 * 1024);
            config.server.server_initial_stream_window_size = Some(64 * 1024);
            if input.zstd() {
                config.server.compression.accept = vec![CompressionEncoding::Zstd];
                config.server.compression.send = vec![CompressionEncoding::Zstd];
            }
            config.workers.threads.threads = 1;
            config.workers.messages_cached_max = 16;
            config.stream.messages_max_per_tick = 100;
            config.stream.messages_len_max = OUTPUT_BUDGET;
            config.stream.ping_interval = Duration::from_secs(30);
            config.unary.enabled = unary;
            let server = GrpcServer::spawn_with_backlog_metrics(
                config,
                messages,
                apps_shutdown,
                apps_backlog,
            )?;
            let _ = apps_ready_tx.send(());
            server.await
        })
    });
    let source_config = serde_json::from_value::<ConfigChannelSource>(serde_json::json!({
        "transport": "grpc",
        "name": "dmouth-pressure",
        "source": "richat",
        "endpoint": format!("http://{plugin_address}"),
        "parser": match parser {
            MessageParserEncoding::Prost => "prost",
            MessageParserEncoding::Limited => "limited",
        },
        "channel_size": 1,
        "http2_adaptive_window": false,
        "initial_connection_window_size": 64 * 1024,
        "initial_stream_window_size": 64 * 1024
    }))?;
    let (source_ready_tx, source_ready_rx) = oneshot::channel();
    let (published_tx, mut published_rx) = tokio::sync::mpsc::unbounded_channel();
    let source_shutdown = shutdown.clone();
    let source = thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .thread_name("dmouthTestSource")
            .enable_all()
            .build()?;
        runtime.block_on(async move {
            let mut subscriptions = Subscriptions::new(vec![source_config], replay).await?;
            let _ = source_ready_tx.send(());
            let mut published = Vec::new();
            loop {
                tokio::select! {
                    biased;
                    message = subscriptions.next() => {
                        let (name, message) = message.context("upstream ended")??;
                        let version = match &message {
                            Message::Account(account) => Some(account.write_version()),
                            Message::Transaction(transaction) => Some(transaction.index() + 1),
                            _ => None,
                        };
                        sender.push(DedupMode::SingleSource, name, message)?;
                        if let Some(version) = version {
                            published.push(version);
                            published_tx.send(version)?;
                        }
                    }
                    () = source_shutdown.cancelled() => return Ok(published),
                }
            }
        })
    });
    let mut producer = None;
    let result = timeout(Duration::from_secs(45), async {
        apps_ready_rx.await.context("Dmouth startup failed")?;
        source_ready_rx.await.context("source startup failed")?;
        let mut fast = DmouthClient::connect(dmouth_address, "fast", input).await?;
        let mut slow = Vec::new();
        for index in 0..10 {
            slow.push(DmouthClient::connect(dmouth_address, &format!("slow-{index}"), input).await?);
        }
        let payload = if input.zstd() {
            let payload = synthetic_ascii_payload();
            let compressed = zstd::bulk::compress(&payload, 3)?;
            ensure!(compressed.len() > 64 * 1024, "synthetic logs compressed below HTTP/2 window");
            eprintln!("synthetic oversized log metadata: {} bytes, zstd {} bytes; not a normal mainnet trace", payload.len(), compressed.len());
            payload
        } else {
            vec![7; PAYLOAD_SIZE]
        };
        let mut filter = "all".to_owned();
        for version in 1..=VERSIONS {
            if update_and_disconnect && version % 16 == 0 {
                filter = format!("all-{version}");
                fast.set_filter(&filter, version as i32).await?;
            }
            if update_and_disconnect && version == 128 {
                slow.truncate(5);
            }
            if !independently_paced || version == 1 {
                input.publish(&plugin, version, &payload);
            }
            let published = timeout(Duration::from_secs(3), published_rx.recv())
                .await
                .with_context(|| format!("source publication stalled at version {version}"))?
                .with_context(|| format!("source failed before version {version}"))?;
            ensure!(
                published == version,
                "source published {published}, expected {version}"
            );
            timeout(Duration::from_secs(3), fast.expect_input(version, &filter, &payload))
                .await
                .with_context(|| format!("fast Dmouth response stalled at version {version}"))??;
            if independently_paced && version == 1 {
                let producer_plugin = plugin.clone();
                let producer_payload = payload.clone();
                producer = Some(thread::spawn(move || {
                    for version in 2..=VERSIONS {
                        input.publish(&producer_plugin, version, &producer_payload);
                        thread::sleep(input.producer_delay());
                    }
                    Ok(())
                }));
            }
            if version == 96 {
                let lags = timeout(Duration::from_secs(3), async {
                    loop {
                        if let Some(lags) = backpressured_lags(&backlog) {
                            break lags;
                        }
                        tokio::time::sleep(Duration::from_millis(1)).await;
                    }
                })
                .await
                .context("ten HTTP/2 responses did not develop bounded-queue backpressure")?;
                eprintln!("ten blocked Dmouth responses: pending > {OUTPUT_BUDGET} bytes each, cursor lags {lags:?}");
            }
            if unary && version == 128 {
                publish_block_meta(&plugin);
                timeout(Duration::from_secs(3), async {
                    loop {
                        match fast.rpc.get_latest_blockhash(GetLatestBlockhashRequest {
                            commitment: Some(CommitmentLevel::Confirmed as i32),
                        }).await {
                            Ok(response) => {
                                let response = response.into_inner();
                                ensure!(response.slot == 100 && response.blockhash == BLOCKHASH);
                                ensure!(response.last_valid_block_height == 77 + solana_clock::MAX_PROCESSING_AGE as u64);
                                return Ok::<(), anyhow::Error>(());
                            }
                            Err(error) if error.code() == Code::Aborted => {
                                tokio::time::sleep(Duration::from_millis(1)).await;
                            }
                            Err(error) => return Err(error.into()),
                        }
                    }
                }).await.context("unary block metadata never became available")??;
            }
        }
        for response in &mut slow {
            timeout(Duration::from_secs(3), response.expect_backpressured_prefix(&payload))
                .await.context("slow Dmouth response did not reach its terminal status")??;
        }
        ensure!(
            !source.is_finished(),
            "source terminated while slow clients were draining"
        );
        ensure!(
            !apps.is_finished(),
            "Dmouth app terminated during pressure"
        );
        let extra = timeout(Duration::from_millis(30), fast.response.message()).await;
        ensure!(
            extra.is_err(),
            "fast response ended, errored or delivered an extra message: {extra:?}"
        );
        Ok::<(), anyhow::Error>(())
    })
    .await
    .context("Dmouth pressure fixture exceeded its deadline")
    .and_then(|result| result);
    let producer_result = match producer {
        Some(producer) => finish_thread(producer).await,
        None => Ok(()),
    };
    shutdown.cancel();
    let (source_result, apps_result, plugin_result) = tokio::join!(
        finish_thread(source),
        finish_thread(apps),
        timeout(Duration::from_secs(8), plugin_task),
    );
    let published = source_result
        .context("source stopped with an error")
        .with_context(|| format!("pressure result: {result:?}"))?;
    apps_result.context("Dmouth app stopped with an error")?;
    plugin_result.context("plugin server shutdown timed out")???;
    producer_result.context("independent producer failed to finish")?;
    result?;
    ensure!(
        published == (1..=VERSIONS).collect::<Vec<_>>(),
        "source input cardinality/order changed"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn prost_ingestion_survives_ten_unread_http2_responses() {
    pressure(
        MessageParserEncoding::Prost,
        false,
        false,
        false,
        InputMode::Accounts,
    )
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn limited_ingestion_survives_ten_unread_http2_responses() {
    pressure(
        MessageParserEncoding::Limited,
        false,
        false,
        false,
        InputMode::Accounts,
    )
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ingestion_survives_fast_filter_updates_and_slow_http2_disconnects() {
    pressure(
        MessageParserEncoding::Prost,
        true,
        false,
        false,
        InputMode::Accounts,
    )
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unary_metadata_remains_available_during_dmouth_http2_pressure() {
    pressure(
        MessageParserEncoding::Prost,
        false,
        true,
        false,
        InputMode::Accounts,
    )
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "independent paced local pressure workload; run under an external deadline"]
async fn independently_paced_ingestion_survives_ten_unread_http2_responses() {
    pressure(
        MessageParserEncoding::Prost,
        false,
        false,
        true,
        InputMode::Accounts,
    )
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn prost_synthetic_transaction_zstd_pressure_preserves_ingestion() {
    pressure(
        MessageParserEncoding::Prost,
        false,
        false,
        false,
        InputMode::SyntheticTransactionsZstd,
    )
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn limited_synthetic_transaction_zstd_pressure_preserves_ingestion() {
    pressure(
        MessageParserEncoding::Limited,
        false,
        false,
        false,
        InputMode::SyntheticTransactionsZstd,
    )
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "independent paced synthetic transaction workload; run under an external deadline"]
async fn independently_paced_synthetic_transaction_zstd_preserves_ingestion() {
    pressure(
        MessageParserEncoding::Prost,
        false,
        false,
        true,
        InputMode::SyntheticTransactionsZstd,
    )
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "independent finalization pressure workload; run under an external deadline"]
async fn prost_burst_with_finalization_and_slot_gaps_preserves_ingestion() {
    pressure(
        MessageParserEncoding::Prost,
        false,
        false,
        true,
        InputMode::FinalizingAccountsBurst,
    )
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "independent finalization pressure workload; run under an external deadline"]
async fn limited_burst_with_finalization_and_slot_gaps_preserves_ingestion() {
    pressure(
        MessageParserEncoding::Limited,
        false,
        false,
        true,
        InputMode::FinalizingAccountsBurst,
    )
    .await
    .unwrap();
}
