use {
    crate::stream::handle_stream,
    agave_geyser_plugin_interface::{
        geyser_plugin_interface::{
            ReplicaAccountInfoV3, ReplicaBlockInfoV5, ReplicaEntryInfoV2, ReplicaTransactionInfoV4,
            SlotStatus as GeyserSlotStatus,
        },
        transaction_status_meta as mirror,
    },
    anyhow::Context,
    clap::{Args, Subcommand},
    futures::stream::{BoxStream, StreamExt, TryStreamExt},
    indicatif::MultiProgress,
    prost::Message as _,
    richat_client::{
        error::ReceiveError,
        grpc::GrpcClient,
        quic::{QuicClient, QuicClientBuilder},
    },
    richat_plugin_agave::protobuf::{ProtobufEncoder, ProtobufMessage},
    richat_proto::{
        convert_from,
        geyser::{
            SlotStatus, SubscribeUpdate, SubscribeUpdateAccount, SubscribeUpdateSlot,
            SubscribeUpdateTransaction, subscribe_update::UpdateOneof,
        },
        richat::{GrpcSubscribeRequest, RichatFilter},
    },
    richat_shared::transports::{grpc::ConfigGrpcServer, quic::ConfigQuicServer},
    solana_clock::Slot,
    solana_message::{LegacyMessage, Message, SanitizedMessage},
    solana_transaction::sanitized::SanitizedTransaction,
    solana_transaction_status::{Reward, TransactionTokenBalance, TransactionWithStatusMeta},
    std::{collections::HashSet, net::SocketAddr, path::PathBuf, sync::Arc, time::Duration},
    tonic::service::Interceptor,
    tracing::info,
};

type SubscribeStreamInput = BoxStream<'static, Result<Vec<u8>, ReceiveError>>;

#[cfg(test)]
mod tests {
    use {
        super::convert_prost_to_raw,
        prost::Message as _,
        richat_proto::geyser::{
            SlotStatus, SubscribeUpdate, SubscribeUpdateAccount, SubscribeUpdateAccountInfo,
            SubscribeUpdateBlockMeta, SubscribeUpdateEntry, SubscribeUpdateSlot,
            SubscribeUpdateTransaction, SubscribeUpdateTransactionInfo,
            subscribe_update::UpdateOneof,
        },
        richat_proto::solana::storage::confirmed_block::{
            Message, MessageHeader, Rewards, Transaction, TransactionStatusMeta,
        },
    };

    #[test]
    fn raw_verification_preserves_bank_id_in_all_supported_updates() {
        for optional_bank_id in [None, Some(0), Some(123_456_789), Some(u64::MAX)] {
            let bank_id = optional_bank_id.unwrap_or_default();
            for update in [
                UpdateOneof::Account(SubscribeUpdateAccount {
                    account: Some(SubscribeUpdateAccountInfo {
                        pubkey: vec![1; 32],
                        owner: vec![2; 32],
                        data: vec![3, 4, 5],
                        write_version: 71,
                        ..Default::default()
                    }),
                    slot: 10,
                    bank_id: optional_bank_id,
                    ..Default::default()
                }),
                UpdateOneof::Slot(SubscribeUpdateSlot {
                    slot: 10,
                    parent: Some(9),
                    status: SlotStatus::SlotConfirmed as i32,
                    bank_id: optional_bank_id,
                    ..Default::default()
                }),
                UpdateOneof::Entry(SubscribeUpdateEntry {
                    slot: 10,
                    index: 4,
                    bank_id,
                    ..Default::default()
                }),
                UpdateOneof::BlockMeta(SubscribeUpdateBlockMeta {
                    slot: 10,
                    bank_id,
                    rewards: Some(Rewards::default()),
                    ..Default::default()
                }),
                UpdateOneof::Transaction(SubscribeUpdateTransaction {
                    slot: 10,
                    bank_id,
                    transaction: Some(SubscribeUpdateTransactionInfo {
                        signature: vec![3; 64],
                        transaction: Some(Transaction {
                            signatures: vec![vec![3; 64]],
                            message: Some(Message {
                                header: Some(MessageHeader::default()),
                                recent_blockhash: vec![4; 32],
                                versioned: true,
                                ..Default::default()
                            }),
                        }),
                        meta: Some(TransactionStatusMeta {
                            return_data_none: true,
                            ..Default::default()
                        }),
                        ..Default::default()
                    }),
                }),
            ] {
                let message = SubscribeUpdate {
                    filters: vec![],
                    update_oneof: Some(update),
                    created_at: Some(Default::default()),
                };
                let raw = convert_prost_to_raw(&message).unwrap().unwrap();
                assert_eq!(SubscribeUpdate::decode(raw.as_slice()).unwrap(), message);
            }
        }
    }
}

#[derive(Debug, Args)]
pub struct ArgsAppStreamRichat {
    #[command(subcommand)]
    action: ArgsAppStreamSelect,

    /// Disable streaming accounts
    #[clap(long)]
    disable_accounts: bool,

    /// Disable streaming transactions
    #[clap(long)]
    disable_transactions: bool,

    /// Disable streaming entries
    #[clap(long)]
    disable_entries: bool,

    /// Subscribe on stream from slot
    #[clap(long)]
    replay_from_slot: Option<Slot>,

    /// Access token
    #[clap(long)]
    x_token: Option<String>,

    /// Do not verify messages with prost
    #[clap(long)]
    no_verify: bool,

    /// Show total stat instead of messages
    #[clap(long)]
    stats: bool,
}

impl ArgsAppStreamRichat {
    async fn subscribe(
        self,
        replay_from_slot: Option<Slot>,
    ) -> anyhow::Result<SubscribeStreamInput> {
        let filter = RichatFilter {
            disable_accounts: self.disable_accounts,
            disable_transactions: self.disable_transactions,
            disable_entries: self.disable_entries,
        };
        let x_token = self.x_token.map(|xt| xt.into_bytes());
        match self.action {
            ArgsAppStreamSelect::Quic(args) => {
                args.subscribe(replay_from_slot, filter, x_token).await
            }
            ArgsAppStreamSelect::Grpc(args) => {
                args.subscribe(replay_from_slot, filter, x_token).await
            }
        }
    }

    pub async fn run(self) -> anyhow::Result<()> {
        let pb_multi = Arc::new(MultiProgress::new());
        let replay_from_slot = self.replay_from_slot;
        let verify = !self.no_verify;
        let stats = self.stats;
        let pb_multi_stream = Arc::clone(&pb_multi);
        let stream = self
            .subscribe(replay_from_slot)
            .await?
            .and_then(move |vec| {
                let pb_multi_stream = Arc::clone(&pb_multi_stream);
                async move {
                    let msg = SubscribeUpdate::decode(vec.as_slice())?;
                    if verify {
                        match convert_prost_to_raw(&msg) {
                            Ok(Some(vec_raw)) if vec != vec_raw => pb_multi_stream.println(
                                format!("encoding doesn't match: {}", const_hex::encode(&vec)),
                            ),
                            Err(error) => pb_multi_stream
                                .println(format!("failed to encode with raw: {error:?}")),
                            _ => Ok(()),
                        }
                        .unwrap();
                    }
                    Ok(msg)
                }
            })
            .boxed();

        handle_stream(stream, pb_multi, stats).await
    }
}

#[derive(Debug, Subcommand)]
enum ArgsAppStreamSelect {
    /// Stream over Quic
    Quic(ArgsAppStreamQuic),
    /// Stream over gRPC
    Grpc(ArgsAppStreamGrpc),
}

#[derive(Debug, Args)]
struct ArgsAppStreamQuic {
    /// Richat Geyser plugin Quic Server endpoint
    #[clap(default_value_t = ConfigQuicServer::default_endpoint().to_string())]
    endpoint: String,

    #[clap(long, default_value_t = QuicClientBuilder::default().local_addr)]
    local_addr: SocketAddr,

    #[clap(long, default_value_t = QuicClientBuilder::default().expected_rtt)]
    expected_rtt: u32,

    #[clap(long, default_value_t = QuicClientBuilder::default().max_stream_bandwidth)]
    max_stream_bandwidth: u32,

    #[clap(long, default_value_t = QuicClientBuilder::default().max_idle_timeout.unwrap().as_millis() as u64)]
    max_idle_timeout: u64,

    #[clap(long)]
    server_name: Option<String>,

    #[clap(long, default_value_t = QuicClientBuilder::default().recv_streams)]
    recv_streams: u32,

    #[clap(long)]
    max_backlog: Option<u32>,

    #[clap(long)]
    insecure: bool,

    #[clap(long)]
    cert: Option<PathBuf>,
}

impl ArgsAppStreamQuic {
    async fn subscribe(
        self,
        replay_from_slot: Option<Slot>,
        filter: RichatFilter,
        x_token: Option<Vec<u8>>,
    ) -> anyhow::Result<SubscribeStreamInput> {
        let builder = QuicClient::builder()
            .set_local_addr(Some(self.local_addr))
            .set_expected_rtt(self.expected_rtt)
            .set_max_stream_bandwidth(self.max_stream_bandwidth)
            .set_max_idle_timeout(Some(Duration::from_millis(self.max_idle_timeout)))
            .set_server_name(self.server_name.clone())
            .set_recv_streams(self.recv_streams)
            .set_max_backlog(self.max_backlog)
            .set_x_token(x_token);

        let client = if self.insecure {
            builder.insecure().connect(self.endpoint.clone()).await
        } else {
            builder
                .secure(self.cert)
                .connect(self.endpoint.clone())
                .await
        }
        .context("failed to connect")?;
        info!("connected to {} over Quic", self.endpoint);

        let stream = client
            .subscribe(replay_from_slot, Some(filter))
            .await
            .context("failed to subscribe")?;
        info!("subscribed");
        info!("version: {}", stream.get_version());

        Ok(stream.boxed())
    }
}

#[derive(Debug, Args)]
struct ArgsAppStreamGrpc {
    /// Richat Geyser plugin gRPC Server endpoint
    #[clap(default_value_t = format!("http://{}", ConfigGrpcServer::default().endpoint))]
    endpoint: String,

    /// Path of a certificate authority file
    #[clap(long)]
    ca_certificate: Option<PathBuf>,

    /// Apply a timeout to connecting to the uri.
    #[clap(long)]
    connect_timeout_ms: Option<u64>,

    /// Sets the tower service default internal buffer size, default is 1024
    #[clap(long)]
    buffer_size: Option<usize>,

    /// Sets whether to use an adaptive flow control. Uses hyper’s default otherwise.
    #[clap(long)]
    http2_adaptive_window: Option<bool>,

    /// Set http2 KEEP_ALIVE_TIMEOUT. Uses hyper’s default otherwise.
    #[clap(long)]
    http2_keep_alive_interval_ms: Option<u64>,

    /// Sets the max connection-level flow control for HTTP2, default is 65,535
    #[clap(long)]
    initial_connection_window_size: Option<u32>,

    ///Sets the SETTINGS_INITIAL_WINDOW_SIZE option for HTTP2 stream-level flow control, default is 65,535
    #[clap(long)]
    initial_stream_window_size: Option<u32>,

    ///Set http2 KEEP_ALIVE_TIMEOUT. Uses hyper’s default otherwise.
    #[clap(long)]
    keep_alive_timeout_ms: Option<u64>,

    /// Set http2 KEEP_ALIVE_WHILE_IDLE. Uses hyper’s default otherwise.
    #[clap(long)]
    keep_alive_while_idle: Option<bool>,

    /// Set whether TCP keepalive messages are enabled on accepted connections.
    #[clap(long)]
    tcp_keepalive_ms: Option<u64>,

    /// Set the value of TCP_NODELAY option for accepted connections. Enabled by default.
    #[clap(long)]
    tcp_nodelay: Option<bool>,

    /// Apply a timeout to each request.
    #[clap(long)]
    timeout_ms: Option<u64>,

    /// Max message size before decoding
    #[clap(long, default_value_t = 64 * 1024 * 1024)]
    max_decoding_message_size: usize,
}

impl ArgsAppStreamGrpc {
    async fn connect(
        self,
        x_token: Option<Vec<u8>>,
    ) -> anyhow::Result<GrpcClient<impl Interceptor>> {
        let mut builder = GrpcClient::build_from_shared(self.endpoint)?
            .x_token(x_token)?
            .tls_config_native_roots(self.ca_certificate.as_ref())
            .await?
            .max_decoding_message_size(self.max_decoding_message_size);

        if let Some(duration) = self.connect_timeout_ms {
            builder = builder.connect_timeout(Duration::from_millis(duration));
        }
        if let Some(sz) = self.buffer_size {
            builder = builder.buffer_size(sz);
        }
        if let Some(enabled) = self.http2_adaptive_window {
            builder = builder.http2_adaptive_window(enabled);
        }
        if let Some(duration) = self.http2_keep_alive_interval_ms {
            builder = builder.http2_keep_alive_interval(Duration::from_millis(duration));
        }
        if let Some(sz) = self.initial_connection_window_size {
            builder = builder.initial_connection_window_size(sz);
        }
        if let Some(sz) = self.initial_stream_window_size {
            builder = builder.initial_stream_window_size(sz);
        }
        if let Some(duration) = self.keep_alive_timeout_ms {
            builder = builder.keep_alive_timeout(Duration::from_millis(duration));
        }
        if let Some(enabled) = self.keep_alive_while_idle {
            builder = builder.keep_alive_while_idle(enabled);
        }
        if let Some(duration) = self.tcp_keepalive_ms {
            builder = builder.tcp_keepalive(Some(Duration::from_millis(duration)));
        }
        if let Some(enabled) = self.tcp_nodelay {
            builder = builder.tcp_nodelay(enabled);
        }
        if let Some(duration) = self.timeout_ms {
            builder = builder.timeout(Duration::from_millis(duration));
        }

        builder.connect().await.map_err(Into::into)
    }

    async fn subscribe(
        self,
        replay_from_slot: Option<Slot>,
        filter: RichatFilter,
        x_token: Option<Vec<u8>>,
    ) -> anyhow::Result<SubscribeStreamInput> {
        let endpoint = self.endpoint.clone();
        let mut client = self.connect(x_token).await.context("failed to connect")?;
        info!("connected to {endpoint} over gRPC");

        let version = client.get_version().await?;
        info!("version: {}", version.version);

        let stream = client
            .subscribe_richat(GrpcSubscribeRequest {
                replay_from_slot,
                filter: Some(filter),
            })
            .await
            .context("failed to subscribe")?;
        info!("subscribed");

        Ok(stream.map_err(Into::into).boxed())
    }
}

fn convert_prost_to_raw(msg: &SubscribeUpdate) -> anyhow::Result<Option<Vec<u8>>> {
    let Some(created_at) = msg.created_at else {
        return Ok(None);
    };

    Ok(Some(match &msg.update_oneof {
        Some(UpdateOneof::Account(SubscribeUpdateAccount {
            slot,
            account: Some(account),
            bank_id,
            ..
        })) => {
            let txn = account
                .txn_signature
                .as_ref()
                .map(|signature| {
                    Ok::<_, anyhow::Error>(SanitizedTransaction::new_for_tests(
                        SanitizedMessage::Legacy(LegacyMessage::new(
                            Message::default(),
                            &HashSet::new(),
                        )),
                        vec![signature.as_slice().try_into()?],
                        false,
                    ))
                })
                .transpose()
                .context("failed to create txn")?;
            let msg = ProtobufMessage::Account {
                slot: *slot,
                bank_id: *bank_id,
                account: &ReplicaAccountInfoV3 {
                    pubkey: account.pubkey.as_ref(),
                    lamports: account.lamports,
                    owner: account.owner.as_ref(),
                    executable: account.executable,
                    rent_epoch: account.rent_epoch,
                    data: &account.data,
                    write_version: account.write_version,
                    txn: txn.as_ref(),
                },
            };
            msg.encode_with_timestamp(ProtobufEncoder::Raw, created_at)
        }
        Some(UpdateOneof::Slot(SubscribeUpdateSlot {
            slot,
            parent,
            status,
            dead_error,
            bank_id,
        })) => {
            let msg = ProtobufMessage::Slot {
                slot: *slot,
                bank_id: *bank_id,
                parent: *parent,
                status: &match SlotStatus::try_from(*status) {
                    Ok(SlotStatus::SlotProcessed) => GeyserSlotStatus::Processed,
                    Ok(SlotStatus::SlotConfirmed) => GeyserSlotStatus::Confirmed,
                    Ok(SlotStatus::SlotFinalized) => GeyserSlotStatus::Rooted,
                    Ok(SlotStatus::SlotFirstShredReceived) => GeyserSlotStatus::FirstShredReceived,
                    Ok(SlotStatus::SlotCompleted) => GeyserSlotStatus::Completed,
                    Ok(SlotStatus::SlotCreatedBank) => GeyserSlotStatus::CreatedBank,
                    Ok(SlotStatus::SlotDead) => {
                        GeyserSlotStatus::Dead(dead_error.clone().unwrap_or_default())
                    }
                    Err(value) => anyhow::bail!("invalid status: {value}"),
                },
            };
            msg.encode_with_timestamp(ProtobufEncoder::Raw, created_at)
        }
        Some(UpdateOneof::Transaction(SubscribeUpdateTransaction {
            transaction: Some(tx),
            slot,
            bank_id,
        })) => {
            let tx_with_meta = match convert_from::create_tx_with_meta(tx.clone())
                .map_err(|error| anyhow::anyhow!(error))?
            {
                TransactionWithStatusMeta::Complete(tx_with_meta) => tx_with_meta,
                TransactionWithStatusMeta::MissingMetadata(_) => {
                    anyhow::bail!("missing transaction metadata")
                }
            };
            let versioned_transaction = tx_with_meta.transaction;
            let meta = tx_with_meta.meta;
            // the geyser interface borrows every nested slice, so build each level bottom-up
            let inner_instruction_vecs = meta.inner_instructions.as_ref().map(|ixs| {
                ixs.iter()
                    .map(|ixs| {
                        ixs.instructions
                            .iter()
                            .map(|ix| mirror::InnerInstruction {
                                instruction: &ix.instruction,
                                stack_height: ix.stack_height,
                            })
                            .collect::<Vec<_>>()
                    })
                    .collect::<Vec<_>>()
            });
            let inner_instructions = meta
                .inner_instructions
                .as_ref()
                .zip(inner_instruction_vecs.as_ref())
                .map(|(ixs, instructions)| {
                    ixs.iter()
                        .zip(instructions)
                        .map(|(ixs, instructions)| mirror::InnerInstructions {
                            index: ixs.index,
                            instructions,
                        })
                        .collect::<Vec<_>>()
                });
            let log_messages = meta
                .log_messages
                .as_ref()
                .map(|logs| logs.iter().map(String::as_str).collect::<Vec<_>>());
            let pre_token_balances = meta
                .pre_token_balances
                .as_deref()
                .map(mirror_token_balances);
            let post_token_balances = meta
                .post_token_balances
                .as_deref()
                .map(mirror_token_balances);
            let rewards = meta.rewards.as_deref().map(mirror_rewards);
            let transaction_status_meta = mirror::TransactionStatusMeta {
                status: meta.status.as_ref().map(|_| ()),
                fee: meta.fee,
                pre_balances: &meta.pre_balances,
                post_balances: &meta.post_balances,
                inner_instructions: inner_instructions.as_deref(),
                log_messages: log_messages.as_deref(),
                pre_token_balances: pre_token_balances.as_deref(),
                post_token_balances: post_token_balances.as_deref(),
                rewards: rewards.as_deref(),
                loaded_addresses: &meta.loaded_addresses,
                return_data: meta.return_data.as_ref().map(|return_data| {
                    mirror::TransactionReturnData {
                        program_id: return_data.program_id,
                        data: &return_data.data,
                    }
                }),
                compute_units_consumed: meta.compute_units_consumed,
                cost_units: meta.cost_units,
            };
            let signature = tx
                .signature
                .as_slice()
                .try_into()
                .context("failed to create signature")?;
            let message_hash = versioned_transaction.message.hash();

            let msg = ProtobufMessage::Transaction {
                slot: *slot,
                bank_id: *bank_id,
                transaction: &ReplicaTransactionInfoV4 {
                    signature: &signature,
                    message_hash: &message_hash,
                    is_vote: tx.is_vote,
                    transaction: &versioned_transaction,
                    transaction_status_meta: &transaction_status_meta,
                    index: tx.index as usize,
                },
            };
            msg.encode_with_timestamp(ProtobufEncoder::Raw, created_at)
        }
        Some(UpdateOneof::Entry(entry)) => {
            let msg = ProtobufMessage::Entry {
                bank_id: entry.bank_id,
                entry: &ReplicaEntryInfoV2 {
                    slot: entry.slot,
                    index: entry.index as usize,
                    num_hashes: entry.num_hashes,
                    hash: entry.hash.as_ref(),
                    executed_transaction_count: entry.executed_transaction_count,
                    starting_transaction_index: entry.starting_transaction_index as usize,
                },
            };
            msg.encode_with_timestamp(ProtobufEncoder::Raw, created_at)
        }
        Some(UpdateOneof::BlockMeta(meta)) => {
            let rewards = convert_from::create_rewards_obj(
                meta.rewards
                    .clone()
                    .ok_or(anyhow::anyhow!("no rewards message"))?,
            )
            .map_err(|error| anyhow::anyhow!(error))?;
            let rewards_list = mirror_rewards(&rewards.rewards);
            let msg = ProtobufMessage::BlockMeta {
                bank_id: meta.bank_id,
                blockinfo: &ReplicaBlockInfoV5 {
                    parent_slot: meta.parent_slot,
                    slot: meta.slot,
                    parent_blockhash: &meta.parent_blockhash,
                    blockhash: &meta.blockhash,
                    rewards: &mirror::RewardsAndNumPartitions {
                        rewards: &rewards_list,
                        num_partitions: rewards.num_partitions,
                    },
                    block_time: meta.block_time.map(|b| b.timestamp),
                    block_height: meta.block_height.map(|b| b.block_height),
                    executed_transaction_count: meta.executed_transaction_count,
                    entry_count: meta.entries_count,
                },
            };
            msg.encode_with_timestamp(ProtobufEncoder::Raw, created_at)
        }
        _ => return Ok(None),
    }))
}

fn mirror_rewards(rewards: &[Reward]) -> Vec<mirror::Reward<'_>> {
    rewards
        .iter()
        .map(|reward| mirror::Reward {
            pubkey: &reward.pubkey,
            lamports: reward.lamports,
            post_balance: reward.post_balance,
            reward_type: reward.reward_type,
            commission: reward.commission,
            commission_bps: reward.commission_bps,
        })
        .collect()
}

fn mirror_token_balances(
    balances: &[TransactionTokenBalance],
) -> Vec<mirror::TransactionTokenBalance<'_>> {
    balances
        .iter()
        .map(|balance| mirror::TransactionTokenBalance {
            account_index: balance.account_index,
            mint: &balance.mint,
            ui_token_amount: mirror::UiTokenAmount {
                ui_amount: balance.ui_token_amount.ui_amount,
                decimals: balance.ui_token_amount.decimals,
                amount: &balance.ui_token_amount.amount,
                ui_amount_string: &balance.ui_token_amount.ui_amount_string,
            },
            owner: &balance.owner,
            program_id: &balance.program_id,
        })
        .collect()
}
