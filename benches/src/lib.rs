pub mod fixtures {
    pub const BANK_ID: u64 = 123_456_789; // multi-byte varint

    use {
        agave_geyser_plugin_interface::{
            geyser_plugin_interface::{
                ReplicaAccountInfoV3, ReplicaBlockInfoV5, ReplicaEntryInfoV2,
                ReplicaTransactionInfoV4, SlotStatus as GeyserSlotStatus,
            },
            transaction_status_meta as mirror,
        },
        prost::Message,
        richat_proto::{
            convert_to,
            geyser::{
                SlotStatus, SubscribeUpdateAccount, SubscribeUpdateAccountInfo,
                SubscribeUpdateBlockMeta, SubscribeUpdateEntry, SubscribeUpdateSlot,
                SubscribeUpdateTransaction, SubscribeUpdateTransactionInfo,
            },
        },
        solana_clock::Slot,
        solana_hash::{HASH_BYTES, Hash},
        solana_message::{SimpleAddressLoader, v0::LoadedAddresses},
        solana_pubkey::Pubkey,
        solana_signature::Signature,
        solana_storage_proto::convert::generated,
        solana_transaction::{
            sanitized::{MessageHash, SanitizedTransaction},
            versioned::VersionedTransaction,
        },
        solana_transaction_status::{
            ConfirmedBlock, Reward, RewardsAndNumPartitions, TransactionStatusMeta,
        },
        std::{collections::HashSet, fs},
    };

    // Fixtures are generated once per process and borrowed by every replica, so the borrowed
    // geyser mirror types are built once and leaked rather than rebuilt on each `to_replica`.
    fn leak<T>(value: T) -> &'static T {
        Box::leak(Box::new(value))
    }

    fn leak_slice<T>(values: Vec<T>) -> &'static [T] {
        values.leak()
    }

    fn mirror_reward(reward: &'static Reward) -> mirror::Reward<'static> {
        mirror::Reward {
            pubkey: &reward.pubkey,
            lamports: reward.lamports,
            post_balance: reward.post_balance,
            reward_type: reward.reward_type,
            commission: reward.commission,
            commission_bps: reward.commission_bps,
        }
    }

    fn mirror_rewards(rewards: &'static [Reward]) -> &'static [mirror::Reward<'static>] {
        leak_slice(rewards.iter().map(mirror_reward).collect())
    }

    fn mirror_token_balances(
        balances: &'static [solana_transaction_status::TransactionTokenBalance],
    ) -> &'static [mirror::TransactionTokenBalance<'static>] {
        leak_slice(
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
                .collect(),
        )
    }

    pub fn mirror_transaction_status_meta(
        meta: TransactionStatusMeta,
    ) -> &'static mirror::TransactionStatusMeta<'static> {
        let meta = leak(meta);
        leak(mirror::TransactionStatusMeta {
            status: meta.status.as_ref().map(|_| ()),
            fee: meta.fee,
            pre_balances: &meta.pre_balances,
            post_balances: &meta.post_balances,
            inner_instructions: meta.inner_instructions.as_ref().map(|ixs| {
                leak_slice(
                    ixs.iter()
                        .map(|ixs| mirror::InnerInstructions {
                            index: ixs.index,
                            instructions: leak_slice(
                                ixs.instructions
                                    .iter()
                                    .map(|ix| mirror::InnerInstruction {
                                        instruction: &ix.instruction,
                                        stack_height: ix.stack_height,
                                    })
                                    .collect(),
                            ),
                        })
                        .collect(),
                )
            }),
            log_messages: meta
                .log_messages
                .as_ref()
                .map(|logs| leak_slice(logs.iter().map(String::as_str).collect())),
            pre_token_balances: meta
                .pre_token_balances
                .as_deref()
                .map(mirror_token_balances),
            post_token_balances: meta
                .post_token_balances
                .as_deref()
                .map(mirror_token_balances),
            rewards: meta.rewards.as_deref().map(mirror_rewards),
            loaded_addresses: &meta.loaded_addresses,
            return_data: meta.return_data.as_ref().map(|return_data| {
                mirror::TransactionReturnData {
                    program_id: return_data.program_id,
                    data: &return_data.data,
                }
            }),
            compute_units_consumed: meta.compute_units_consumed,
            cost_units: meta.cost_units,
        })
    }

    pub fn load_predefined_blocks() -> Vec<(Slot, ConfirmedBlock)> {
        fs::read_dir(concat!(env!("CARGO_MANIFEST_DIR"), "/fixtures/blocks"))
            .expect("failed to read `fixtures` directory")
            .map(|entry| {
                let entry = entry.expect("failed to read entry directory");
                let path = entry.path();

                let file_name = path.file_name().expect("failed to get fixture file name");
                let extension = path.extension().expect("failed to get fixture extension");
                let slot = file_name.to_str().expect("failed to stringify file name")
                    [0..extension.len()]
                    .parse::<u64>()
                    .expect("failed to parse file name");

                let data = fs::read(path).expect("failed to read fixture");
                let block = generated::ConfirmedBlock::decode(data.as_slice())
                    .expect("failed to decode fixture")
                    .try_into()
                    .expect("failed to parse block");

                (slot, block)
            })
            .collect::<Vec<_>>()
    }

    #[derive(Debug, Clone)]
    pub struct GeneratedAccount {
        pub pubkey: Pubkey,
        pub lamports: u64,
        pub owner: Pubkey,
        pub executable: bool,
        pub rent_epoch: u64,
        pub data: Vec<u8>,
        pub write_version: u64,
        pub transaction_signature: Option<SanitizedTransaction>,
        pub slot: Slot,
    }

    impl GeneratedAccount {
        pub fn to_replica(&self) -> (Slot, ReplicaAccountInfoV3<'_>) {
            let replica = ReplicaAccountInfoV3 {
                pubkey: self.pubkey.as_ref(),
                lamports: self.lamports,
                owner: self.owner.as_ref(),
                executable: self.executable,
                rent_epoch: self.rent_epoch,
                data: &self.data,
                write_version: self.write_version,
                txn: self.transaction_signature.as_ref(),
            };
            (self.slot, replica)
        }

        pub fn to_prost(&self) -> SubscribeUpdateAccount {
            SubscribeUpdateAccount {
                bank_id: Some(BANK_ID),
                account: Some(SubscribeUpdateAccountInfo {
                    pubkey: self.pubkey.as_ref().to_vec(),
                    lamports: self.lamports,
                    owner: self.owner.as_ref().to_vec(),
                    executable: self.executable,
                    rent_epoch: self.rent_epoch,
                    data: self.data.clone(),
                    write_version: self.write_version,
                    txn_signature: self
                        .transaction_signature
                        .as_ref()
                        .map(|transaction| transaction.signature().as_ref().to_vec()),
                }),
                slot: self.slot,
                is_startup: false,
            }
        }
    }

    pub fn generate_accounts() -> Vec<GeneratedAccount> {
        const PUBKEY: Pubkey =
            Pubkey::from_str_const("28Dncoh8nmzXYEGLUcBA5SUw5WDwDBn15uUCwrWBbyuu");
        const OWNER: Pubkey =
            Pubkey::from_str_const("5jrPJWVGrFvQ2V9wRZC3kHEZhxo9pmMir15x73oHT6mn");

        let blocks = load_predefined_blocks();
        let versioned_transaction = blocks
            .iter()
            .flat_map(|(_slot, confirmed_block)| {
                confirmed_block
                    .transactions
                    .iter()
                    .map(|tx| tx.get_transaction())
            })
            .next()
            .expect("failed to get first `VersionedTransaction`");
        let address_loader = match versioned_transaction.message.address_table_lookups() {
            Some(vec_atl) => SimpleAddressLoader::Enabled(LoadedAddresses {
                writable: vec_atl.iter().map(|atl| atl.account_key).collect(),
                readonly: vec_atl.iter().map(|atl| atl.account_key).collect(),
            }),
            None => SimpleAddressLoader::Disabled,
        };
        let sanitized_transaction = SanitizedTransaction::try_create(
            versioned_transaction,
            MessageHash::Compute, // message_hash
            None,                 // is_simple_vote_tx
            address_loader,
            &HashSet::new(), // reserved_account_keys
        )
        .expect("failed to create sanitized transaction");

        let mut accounts = Vec::new();
        for lamports in [0, 8123] {
            for executable in [true, false] {
                for rent_epoch in [0, 4242] {
                    for data in [
                        vec![],
                        vec![42; 165],
                        vec![42; 1024],
                        vec![42; 2 * 1024 * 1024],
                    ] {
                        for write_version in [0, 1] {
                            for transaction_signature in [None, Some(&sanitized_transaction)] {
                                for slot in [0, 310639056] {
                                    accounts.push(GeneratedAccount {
                                        pubkey: PUBKEY,
                                        lamports,
                                        owner: OWNER,
                                        executable,
                                        rent_epoch,
                                        data: data.to_owned(),
                                        write_version,
                                        transaction_signature: transaction_signature.cloned(),
                                        slot,
                                    })
                                }
                            }
                        }
                    }
                }
            }
        }

        accounts
    }

    #[derive(Debug, Clone)]
    pub struct GeneratedBlockMeta {
        slot: Slot,
        block: ConfirmedBlock,
        rewards: RewardsAndNumPartitions,
        rewards_mirror: &'static mirror::RewardsAndNumPartitions<'static>,
        entry_count: u64,
    }

    impl GeneratedBlockMeta {
        pub fn to_replica(&self) -> ReplicaBlockInfoV5<'_> {
            ReplicaBlockInfoV5 {
                parent_slot: self.block.parent_slot,
                slot: self.slot,
                parent_blockhash: &self.block.previous_blockhash,
                blockhash: &self.block.blockhash,
                rewards: self.rewards_mirror,
                block_time: self.block.block_time,
                block_height: self.block.block_height,
                executed_transaction_count: self.block.transactions.len() as u64,
                entry_count: self.entry_count,
            }
        }

        pub fn to_prost(&self) -> SubscribeUpdateBlockMeta {
            SubscribeUpdateBlockMeta {
                bank_id: BANK_ID,
                slot: self.slot,
                blockhash: self.block.blockhash.clone(),
                rewards: Some(convert_to::create_rewards_obj(
                    &self.rewards.rewards,
                    self.rewards.num_partitions,
                )),
                block_time: self.block.block_time.map(convert_to::create_timestamp),
                block_height: self.block.block_height.map(convert_to::create_block_height),
                parent_slot: self.block.parent_slot,
                parent_blockhash: self.block.previous_blockhash.clone(),
                executed_transaction_count: self.block.transactions.len() as u64,
                entries_count: self.entry_count,
            }
        }
    }

    pub fn generate_block_metas() -> Vec<GeneratedBlockMeta> {
        load_predefined_blocks()
            .into_iter()
            .flat_map(|(slot, block)| {
                let rewards = RewardsAndNumPartitions {
                    rewards: block.rewards.to_owned(),
                    num_partitions: block.num_partitions,
                };
                let rewards_mirror = leak(mirror::RewardsAndNumPartitions {
                    rewards: mirror_rewards(leak_slice(rewards.rewards.clone())),
                    num_partitions: rewards.num_partitions,
                });

                [
                    GeneratedBlockMeta {
                        slot,
                        block: block.clone(),
                        rewards: rewards.clone(),
                        rewards_mirror,
                        entry_count: 0,
                    },
                    GeneratedBlockMeta {
                        slot,
                        block,
                        rewards,
                        rewards_mirror,
                        entry_count: 42,
                    },
                ]
            })
            .collect::<Vec<_>>()
    }

    #[derive(Debug, Clone)]
    pub struct GeneratedEntry {
        pub slot: Slot,
        pub index: usize,
        pub num_hashes: u64,
        pub hash: Hash,
        pub executed_transaction_count: u64,
        pub starting_transaction_index: usize,
    }

    impl GeneratedEntry {
        pub fn to_replica(&self) -> ReplicaEntryInfoV2<'_> {
            ReplicaEntryInfoV2 {
                slot: self.slot,
                index: self.index,
                num_hashes: self.num_hashes,
                hash: self.hash.as_ref(),
                executed_transaction_count: self.executed_transaction_count,
                starting_transaction_index: self.starting_transaction_index,
            }
        }

        pub fn to_prost(&self) -> SubscribeUpdateEntry {
            SubscribeUpdateEntry {
                bank_id: BANK_ID,
                slot: self.slot,
                index: self.index as u64,
                num_hashes: self.num_hashes,
                hash: self.hash.as_ref().to_vec(),
                executed_transaction_count: self.executed_transaction_count,
                starting_transaction_index: self.starting_transaction_index as u64,
            }
        }
    }

    pub fn generate_entries() -> Vec<GeneratedEntry> {
        const ENTRY_HASHES: [Hash; 4] = [
            Hash::new_from_array([0; HASH_BYTES]),
            Hash::new_from_array([42; HASH_BYTES]),
            Hash::new_from_array([98; HASH_BYTES]),
            Hash::new_from_array([255; HASH_BYTES]),
        ];

        let mut entries = Vec::new();
        for slot in [0, 42, 310629080] {
            for index in [0, 42] {
                for num_hashes in [0, 128] {
                    for hash in &ENTRY_HASHES {
                        for executed_transaction_count in [0, 32] {
                            for starting_transaction_index in [0, 96, 1067] {
                                entries.push(GeneratedEntry {
                                    slot,
                                    index,
                                    num_hashes,
                                    hash: *hash,
                                    executed_transaction_count,
                                    starting_transaction_index,
                                });
                            }
                        }
                    }
                }
            }
        }
        entries
    }

    #[derive(Debug, Clone)]
    pub struct GeneratedSlot {
        pub slot: Slot,
        pub parent: Option<Slot>,
        pub status: GeyserSlotStatus,
    }

    impl GeneratedSlot {
        pub const fn to_replica(&self) -> (Slot, Option<Slot>, &GeyserSlotStatus) {
            (self.slot, self.parent, &self.status)
        }

        pub fn to_prost(&self) -> SubscribeUpdateSlot {
            SubscribeUpdateSlot {
                bank_id: Some(BANK_ID),
                slot: self.slot,
                parent: self.parent,
                status: match &self.status {
                    GeyserSlotStatus::Processed => SlotStatus::SlotProcessed,
                    GeyserSlotStatus::Rooted => SlotStatus::SlotFinalized,
                    GeyserSlotStatus::Confirmed => SlotStatus::SlotConfirmed,
                    GeyserSlotStatus::FirstShredReceived => SlotStatus::SlotFirstShredReceived,
                    GeyserSlotStatus::Completed => SlotStatus::SlotCompleted,
                    GeyserSlotStatus::CreatedBank => SlotStatus::SlotCreatedBank,
                    GeyserSlotStatus::Dead(_error) => SlotStatus::SlotDead,
                } as i32,
                dead_error: if let GeyserSlotStatus::Dead(error) = &self.status {
                    Some(error.clone())
                } else {
                    None
                },
            }
        }
    }

    pub fn generate_slots() -> Vec<GeneratedSlot> {
        let mut slots = Vec::new();
        for slot in [0, 42, 310629080] {
            for parent in [None, Some(0), Some(42)] {
                for status in [
                    GeyserSlotStatus::Processed,
                    GeyserSlotStatus::Rooted,
                    GeyserSlotStatus::Confirmed,
                    GeyserSlotStatus::FirstShredReceived,
                    GeyserSlotStatus::Completed,
                    GeyserSlotStatus::CreatedBank,
                    GeyserSlotStatus::Dead("".to_owned()),
                    GeyserSlotStatus::Dead("42".to_owned()),
                ] {
                    slots.push(GeneratedSlot {
                        slot,
                        parent,
                        status,
                    })
                }
            }
        }
        slots
    }

    #[derive(Debug, Clone)]
    pub struct GeneratedTransaction {
        pub slot: Slot,
        pub signature: Signature,
        pub message_hash: Hash,
        pub is_vote: bool,
        pub versioned_transaction: VersionedTransaction,
        pub transaction_status_meta: TransactionStatusMeta,
        pub transaction_status_meta_mirror: &'static mirror::TransactionStatusMeta<'static>,
        pub index: usize,
    }

    impl GeneratedTransaction {
        pub const fn to_replica(&self) -> (Slot, ReplicaTransactionInfoV4<'_>) {
            let replica = ReplicaTransactionInfoV4 {
                signature: &self.signature,
                message_hash: &self.message_hash,
                is_vote: self.is_vote,
                transaction: &self.versioned_transaction,
                transaction_status_meta: self.transaction_status_meta_mirror,
                index: self.index,
            };
            (self.slot, replica)
        }

        pub fn to_prost(&self) -> SubscribeUpdateTransaction {
            SubscribeUpdateTransaction {
                bank_id: BANK_ID,
                transaction: Some(SubscribeUpdateTransactionInfo {
                    signature: self.signature.as_ref().to_vec(),
                    is_vote: self.is_vote,
                    transaction: Some(convert_to::create_transaction(&self.versioned_transaction)),
                    meta: Some(convert_to::create_transaction_meta(
                        &self.transaction_status_meta,
                    )),
                    index: self.index as u64,
                }),
                slot: self.slot,
            }
        }
    }

    pub fn generate_transactions() -> Vec<GeneratedTransaction> {
        load_predefined_blocks()
            .into_iter()
            .flat_map(|(slot, block)| {
                let mut transactions = block
                    .transactions
                    .into_iter()
                    .enumerate()
                    .map(|(index, transaction)| {
                        let versioned_transaction = transaction.get_transaction();
                        let address_loader =
                            match versioned_transaction.message.address_table_lookups() {
                                Some(vec_atl) => SimpleAddressLoader::Enabled(LoadedAddresses {
                                    writable: vec_atl.iter().map(|atl| atl.account_key).collect(),
                                    readonly: vec_atl.iter().map(|atl| atl.account_key).collect(),
                                }),
                                None => SimpleAddressLoader::Disabled,
                            };
                        let sanitized_transaction = SanitizedTransaction::try_create(
                            versioned_transaction.clone(),
                            MessageHash::Compute, // message_hash
                            None,                 // is_simple_vote_tx
                            address_loader,
                            &HashSet::new(), // reserved_account_keys
                        )
                        .expect("failed to create sanitized transaction");

                        let transaction_status_meta = transaction
                            .get_status_meta()
                            .expect("failed to get transaction status meta");
                        GeneratedTransaction {
                            slot,
                            signature: *sanitized_transaction.signature(),
                            message_hash: *sanitized_transaction.message_hash(),
                            is_vote: sanitized_transaction.is_simple_vote_transaction(),
                            versioned_transaction,
                            transaction_status_meta_mirror: mirror_transaction_status_meta(
                                transaction_status_meta.clone(),
                            ),
                            transaction_status_meta,
                            index,
                        }
                    })
                    .collect::<Vec<_>>();

                if let Some(tx) = transactions.first() {
                    let mut tx = tx.clone();
                    tx.slot = 0;
                    transactions.push(tx);
                }

                transactions
            })
            .collect::<Vec<_>>()
    }
}
