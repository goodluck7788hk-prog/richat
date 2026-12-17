#![no_main]

use {
    agave_geyser_plugin_interface::{
        geyser_plugin_interface::ReplicaTransactionInfoV4, transaction_status_meta as mirror,
    },
    arbitrary::Arbitrary,
    richat_plugin_agave::protobuf::ProtobufMessage,
    solana_account_decoder::parse_token::UiTokenAmount,
    solana_hash::{HASH_BYTES, Hash},
    solana_instruction_error::InstructionError,
    solana_message::{
        LegacyMessage, MessageHeader, VersionedMessage, compiled_instruction::CompiledInstruction,
        legacy, v0,
    },
    solana_pubkey::{PUBKEY_BYTES, Pubkey},
    solana_signature::{SIGNATURE_BYTES, Signature},
    solana_transaction::versioned::VersionedTransaction,
    solana_transaction_context::transaction::TransactionReturnData,
    solana_transaction_error::TransactionError,
    solana_transaction_status::{
        InnerInstruction, InnerInstructions, Reward, RewardType, TransactionStatusMeta,
        TransactionTokenBalance,
    },
    std::{borrow::Cow, time::SystemTime},
};

#[derive(Debug, Clone, Arbitrary)]
struct FuzzMessageHeader {
    num_required_signatures: u8,
    num_readonly_signed_accounts: u8,
    num_readonly_unsigned_accounts: u8,
}

impl From<FuzzMessageHeader> for MessageHeader {
    fn from(value: FuzzMessageHeader) -> Self {
        MessageHeader {
            num_required_signatures: value.num_required_signatures,
            num_readonly_signed_accounts: value.num_readonly_signed_accounts,
            num_readonly_unsigned_accounts: value.num_readonly_unsigned_accounts,
        }
    }
}

#[derive(Debug, Clone, Arbitrary)]
struct FuzzCompiledInstruction {
    program_id_index: u8,
    accounts: Vec<u8>,
    data: Vec<u8>,
}

impl From<FuzzCompiledInstruction> for CompiledInstruction {
    fn from(fuzz: FuzzCompiledInstruction) -> Self {
        Self {
            program_id_index: fuzz.program_id_index,
            accounts: fuzz.accounts,
            data: fuzz.data,
        }
    }
}

#[derive(Debug, Clone, Arbitrary)]
struct FuzzLegacyMessageInner {
    header: FuzzMessageHeader,
    account_keys: Vec<[u8; PUBKEY_BYTES]>,
    recent_blockhash: [u8; HASH_BYTES],
    instructions: Vec<FuzzCompiledInstruction>,
}

impl From<FuzzLegacyMessageInner> for legacy::Message {
    fn from(fuzz: FuzzLegacyMessageInner) -> Self {
        Self {
            header: fuzz.header.into(),
            account_keys: fuzz
                .account_keys
                .into_iter()
                .map(Pubkey::new_from_array)
                .collect(),
            recent_blockhash: Hash::new_from_array(fuzz.recent_blockhash),
            instructions: fuzz.instructions.into_iter().map(Into::into).collect(),
        }
    }
}

#[derive(Debug, Arbitrary)]
struct FuzzLegacyMessage {
    message: FuzzLegacyMessageInner,
    is_writable_account_cache: Vec<bool>,
}

impl From<FuzzLegacyMessage> for LegacyMessage<'static> {
    fn from(fuzz: FuzzLegacyMessage) -> Self {
        Self {
            message: Cow::Owned(fuzz.message.into()),
            is_writable_account_cache: fuzz.is_writable_account_cache,
        }
    }
}

#[derive(Debug, Clone, Arbitrary)]
struct FuzzLoadedMessageInner {
    header: FuzzMessageHeader,
    account_keys: Vec<[u8; PUBKEY_BYTES]>,
    recent_blockhash: [u8; HASH_BYTES],
    instructions: Vec<FuzzCompiledInstruction>,
    address_table_lookups: Vec<FuzzMessageAddressTableLookup>,
}

#[derive(Debug, Clone, Arbitrary)]
struct FuzzMessageAddressTableLookup {
    account_key: [u8; PUBKEY_BYTES],
    writable_indexes: Vec<u8>,
    readonly_indexes: Vec<u8>,
}

impl From<FuzzMessageAddressTableLookup> for v0::MessageAddressTableLookup {
    fn from(fuzz: FuzzMessageAddressTableLookup) -> Self {
        Self {
            account_key: Pubkey::new_from_array(fuzz.account_key),
            writable_indexes: fuzz.writable_indexes,
            readonly_indexes: fuzz.readonly_indexes,
        }
    }
}

impl From<FuzzLoadedMessageInner> for v0::Message {
    fn from(fuzz: FuzzLoadedMessageInner) -> Self {
        Self {
            header: fuzz.header.into(),
            account_keys: fuzz
                .account_keys
                .into_iter()
                .map(Pubkey::new_from_array)
                .collect(),
            recent_blockhash: Hash::new_from_array(fuzz.recent_blockhash),
            instructions: fuzz.instructions.into_iter().map(Into::into).collect(),
            address_table_lookups: fuzz
                .address_table_lookups
                .into_iter()
                .map(Into::into)
                .collect(),
        }
    }
}

#[derive(Debug, Clone, Arbitrary)]
struct FuzzLoadedAddresses {
    writable: Vec<[u8; PUBKEY_BYTES]>,
    readonly: Vec<[u8; PUBKEY_BYTES]>,
}

impl From<FuzzLoadedAddresses> for v0::LoadedAddresses {
    fn from(fuzz: FuzzLoadedAddresses) -> Self {
        Self {
            writable: fuzz
                .writable
                .into_iter()
                .map(Pubkey::new_from_array)
                .collect(),
            readonly: fuzz
                .readonly
                .into_iter()
                .map(Pubkey::new_from_array)
                .collect(),
        }
    }
}

#[derive(Debug, Arbitrary)]
struct FuzzLoadedMessage {
    message: FuzzLoadedMessageInner,
    loaded_addresses: FuzzLoadedAddresses,
    is_writable_account_cache: Vec<bool>,
}

impl From<FuzzLoadedMessage> for v0::LoadedMessage<'static> {
    fn from(fuzz: FuzzLoadedMessage) -> v0::LoadedMessage<'static> {
        Self {
            message: Cow::Owned(fuzz.message.into()),
            loaded_addresses: Cow::Owned(fuzz.loaded_addresses.into()),
            is_writable_account_cache: fuzz.is_writable_account_cache,
        }
    }
}

#[derive(Debug, Arbitrary)]
enum FuzzSanitizedMessage {
    Legacy(FuzzLegacyMessage),
    V0(FuzzLoadedMessage),
}

impl From<FuzzSanitizedMessage> for VersionedMessage {
    fn from(fuzz: FuzzSanitizedMessage) -> Self {
        match fuzz {
            FuzzSanitizedMessage::Legacy(legacy) => Self::Legacy(legacy.message.into()),
            FuzzSanitizedMessage::V0(v0) => Self::V0(v0.message.into()),
        }
    }
}

#[derive(Debug, Arbitrary)]
enum FuzzInstructionError {
    GenericError,
    InvalidArgument,
    InvalidInstructionData,
    InvalidAccountData,
    AccountDataTooSmall,
    InsufficientFunds,
    IncorrectProgramId,
    MissingRequiredSignature,
    AccountAlreadyInitialized,
    UninitializedAccount,
    UnbalancedInstruction,
    ModifiedProgramId,
    ExternalAccountLamportSpend,
    ExternalAccountDataModified,
    ReadonlyLamportChange,
    ReadonlyDataModified,
    DuplicateAccountIndex,
    ExecutableModified,
    RentEpochModified,
    NotEnoughAccountKeys,
    AccountDataSizeChanged,
    AccountNotExecutable,
    AccountBorrowFailed,
    AccountBorrowOutstanding,
    DuplicateAccountOutOfSync,
    Custom(u32),
    InvalidError,
    ExecutableDataModified,
    ExecutableLamportChange,
    ExecutableAccountNotRentExempt,
    UnsupportedProgramId,
    CallDepth,
    MissingAccount,
    ReentrancyNotAllowed,
    MaxSeedLengthExceeded,
    InvalidSeeds,
    InvalidRealloc,
    ComputationalBudgetExceeded,
    PrivilegeEscalation,
    ProgramEnvironmentSetupFailure,
    ProgramFailedToComplete,
    ProgramFailedToCompile,
    Immutable,
    IncorrectAuthority,
    BorshIoError,
    AccountNotRentExempt,
    InvalidAccountOwner,
    ArithmeticOverflow,
    UnsupportedSysvar,
    IllegalOwner,
    MaxAccountsDataAllocationsExceeded,
    MaxAccountsExceeded,
    MaxInstructionTraceLengthExceeded,
    BuiltinProgramsMustConsumeComputeUnits,
}

impl From<FuzzInstructionError> for InstructionError {
    fn from(fuzz: FuzzInstructionError) -> Self {
        use FuzzInstructionError::*;
        match fuzz {
            GenericError => Self::GenericError,
            InvalidArgument => Self::InvalidArgument,
            InvalidInstructionData => Self::InvalidInstructionData,
            InvalidAccountData => Self::InvalidAccountData,
            AccountDataTooSmall => Self::AccountDataTooSmall,
            InsufficientFunds => Self::InsufficientFunds,
            IncorrectProgramId => Self::IncorrectProgramId,
            MissingRequiredSignature => Self::MissingRequiredSignature,
            AccountAlreadyInitialized => Self::AccountAlreadyInitialized,
            UninitializedAccount => Self::UninitializedAccount,
            UnbalancedInstruction => Self::UnbalancedInstruction,
            ModifiedProgramId => Self::ModifiedProgramId,
            ExternalAccountLamportSpend => Self::ExternalAccountLamportSpend,
            ExternalAccountDataModified => Self::ExternalAccountDataModified,
            ReadonlyLamportChange => Self::ReadonlyLamportChange,
            ReadonlyDataModified => Self::ReadonlyDataModified,
            DuplicateAccountIndex => Self::DuplicateAccountIndex,
            ExecutableModified => Self::ExecutableModified,
            RentEpochModified => Self::RentEpochModified,
            #[allow(deprecated)]
            NotEnoughAccountKeys => Self::NotEnoughAccountKeys,
            AccountDataSizeChanged => Self::AccountDataSizeChanged,
            AccountNotExecutable => Self::AccountNotExecutable,
            AccountBorrowFailed => Self::AccountBorrowFailed,
            AccountBorrowOutstanding => Self::AccountBorrowOutstanding,
            DuplicateAccountOutOfSync => Self::DuplicateAccountOutOfSync,
            Custom(value) => Self::Custom(value),
            InvalidError => Self::InvalidError,
            ExecutableDataModified => Self::ExecutableDataModified,
            ExecutableLamportChange => Self::ExecutableLamportChange,
            ExecutableAccountNotRentExempt => Self::ExecutableAccountNotRentExempt,
            UnsupportedProgramId => Self::UnsupportedProgramId,
            CallDepth => Self::CallDepth,
            MissingAccount => Self::MissingAccount,
            ReentrancyNotAllowed => Self::ReentrancyNotAllowed,
            MaxSeedLengthExceeded => Self::MaxSeedLengthExceeded,
            InvalidSeeds => Self::InvalidSeeds,
            InvalidRealloc => Self::InvalidRealloc,
            ComputationalBudgetExceeded => Self::ComputationalBudgetExceeded,
            PrivilegeEscalation => Self::PrivilegeEscalation,
            ProgramEnvironmentSetupFailure => Self::ProgramEnvironmentSetupFailure,
            ProgramFailedToComplete => Self::ProgramFailedToComplete,
            ProgramFailedToCompile => Self::ProgramFailedToCompile,
            Immutable => Self::Immutable,
            IncorrectAuthority => Self::IncorrectAuthority,
            BorshIoError => Self::BorshIoError,
            AccountNotRentExempt => Self::AccountNotRentExempt,
            InvalidAccountOwner => Self::InvalidAccountOwner,
            ArithmeticOverflow => Self::ArithmeticOverflow,
            UnsupportedSysvar => Self::UnsupportedSysvar,
            IllegalOwner => Self::IllegalOwner,
            MaxAccountsDataAllocationsExceeded => Self::MaxAccountsDataAllocationsExceeded,
            MaxAccountsExceeded => Self::MaxAccountsExceeded,
            MaxInstructionTraceLengthExceeded => Self::MaxInstructionTraceLengthExceeded,
            BuiltinProgramsMustConsumeComputeUnits => Self::BuiltinProgramsMustConsumeComputeUnits,
        }
    }
}

#[derive(Debug, Arbitrary)]
enum FuzzTransactionError {
    AccountInUse,
    AccountLoadedTwice,
    AccountNotFound,
    ProgramAccountNotFound,
    InsufficientFundsForFee,
    InvalidAccountForFee,
    AlreadyProcessed,
    BlockhashNotFound,
    InstructionError(u8, FuzzInstructionError),
    CallChainTooDeep,
    MissingSignatureForFee,
    InvalidAccountIndex,
    SignatureFailure,
    InvalidProgramForExecution,
    SanitizeFailure,
    ClusterMaintenance,
    AccountBorrowOutstanding,
    WouldExceedMaxBlockCostLimit,
    UnsupportedVersion,
    InvalidWritableAccount,
    WouldExceedMaxAccountCostLimit,
    WouldExceedAccountDataBlockLimit,
    TooManyAccountLocks,
    AddressLookupTableNotFound,
    InvalidAddressLookupTableOwner,
    InvalidAddressLookupTableData,
    InvalidAddressLookupTableIndex,
    InvalidRentPayingAccount,
    WouldExceedMaxVoteCostLimit,
    WouldExceedAccountDataTotalLimit,
    DuplicateInstruction(u8),
    InsufficientFundsForRent { account_index: u8 },
    MaxLoadedAccountsDataSizeExceeded,
    InvalidLoadedAccountsDataSizeLimit,
    ResanitizationNeeded,
    ProgramExecutionTemporarilyRestricted { account_index: u8 },
    UnbalancedTransaction,
    ProgramCacheHitMaxLimit,
}

impl From<FuzzTransactionError> for TransactionError {
    fn from(fuzz: FuzzTransactionError) -> Self {
        use FuzzTransactionError::*;
        match fuzz {
            AccountInUse => Self::AccountInUse,
            AccountLoadedTwice => Self::AccountLoadedTwice,
            AccountNotFound => Self::AccountNotFound,
            ProgramAccountNotFound => Self::ProgramAccountNotFound,
            InsufficientFundsForFee => Self::InsufficientFundsForFee,
            InvalidAccountForFee => Self::InvalidAccountForFee,
            AlreadyProcessed => Self::AlreadyProcessed,
            BlockhashNotFound => Self::BlockhashNotFound,
            InstructionError(value, instruction_error) => {
                Self::InstructionError(value, instruction_error.into())
            }
            CallChainTooDeep => Self::CallChainTooDeep,
            MissingSignatureForFee => Self::MissingSignatureForFee,
            InvalidAccountIndex => Self::InvalidAccountIndex,
            SignatureFailure => Self::SignatureFailure,
            InvalidProgramForExecution => Self::InvalidProgramForExecution,
            SanitizeFailure => Self::SanitizeFailure,
            ClusterMaintenance => Self::ClusterMaintenance,
            AccountBorrowOutstanding => Self::AccountBorrowOutstanding,
            WouldExceedMaxBlockCostLimit => Self::WouldExceedMaxBlockCostLimit,
            UnsupportedVersion => Self::UnsupportedVersion,
            InvalidWritableAccount => Self::InvalidWritableAccount,
            WouldExceedMaxAccountCostLimit => Self::WouldExceedMaxAccountCostLimit,
            WouldExceedAccountDataBlockLimit => Self::WouldExceedAccountDataBlockLimit,
            TooManyAccountLocks => Self::TooManyAccountLocks,
            AddressLookupTableNotFound => Self::AddressLookupTableNotFound,
            InvalidAddressLookupTableOwner => Self::InvalidAddressLookupTableOwner,
            InvalidAddressLookupTableData => Self::InvalidAddressLookupTableData,
            InvalidAddressLookupTableIndex => Self::InvalidAddressLookupTableIndex,
            InvalidRentPayingAccount => Self::InvalidRentPayingAccount,
            WouldExceedMaxVoteCostLimit => Self::WouldExceedMaxVoteCostLimit,
            WouldExceedAccountDataTotalLimit => Self::WouldExceedAccountDataTotalLimit,
            DuplicateInstruction(value) => Self::DuplicateInstruction(value),
            InsufficientFundsForRent { account_index } => {
                Self::InsufficientFundsForRent { account_index }
            }
            MaxLoadedAccountsDataSizeExceeded => Self::MaxLoadedAccountsDataSizeExceeded,
            InvalidLoadedAccountsDataSizeLimit => Self::InvalidLoadedAccountsDataSizeLimit,
            ResanitizationNeeded => Self::ResanitizationNeeded,
            ProgramExecutionTemporarilyRestricted { account_index } => {
                Self::ProgramExecutionTemporarilyRestricted { account_index }
            }
            UnbalancedTransaction => Self::UnbalancedTransaction,
            ProgramCacheHitMaxLimit => Self::ProgramCacheHitMaxLimit,
        }
    }
}

#[derive(Debug, Arbitrary)]
struct FuzzInnerInstruction {
    instruction: FuzzCompiledInstruction,
    stack_height: Option<u32>,
}

impl From<FuzzInnerInstruction> for InnerInstruction {
    fn from(fuzz: FuzzInnerInstruction) -> Self {
        Self {
            instruction: fuzz.instruction.into(),
            stack_height: fuzz.stack_height,
        }
    }
}

#[derive(Debug, Arbitrary)]
struct FuzzInnerInstructions {
    index: u8,
    instructions: Vec<FuzzInnerInstruction>,
}

impl From<FuzzInnerInstructions> for InnerInstructions {
    fn from(fuzz: FuzzInnerInstructions) -> Self {
        Self {
            index: fuzz.index,
            instructions: fuzz.instructions.into_iter().map(Into::into).collect(),
        }
    }
}

#[derive(Debug, Arbitrary)]
struct FuzzUiTokenAmount {
    ui_amount: Option<f64>,
    decimals: u8,
    amount: String,
    ui_amount_string: String,
}

impl From<FuzzUiTokenAmount> for UiTokenAmount {
    fn from(fuzz: FuzzUiTokenAmount) -> Self {
        Self {
            ui_amount: fuzz.ui_amount,
            amount: fuzz.amount,
            decimals: fuzz.decimals,
            ui_amount_string: fuzz.ui_amount_string,
        }
    }
}

#[derive(Debug, Arbitrary)]
struct FuzzTransactionTokenBalance {
    account_index: u8,
    mint: String,
    ui_token_amount: FuzzUiTokenAmount,
    owner: String,
    program_id: String,
}

impl From<FuzzTransactionTokenBalance> for TransactionTokenBalance {
    fn from(fuzz: FuzzTransactionTokenBalance) -> Self {
        Self {
            account_index: fuzz.account_index,
            mint: fuzz.mint,
            ui_token_amount: fuzz.ui_token_amount.into(),
            owner: fuzz.owner,
            program_id: fuzz.program_id,
        }
    }
}

#[derive(Debug, Arbitrary)]
enum FuzzRewardType {
    Fee,
    Rent,
    Staking,
    Voting,
    DeactivatedStake = 5,
    VatDebit = 6,
    BlockRevenueSharing = 7,
}

impl From<FuzzRewardType> for RewardType {
    fn from(fuzz: FuzzRewardType) -> Self {
        match fuzz {
            FuzzRewardType::Fee => RewardType::Fee,
            FuzzRewardType::Rent => RewardType::Rent,
            FuzzRewardType::Staking => RewardType::Staking,
            FuzzRewardType::Voting => RewardType::Voting,
            FuzzRewardType::DeactivatedStake => RewardType::DeactivatedStake,
            FuzzRewardType::VatDebit => RewardType::VATDebit,
            FuzzRewardType::BlockRevenueSharing => RewardType::BlockRevenueSharing,
        }
    }
}

#[derive(Debug, Arbitrary)]
struct FuzzReward {
    pubkey: String,
    lamports: i64,
    post_balance: u64,
    reward_type: Option<FuzzRewardType>,
    commission: Option<u8>,
    commission_bps: Option<u16>,
}

impl From<FuzzReward> for Reward {
    fn from(fuzz: FuzzReward) -> Self {
        Self {
            pubkey: fuzz.pubkey,
            lamports: fuzz.lamports,
            post_balance: fuzz.post_balance,
            reward_type: fuzz.reward_type.map(Into::into),
            commission: fuzz.commission,
            commission_bps: fuzz.commission_bps,
        }
    }
}

#[derive(Debug, Arbitrary)]
struct FuzzTransactionReturnData {
    program_id: [u8; PUBKEY_BYTES],
    data: Vec<u8>,
}

impl From<FuzzTransactionReturnData> for TransactionReturnData {
    fn from(fuzz: FuzzTransactionReturnData) -> Self {
        Self {
            program_id: Pubkey::new_from_array(fuzz.program_id),
            data: fuzz.data,
        }
    }
}

#[derive(Debug, Arbitrary)]
struct FuzzTransactionStatusMeta {
    status: Result<(), FuzzTransactionError>,
    fee: u64,
    pre_balances: Vec<u64>,
    post_balances: Vec<u64>,
    inner_instructions: Option<Vec<FuzzInnerInstructions>>,
    log_messages: Option<Vec<String>>,
    pre_token_balances: Option<Vec<FuzzTransactionTokenBalance>>,
    post_token_balances: Option<Vec<FuzzTransactionTokenBalance>>,
    rewards: Option<Vec<FuzzReward>>,
    loaded_addresses: FuzzLoadedAddresses,
    return_data: Option<FuzzTransactionReturnData>,
    compute_units_consumed: Option<u64>,
    cost_units: Option<u64>,
}

impl From<FuzzTransactionStatusMeta> for TransactionStatusMeta {
    fn from(fuzz: FuzzTransactionStatusMeta) -> Self {
        Self {
            status: fuzz.status.map_err(Into::into),
            fee: fuzz.fee,
            pre_balances: fuzz.pre_balances,
            post_balances: fuzz.post_balances,
            inner_instructions: fuzz
                .inner_instructions
                .map(|inner_instructions| inner_instructions.into_iter().map(Into::into).collect()),
            log_messages: fuzz.log_messages,
            pre_token_balances: fuzz
                .pre_token_balances
                .map(|pre_token_balances| pre_token_balances.into_iter().map(Into::into).collect()),
            post_token_balances: fuzz.post_token_balances.map(|post_token_balances| {
                post_token_balances.into_iter().map(Into::into).collect()
            }),
            rewards: fuzz
                .rewards
                .map(|rewards| rewards.into_iter().map(Into::into).collect()),
            loaded_addresses: fuzz.loaded_addresses.into(),
            return_data: fuzz.return_data.map(Into::into),
            compute_units_consumed: fuzz.compute_units_consumed,
            cost_units: fuzz.cost_units,
        }
    }
}

#[derive(Debug, Arbitrary)]
struct FuzzTransaction {
    signature: [u8; SIGNATURE_BYTES],
    message_hash: [u8; HASH_BYTES],
    is_vote: bool,
    message: FuzzSanitizedMessage,
    transaction_status_meta: FuzzTransactionStatusMeta,
    index: usize,
}

#[derive(Debug, Arbitrary)]
struct FuzzTransactionMessage {
    slot: u64,
    transaction: FuzzTransaction,
    bank_id: u64,
}

libfuzzer_sys::fuzz_target!(|fuzz_message: FuzzTransactionMessage| {
    let signature = Signature::from(fuzz_message.transaction.signature);
    let versioned_transaction = VersionedTransaction {
        signatures: vec![signature],
        message: fuzz_message.transaction.message.into(),
    };
    let message_hash = Hash::new_from_array(fuzz_message.transaction.message_hash);

    let meta: TransactionStatusMeta = fuzz_message.transaction.transaction_status_meta.into();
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
        return_data: meta
            .return_data
            .as_ref()
            .map(|return_data| mirror::TransactionReturnData {
                program_id: return_data.program_id,
                data: &return_data.data,
            }),
        compute_units_consumed: meta.compute_units_consumed,
        cost_units: meta.cost_units,
    };

    let replica = ReplicaTransactionInfoV4 {
        signature: &signature,
        message_hash: &message_hash,
        is_vote: fuzz_message.transaction.is_vote,
        transaction: &versioned_transaction,
        transaction_status_meta: &transaction_status_meta,
        index: fuzz_message.transaction.index,
    };

    let message = ProtobufMessage::Transaction {
        bank_id: fuzz_message.bank_id,
        slot: fuzz_message.slot,
        transaction: &replica,
    };
    let created_at = SystemTime::now();

    let vec_prost = message.encode_prost(created_at);
    let vec_raw = message.encode_raw(created_at);

    assert_eq!(
        vec_prost,
        vec_raw,
        "prost hex: {}",
        const_hex::encode(&vec_prost)
    );
});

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
