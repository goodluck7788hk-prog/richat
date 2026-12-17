#![no_main]

use {
    agave_geyser_plugin_interface::{
        geyser_plugin_interface::ReplicaBlockInfoV5,
        transaction_status_meta::{Reward, RewardsAndNumPartitions},
    },
    arbitrary::Arbitrary,
    richat_plugin_agave::protobuf::ProtobufMessage,
    solana_transaction_status::RewardType,
    std::time::SystemTime,
};

#[derive(Debug, Clone, Copy, Arbitrary)]
#[repr(i32)]
pub enum FuzzRewardType {
    Fee = 1,
    Rent = 2,
    Staking = 3,
    Voting = 4,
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
pub struct FuzzReward {
    pubkey: String,
    lamports: i64,
    post_balance: u64,
    reward_type: Option<FuzzRewardType>,
    commission: Option<u8>,
    commission_bps: Option<u16>,
}

#[derive(Debug, Arbitrary)]
pub struct FuzzBlockMeta<'a> {
    parent_slot: u64,
    parent_blockhash: &'a str,
    slot: u64,
    blockhash: &'a str,
    rewards: Vec<FuzzReward>,
    num_partitions: Option<u64>,
    block_time: Option<i64>,
    block_height: Option<u64>,
    executed_transaction_count: u64,
    entry_count: u64,
    bank_id: u64,
}

libfuzzer_sys::fuzz_target!(|fuzz_blockmeta: FuzzBlockMeta| {
    let rewards = fuzz_blockmeta
        .rewards
        .iter()
        .map(|reward| Reward {
            pubkey: &reward.pubkey,
            lamports: reward.lamports,
            post_balance: reward.post_balance,
            reward_type: reward.reward_type.map(Into::into),
            commission: reward.commission,
            commission_bps: reward.commission_bps,
        })
        .collect::<Vec<_>>();
    let rewards_and_num_partitions = RewardsAndNumPartitions {
        rewards: &rewards,
        num_partitions: fuzz_blockmeta.num_partitions,
    };
    let blockinfo = ReplicaBlockInfoV5 {
        parent_slot: fuzz_blockmeta.parent_slot,
        parent_blockhash: fuzz_blockmeta.parent_blockhash,
        slot: fuzz_blockmeta.slot,
        blockhash: fuzz_blockmeta.blockhash,
        rewards: &rewards_and_num_partitions,
        block_time: fuzz_blockmeta.block_time,
        block_height: fuzz_blockmeta.block_height,
        executed_transaction_count: fuzz_blockmeta.executed_transaction_count,
        entry_count: fuzz_blockmeta.entry_count,
    };

    let message = ProtobufMessage::BlockMeta {
        bank_id: fuzz_blockmeta.bank_id,
        blockinfo: &blockinfo,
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
