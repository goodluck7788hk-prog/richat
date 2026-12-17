pub use self::{
    account::Account, block_meta::BlockMeta, entry::Entry, slot::Slot, transaction::Transaction,
};
use {
    agave_geyser_plugin_interface::transaction_status_meta::Reward,
    prost::{
        DecodeError, Message,
        bytes::{Buf, BufMut},
        encoding::{
            self, DecodeContext, WireType, encode_key, encode_varint, encoded_len_varint, key_len,
        },
    },
    solana_transaction_status::RewardType,
    std::ops::Deref,
};

mod account;
mod block_meta;
mod entry;
mod slot;
mod transaction;

const NUM_STRINGS: [&str; 256] = [
    "0", "1", "2", "3", "4", "5", "6", "7", "8", "9", "10", "11", "12", "13", "14", "15", "16",
    "17", "18", "19", "20", "21", "22", "23", "24", "25", "26", "27", "28", "29", "30", "31", "32",
    "33", "34", "35", "36", "37", "38", "39", "40", "41", "42", "43", "44", "45", "46", "47", "48",
    "49", "50", "51", "52", "53", "54", "55", "56", "57", "58", "59", "60", "61", "62", "63", "64",
    "65", "66", "67", "68", "69", "70", "71", "72", "73", "74", "75", "76", "77", "78", "79", "80",
    "81", "82", "83", "84", "85", "86", "87", "88", "89", "90", "91", "92", "93", "94", "95", "96",
    "97", "98", "99", "100", "101", "102", "103", "104", "105", "106", "107", "108", "109", "110",
    "111", "112", "113", "114", "115", "116", "117", "118", "119", "120", "121", "122", "123",
    "124", "125", "126", "127", "128", "129", "130", "131", "132", "133", "134", "135", "136",
    "137", "138", "139", "140", "141", "142", "143", "144", "145", "146", "147", "148", "149",
    "150", "151", "152", "153", "154", "155", "156", "157", "158", "159", "160", "161", "162",
    "163", "164", "165", "166", "167", "168", "169", "170", "171", "172", "173", "174", "175",
    "176", "177", "178", "179", "180", "181", "182", "183", "184", "185", "186", "187", "188",
    "189", "190", "191", "192", "193", "194", "195", "196", "197", "198", "199", "200", "201",
    "202", "203", "204", "205", "206", "207", "208", "209", "210", "211", "212", "213", "214",
    "215", "216", "217", "218", "219", "220", "221", "222", "223", "224", "225", "226", "227",
    "228", "229", "230", "231", "232", "233", "234", "235", "236", "237", "238", "239", "240",
    "241", "242", "243", "244", "245", "246", "247", "248", "249", "250", "251", "252", "253",
    "254", "255",
];

const fn u8_to_static_str(num: u8) -> &'static str {
    NUM_STRINGS[num as usize]
}

#[repr(transparent)]
#[derive(Debug)]
struct RewardWrapper<'a>(Reward<'a>);

impl<'a> RewardWrapper<'a> {
    const fn new<'b>(rewards: &'b [Reward<'a>]) -> &'b [Self] {
        // SAFETY: the compiler guarantees that
        // `align_of::<RewardWrapper>() == align_of::<Reward>()`,
        // `size_of::<RewardWrapper>() == size_of::<Reward>()`,
        // the alignment of `RewardWrapper` and `Reward` are identical.
        unsafe { std::mem::transmute(rewards) }
    }
}

impl<'a> Deref for RewardWrapper<'a> {
    type Target = Reward<'a>;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl Message for RewardWrapper<'_> {
    fn encode_raw(&self, buf: &mut impl BufMut)
    where
        Self: Sized,
    {
        if !self.pubkey.is_empty() {
            bytes_encode(1, self.pubkey.as_bytes(), buf);
        }
        if self.lamports != 0 {
            encoding::int64::encode(2, &self.lamports, buf);
        }
        if self.post_balance != 0 {
            encoding::uint64::encode(3, &self.post_balance, buf);
        }
        if self.reward_type.is_some() {
            encoding::int32::encode(4, &reward_type_as_i32(self.reward_type), buf);
        }
        if let Some(commission) = self.commission {
            bytes_encode(5, u8_to_static_str(commission).as_ref(), buf);
        }
        if let Some(mut commission_bps) = self.commission_bps {
            let mut digits = [0; 5];
            let mut start = digits.len();
            loop {
                start -= 1;
                digits[start] = b'0' + (commission_bps % 10) as u8;
                commission_bps /= 10;
                if commission_bps == 0 {
                    break;
                }
            }
            bytes_encode(6, &digits[start..], buf);
        }
    }

    fn encoded_len(&self) -> usize {
        (if !self.pubkey.is_empty() {
            bytes_encoded_len(1, self.pubkey.as_bytes())
        } else {
            0
        }) + if self.lamports != 0 {
            encoding::int64::encoded_len(2, &self.lamports)
        } else {
            0
        } + if self.post_balance != 0 {
            encoding::uint64::encoded_len(3, &self.post_balance)
        } else {
            0
        } + if self.reward_type.is_some() {
            encoding::int32::encoded_len(4, &reward_type_as_i32(self.reward_type))
        } else {
            0
        } + self.commission.map_or(0, |commission| {
            bytes_encoded_len(5, u8_to_static_str(commission).as_ref())
        }) + self.commission_bps.map_or(0, |commission_bps| {
            let digits = commission_bps.checked_ilog10().unwrap_or(0) as usize + 1;
            key_len(6) + encoded_len_varint(digits as u64) + digits
        })
    }

    fn clear(&mut self) {
        unimplemented!()
    }

    fn merge_field(
        &mut self,
        _tag: u32,
        _wire_type: WireType,
        _buf: &mut impl Buf,
        _ctx: DecodeContext,
    ) -> Result<(), DecodeError>
    where
        Self: Sized,
    {
        unimplemented!()
    }
}

#[inline]
pub const fn reward_type_as_i32(reward_type: Option<RewardType>) -> i32 {
    richat_proto::convert_to::create_reward_type(reward_type)
}

#[inline]
pub fn bytes_encode(tag: u32, value: &[u8], buf: &mut impl BufMut) {
    encode_key(tag, WireType::LengthDelimited, buf);
    encode_varint(value.len() as u64, buf);
    buf.put(value)
}

#[inline]
pub const fn bytes_encoded_len(tag: u32, value: &[u8]) -> usize {
    key_len(tag) + encoded_len_varint(value.len() as u64) + value.len()
}

#[cfg(test)]
mod tests {
    use {
        super::{RewardWrapper, reward_type_as_i32},
        crate::protobuf::convert,
        prost::Message as _,
        richat_proto::{convert_from, convert_to, solana::storage::confirmed_block as proto},
        solana_transaction_status::{Reward, RewardType},
    };

    #[test]
    fn reward_fidelity_preserves_enums_and_commission_bps_in_all_encoders() {
        for (reward_type, schema_type, expected_number) in [
            (None, proto::RewardType::Unspecified as i32, 0),
            (Some(RewardType::Fee), proto::RewardType::Fee as i32, 1),
            (Some(RewardType::Rent), proto::RewardType::Rent as i32, 2),
            (
                Some(RewardType::Staking),
                proto::RewardType::Staking as i32,
                3,
            ),
            (
                Some(RewardType::Voting),
                proto::RewardType::Voting as i32,
                4,
            ),
            (
                Some(RewardType::DeactivatedStake),
                proto::RewardType::DeactivatedStake as i32,
                5,
            ),
            (
                Some(RewardType::VATDebit),
                proto::RewardType::VatDebit as i32,
                6,
            ),
            (
                Some(RewardType::BlockRevenueSharing),
                convert_to::BLOCK_REVENUE_SHARING,
                7,
            ),
        ] {
            assert_eq!(schema_type, expected_number);
            assert_eq!(reward_type_as_i32(reward_type), expected_number);
            for (commission_bps, expected_commission_bps) in [
                (None, ""),
                (Some(0), "0"),
                (Some(9), "9"),
                (Some(10), "10"),
                (Some(99), "99"),
                (Some(100), "100"),
                (Some(999), "999"),
                (Some(1000), "1000"),
                (Some(1200), "1200"),
                (Some(9999), "9999"),
                (Some(10000), "10000"),
                (Some(65535), "65535"),
            ] {
                let reward = Reward {
                    pubkey: "11111111111111111111111111111111".to_owned(),
                    lamports: -17,
                    post_balance: 42,
                    reward_type,
                    commission: Some(0),
                    commission_bps,
                };
                let mirror_reward =
                    agave_geyser_plugin_interface::transaction_status_meta::Reward {
                        pubkey: &reward.pubkey,
                        lamports: reward.lamports,
                        post_balance: reward.post_balance,
                        reward_type: reward.reward_type,
                        commission: reward.commission,
                        commission_bps: reward.commission_bps,
                    };
                let mirror_rewards = std::slice::from_ref(&mirror_reward);
                let raw_reward = &RewardWrapper::new(mirror_rewards)[0];
                let mut raw_bytes = Vec::new();
                raw_reward.encode_raw(&mut raw_bytes);
                assert_eq!(raw_bytes.len(), raw_reward.encoded_len());
                let prost_reward = convert::create_rewards_obj(mirror_rewards, None)
                    .rewards
                    .pop()
                    .unwrap();
                let owned_reward = convert_to::create_reward(&reward);
                assert_eq!(prost_reward, owned_reward);
                assert_eq!(prost_reward.reward_type, expected_number);
                assert_eq!(prost_reward.commission_bps, expected_commission_bps);
                assert_eq!(raw_reward.encoded_len(), prost_reward.encoded_len());
                assert_eq!(raw_bytes, prost_reward.encode_to_vec());
                let decoded_raw = proto::Reward::decode(raw_bytes.as_slice()).unwrap();
                assert_eq!(decoded_raw, prost_reward);
                for encoded in [decoded_raw, prost_reward, owned_reward.clone()] {
                    let decoded = convert_from::create_reward(encoded).unwrap();
                    assert_eq!(decoded.reward_type, reward_type);
                    assert_eq!(decoded.commission, Some(0));
                    assert_eq!(decoded.commission_bps, commission_bps);
                    assert_eq!(convert_to::create_reward(&decoded), owned_reward);
                }
            }
        }
    }
}
