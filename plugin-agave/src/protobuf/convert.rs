//! Converts the borrowed `transaction_status_meta` mirror types of the geyser plugin
//! interface to protobuf, for the `prost` encoder.
//!
//! `richat_proto::convert_to` does the same for the owned `solana_transaction_status`
//! types; the output must stay byte-identical to it (and to the raw encoder).

use {
    agave_geyser_plugin_interface::transaction_status_meta::{
        InnerInstruction, InnerInstructions, Reward, TransactionStatusMeta, TransactionTokenBalance,
    },
    richat_proto::{convert_to, solana::storage::confirmed_block as proto},
};

pub fn create_transaction_meta(meta: &TransactionStatusMeta<'_>) -> proto::TransactionStatusMeta {
    proto::TransactionStatusMeta {
        err: meta.status.err().map(|err| proto::TransactionError {
            err: bincode::serialize(err).expect("transaction error to serialize to bytes"),
        }),
        fee: meta.fee,
        pre_balances: meta.pre_balances.to_vec(),
        post_balances: meta.post_balances.to_vec(),
        inner_instructions: meta
            .inner_instructions
            .map(|ixs| ixs.iter().map(create_inner_instructions).collect())
            .unwrap_or_default(),
        inner_instructions_none: meta.inner_instructions.is_none(),
        log_messages: meta
            .log_messages
            .map(|logs| logs.iter().map(|log| (*log).to_owned()).collect())
            .unwrap_or_default(),
        log_messages_none: meta.log_messages.is_none(),
        pre_token_balances: meta
            .pre_token_balances
            .map(create_token_balances)
            .unwrap_or_default(),
        post_token_balances: meta
            .post_token_balances
            .map(create_token_balances)
            .unwrap_or_default(),
        rewards: meta.rewards.map(create_rewards).unwrap_or_default(),
        loaded_writable_addresses: convert_to::create_pubkeys(&meta.loaded_addresses.writable),
        loaded_readonly_addresses: convert_to::create_pubkeys(&meta.loaded_addresses.readonly),
        return_data: meta.return_data.map(|return_data| proto::ReturnData {
            program_id: return_data.program_id.to_bytes().into(),
            data: return_data.data.to_vec(),
        }),
        return_data_none: meta.return_data.is_none(),
        compute_units_consumed: meta.compute_units_consumed,
        cost_units: meta.cost_units,
    }
}

fn create_inner_instructions(instructions: &InnerInstructions<'_>) -> proto::InnerInstructions {
    proto::InnerInstructions {
        index: instructions.index as u32,
        instructions: instructions
            .instructions
            .iter()
            .map(create_inner_instruction)
            .collect(),
    }
}

fn create_inner_instruction(instruction: &InnerInstruction<'_>) -> proto::InnerInstruction {
    proto::InnerInstruction {
        program_id_index: instruction.instruction.program_id_index as u32,
        accounts: instruction.instruction.accounts.clone(),
        data: instruction.instruction.data.clone(),
        stack_height: instruction.stack_height,
    }
}

fn create_token_balances(balances: &[TransactionTokenBalance<'_>]) -> Vec<proto::TokenBalance> {
    balances
        .iter()
        .map(|balance| proto::TokenBalance {
            account_index: balance.account_index as u32,
            mint: balance.mint.to_owned(),
            ui_token_amount: Some(proto::UiTokenAmount {
                ui_amount: balance.ui_token_amount.ui_amount.unwrap_or_default(),
                decimals: balance.ui_token_amount.decimals as u32,
                amount: balance.ui_token_amount.amount.to_owned(),
                ui_amount_string: balance.ui_token_amount.ui_amount_string.to_owned(),
            }),
            owner: balance.owner.to_owned(),
            program_id: balance.program_id.to_owned(),
        })
        .collect()
}

pub fn create_rewards_obj(rewards: &[Reward<'_>], num_partitions: Option<u64>) -> proto::Rewards {
    proto::Rewards {
        rewards: create_rewards(rewards),
        num_partitions: num_partitions.map(convert_to::create_num_partitions),
    }
}

fn create_rewards(rewards: &[Reward<'_>]) -> Vec<proto::Reward> {
    rewards
        .iter()
        .map(|reward| proto::Reward {
            pubkey: reward.pubkey.to_owned(),
            lamports: reward.lamports,
            post_balance: reward.post_balance,
            reward_type: convert_to::create_reward_type(reward.reward_type) as i32,
            commission: reward.commission.map(|c| c.to_string()).unwrap_or_default(),
            commission_bps: reward
                .commission_bps
                .map(|c| c.to_string())
                .unwrap_or_default(),
        })
        .collect()
}
