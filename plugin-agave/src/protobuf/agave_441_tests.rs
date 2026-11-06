use {
    super::{ProtobufEncoder, ProtobufMessage},
    prost::Message as _,
    richat_benches::fixtures::{BANK_ID, generate_transactions, mirror_transaction_status_meta},
    richat_proto::{
        convert_from,
        geyser::{SubscribeUpdate, subscribe_update::UpdateOneof},
    },
    solana_transaction_error::TransactionError,
    solana_transaction_status::TransactionStatusMeta,
    std::time::SystemTime,
};

#[test]
fn borrowed_metadata_preserves_fee_compute_cost_and_new_errors() {
    let mut fixture = generate_transactions().into_iter().next().unwrap();
    let instruction_bailout = bincode::deserialize(&54_u32.to_le_bytes()).unwrap();
    for status in [
        Ok(()),
        Err(TransactionError::AccountNotFound),
        Err(TransactionError::BailOut),
        Err(TransactionError::InstructionError(255, instruction_bailout)),
    ] {
        for fee in [0, 5_000, u64::MAX] {
            for compute_units_consumed in [None, Some(0), Some(u64::MAX)] {
                for cost_units in [None, Some(0), Some(u64::MAX)] {
                    fixture.transaction_status_meta = TransactionStatusMeta {
                        status: status.clone(),
                        fee,
                        compute_units_consumed,
                        cost_units,
                        ..Default::default()
                    };
                    fixture.transaction_status_meta_mirror =
                        mirror_transaction_status_meta(fixture.transaction_status_meta.clone());
                    let (slot, replica) = fixture.to_replica();
                    let message = ProtobufMessage::Transaction {
                        slot,
                        transaction: &replica,
                        bank_id: BANK_ID,
                    };
                    let created_at = SystemTime::now();
                    let raw = message.encode_with_timestamp(ProtobufEncoder::Raw, created_at);
                    let mirror = message.encode_with_timestamp(ProtobufEncoder::Prost, created_at);
                    let owned = SubscribeUpdate {
                        filters: vec![],
                        update_oneof: Some(UpdateOneof::Transaction(fixture.to_prost())),
                        created_at: Some(created_at.into()),
                    };
                    assert_eq!(raw, mirror);
                    assert_eq!(raw, owned.encode_to_vec());
                    let Some(UpdateOneof::Transaction(update)) =
                        SubscribeUpdate::decode(raw.as_slice())
                            .unwrap()
                            .update_oneof
                    else {
                        panic!("expected transaction");
                    };
                    let meta = update.transaction.unwrap().meta.unwrap();
                    assert_eq!(meta.fee, fee);
                    assert_eq!(meta.compute_units_consumed, compute_units_consumed);
                    assert_eq!(meta.cost_units, cost_units);
                    assert_eq!(convert_from::create_tx_meta(meta).unwrap().status, status);
                }
            }
        }
    }
}

#[test]
fn bailout_error_wire_discriminants_are_append_only() {
    assert_eq!(
        bincode::serialize(&TransactionError::BailOut).unwrap(),
        39_u32.to_le_bytes()
    );
    let error: TransactionError = bincode::deserialize(&[8, 0, 0, 0, 255, 54, 0, 0, 0]).unwrap();
    assert_eq!(
        bincode::serialize(&error).unwrap(),
        [8, 0, 0, 0, 255, 54, 0, 0, 0]
    );
}
