use {
    super::*,
    prost::Message as _,
    richat_proto::geyser::{
        SubscribeUpdate, SubscribeUpdateAccount, SubscribeUpdateAccountInfo,
        SubscribeUpdateBlockFooter, SubscribeUpdateSlot, SubscribeUpdateTransaction,
        SubscribeUpdateTransactionInfo, subscribe_update::UpdateOneof,
    },
    serde_json::json,
    std::{fs, time::Instant},
};

// Join the real writer between sessions so reopening observes every queued record.
struct Journal {
    path: PathBuf,
    threads: SpawnedThreads,
}

impl Journal {
    fn new() -> anyhow::Result<Self> {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "richat-replay-cursor-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path)?;
        Ok(Self {
            path,
            threads: vec![],
        })
    }

    fn session(
        &mut self,
        run: impl FnOnce(&Messages, &mut Sender) -> anyhow::Result<()>,
    ) -> anyhow::Result<()> {
        let (mut messages, threads) = Messages::new(
            MessageParserEncoding::Prost,
            ConfigChannelInner {
                max_messages: 4,
                storage: Some(serde_json::from_str(
                    &json!({
                        "path": self.path,
                        "chunk_target_size": "1B",
                        "replay_threads": 0,
                    })
                    .to_string(),
                )?),
                ..Default::default()
            },
            true,
            true,
            false,
            CancellationToken::new(),
        )?;
        self.threads = threads;
        let (mut sender, _) = messages.to_sender(2)?;
        run(&messages, &mut sender)?;
        drop((sender, messages));
        self.join()
    }

    fn join(&mut self) -> anyhow::Result<()> {
        while let Some((name, thread)) = self.threads.pop() {
            if let Some(thread) = thread {
                thread
                    .join()
                    .map_err(|_| anyhow::anyhow!("{name} panicked"))??;
            }
        }
        Ok(())
    }
}

impl Drop for Journal {
    fn drop(&mut self) {
        let _ = self.join();
        let _ = fs::remove_dir_all(&self.path);
    }
}

fn push(sender: &mut Sender, update: UpdateOneof) -> anyhow::Result<()> {
    let bytes = SubscribeUpdate {
        update_oneof: Some(update),
        created_at: Some(Default::default()),
        ..Default::default()
    }
    .encode_to_vec();
    sender.push(
        DedupMode::MultiSource,
        "one",
        Message::parse(bytes.into(), MessageParserEncoding::Prost)?,
    )
}

fn status(slot: Slot, status: SlotStatus) -> UpdateOneof {
    UpdateOneof::Slot(SubscribeUpdateSlot {
        slot,
        bank_id: Some(slot),
        status: status as i32,
        ..Default::default()
    })
}

fn records_from(storage: &Storage, head: u64) -> anyhow::Result<Vec<(u64, ParsedMessage)>> {
    let mut records = vec![];
    for chunk in storage.read_messages_from_index(head, MessageParserEncoding::Prost) {
        for record in chunk? {
            records.push(record?);
        }
    }
    Ok(records)
}

#[test]
fn recovery_appends_after_a_trailing_finalization() -> anyhow::Result<()> {
    check_recovery(false, 2)
}

#[test]
fn recovery_appends_after_a_late_footer() -> anyhow::Result<()> {
    check_recovery(true, 3)
}

fn check_recovery(footer: bool, next: u64) -> anyhow::Result<()> {
    let mut journal = Journal::new()?;
    journal.session(|_, sender| {
        push(sender, status(100, SlotStatus::SlotCreatedBank))?;
        push(sender, status(99, SlotStatus::SlotFinalized))?;
        if footer {
            push(
                sender,
                UpdateOneof::BlockFooter(SubscribeUpdateBlockFooter {
                    slot: 99,
                    bank_id: 99,
                    bank_hash: vec![5; 32],
                    ..Default::default()
                }),
            )?;
        }
        assert_eq!(sender.index, next);
        Ok(())
    })?;
    journal.session(|messages, sender| {
        assert_eq!(sender.global_replay_from_slot.load(), Some(100));
        assert_eq!(sender.index, next);
        push(sender, status(100, SlotStatus::SlotCreatedBank))?;
        assert_eq!(sender.index, next, "replayed prefix was appended twice");
        push(sender, status(100, SlotStatus::SlotConfirmed))?;
        assert!(messages.subscribe(Some(100), None).is_err());
        assert!(matches!(
            messages.get_current_tail_with_replay(CommitmentLevel::Processed, Some(100)),
            Ok(IndexLocation::Storage(0))
        ));
        Ok(())
    })?;
    journal.session(|messages, sender| {
        assert_eq!(sender.index, next + 1);
        let storage = messages.storage.as_ref().unwrap();
        let records = records_from(storage, 0)?
            .into_iter()
            .map(|(index, message)| (index, message.slot(), message.as_str_type()))
            .collect::<Vec<_>>();
        let mut expected = vec![(0, 100, "slot"), (1, 99, "slot")];
        if footer {
            expected.push((2, 99, "blockfooter"));
        }
        expected.push((next, 100, "slot"));
        assert_eq!(records, expected);
        Ok(())
    })
}

#[test]
fn held_account_replays_from_its_first_persisted_output_after_eviction() -> anyhow::Result<()> {
    Journal::new()?.session(|messages, sender| {
        let signature = vec![3; 64];
        let account = UpdateOneof::Account(SubscribeUpdateAccount {
            slot: 100,
            bank_id: Some(7),
            account: Some(SubscribeUpdateAccountInfo {
                pubkey: vec![1; 32],
                owner: vec![2; 32],
                txn_signature: Some(signature.clone()),
                write_version: 42,
                ..Default::default()
            }),
            ..Default::default()
        });
        let processed = CommitmentLevel::Processed;
        let tail = messages.get_current_tail(processed);
        push(sender, account.clone())?;
        push(sender, account)?;
        assert_eq!(messages.get_current_tail(processed), tail);
        assert_eq!(sender.index, 0);
        assert!(!mutex_lock(&sender.replay).contains_key(&100));
        push(sender, status(101, SlotStatus::SlotCreatedBank))?;
        push(
            sender,
            UpdateOneof::Transaction(SubscribeUpdateTransaction {
                slot: 100,
                bank_id: 7,
                transaction: Some(SubscribeUpdateTransactionInfo {
                    signature,
                    transaction: Some(Default::default()),
                    meta: Some(Default::default()),
                    ..Default::default()
                }),
            }),
        )?;
        assert!(matches!(
            messages.get_current_tail_with_replay(processed, Some(100)),
            Ok(IndexLocation::Memory(head)) if head == tail + 2
        ));

        for slot in 102..=105 {
            push(sender, status(slot, SlotStatus::SlotCreatedBank))?;
        }
        let storage = messages.storage.as_ref().unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        while storage.first_slot_head(105..=105).is_none() {
            anyhow::ensure!(Instant::now() < deadline, "journal did not commit");
            std::thread::sleep(Duration::from_millis(2));
        }
        assert_eq!(storage.first_slot_head(100..=100), Some((100, 1)));
        assert!(messages.subscribe(Some(100), None).is_err());
        let replay = messages
            .get_current_tail_with_replay(processed, Some(100))
            .map_err(anyhow::Error::msg)?;
        let IndexLocation::Storage(head) = replay else {
            anyhow::bail!("expected disk replay after eviction, got {replay:?}");
        };
        assert_eq!(head, 1);
        assert_eq!(messages.get_first_available_slot(), Some(100));
        let records = records_from(storage, head)?;
        let [
            (1, ParsedMessage::Account(account)),
            (2, ParsedMessage::Transaction(tx)),
            ..,
        ] = records.as_slice()
        else {
            anyhow::bail!("expected the held account followed by its transaction");
        };
        assert_eq!((account.slot(), account.write_version()), (100, 1_000));
        assert_eq!(tx.slot(), 100);
        assert_eq!(account.txn_signature(), Some(tx.signature_ref()));
        Ok(())
    })
}
