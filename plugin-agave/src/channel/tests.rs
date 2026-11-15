use {
    super::*,
    futures::task::noop_waker,
    prost::Message as _,
    richat_proto::geyser::{SubscribeUpdate, subscribe_update::UpdateOneof},
};

#[test]
fn repeated_pending_cycles_retain_small_waiter_capacity() {
    for waiters in [0, 1, 16, 17] {
        let sender = sender(128, 1_048_576);
        for slot in 1..=8 {
            let mut streams: Vec<_> = (0..waiters)
                .map(|_| sender.subscribe(None, None).unwrap())
                .collect();
            for stream in &mut streams {
                assert_eq!(poll_slot(stream), Poll::Pending);
            }
            push_slot(&sender, slot);
            for stream in &mut streams {
                assert_eq!(poll_slot(stream), Poll::Ready(Some(Ok(slot))));
            }
            assert!(sender.shared.state_lock().wakers.capacity() >= 16);
        }
    }
}

fn sender(max_messages: usize, max_bytes: usize) -> Sender {
    Sender::new(
        ConfigChannel {
            max_messages,
            max_bytes,
            ..ConfigChannel::default()
        },
        Arc::new(MaybeRecorder::Noop),
    )
}

fn push_slot(sender: &Sender, slot: Slot) {
    sender.push(
        ProtobufMessage::Slot {
            slot,
            parent: None,
            status: &SlotStatus::Processed,
            bank_id: None,
        },
        ProtobufEncoder::Raw,
    );
}

fn poll_slot(stream: &mut RecvStream) -> Poll<Option<Result<Slot, RecvError>>> {
    let waker = noop_waker();
    stream
        .as_mut()
        .poll_next(&mut Context::from_waker(&waker))
        .map(|message| {
            message.map(|message| {
                message.map(|bytes| {
                    let update = SubscribeUpdate::decode(bytes.as_slice()).unwrap();
                    match update.update_oneof.unwrap() {
                        UpdateOneof::Slot(message) => message.slot,
                        _ => panic!("expected slot"),
                    }
                })
            })
        })
}

#[test]
fn live_subscription_before_first_message_survives_ring_wrap() {
    let sender = sender(4, 1_048_576);
    let mut stream = sender.subscribe(None, None).unwrap();
    assert_eq!(poll_slot(&mut stream), Poll::Pending);
    for slot in 1..=32 {
        push_slot(&sender, slot);
        assert_eq!(poll_slot(&mut stream), Poll::Ready(Some(Ok(slot))));
        assert_eq!(poll_slot(&mut stream), Poll::Pending);
    }
}

#[test]
fn live_subscription_does_not_replay_existing_tail() {
    let sender = sender(4, 1_048_576);
    push_slot(&sender, 1);
    let mut stream = sender.subscribe(None, None).unwrap();
    assert_eq!(poll_slot(&mut stream), Poll::Pending);
    push_slot(&sender, 2);
    assert_eq!(poll_slot(&mut stream), Poll::Ready(Some(Ok(2))));
}

#[test]
fn explicit_replay_includes_first_and_latest_message() {
    let sender = sender(4, 1_048_576);
    for slot in 10..=12 {
        push_slot(&sender, slot);
    }
    let mut stream = sender.subscribe(Some(10), None).unwrap();
    for slot in 10..=12 {
        assert_eq!(poll_slot(&mut stream), Poll::Ready(Some(Ok(slot))));
    }
    assert_eq!(poll_slot(&mut stream), Poll::Pending);
}

#[test]
fn overwritten_receiver_reports_lagged_instead_of_skipping() {
    let sender = sender(4, 1_048_576);
    push_slot(&sender, 1);
    let mut stream = sender.subscribe(Some(1), None).unwrap();
    for slot in 2..=8 {
        push_slot(&sender, slot);
    }
    assert_eq!(
        poll_slot(&mut stream),
        Poll::Ready(Some(Err(RecvError::Lagged)))
    );
    assert_eq!(poll_slot(&mut stream), Poll::Ready(None));
}

#[test]
fn byte_eviction_reports_lagged_before_ring_wrap() {
    let sender = sender(64, 64);
    push_slot(&sender, 1);
    let mut stream = sender.subscribe(Some(1), None).unwrap();
    for slot in 2..=16 {
        push_slot(&sender, slot);
    }
    assert!(sender.shared.state_lock().tail < 128);
    assert_eq!(
        poll_slot(&mut stream),
        Poll::Ready(Some(Err(RecvError::Lagged)))
    );
}

struct ReentrantWake {
    sender: Sender,
    wakes: std::sync::atomic::AtomicUsize,
}

impl std::task::Wake for ReentrantWake {
    fn wake(self: Arc<Self>) {
        assert!(self.sender.shared.state.try_lock().is_ok());
        drop(self.sender.subscribe(None, None).unwrap());
        self.wakes.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
}

#[test]
fn push_wakes_reentrant_receiver_after_unlocking_state() {
    let sender = sender(4, 1_048_576);
    let mut stream = sender.subscribe(None, None).unwrap();
    let wake = Arc::new(ReentrantWake {
        sender: sender.clone(),
        wakes: std::sync::atomic::AtomicUsize::new(0),
    });
    let waker = Waker::from(Arc::clone(&wake));
    assert!(
        stream
            .as_mut()
            .poll_next(&mut Context::from_waker(&waker))
            .is_pending()
    );
    push_slot(&sender, 1);
    assert_eq!(wake.wakes.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert_eq!(poll_slot(&mut stream), Poll::Ready(Some(Ok(1))));
}

#[test]
fn close_wakes_reentrant_receiver_after_unlocking_state() {
    let sender = sender(4, 1_048_576);
    let mut stream = sender.subscribe(None, None).unwrap();
    let wake = Arc::new(ReentrantWake {
        sender: sender.clone(),
        wakes: std::sync::atomic::AtomicUsize::new(0),
    });
    let waker = Waker::from(Arc::clone(&wake));
    assert!(
        stream
            .as_mut()
            .poll_next(&mut Context::from_waker(&waker))
            .is_pending()
    );
    sender.close();
    assert_eq!(wake.wakes.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert_eq!(
        poll_slot(&mut stream),
        Poll::Ready(Some(Err(RecvError::Closed)))
    );
}

#[test]
fn ring_eviction_releases_payloads_and_preserves_inclusive_accounting() {
    let sender = sender(4, 1_048_576);
    push_slot(&sender, 1);
    let first = {
        let state = sender.shared.state_lock();
        let item = sender.shared.buffer_idx(sender.shared.get_idx(state.head));
        Arc::downgrade(&item.data.as_ref().unwrap().1)
    };
    for slot in 2..=5 {
        push_slot(&sender, slot);
    }
    assert!(first.upgrade().is_none());
    let state = sender.shared.state_lock();
    assert_eq!(state.tail.wrapping_sub(state.head).wrapping_add(1), 4);
    let stored_bytes: usize = sender
        .shared
        .buffer
        .iter()
        .map(|item| {
            item.lock()
                .unwrap()
                .data
                .as_ref()
                .map_or(0, |(_, data)| data.len())
        })
        .sum();
    assert_eq!(state.bytes_total, stored_bytes);
    assert_eq!(
        state.slots.keys().copied().collect::<Vec<_>>(),
        vec![2, 3, 4, 5]
    );
}

#[test]
fn byte_eviction_releases_payloads_and_keeps_accounting_exact() {
    let sender = sender(64, 80);
    push_slot(&sender, 1);
    let first = {
        let state = sender.shared.state_lock();
        let item = sender.shared.buffer_idx(sender.shared.get_idx(state.head));
        Arc::downgrade(&item.data.as_ref().unwrap().1)
    };
    for slot in 2..=32 {
        push_slot(&sender, slot);
        let state = sender.shared.state_lock();
        let retained: Vec<_> = sender
            .shared
            .buffer
            .iter()
            .filter_map(|item| {
                item.lock()
                    .unwrap()
                    .data
                    .as_ref()
                    .map(|(_, data)| data.len())
            })
            .collect();
        assert_eq!(state.bytes_total, retained.iter().sum::<usize>());
        assert!(state.bytes_total < 80);
        assert_eq!(
            state.tail.wrapping_sub(state.head).wrapping_add(1),
            retained.len() as u64
        );
    }
    assert!(first.upgrade().is_none());
}

#[test]
fn repaired_parent_status_does_not_inherit_child_bank_id() {
    let sender = sender(8, 1_048_576);
    for (slot, parent, status, bank_id) in [
        (9, Some(8), SlotStatus::Processed, 101),
        (10, Some(9), SlotStatus::Processed, 202),
        (10, Some(9), SlotStatus::Confirmed, 202),
    ] {
        sender.push(
            ProtobufMessage::Slot {
                slot,
                parent,
                status: &status,
                bank_id: Some(bank_id),
            },
            ProtobufEncoder::Raw,
        );
    }
    let mut stream = sender.subscribe(Some(9), None).unwrap();
    let waker = noop_waker();
    for (slot, bank_id) in [(9, Some(101)), (10, Some(202)), (9, None), (10, Some(202))] {
        let Poll::Ready(Some(Ok(bytes))) =
            stream.as_mut().poll_next(&mut Context::from_waker(&waker))
        else {
            panic!("expected slot")
        };
        let Some(UpdateOneof::Slot(update)) = SubscribeUpdate::decode(bytes.as_slice())
            .unwrap()
            .update_oneof
        else {
            panic!("expected slot")
        };
        assert_eq!((update.slot, update.bank_id), (slot, bank_id));
    }
    assert_eq!(poll_slot(&mut stream), Poll::Pending);
}

#[test]
fn entry_filter_also_suppresses_parent_markers() {
    use {
        agave_geyser_plugin_interface::geyser_plugin_interface::{
            ReplicaEntryInfoV2, ReplicaEntryUpdateParentInfo,
        },
        solana_hash::Hash,
    };

    let sender = sender(8, 1_048_576);
    let mut stream = sender
        .subscribe(
            None,
            Some(RichatFilter {
                disable_entries: true,
                ..RichatFilter::default()
            }),
        )
        .unwrap();
    let parent_hash = Hash::new_from_array([9; 32]);
    let parent = ReplicaEntryUpdateParentInfo {
        slot: 10,
        cleared_bank_id: 16_385,
        parent_slot: 9,
        parent_block_id: &parent_hash,
    };
    sender.push(
        ProtobufMessage::EntryUpdateParent {
            update_parent: &parent,
        },
        ProtobufEncoder::Raw,
    );
    let entry = ReplicaEntryInfoV2 {
        slot: 10,
        index: 0,
        num_hashes: 1,
        hash: &[0; 32],
        executed_transaction_count: 0,
        starting_transaction_index: 0,
    };
    sender.push(
        ProtobufMessage::Entry {
            entry: &entry,
            bank_id: 16_385,
        },
        ProtobufEncoder::Raw,
    );
    push_slot(&sender, 10);
    assert_eq!(poll_slot(&mut stream), Poll::Ready(Some(Ok(10))));
    assert_eq!(poll_slot(&mut stream), Poll::Pending);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_pending_publication_preserves_wakeups_without_retention_pressure() {
    let sender = sender(4, 1_048_576);
    let mut stream = sender.subscribe(None, None).unwrap();
    let (request, requests) = std::sync::mpsc::channel();
    let producer = std::thread::spawn(move || {
        for number in requests {
            push_slot(&sender, number);
        }
    });
    let result = tokio::time::timeout(std::time::Duration::from_secs(20), async {
        for number in 1..=50_000 {
            assert_eq!(poll_slot(&mut stream), Poll::Pending);
            request.send(number).unwrap();
            let bytes = stream.next().await.unwrap().unwrap();
            let update = SubscribeUpdate::decode(bytes.as_slice()).unwrap();
            let Some(UpdateOneof::Slot(update)) = update.update_oneof else {
                panic!("expected slot");
            };
            assert_eq!(update.slot, number);
        }
    })
    .await;
    drop(request);
    producer.join().unwrap();
    result.expect("publication or wakeup stalled despite at most one outstanding notification");
}

thread_local! {
    static EVIDENCE_OBSERVER: std::cell::RefCell<Option<Arc<EvidenceObserver>>> = const {
        std::cell::RefCell::new(None)
    };
}

struct EvidenceObserver {
    sender: Sender,
    records: Mutex<Vec<String>>,
}

struct EvidenceLogger;

impl log::Log for EvidenceLogger {
    fn enabled(&self, metadata: &log::Metadata<'_>) -> bool {
        metadata.target() == "richat_plugin_agave::channel::evidence"
    }

    fn log(&self, record: &log::Record<'_>) {
        if !self.enabled(record.metadata()) {
            return;
        }
        let observer = EVIDENCE_OBSERVER.with(|observer| observer.borrow().clone());
        if let Some(observer) = observer {
            assert!(observer.sender.shared.state.try_lock().is_ok());
            for item in &observer.sender.shared.buffer {
                assert!(item.try_lock().is_ok());
            }
            let mut stream = observer.sender.subscribe(None, None).unwrap();
            assert_eq!(poll_slot(&mut stream), Poll::Pending);
            let output = record.args().to_string();
            assert!(output.len() <= 1024);
            for field in output.split_whitespace() {
                let (key, value) = field.split_once('=').expect("structured scalar field");
                assert!(
                    key.chars()
                        .all(|character| character.is_ascii_lowercase() || character == '_')
                );
                assert!(
                    value
                        .chars()
                        .all(|character| character.is_ascii_alphanumeric() || character == '_')
                );
            }
            observer.records.lock().unwrap().push(output);
        }
    }

    fn flush(&self) {}
}

struct ObserveEvidence;

impl Drop for ObserveEvidence {
    fn drop(&mut self) {
        EVIDENCE_OBSERVER.with(|observer| *observer.borrow_mut() = None);
    }
}

fn observe_evidence(sender: &Sender) -> (ObserveEvidence, Arc<EvidenceObserver>) {
    static INITIALIZE: std::sync::Once = std::sync::Once::new();
    INITIALIZE.call_once(|| {
        log::set_logger(&EvidenceLogger).unwrap();
        log::set_max_level(log::LevelFilter::Trace);
    });
    let observer = Arc::new(EvidenceObserver {
        sender: sender.clone(),
        records: Mutex::new(Vec::new()),
    });
    EVIDENCE_OBSERVER.with(|current| {
        assert!(current.borrow().is_none());
        *current.borrow_mut() = Some(Arc::clone(&observer));
    });
    (ObserveEvidence, observer)
}

fn evidence_fields(output: &str) -> BTreeMap<&str, &str> {
    output
        .split_whitespace()
        .map(|field| field.split_once('=').unwrap())
        .collect()
}

fn raw_receiver(sender: &Sender, next: u64) -> Receiver {
    Receiver {
        shared: Arc::clone(&sender.shared),
        next,
        finished: false,
        evidence_limit: ErrorRateLimit::reader(),
        enable_notifications_accounts: true,
        enable_notifications_transactions: true,
        enable_notifications_entries: true,
    }
}

#[test]
fn error_evidence_distinguishes_real_failures_and_bounds_reentrant_logging() {
    let started = std::time::Instant::now();
    let mut emitted = 0;

    {
        let sender = sender(4, 1_048_576);
        push_slot(&sender, 1);
        let mut stream = sender.subscribe(Some(1), None).unwrap();
        let mut receiver = raw_receiver(&sender, 5);
        for slot in 2..=8 {
            push_slot(&sender, slot);
        }
        let retained_bytes = sender.shared.state_lock().bytes_total.to_string();
        let (_guard, observer) = observe_evidence(&sender);
        assert_eq!(
            poll_slot(&mut stream),
            Poll::Ready(Some(Err(RecvError::Lagged)))
        );
        assert_eq!(poll_slot(&mut stream), Poll::Ready(None));
        for _ in 0..100 {
            assert_eq!(receiver.recv_ref(&noop_waker()), Err(RecvError::Lagged));
            assert_eq!(receiver.next, 5);
        }
        let records = observer.records.lock().unwrap();
        assert_eq!(
            records.len(),
            2,
            "one record per reader despite repeated errors"
        );
        for output in records.iter() {
            let fields = evidence_fields(output);
            for (key, expected) in [
                ("error", "lagged"),
                ("reason", "position_overwrite"),
                ("next_position", "5"),
                ("next_after_error", "5"),
                ("observed_position", "9"),
                ("observed_slot", "5"),
                ("head", "9"),
                ("tail", "12"),
                ("capacity", "4"),
                ("bytes_total", retained_bytes.as_str()),
                ("bytes_limit", "1048576"),
                ("head_slot", "5"),
                ("tail_slot", "8"),
                ("first_available_slot", "5"),
                ("last_available_slot", "8"),
                ("requested_replay_slot", "none"),
            ] {
                assert_eq!(fields.get(key), Some(&expected), "{output}");
            }
        }
        emitted += records.len();
    }

    {
        let sender = sender(64, 64);
        push_slot(&sender, 1);
        let mut receiver = raw_receiver(&sender, 65);
        for slot in 2..=16 {
            push_slot(&sender, slot);
        }
        let (head, tail, retained_bytes) = {
            let state = sender.shared.state_lock();
            (
                state.head.to_string(),
                state.tail.to_string(),
                state.bytes_total.to_string(),
            )
        };
        let (_guard, observer) = observe_evidence(&sender);
        assert_eq!(receiver.recv_ref(&noop_waker()), Err(RecvError::Lagged));
        assert_eq!(receiver.next, 66);
        let records = observer.records.lock().unwrap();
        assert_eq!(records.len(), 1);
        let fields = evidence_fields(&records[0]);
        for (key, expected) in [
            ("error", "lagged"),
            ("reason", "byte_eviction"),
            ("next_position", "65"),
            ("next_after_error", "66"),
            ("observed_position", "65"),
            ("observed_slot", "1"),
            ("head", head.as_str()),
            ("tail", tail.as_str()),
            ("capacity", "64"),
            ("bytes_total", retained_bytes.as_str()),
            ("bytes_limit", "64"),
            ("tail_slot", "16"),
            ("last_available_slot", "16"),
        ] {
            assert_eq!(fields.get(key), Some(&expected), "{}", records[0]);
        }
        emitted += records.len();
    }

    {
        let sender = sender(4, 1_048_576);
        push_slot(&sender, 10);
        push_slot(&sender, 12);
        let (_guard, observer) = observe_evidence(&sender);
        for (requested, reason) in [
            (9, "old"),
            (13, "future"),
            (11, "numeric_gap"),
            (u64::MAX, "future"),
        ] {
            let refusal = sender.subscribe(Some(requested), None).err().unwrap();
            if reason == "future" {
                assert!(
                    matches!(refusal, SubscribeError::SlotNotReady { slot, last_observed: 12 } if slot == requested)
                );
            } else {
                assert!(matches!(
                    refusal,
                    SubscribeError::SlotNotAvailable {
                        first_available: 10
                    }
                ));
            }
            let records = observer.records.lock().unwrap();
            let output = records.last().expect("replay refusal evidence");
            let fields = evidence_fields(output);
            assert_eq!(fields["error"], "slot_not_available");
            assert_eq!(fields["reason"], reason);
            assert_eq!(fields["requested_replay_slot"], requested.to_string());
            for (key, expected) in [
                ("next_position", "none"),
                ("next_after_error", "none"),
                ("observed_position", "none"),
                ("observed_slot", "none"),
                ("head", "5"),
                ("tail", "6"),
                ("capacity", "4"),
                ("head_slot", "10"),
                ("tail_slot", "12"),
                ("first_available_slot", "10"),
                ("last_available_slot", "12"),
            ] {
                assert_eq!(fields.get(key), Some(&expected), "{output}");
            }
        }
        assert_eq!(observer.records.lock().unwrap().len(), 4);
        emitted += 4;
        let mut stream = sender.subscribe(Some(10), None).unwrap();
        assert_eq!(poll_slot(&mut stream), Poll::Ready(Some(Ok(10))));
        assert_eq!(poll_slot(&mut stream), Poll::Ready(Some(Ok(12))));
        assert_eq!(poll_slot(&mut stream), Poll::Pending);
        sender.close();
        assert_eq!(
            poll_slot(&mut stream),
            Poll::Ready(Some(Err(RecvError::Closed)))
        );
        assert_eq!(poll_slot(&mut stream), Poll::Ready(None));
        assert_eq!(observer.records.lock().unwrap().len(), 4);
    }

    {
        let sender = sender(4, 1_048_576);
        let (_guard, observer) = observe_evidence(&sender);
        assert!(matches!(
            sender.subscribe(Some(7), None),
            Err(SubscribeError::NotInitialized)
        ));
        {
            let records = observer.records.lock().unwrap();
            assert_eq!(records.len(), 1);
            let fields = evidence_fields(&records[0]);
            for (key, expected) in [
                ("error", "not_initialized"),
                ("reason", "uninitialized"),
                ("requested_replay_slot", "7"),
                ("head", "5"),
                ("tail", "4"),
                ("bytes_total", "0"),
                ("head_slot", "none"),
                ("tail_slot", "none"),
                ("first_available_slot", "none"),
                ("last_available_slot", "none"),
            ] {
                assert_eq!(fields.get(key), Some(&expected), "{}", records[0]);
            }
        }
        for _ in 0..10_000 {
            assert!(matches!(
                sender.subscribe(Some(7), None),
                Err(SubscribeError::NotInitialized)
            ));
        }
        emitted += observer.records.lock().unwrap().len();
    }

    let maximum_records = 16 * (started.elapsed().as_secs() + 2) as usize;
    assert!(
        emitted <= maximum_records,
        "global error-path output was not bounded: {emitted}"
    );
}

#[test]
fn future_replay_waits_without_skipping_the_requested_slot() {
    let sender = sender(16, 1_048_576);
    push_slot(&sender, 100);
    for requested in [101, u64::MAX] {
        let error = sender.subscribe(Some(requested), None).err().unwrap();
        assert!(
            !matches!(error, SubscribeError::SlotNotAvailable { .. }),
            "future replay is temporary, not missing history: {error}"
        );
    }
    push_slot(&sender, 101);
    push_slot(&sender, 101);
    push_slot(&sender, 102);
    let mut stream = sender.subscribe(Some(101), None).unwrap();
    for slot in [101, 101, 102] {
        assert_eq!(poll_slot(&mut stream), Poll::Ready(Some(Ok(slot))));
    }
    assert_eq!(poll_slot(&mut stream), Poll::Pending);
}

#[test]
fn future_replay_that_becomes_a_gap_or_is_evicted_is_rejected() {
    for (capacity, published, first) in [(16, vec![102], 100), (2, vec![101, 102, 103], 102)] {
        let sender = sender(capacity, 1_048_576);
        push_slot(&sender, 100);
        assert!(!matches!(
            sender.subscribe(Some(101), None),
            Err(SubscribeError::SlotNotAvailable { .. })
        ));
        for slot in published {
            push_slot(&sender, slot);
        }
        assert!(matches!(
            sender.subscribe(Some(101), None),
            Err(SubscribeError::SlotNotAvailable { first_available }) if first_available == first
        ));
    }
}

#[test]
fn future_replay_nonmonotonic_eviction_cannot_become_future_again() {
    let sender = sender(2, 1_048_576);
    for slot in [100, 101, 99, 100, 100] {
        push_slot(&sender, slot);
    }
    assert_eq!(
        sender
            .shared
            .state_lock()
            .slots
            .keys()
            .copied()
            .collect::<Vec<_>>(),
        vec![100]
    );
    assert!(matches!(
        sender.subscribe(Some(101), None),
        Err(SubscribeError::SlotNotAvailable {
            first_available: 100
        })
    ));
    assert!(matches!(
        sender.subscribe(Some(102), None),
        Err(SubscribeError::SlotNotReady { .. })
    ));
}
