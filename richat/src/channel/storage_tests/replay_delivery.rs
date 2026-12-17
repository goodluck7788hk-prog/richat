use {
    super::*,
    crate::grpc::server::{ReceiverStream, geyser_gen::geyser_server::Geyser, replay_test_server},
    futures::stream,
    http_body_util::StreamBody,
    prost::bytes::Bytes,
    richat_proto::geyser::{SubscribeRequest, SubscribeRequestFilterSlots},
    tonic::{Request, Status, Streaming, codec::Codec},
};

fn publish(fixture: &mut DurableFixture, slot: Slot) -> anyhow::Result<()> {
    fixture.sender.as_mut().unwrap().push(
        DedupMode::SingleSource,
        "one",
        status(slot, None, SlotStatus::SlotCreatedBank),
    )
}

// Persist 99..=106, then reopen with the next chunk deliberately unflushed.
// The live suffix can only arrive through the memory worker.
fn journal(capacity: usize, live_end: Slot) -> anyhow::Result<DurableFixture> {
    let mut fixture = DurableFixture::new()?;
    fixture.recover()?;
    fixture.sender.as_mut().unwrap().push(
        DedupMode::SingleSource,
        "one",
        status(99, None, SlotStatus::SlotFinalized),
    )?;
    for slot in 100..=106 {
        publish(&mut fixture, slot)?;
    }
    fixture.config.chunk_target_size = 1_048_576;
    fixture.config.replay_decode_per_tick = 3;
    fixture.config.replay_threads = 1;
    assert_eq!(fixture.recover_with_max_messages(capacity)?, (Some(100), 8));
    for slot in 107..=live_end {
        publish(&mut fixture, slot)?;
    }
    Ok(fixture)
}

// Send the actual framed SubscribeRequest directly through Tonic's decoder.
async fn subscribe(
    fixture: &mut DurableFixture,
    from: Slot,
    budget: usize,
) -> anyhow::Result<ReceiverStream> {
    let messages = fixture.messages.as_ref().unwrap();
    assert!(matches!(
        messages.get_current_tail_with_replay(CommitmentLevel::Processed, Some(from)),
        Ok(IndexLocation::Storage(_))
    ));
    let (server, worker) = replay_test_server(messages.clone(), fixture.shutdown.clone(), budget);
    fixture.threads.push(worker);
    let request = SubscribeRequest {
        slots: [(
            "all".into(),
            SubscribeRequestFilterSlots {
                interslot_updates: Some(true),
                ..Default::default()
            },
        )]
        .into(),
        from_slot: Some(from),
        ..Default::default()
    };
    let mut frame = vec![0];
    frame.extend_from_slice(&(request.encoded_len() as u32).to_be_bytes());
    request.encode(&mut frame)?;
    let body = StreamBody::new(stream::iter([Ok::<_, Status>(hyper::body::Frame::data(
        Bytes::from(frame),
    ))]));
    let decoder = tonic_prost::ProstCodec::<SubscribeUpdate, SubscribeRequest>::default().decoder();
    let request = Request::new(Streaming::new_request(decoder, body, None, None));
    Ok(server.subscribe(request).await?.into_inner())
}

async fn next_slot(response: &mut ReceiverStream) -> anyhow::Result<Slot> {
    let data = tokio::time::timeout(Duration::from_secs(3), response.next())
        .await?
        .context("subscription ended")??;
    let update = SubscribeUpdate::decode(data.as_slice())?;
    let Some(UpdateOneof::Slot(value)) = update.update_oneof else {
        anyhow::bail!("expected slot notification");
    };
    Ok(value.slot)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inclusive_disk_head_and_partial_ring_deliver_through_live() -> anyhow::Result<()> {
    let mut fixture = journal(32, 108)?;
    let mut response = subscribe(&mut fixture, 99, 1_048_576).await?;
    for expected in 99..=108 {
        assert_eq!(next_slot(&mut response).await?, expected);
    }
    publish(&mut fixture, 109)?;
    assert_eq!(next_slot(&mut response).await?, 109);
    drop(response);
    fixture.finish()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn partial_drain_never_prefetches_queued_records_twice() -> anyhow::Result<()> {
    let mut fixture = journal(4, 110)?;
    // One frame fills the budget, leaving two of the three decoded records queued.
    let mut response = subscribe(&mut fixture, 100, 1).await?;
    let mut slots = Vec::new();
    for _ in 0..6 {
        slots.push(next_slot(&mut response).await?);
    }
    assert_eq!(slots, [100, 101, 102, 103, 104, 105]);
    for expected in 106..=110 {
        assert_eq!(next_slot(&mut response).await?, expected);
    }
    drop(response);
    fixture.finish()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn missing_handoff_record_terminates_the_stream() -> anyhow::Result<()> {
    // Slot 107 is neither committed nor retained in the two-entry ring.
    let mut fixture = journal(2, 110)?;
    let mut response = subscribe(&mut fixture, 100, 1_048_576).await?;
    let error = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            match response.next().await {
                Some(Ok(data)) => {
                    let update = SubscribeUpdate::decode(data.as_slice()).unwrap();
                    assert!(
                        matches!(update.update_oneof, Some(UpdateOneof::Slot(s)) if s.slot <= 106)
                    );
                }
                Some(Err(status)) => break status,
                None => panic!("ended without a replay error"),
            }
        }
    })
    .await
    .context("handoff failed without notifying the client")?;
    assert_eq!(error.code(), tonic::Code::DataLoss);
    assert!(response.next().await.is_none());
    drop(response);
    fixture.finish()
}

#[test]
fn partially_filled_ring_resolves_exact_live_heads() -> anyhow::Result<()> {
    let fixture = journal(32, 108)?;
    let ring = &fixture.messages.as_ref().unwrap().shared_processed;
    assert_eq!(ring.get_head_by_replay_index(8), Some(33));
    assert_eq!(ring.get_head_by_replay_index(9), Some(34));
    assert_eq!(ring.get_head_by_replay_index(7), None);
    fixture.finish()
}

#[test]
fn handoff_skips_unindexed_items_and_rejects_byte_evictions() {
    let ring = Arc::new(SharedChannel::new(8, false));
    let mut sender = SenderShared::new(&ring, 8, 1_048_576, HashSet::new());
    for (slot, index) in [
        (100, Some(0)),
        (101, None),
        (102, Some(1)),
        (103, None),
        (104, Some(2)),
    ] {
        sender.push(
            slot,
            status(slot, None, SlotStatus::SlotCreatedBank).into(),
            index,
        );
    }
    assert_eq!(ring.get_head_by_replay_index(0), Some(9));
    assert_eq!(ring.get_head_by_replay_index(1), Some(11));
    assert_eq!(ring.get_head_by_replay_index(2), Some(13));
    assert_eq!(ring.get_head_by_replay_index(u64::MAX), None);
    // Start immediately after the proven predecessor, including any memory-only
    // items before the next journal record, even when the latter is present.
    assert_eq!(ring.replay_handoff(0), Some(9));
    assert_eq!(ring.replay_handoff(1), Some(10));
    assert_eq!(ring.replay_handoff(2), Some(12));
    sender.bytes_max = 1;
    sender.push(
        105,
        status(105, None, SlotStatus::SlotCreatedBank).into(),
        Some(3),
    );
    assert_eq!(ring.get_head_by_replay_index(2), None);
    assert_eq!(ring.get_head_by_replay_index(3), Some(14));
    assert_eq!(ring.replay_handoff(2), None);
    assert_eq!(ring.replay_handoff(3), Some(14));
    assert_eq!(ring.replay_handoff(5), None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn memory_only_tail_follows_the_last_disk_record() -> anyhow::Result<()> {
    let mut fixture = journal(32, 107)?;
    let storage = fixture.messages.as_ref().unwrap().storage.as_ref().unwrap();
    // Flush the last pending chunk without trimming any retained slot.
    storage.trim_messages(0, None);
    let deadline = TestInstant::now() + Duration::from_secs(5);
    while storage.first_slot_head(107..=107).is_none() {
        anyhow::ensure!(TestInstant::now() < deadline, "journal did not commit");
        std::thread::sleep(Duration::from_millis(2));
    }
    // Use a visible slot notification in the same unindexed position as an
    // assembled block. Block filters are unavailable for from_slot requests.
    fixture.sender.as_mut().unwrap().processed.push(
        108,
        status(108, None, SlotStatus::SlotCreatedBank).into(),
        None,
    );
    let mut response = subscribe(&mut fixture, 100, 1_048_576).await?;
    for expected in 100..=108 {
        assert_eq!(next_slot(&mut response).await?, expected);
    }
    publish(&mut fixture, 109)?;
    assert_eq!(next_slot(&mut response).await?, 109);
    drop(response);
    fixture.finish()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disk_at_the_published_tail_waits_for_the_next_live_record() -> anyhow::Result<()> {
    let mut fixture = DurableFixture::new()?;
    fixture.recover_with_max_messages(4)?;
    for slot in 100..=107 {
        publish(&mut fixture, slot)?;
    }
    let storage = fixture.messages.as_ref().unwrap().storage.as_ref().unwrap();
    let deadline = TestInstant::now() + Duration::from_secs(5);
    while storage.first_slot_head(107..=107).is_none() {
        anyhow::ensure!(TestInstant::now() < deadline, "journal did not commit");
        std::thread::sleep(Duration::from_millis(2));
    }
    let mut response = subscribe(&mut fixture, 100, 1_048_576).await?;
    for expected in 100..=107 {
        assert_eq!(next_slot(&mut response).await?, expected);
    }
    publish(&mut fixture, 108)?;
    assert_eq!(next_slot(&mut response).await?, 108);
    drop(response);
    fixture.finish()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retention_after_admission_cannot_skip_to_a_later_chunk() -> anyhow::Result<()> {
    let mut fixture = DurableFixture::new()?;
    fixture.config.segment_target_size = 1;
    fixture.config.replay_decode_per_tick = 1;
    fixture.recover_with_max_messages(2)?;
    for slot in 100..=107 {
        publish(&mut fixture, slot)?;
    }
    let storage = fixture
        .messages
        .as_ref()
        .unwrap()
        .storage
        .as_ref()
        .unwrap()
        .clone();
    let deadline = TestInstant::now() + Duration::from_secs(5);
    while storage.first_slot_head(107..=107).is_none() {
        anyhow::ensure!(TestInstant::now() < deadline, "journal did not commit");
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    let mut response = subscribe(&mut fixture, 100, 1).await?;
    assert_eq!(next_slot(&mut response).await?, 100);
    // While paused, at most one further frame can be queued for delivery
    // and one more prefetched. Remove the unread prefix through index 4.
    storage.trim_messages(100, Some(5));
    while storage.first_slot_head(..) != Some((105, 5)) {
        anyhow::ensure!(TestInstant::now() < deadline, "journal did not trim");
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    drop(storage);
    let error = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            match response.next().await {
                Some(Ok(data)) => {
                    let update = SubscribeUpdate::decode(data.as_slice()).unwrap();
                    let Some(UpdateOneof::Slot(slot)) = update.update_oneof else {
                        panic!("expected a slot");
                    };
                    assert!(slot.slot < 105, "replay skipped to slot {}", slot.slot);
                }
                Some(Err(error)) => break error,
                None => panic!("ended without reporting the missing prefix"),
            }
        }
    })
    .await?;
    assert_eq!(error.code(), tonic::Code::DataLoss);
    assert!(response.next().await.is_none());
    drop(response);
    fixture.finish()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn gap_between_chunks_rejects_the_entire_prefetch_batch() -> anyhow::Result<()> {
    let mut fixture = DurableFixture::new()?;
    fixture.recover_with_max_messages(1)?;
    publish(&mut fixture, 100)?;
    publish(&mut fixture, 101)?;
    // Simulate a segment disappearing between reads in one batch. The first
    // chunk starts at the requested index, but indices 0, 1, 3 are not contiguous.
    let storage = fixture.messages.as_ref().unwrap().storage.as_ref().unwrap();
    storage.push_message(
        true,
        103,
        3,
        3,
        status(103, None, SlotStatus::SlotCreatedBank).into(),
    );
    let deadline = TestInstant::now() + Duration::from_secs(5);
    while storage.first_slot_head(103..=103).is_none() {
        anyhow::ensure!(TestInstant::now() < deadline, "journal did not commit");
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    let mut response = subscribe(&mut fixture, 100, 1).await?;
    let first = tokio::time::timeout(Duration::from_secs(3), response.next()).await?;
    assert!(matches!(first, Some(Err(status)) if status.code() == tonic::Code::DataLoss));
    drop(response);
    fixture.finish()
}
