use {
    super::*, futures::StreamExt, richat_filter::config::ConfigFilterSlots,
    std::collections::HashMap,
};

#[tokio::test(start_paused = true)]
async fn unread_periodic_pings_cannot_bypass_the_subscriber_byte_budget() {
    let mut server = stability_tests::server();
    server.subscribe_messages_len_max = 64;
    server.ping_interval = Duration::from_millis(1);
    let _cancel_on_drop = server.shutdown.clone().drop_guard();
    let (mut response, probe) = stability_tests::idle_subscription(&server).await;
    for _ in 0..16 {
        tokio::time::advance(Duration::from_millis(1)).await;
        tokio::task::yield_now().await;
    }
    let pending = response.client.messages_len.load(Ordering::Relaxed);
    assert!(
        pending > 0,
        "the periodic ping producer never enqueued a heartbeat"
    );
    assert!(
        pending <= 64,
        "unread control messages bypassed the budget: {pending}"
    );
    assert!(!response.client.state_lock().finished);
    assert!(!response.client.finished.is_cancelled());
    while response.client.messages_len.load(Ordering::Relaxed) > 0 {
        let data = response.next().await.unwrap().unwrap();
        let update = SubscribeUpdate::decode(data.as_slice()).unwrap();
        assert!(matches!(update.update_oneof, Some(UpdateOneof::Ping(_))));
    }
    tokio::time::advance(Duration::from_millis(1)).await;
    tokio::task::yield_now().await;
    assert!(response.client.messages_len.load(Ordering::Relaxed) > 0);
    let data = response.next().await.unwrap().unwrap();
    let update = SubscribeUpdate::decode(data.as_slice()).unwrap();
    assert!(matches!(update.update_oneof, Some(UpdateOneof::Ping(_))));
    drop(response);
    tokio::task::yield_now().await;
    assert_eq!(probe.strong_count(), 0);
}

#[tokio::test]
async fn terminal_error_cancels_an_unread_request_without_response_polling() {
    let server = stability_tests::server();
    let _cancel_on_drop = server.shutdown.clone().drop_guard();
    let (response, probe) = stability_tests::idle_subscription(&server).await;
    response.client.push_error(Status::data_loss("lagged"));
    stability_tests::request_body_released(probe).await;
    assert!(response.client.state_lock().finished);
    assert_eq!(response.client.messages_len.load(Ordering::Relaxed), 0);
}

#[test]
fn control_messages_use_the_replay_budget_and_stop_after_terminal_error() {
    let client = SubscribeClient::new(0, 16, 128, Arc::from(""));
    client.state_lock().head = IndexLocation::Storage(0);
    client.push_message(GrpcSubscribeMessage::Ping, vec![0; 64]);
    client.push_control_message(GrpcSubscribeMessage::Pong, vec![0; 32]);
    assert_eq!(client.messages_len.load(Ordering::Relaxed), 96);
    assert!(!client.state_lock().finished);
    client.push_control_message(GrpcSubscribeMessage::Pong, vec![0; 64]);
    assert_eq!(client.messages_len.load(Ordering::Relaxed), 96);
    assert!(!client.state_lock().finished);
    client.push_error(Status::data_loss("lagged"));
    assert!(client.state_lock().finished);
    assert!(client.finished.is_cancelled());
    assert_eq!(client.messages_len.load(Ordering::Relaxed), 0);
    client.push_control_message(GrpcSubscribeMessage::Ping, vec![0; 8]);
    assert_eq!(client.messages.len(), 1);
    assert_eq!(client.messages_len.load(Ordering::Relaxed), 0);
}

#[test]
fn control_messages_preserve_accepted_output_across_replay_handoff() {
    let client = SubscribeClient::new(0, 16, 128, Arc::from(""));
    client.state_lock().head = IndexLocation::Storage(0);
    client.push_control_message(GrpcSubscribeMessage::Pong, vec![0; 96]);
    client.state_lock().head = IndexLocation::Memory(42);
    client.push_control_message(GrpcSubscribeMessage::Ping, vec![0; 8]);
    assert_eq!(client.messages_len.load(Ordering::Relaxed), 96);
    assert!(!client.state_lock().finished);
    assert!(!client.finished.is_cancelled());
    let Some(Ok((_, payload))) = client.messages.pop() else {
        panic!("previously accepted replay output was discarded");
    };
    client
        .messages_len
        .fetch_sub(payload.len(), Ordering::Relaxed);
    client.push_control_message(GrpcSubscribeMessage::Pong, vec![0; 8]);
    assert_eq!(client.messages_len.load(Ordering::Relaxed), 8);
}

#[test]
fn control_budget_accepts_the_boundary_and_skips_one_byte_over_and_zero_capacity() {
    let client = SubscribeClient::new(0, 16, 128, Arc::from(""));
    client.push_control_message(GrpcSubscribeMessage::Pong, vec![0; 16]);
    client.push_control_message(GrpcSubscribeMessage::Ping, vec![0; 1]);
    assert_eq!(client.messages_len.load(Ordering::Relaxed), 16);
    assert_eq!(client.messages.len(), 1);
    assert!(!client.state_lock().finished);
    let empty = SubscribeClient::new(1, 0, 0, Arc::from(""));
    empty.push_control_message(GrpcSubscribeMessage::Ping, vec![0; 1]);
    assert_eq!(empty.messages_len.load(Ordering::Relaxed), 0);
    assert!(empty.messages.is_empty());
}

#[test]
fn terminal_error_from_a_locked_worker_does_not_relock_client_state() {
    let client = SubscribeClient::new(0, 64, 128, Arc::from(""));
    let mut state = client.state_lock();
    client.push_error_locked(&mut state, Status::data_loss("lagged"));
    assert!(state.finished);
    assert!(client.finished.is_cancelled());
    assert_eq!(client.messages.len(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ten_unread_subscriptions_do_not_stop_publication_or_the_eleventh_reader() {
    let (messages, mut sender) = stability_tests::channel(32);
    let head = messages.get_next_index(CommitmentLevel::Processed);
    let mut server = stability_tests::server();
    server.messages = messages;
    let shutdown = server.shutdown.clone();
    let _cancel_on_drop = shutdown.clone().drop_guard();
    let filter = ConfigFilter {
        slots: HashMap::from([(
            "all".to_owned(),
            ConfigFilterSlots {
                interslot_updates: Some(true),
                ..Default::default()
            },
        )]),
        ..Default::default()
    };
    let mut responses = Vec::new();
    for id in 0..11 {
        let client = SubscribeClient::new(id, 1, 1_024, Arc::from(""));
        {
            let mut state = client.state_lock();
            state.filter = Some(Filter::new(&filter));
            state.commitment = CommitmentLevel::Processed;
            state.head = IndexLocation::Memory(head);
        }
        server.push_client(client.clone());
        responses.push(ReceiverStream::new(client));
    }
    let worker = std::thread::spawn(move || server.worker_messages(0, 16, 1, 4, shutdown));
    let mut fast = responses.pop().unwrap();
    let result = async {
        for slot in 1..=256 {
            stability_tests::push_slot(&mut sender, slot);
            let data = tokio::time::timeout(Duration::from_secs(2), fast.next())
                .await?
                .ok_or_else(|| anyhow::anyhow!("healthy subscription ended"))??;
            let update = SubscribeUpdate::decode(data.as_slice())?;
            anyhow::ensure!(matches!(update.update_oneof, Some(UpdateOneof::Slot(message)) if message.slot == slot));
        }
        for slow in &mut responses {
            anyhow::ensure!(slow.client.messages_len.load(Ordering::Relaxed) > 1);
            let first = tokio::time::timeout(Duration::from_secs(2), slow.next()).await?;
            anyhow::ensure!(matches!(first, Some(Ok(_))));
            let error = tokio::time::timeout(Duration::from_secs(2), slow.next())
                .await?
                .ok_or_else(|| anyhow::anyhow!("missing slow-client terminal status"))?
                .unwrap_err();
            anyhow::ensure!(error.code() == tonic::Code::DataLoss && error.message() == "lagged");
            anyhow::ensure!(slow.next().await.is_none());
        }
        stability_tests::push_slot(&mut sender, 257);
        let data = tokio::time::timeout(Duration::from_secs(2), fast.next())
            .await?
            .ok_or_else(|| anyhow::anyhow!("healthy subscription ended after slow-client errors"))??;
        let update = SubscribeUpdate::decode(data.as_slice())?;
        anyhow::ensure!(matches!(update.update_oneof, Some(UpdateOneof::Slot(message)) if message.slot == 257));
        Ok::<(), anyhow::Error>(())
    }
    .await;
    _cancel_on_drop.disarm().cancel();
    worker.join().unwrap().unwrap();
    result.unwrap();
}
