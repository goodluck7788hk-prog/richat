pub mod metadata;
pub mod segments;

use {
    crate::{
        channel::{IndexLocation, ParsedMessage, SharedChannel},
        config::ConfigStorage,
        grpc::server::SubscribeClient,
        metrics::GrpcSubscribeMessage,
        storage::{
            metadata::Metadata,
            segments::{SegmentReader, WriterCommand},
        },
        util::SpawnedThreads,
    },
    ::metrics::Gauge,
    anyhow::Context,
    futures::future::try_join_all,
    quanta::Instant,
    richat_filter::message::{MessageParserEncoding, MessageRef},
    richat_metrics::duration_to_seconds,
    richat_shared::mutex_lock,
    smallvec::SmallVec,
    solana_clock::Slot,
    solana_commitment_config::CommitmentLevel,
    std::{
        collections::{BTreeMap, VecDeque},
        ops::RangeBounds,
        path::PathBuf,
        sync::{Arc, Mutex, atomic::Ordering},
        thread,
        time::Duration,
    },
    tokio::task::spawn_blocking,
    tokio_util::sync::CancellationToken,
    tonic::Status,
};

/// Replay start metadata exposed to the rest of `richat` for each retained
/// slot.
#[derive(Debug, Clone)]
pub struct SlotIndexValue {
    pub finalized: bool,
    pub head: u64,
    pub source: Option<Arc<str>>,
}

/// Public storage facade used by channel startup, replay bootstrap, and disk
/// replay workers.
#[derive(Debug, Clone)]
pub struct Storage {
    metadata: Metadata,
    write_tx: kanal::Sender<WriterCommand>,
    replay_queue: Arc<Mutex<ReplayQueue>>,
    metric_disk_size_poll_interval: Duration,
}

impl Storage {
    pub fn open(
        config: ConfigStorage,
        parser: MessageParserEncoding,
        shutdown: CancellationToken,
    ) -> anyhow::Result<(Self, SpawnedThreads)> {
        let segments_path = config.segments_path();
        std::fs::create_dir_all(&segments_path)
            .with_context(|| format!("failed to create segments path: {segments_path:?}"))?;

        let metadata = Metadata::open(&config.metadata_path(), segments_path)?;
        let (write_tx, mut threads) = segments::spawn_write_pipeline(&config, metadata.clone())?;

        let storage = Self {
            metadata,
            write_tx,
            replay_queue: Arc::new(Mutex::new(ReplayQueue::new(config.replay_inflight_max))),
            metric_disk_size_poll_interval: config.metric_disk_size_poll_interval,
        };

        for index in 0..config.replay_threads {
            let th_name = format!("richatStrgRep{index:02}");
            let storage = storage.clone();
            let affinity = config.replay_affinity.clone();
            let shutdown = shutdown.clone();
            let replay_decode_per_tick = config.replay_decode_per_tick;
            let jh = thread::Builder::new()
                .name(th_name.clone())
                .spawn(move || {
                    if let Some(cpus) = affinity {
                        affinity_linux::set_thread_affinity(cpus.into_iter())
                            .expect("failed to set affinity");
                    }
                    Self::spawn_replay(storage, parser, replay_decode_per_tick, shutdown)
                })?;
            threads.push((th_name, Some(jh)));
        }

        Ok((storage, threads))
    }

    fn spawn_replay(
        storage: Self,
        parser: MessageParserEncoding,
        messages_decode_per_tick: usize,
        shutdown: CancellationToken,
    ) -> anyhow::Result<()> {
        let mut shutdown_ts = Instant::now();
        let mut prev_request = None;
        loop {
            let Some(mut req) = ReplayQueue::pop_next(&storage.replay_queue, prev_request.take())
            else {
                if shutdown.is_cancelled() {
                    break;
                }
                thread::sleep(Duration::from_millis(1));
                continue;
            };

            let ts = Instant::now();
            if ts.duration_since(shutdown_ts) > Duration::from_millis(100) {
                shutdown_ts = ts;
                if shutdown.is_cancelled() {
                    break;
                }
            }

            let mut locked_state = req.client.state_lock();
            if locked_state.finished {
                ReplayQueue::drop_req(&storage.replay_queue);
                continue;
            }

            let IndexLocation::Storage(head) = locked_state.head else {
                ReplayQueue::drop_req(&storage.replay_queue);
                continue;
            };
            if req.state.head.is_some_and(|expected| expected != head) {
                req.state = ReplayState::default();
            }
            if let Some(error) = req.state.read_error.take() {
                drop(locked_state);
                req.client.push_error(error);
                ReplayQueue::drop_req(&storage.replay_queue);
                continue;
            }

            let ts = Instant::now();
            let mut pushed = false;
            let mut last_consumed = None;
            let mut messages_len = req.client.messages_len.load(Ordering::Relaxed);
            while messages_len <= req.client.messages_replay_len_max {
                let Some((index, message)) = req.state.messages.pop_front() else {
                    break;
                };

                let filter = locked_state.filter.as_ref().expect("defined filter");
                let message_ref: MessageRef = (&message).into();
                let items = filter
                    .get_updates_ref(message_ref, CommitmentLevel::Processed)
                    .iter()
                    .map(|msg| ((&msg.filtered_update).into(), msg.encode_to_vec()))
                    .collect::<SmallVec<[(GrpcSubscribeMessage, Vec<u8>); 2]>>();

                for (message, data) in items {
                    messages_len += data.len();
                    req.client.push_message(message, data);
                    pushed = true;
                }

                last_consumed = Some(index);
            }

            // Storage and memory cursors both identify the next record to deliver.
            // This includes the very first record, even at journal index zero.
            let next = last_consumed.map_or(head, |index| index + 1);
            locked_state.head = IndexLocation::Storage(next);
            req.state.head = Some(next);
            if pushed {
                locked_state.observe_time_to_first_message();
            }

            if req.state.read_finished && req.state.messages.is_empty() {
                let handoff = req.messages.replay_handoff(next);
                if let Some(head) = handoff {
                    locked_state.head = IndexLocation::Memory(head);
                }

                req.metric_cpu_usage
                    .increment(duration_to_seconds(ts.elapsed()));
                drop(locked_state);
                if handoff.is_none() {
                    req.client.push_error(Status::data_loss(
                        "failed to connect replay index to memory channel",
                    ));
                } else if pushed {
                    req.client.wake();
                }
                ReplayQueue::drop_req(&storage.replay_queue);
                continue;
            }

            drop(locked_state);
            if pushed {
                req.client.wake();
            }

            if !req.state.read_finished && req.state.messages.len() < messages_decode_per_tick {
                // The reader may be ahead of delivery while a small subscriber
                // budget leaves part of the previous batch queued.
                let messages = &mut req.state.messages;
                let read_from = messages.back().map_or(next, |(index, _)| index + 1);
                let batch_start = messages.len();
                'outer: for chunk_result in storage.read_messages_from_index(read_from, parser) {
                    match chunk_result {
                        Ok(mut chunk) => {
                            for result in &mut chunk {
                                match result {
                                    Ok(record) => messages.push_back(record),
                                    Err(error) => {
                                        req.state.read_error =
                                            Some(Status::internal(error.to_string()));
                                        break 'outer;
                                    }
                                }
                            }
                        }
                        Err(error) => {
                            req.state.read_error = Some(Status::internal(error.to_string()));
                            break;
                        }
                    }
                    if messages.len() - batch_start >= messages_decode_per_tick {
                        break;
                    }
                }

                // Retention can move the reader to a later chunk after admission.
                // Indices increase within and across chunks, so check both ends
                // against the batch length before any of these records can drain.
                let decoded = messages.len() - batch_start;
                if decoded > 0
                    && (messages[batch_start].0 != read_from
                        || messages[messages.len() - 1].0.checked_sub(read_from)
                            != Some((decoded - 1) as u64))
                {
                    req.state.read_error = Some(Status::data_loss(format!(
                        "non-contiguous disk replay starting at index {read_from}"
                    )));
                } else if decoded < messages_decode_per_tick && req.state.read_error.is_none() {
                    req.state.read_finished = true;
                }
            }

            req.metric_cpu_usage
                .increment(duration_to_seconds(ts.elapsed()));
            prev_request = Some(req);
        }
        ReplayQueue::shutdown(&storage.replay_queue);
        Ok(())
    }

    pub fn push_message(
        &self,
        init: bool,
        slot: Slot,
        head: u64,
        index: u64,
        message: ParsedMessage,
    ) {
        let _ = self.push_message_with_source(init, slot, head, index, message, None);
    }

    pub fn trim_messages(&self, slot: Slot, until: Option<u64>) {
        let _ = self
            .write_tx
            .send(WriterCommand::RemoveReplay { slot, until });
    }

    pub fn push_message_with_source(
        &self,
        init: bool,
        slot: Slot,
        head: u64,
        index: u64,
        message: ParsedMessage,
        source: Option<Arc<str>>,
    ) -> anyhow::Result<()> {
        self.write_tx
            .send(WriterCommand::PushMessage {
                init,
                slot,
                head,
                index,
                message,
                source,
            })
            .context("failed to enqueue storage message")
    }

    /// Copy one committed cursor, releasing the catalog before the caller
    /// consults the sender's retention state.
    pub(crate) fn first_slot_head(&self, range: impl RangeBounds<Slot>) -> Option<(Slot, u64)> {
        self.metadata
            .catalog()
            .slots
            .range(range)
            .next()
            .map(|(&slot, meta)| (slot, meta.first_index))
    }

    pub fn read_slots(&self) -> BTreeMap<Slot, SlotIndexValue> {
        let catalog = self.metadata.catalog();
        catalog
            .slots
            .iter()
            .map(|(slot, meta)| {
                (
                    *slot,
                    SlotIndexValue {
                        finalized: meta.finalized,
                        head: meta.first_index,
                        source: meta.source.clone(),
                    },
                )
            })
            .collect()
    }

    pub fn read_messages_from_index(
        &self,
        index: u64,
        parser: MessageParserEncoding,
    ) -> SegmentReader {
        SegmentReader::new(&self.metadata, index, parser)
    }

    pub fn replay(
        &self,
        client: SubscribeClient,
        messages: Arc<SharedChannel>,
        metric_cpu_usage: Gauge,
    ) -> Result<(), &'static str> {
        ReplayQueue::push_new(
            &self.replay_queue,
            ReplayRequest {
                state: ReplayState::default(),
                client,
                messages,
                metric_cpu_usage,
            },
        )
        .map_err(|()| "replay queue is full; try again later")
    }

    pub fn disk_size_poll_config(&self) -> (PathBuf, PathBuf, Duration) {
        (
            self.metadata.db_path().to_path_buf(),
            self.metadata.segments_path().to_path_buf(),
            self.metric_disk_size_poll_interval,
        )
    }
}

pub async fn poll_disk_size(
    metadata_path: PathBuf,
    segments_path: PathBuf,
    interval: Duration,
    shutdown: CancellationToken,
) {
    let mut ticker = tokio::time::interval(interval);
    loop {
        tokio::select! {
            _ = ticker.tick() => {
                let (meta_size, segs_size) = tokio::try_join!(
                    dir_size(metadata_path.clone()),
                    dir_size(segments_path.clone()),
                )
                .unwrap_or((0, 0));
                metrics::gauge!(crate::metrics::STORAGE_DISK_SIZE_BYTES)
                    .set((meta_size + segs_size) as f64);
            }
            () = shutdown.cancelled() => break,
        }
    }
}

async fn dir_size(path: PathBuf) -> std::io::Result<u64> {
    let entries = spawn_blocking({
        let path = path.clone();
        move || -> std::io::Result<Vec<_>> {
            std::fs::read_dir(&path)?
                .map(|entry| {
                    let entry = entry?;
                    let meta = entry.metadata()?;
                    Ok((entry.path(), meta))
                })
                .collect()
        }
    })
    .await
    .expect("read_dir panicked")?;

    let mut futs = Vec::with_capacity(entries.len());
    let mut total: u64 = 0;
    for (entry_path, meta) in entries {
        if meta.is_dir() {
            futs.push(dir_size(entry_path));
        } else {
            total += meta.len();
        }
    }

    for size in try_join_all(futs).await? {
        total += size;
    }

    Ok(total)
}

#[derive(Debug)]
struct ReplayRequest {
    state: ReplayState,
    client: SubscribeClient,
    messages: Arc<SharedChannel>,
    metric_cpu_usage: Gauge,
}

#[derive(Debug, Default)]
struct ReplayState {
    head: Option<u64>,
    messages: VecDeque<(u64, ParsedMessage)>,
    read_error: Option<Status>,
    read_finished: bool,
}

#[derive(Debug)]
struct ReplayQueue {
    capacity: usize,
    len: usize,
    requests: VecDeque<ReplayRequest>,
}

impl ReplayQueue {
    const fn new(capacity: usize) -> Self {
        Self {
            capacity,
            len: 0,
            requests: VecDeque::new(),
        }
    }

    fn pop_next(queue: &Mutex<Self>, prev_request: Option<ReplayRequest>) -> Option<ReplayRequest> {
        let mut locked = mutex_lock(queue);
        if locked.len > 0
            && let Some(request) = prev_request
        {
            locked.requests.push_back(request);
        }
        locked.requests.pop_front()
    }

    fn push_new(queue: &Mutex<Self>, request: ReplayRequest) -> Result<(), ()> {
        let mut locked = mutex_lock(queue);
        if locked.len < locked.capacity {
            locked.len += 1;
            locked.requests.push_back(request);
            Ok(())
        } else {
            Err(())
        }
    }

    fn drop_req(queue: &Mutex<Self>) {
        let mut locked = mutex_lock(queue);
        locked.len -= 1;
    }

    fn shutdown(queue: &Mutex<Self>) {
        let mut locked = mutex_lock(queue);
        locked.capacity = 0;
        locked.len = 0;
        locked.requests.clear();
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        prost::Message as _,
        richat_filter::message::Message,
        richat_proto::geyser::{
            SlotStatus, SubscribeUpdate, SubscribeUpdateSlot, subscribe_update::UpdateOneof,
        },
        std::time::{SystemTime, UNIX_EPOCH},
    };

    #[test]
    fn checked_send_reports_a_closed_writer_queue() -> anyhow::Result<()> {
        let nonce = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
        let directory = std::env::temp_dir().join(format!(
            "richat-closed-writer-{}-{nonce}",
            std::process::id()
        ));
        let metadata = Metadata::open(&directory.join("metadata"), directory.join("segments"))?;
        let (write_tx, write_rx) = kanal::bounded(1);
        let storage = Storage {
            metadata,
            write_tx,
            replay_queue: Arc::new(Mutex::new(ReplayQueue::new(0))),
            metric_disk_size_poll_interval: Duration::from_secs(1),
        };
        let update = SubscribeUpdate {
            update_oneof: Some(UpdateOneof::Slot(SubscribeUpdateSlot {
                slot: 100,
                status: SlotStatus::SlotCreatedBank as i32,
                ..Default::default()
            })),
            created_at: Some(Default::default()),
            ..Default::default()
        };
        let message: ParsedMessage =
            Message::parse(update.encode_to_vec().into(), MessageParserEncoding::Prost)?.into();
        drop(write_rx);
        let result = storage.push_message_with_source(
            true,
            100,
            1,
            1,
            message.clone(),
            Some(Arc::from("one")),
        );
        storage.push_message(true, 100, 1, 1, message);
        drop(storage);
        std::fs::remove_dir_all(directory)?;
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .downcast_ref::<kanal::SendError>()
                .is_some()
        );
        Ok(())
    }
}
