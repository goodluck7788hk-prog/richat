use {
    crossbeam_queue::ArrayQueue,
    serde::Serialize,
    std::{
        collections::VecDeque,
        sync::{
            Arc, Mutex, Weak,
            atomic::{AtomicBool, AtomicU64, Ordering, fence},
        },
        time::{Duration, Instant, SystemTime, UNIX_EPOCH},
    },
    tokio::sync::Notify,
    tokio_util::sync::CancellationToken,
};

const BATCH: u64 = 1024;
const HISTORY: usize = 121;
const HISTORY_WINDOW_NS: u64 = 120_000_000_000;
const MAX_SOURCES: usize = 64;
const MAX_EVENT_BYTES: usize = 262_144;
const COUNTS: usize = 10;
const TIMINGS: usize = 4;
const COUNT_NAMES: [&str; COUNTS] = [
    "frames",
    "bytes",
    "parsed_business",
    "control",
    "parse_errors",
    "enqueued",
    "dequeued",
    "publish_attempts",
    "publish_returns",
    "publish_errors",
];
const TIMING_NAMES: [&str; TIMINGS] = ["receive_wait", "parse", "enqueue_wait", "publish"];

#[derive(Clone, Copy)]
pub enum Count {
    Frames,
    Bytes,
    Parsed,
    Control,
    ParseErrors,
    Enqueued,
    Dequeued,
    PublishAttempts,
    PublishReturns,
    PublishErrors,
}

#[derive(Clone, Copy)]
pub enum Timing {
    Receive,
    Parse,
    Enqueue,
    Publish,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
#[repr(u64)]
pub enum Phase {
    Idle = 1,
    Receive,
    Parse,
    Enqueue,
    Publish,
    Finished,
}

#[derive(Clone, Copy, Debug, Serialize)]
pub struct Progress {
    pub record: u64,
    pub phase: Phase,
    pub observed_since_ns: u64,
}

impl Progress {
    fn carry_since(&mut self, previous: Option<Self>) {
        if let Some(previous) = previous {
            if self.record == previous.record && self.phase == previous.phase {
                self.observed_since_ns = previous.observed_since_ns;
            }
        }
    }

    fn stalled(&self, now: u64) -> bool {
        matches!(self.phase, Phase::Parse | Phase::Enqueue | Phase::Publish)
            && now.saturating_sub(self.observed_since_ns) >= 1_000_000_000
    }
}

#[derive(Clone, Copy, Debug, Default, Serialize)]
pub struct Snapshot {
    pub counts: [u64; COUNTS],
    pub sampled_max_ns: [u64; TIMINGS],
    pub published_at_ns: u64,
}

#[repr(align(64))]
struct Probe {
    sequence: AtomicU64,
    fields: [AtomicU64; COUNTS + TIMINGS + 1],
    finished: AtomicBool,
    operation_version: AtomicU64,
    operation_kind: AtomicU64,
    operation_started: AtomicU64,
    progress: AtomicU64,
}

impl Probe {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            sequence: AtomicU64::new(0),
            fields: std::array::from_fn(|_| AtomicU64::new(0)),
            finished: AtomicBool::new(false),
            operation_version: AtomicU64::new(0),
            operation_kind: AtomicU64::new(0),
            operation_started: AtomicU64::new(0),
            progress: AtomicU64::new(0),
        })
    }

    fn read(&self) -> Option<Snapshot> {
        for _ in 0..3 {
            let before = self.sequence.load(Ordering::Acquire);
            if before == 0 || before & 1 != 0 {
                continue;
            }
            let fields: [u64; COUNTS + TIMINGS + 1] =
                std::array::from_fn(|index| self.fields[index].load(Ordering::Relaxed));
            fence(Ordering::Acquire);
            if self.sequence.load(Ordering::Relaxed) == before {
                return Some(Snapshot {
                    counts: fields[..COUNTS].try_into().unwrap(),
                    sampled_max_ns: fields[COUNTS..COUNTS + TIMINGS].try_into().unwrap(),
                    published_at_ns: fields[COUNTS + TIMINGS],
                });
            }
        }
        None
    }

    fn operation(&self) -> Option<Option<Operation>> {
        for _ in 0..3 {
            let version = self.operation_version.load(Ordering::Acquire);
            if version & 1 != 0 {
                continue;
            }
            let kind = self.operation_kind.load(Ordering::Relaxed);
            let started_at_ns = self.operation_started.load(Ordering::Relaxed);
            fence(Ordering::Acquire);
            if self.operation_version.load(Ordering::Relaxed) == version {
                return Some((kind != 0).then(|| Operation {
                    timing: kind.saturating_sub(1) as usize,
                    started_at_ns,
                }));
            }
        }
        None
    }

    fn progress(&self, now: u64) -> Option<Progress> {
        let value = self.progress.load(Ordering::Relaxed);
        let phase = match value & 7 {
            1 => Phase::Idle,
            2 => Phase::Receive,
            3 => Phase::Parse,
            4 => Phase::Enqueue,
            5 => Phase::Publish,
            6 => Phase::Finished,
            _ => return None,
        };
        Some(Progress {
            record: value >> 3,
            phase,
            observed_since_ns: now,
        })
    }
}

#[derive(Clone, Copy, Debug, Serialize)]
pub struct Operation {
    pub timing: usize,
    pub started_at_ns: u64,
}

#[derive(Clone, Copy, Debug, Serialize)]
pub struct Rejection {
    pub kind: &'static str,
    pub grpc_code: Option<i32>,
    pub first_available_slot: Option<u64>,
}

#[derive(Clone, Copy, Debug, Serialize)]
struct RejectionRecord {
    generation: Option<u64>,
    requested_slot: Option<u64>,
    detail: Rejection,
}

pub struct Writer {
    probe: Arc<Probe>,
    origin: Instant,
    local: Snapshot,
    records: u64,
    dirty: bool,
    generation: u64,
}

impl Writer {
    fn new(probe: Arc<Probe>, origin: Instant) -> Self {
        Self {
            probe,
            origin,
            local: Snapshot::default(),
            records: 0,
            dirty: false,
            generation: 0,
        }
    }

    #[inline]
    pub fn sample_due(&self) -> bool {
        self.records & (BATCH - 1) == 0
    }

    #[inline]
    pub fn mark(&self, phase: Phase) {
        self.probe
            .progress
            .store((self.records << 3) | phase as u64, Ordering::Relaxed);
    }

    #[inline]
    pub fn count(&mut self, count: Count, amount: u64) {
        self.local.counts[count as usize] = self.local.counts[count as usize].wrapping_add(amount);
        if matches!(count, Count::Frames | Count::Dequeued) {
            self.records = self.records.wrapping_add(1);
        }
        self.dirty = true;
    }

    pub fn timing(&mut self, timing: Timing, duration: Duration) {
        let value = duration.as_nanos().min(u128::from(u64::MAX)) as u64;
        self.local.sampled_max_ns[timing as usize] =
            self.local.sampled_max_ns[timing as usize].max(value);
        self.dirty = true;
    }

    pub fn start(&mut self, timing: Timing) -> Instant {
        let started = Instant::now();
        self.probe.operation_version.fetch_add(1, Ordering::AcqRel);
        fence(Ordering::Release);
        self.probe
            .operation_started
            .store(nanos(self.origin), Ordering::Relaxed);
        self.probe
            .operation_kind
            .store(timing as u64 + 1, Ordering::Relaxed);
        self.probe.operation_version.fetch_add(1, Ordering::Release);
        started
    }

    pub fn finish(&mut self, timing: Timing, started: Instant) {
        self.timing(timing, started.elapsed());
        self.probe.operation_version.fetch_add(1, Ordering::AcqRel);
        fence(Ordering::Release);
        self.probe.operation_kind.store(0, Ordering::Relaxed);
        self.probe.operation_version.fetch_add(1, Ordering::Release);
    }

    #[inline]
    pub fn flush_batch(&mut self) {
        if self.records & (BATCH - 1) == 0 && self.dirty {
            self.flush();
        }
    }

    pub fn flush(&mut self) {
        self.local.published_at_ns = nanos(self.origin);
        self.probe.sequence.fetch_add(1, Ordering::AcqRel);
        fence(Ordering::Release);
        for (field, value) in self.probe.fields.iter().zip(
            self.local
                .counts
                .iter()
                .chain(self.local.sampled_max_ns.iter())
                .chain(std::iter::once(&self.local.published_at_ns)),
        ) {
            field.store(*value, Ordering::Relaxed);
        }
        self.probe.sequence.fetch_add(1, Ordering::Release);
        self.dirty = false;
    }
}

impl Drop for Writer {
    fn drop(&mut self) {
        self.flush();
        self.mark(Phase::Finished);
        self.probe.operation_kind.store(0, Ordering::Release);
        self.probe.finished.store(true, Ordering::Release);
    }
}

struct Session {
    generation: u64,
    requested_slot: Option<u64>,
    ingress: Arc<Probe>,
}

struct SourceInner {
    name: &'static str,
    capacity: usize,
    session: Mutex<Option<Session>>,
    publisher: Arc<Probe>,
    history: Mutex<VecDeque<Observation>>,
    last_event_ns: AtomicU64,
    last_stall_ns: AtomicU64,
    last_rejection: Mutex<Option<RejectionRecord>>,
}

#[derive(Clone)]
pub struct Source {
    inner: Arc<SourceInner>,
    recorder: Recorder,
}

#[derive(Clone)]
pub struct WeakSource {
    inner: Weak<SourceInner>,
    recorder: Weak<Registry>,
}

impl WeakSource {
    pub fn upgrade(&self) -> Option<Source> {
        Some(Source {
            inner: self.inner.upgrade()?,
            recorder: Recorder {
                enabled: true,
                inner: self.recorder.upgrade()?,
            },
        })
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct Observation {
    pub sampled_at_ns: u64,
    pub source_heartbeat_at_ns: u64,
    pub session_available: bool,
    pub generation: u64,
    pub requested_slot: Option<u64>,
    pub ingress: Option<Snapshot>,
    pub ingress_finished: bool,
    pub publisher: Option<Snapshot>,
    pub ingress_operation: Option<Operation>,
    pub publisher_operation: Option<Operation>,
    pub ingress_operation_available: bool,
    pub publisher_operation_available: bool,
    pub ingress_progress: Option<Progress>,
    pub publisher_progress: Option<Progress>,
}

struct Event {
    id: u64,
    payload: String,
}

struct Registry {
    origin: Instant,
    sources: Mutex<Vec<Weak<SourceInner>>>,
    generation: AtomicU64,
    heartbeat: AtomicU64,
    events: ArrayQueue<Event>,
    issued: AtomicU64,
    flushed: AtomicU64,
    pending_events: AtomicU64,
    suppressed: AtomicU64,
    notify: Notify,
    event_rate: Mutex<(u64, usize)>,
}

#[derive(Clone)]
pub struct Recorder {
    enabled: bool,
    inner: Arc<Registry>,
}

impl Recorder {
    pub fn new(enabled: bool) -> Self {
        Self {
            enabled,
            inner: Arc::new(Registry {
                origin: Instant::now(),
                sources: Mutex::new(Vec::new()),
                generation: AtomicU64::new(0),
                heartbeat: AtomicU64::new(0),
                events: ArrayQueue::new(4),
                issued: AtomicU64::new(0),
                flushed: AtomicU64::new(0),
                pending_events: AtomicU64::new(0),
                suppressed: AtomicU64::new(0),
                notify: Notify::new(),
                event_rate: Mutex::new((0, 0)),
            }),
        }
    }

    pub fn enabled(&self) -> bool {
        self.enabled
    }

    pub fn source(&self, name: &'static str, capacity: usize) -> Option<Source> {
        if !self.enabled {
            return None;
        }
        let mut sources = self.inner.sources.lock().unwrap();
        sources.retain(|source| source.strong_count() > 0);
        if sources.len() >= MAX_SOURCES {
            self.inner.suppressed.fetch_add(1, Ordering::Relaxed);
            return None;
        }
        let inner = Arc::new(SourceInner {
            name,
            capacity,
            session: Mutex::new(None),
            publisher: Probe::new(),
            history: Mutex::new(VecDeque::with_capacity(HISTORY)),
            last_event_ns: AtomicU64::new(0),
            last_stall_ns: AtomicU64::new(0),
            last_rejection: Mutex::new(None),
        });
        sources.push(Arc::downgrade(&inner));
        Some(Source {
            inner,
            recorder: self.clone(),
        })
    }

    pub fn live_sources(&self) -> usize {
        self.inner
            .sources
            .lock()
            .unwrap()
            .iter()
            .filter(|source| source.strong_count() > 0)
            .count()
    }

    pub fn sample(&self) {
        let Ok(mut sources) = self.inner.sources.try_lock() else {
            return;
        };
        sources.retain(|source| source.strong_count() > 0);
        let live: Vec<_> = sources.iter().filter_map(Weak::upgrade).collect();
        drop(sources);
        for inner in live {
            let source = Source {
                inner,
                recorder: self.clone(),
            };
            let observation = source.observation();
            let ingress_stalled = observation
                .ingress_progress
                .is_some_and(|progress| progress.stalled(observation.sampled_at_ns));
            let publisher_stalled = observation
                .publisher_progress
                .is_some_and(|progress| progress.stalled(observation.sampled_at_ns));
            let pending_handoff = observation.ingress_operation.is_some_and(|operation| {
                operation.timing == Timing::Enqueue as usize
                    && observation
                        .sampled_at_ns
                        .saturating_sub(operation.started_at_ns)
                        >= 1_000_000_000
            });
            let pending_publish = observation.publisher_operation.is_some_and(|operation| {
                operation.timing == Timing::Publish as usize
                    && observation
                        .sampled_at_ns
                        .saturating_sub(operation.started_at_ns)
                        >= 1_000_000_000
            });
            let heartbeat_stale = observation.source_heartbeat_at_ns > 0
                && observation
                    .sampled_at_ns
                    .saturating_sub(observation.source_heartbeat_at_ns)
                    >= 3_000_000_000;
            let now = observation.sampled_at_ns;
            if let Ok(mut history) = source.inner.history.try_lock() {
                expire_history(&mut history, now);
                if history.len() >= HISTORY {
                    history.pop_front();
                }
                history.push_back(observation);
            }
            let last = source.inner.last_stall_ns.load(Ordering::Relaxed);
            if (ingress_stalled
                || publisher_stalled
                || pending_handoff
                || pending_publish
                || heartbeat_stale)
                && (last == 0 || now.saturating_sub(last) >= 30_000_000_000)
            {
                source
                    .inner
                    .last_stall_ns
                    .store(now.max(1), Ordering::Relaxed);
                source.emit(
                    if ingress_stalled {
                        "ingress_stage_stalled"
                    } else if publisher_stalled {
                        "publish_stage_stalled"
                    } else if pending_handoff {
                        "handoff_pending"
                    } else if pending_publish {
                        "sampled_publish_pending"
                    } else {
                        "source_runtime_heartbeat_stale"
                    },
                    None,
                    None,
                );
            }
        }
    }

    pub async fn heartbeat(self, shutdown: CancellationToken) {
        if !self.enabled {
            return;
        }
        let mut interval = tokio::time::interval(Duration::from_secs(1));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                () = shutdown.cancelled() => break,
                _ = interval.tick() => { self.inner.heartbeat.store(nanos(self.inner.origin), Ordering::Relaxed); }
            }
        }
    }

    pub async fn run(self, shutdown: CancellationToken) {
        if !self.enabled {
            return;
        }
        let mut interval = tokio::time::interval(Duration::from_secs(1));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                () = shutdown.cancelled() => break,
                _ = interval.tick() => self.sample(),
                () = self.inner.notify.notified() => {},
            }
            while let Some(event) = self.inner.events.pop() {
                tracing::error!(source_evidence = %event.payload, "source incident evidence");
                self.inner.flushed.fetch_max(event.id, Ordering::Release);
                self.inner.pending_events.fetch_sub(1, Ordering::Release);
            }
        }
    }

    pub async fn flush_budget(&self) {
        if !self.enabled {
            return;
        }
        let deadline = tokio::time::Instant::now() + Duration::from_millis(50);
        while self.inner.pending_events.load(Ordering::Acquire) > 0
            && tokio::time::Instant::now() < deadline
        {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }
}

impl Source {
    pub fn downgrade(&self) -> WeakSource {
        WeakSource {
            inner: Arc::downgrade(&self.inner),
            recorder: Arc::downgrade(&self.recorder.inner),
        }
    }
    pub fn ingress(&self, requested_slot: Option<u64>) -> Writer {
        let probe = Probe::new();
        let generation = self
            .recorder
            .inner
            .generation
            .fetch_add(1, Ordering::Relaxed)
            + 1;
        *self.inner.session.lock().unwrap() = Some(Session {
            generation,
            requested_slot,
            ingress: Arc::clone(&probe),
        });
        let mut writer = Writer::new(probe, self.recorder.inner.origin);
        writer.generation = generation;
        writer
    }

    pub fn publisher(&self) -> Writer {
        Writer::new(
            Arc::clone(&self.inner.publisher),
            self.recorder.inner.origin,
        )
    }

    pub fn observation(&self) -> Observation {
        let now = nanos(self.recorder.inner.origin);
        let session = self.inner.session.try_lock().ok();
        let available = session.is_some();
        let session = session.as_deref().and_then(Option::as_ref);
        let ingress_operation = session.and_then(|session| session.ingress.operation());
        let publisher_operation = self.inner.publisher.operation();
        let mut observation = Observation {
            sampled_at_ns: now,
            source_heartbeat_at_ns: self.recorder.inner.heartbeat.load(Ordering::Relaxed),
            session_available: available,
            generation: session.map_or(0, |session| session.generation),
            requested_slot: session.and_then(|session| session.requested_slot),
            ingress: session.and_then(|session| session.ingress.read()),
            ingress_finished: session
                .is_some_and(|session| session.ingress.finished.load(Ordering::Acquire)),
            publisher: self.inner.publisher.read(),
            ingress_operation: ingress_operation.flatten(),
            publisher_operation: publisher_operation.flatten(),
            ingress_operation_available: ingress_operation.is_some(),
            publisher_operation_available: publisher_operation.is_some(),
            ingress_progress: session.and_then(|session| session.ingress.progress(now)),
            publisher_progress: self.inner.publisher.progress(now),
        };
        if let Ok(history) = self.inner.history.try_lock() {
            if let Some(previous) = history.back() {
                if observation.generation == previous.generation {
                    if let Some(progress) = observation.ingress_progress.as_mut() {
                        progress.carry_since(previous.ingress_progress);
                    }
                }
                if let Some(progress) = observation.publisher_progress.as_mut() {
                    progress.carry_since(previous.publisher_progress);
                }
            }
        }
        observation
    }

    pub fn history(&self) -> Vec<Observation> {
        self.recent_history(nanos(self.recorder.inner.origin))
            .unwrap_or_default()
    }

    fn recent_history(&self, now: u64) -> Option<Vec<Observation>> {
        self.inner.history.try_lock().ok().map(|mut history| {
            expire_history(&mut history, now);
            history.iter().cloned().collect()
        })
    }

    pub fn emit(
        &self,
        reason: &'static str,
        requested_slot: Option<u64>,
        rejection: Option<Rejection>,
    ) {
        self.emit_ingress(reason, requested_slot, rejection, None);
    }

    pub fn emit_ingress(
        &self,
        reason: &'static str,
        requested_slot: Option<u64>,
        rejection: Option<Rejection>,
        writer: Option<&Writer>,
    ) {
        let now = nanos(self.recorder.inner.origin);
        let last = self.inner.last_event_ns.load(Ordering::Relaxed);
        if let Some(rejection) = rejection {
            if let Ok(mut latest) = self.inner.last_rejection.try_lock() {
                *latest = Some(RejectionRecord {
                    generation: writer.map(|writer| writer.generation),
                    requested_slot,
                    detail: rejection,
                });
            }
        }
        let critical = matches!(reason, "replay_failed" | "publish_failed" | "source_failed");
        if !critical && last != 0 && now.saturating_sub(last) < 1_000_000_000 {
            self.recorder
                .inner
                .suppressed
                .fetch_add(1, Ordering::Relaxed);
            return;
        }
        if !critical {
            let admitted = self
                .recorder
                .inner
                .event_rate
                .try_lock()
                .is_ok_and(|mut rate| {
                    let second = now / 1_000_000_000;
                    if rate.0 != second {
                        *rate = (second, 0);
                    }
                    if rate.1 >= 4 {
                        return false;
                    }
                    rate.1 += 1;
                    true
                });
            if !admitted {
                self.recorder
                    .inner
                    .suppressed
                    .fetch_add(1, Ordering::Relaxed);
                return;
            }
        }
        self.inner
            .last_event_ns
            .store(now.max(1), Ordering::Relaxed);
        let current = self.observation();
        let captured_unix_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .ok()
            .map(|duration| duration.as_millis());
        let last_rejection = self.inner.last_rejection.try_lock().ok();
        let rejection_available = last_rejection.is_some();
        let latest_rejection = last_rejection.as_deref().copied().flatten();
        drop(last_rejection);
        let history = self.recent_history(now);
        let history_available = history.is_some();
        let mut history = history.unwrap_or_default();
        let mut trimmed = 0;
        let payload = loop {
            let payload = serde_json::json!({
                "pid": std::process::id(), "source": self.inner.name, "reason": reason,
                "captured_unix_ms": captured_unix_ms, "captured_monotonic_ns": now,
                "event_generation": writer.map(|writer| writer.generation), "event_ingress": writer.and_then(|writer| writer.probe.read()),
                "requested_slot": requested_slot, "rejection": rejection, "fifo_capacity": self.inner.capacity,
                "last_rejection": latest_rejection, "last_rejection_available": rejection_available,
                "counter_layout": COUNT_NAMES, "sampled_max_ns_layout": TIMING_NAMES,
                "batch_uncertainty_records": BATCH - 1, "publisher_scope": "source_lifetime_not_session",
                "history_window_seconds": 120, "history_capacity": HISTORY,
                "progress_record_bits": 61, "progress_age_basis": "first_observed_not_operation_start",
                "current": current, "history": history, "history_trimmed": trimmed,
                "history_available": history_available,
                "suppressed_events": self.recorder.inner.suppressed.load(Ordering::Relaxed),
            }).to_string();
            if payload.len() <= MAX_EVENT_BYTES {
                break payload;
            }
            if history.is_empty() {
                self.recorder
                    .inner
                    .suppressed
                    .fetch_add(1, Ordering::Relaxed);
                return;
            }
            history.remove(0);
            trimmed += 1;
        };
        let id = self.recorder.inner.issued.fetch_add(1, Ordering::AcqRel) + 1;
        self.recorder
            .inner
            .pending_events
            .fetch_add(1, Ordering::AcqRel);
        match self.recorder.inner.events.push(Event { id, payload }) {
            Ok(()) => self.recorder.inner.notify.notify_one(),
            Err(event) => {
                self.recorder
                    .inner
                    .suppressed
                    .fetch_add(1, Ordering::Relaxed);
                if critical {
                    if self.recorder.inner.events.pop().is_some() {
                        self.recorder
                            .inner
                            .pending_events
                            .fetch_sub(1, Ordering::Release);
                    }
                    if self.recorder.inner.events.push(event).is_ok() {
                        self.recorder.inner.notify.notify_one();
                    } else {
                        self.recorder
                            .inner
                            .pending_events
                            .fetch_sub(1, Ordering::Release);
                    }
                } else {
                    self.recorder
                        .inner
                        .pending_events
                        .fetch_sub(1, Ordering::Release);
                }
            }
        }
    }
}

fn expire_history(history: &mut VecDeque<Observation>, now: u64) {
    let cutoff = now.saturating_sub(HISTORY_WINDOW_NS);
    while history
        .front()
        .is_some_and(|entry| entry.sampled_at_ns < cutoff)
    {
        history.pop_front();
    }
}

fn nanos(origin: Instant) -> u64 {
    origin.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64
}

#[cfg(test)]
pub(crate) mod tests;
