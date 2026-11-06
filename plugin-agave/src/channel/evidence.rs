use {
    super::{Shared, State},
    solana_clock::Slot,
    std::{
        fmt,
        sync::{
            Mutex,
            atomic::{AtomicU64, Ordering},
        },
        time::{Duration, Instant},
    },
};

const LOG_TARGET: &str = "richat_plugin_agave::channel::evidence";
static GLOBAL_LIMIT: Mutex<ErrorRateLimit> = Mutex::new(ErrorRateLimit::new(16));
static NEXT_READER: AtomicU64 = AtomicU64::new(1);

#[derive(Debug)]
pub(super) struct ErrorRateLimit {
    started: Option<Instant>,
    emitted: u32,
    limit: u32,
    id: u64,
}

impl ErrorRateLimit {
    const fn new(limit: u32) -> Self {
        Self {
            started: None,
            emitted: 0,
            limit,
            id: 0,
        }
    }

    pub(super) fn reader() -> Self {
        Self {
            id: NEXT_READER.fetch_add(1, Ordering::Relaxed),
            ..Self::new(1)
        }
    }

    fn admit(&mut self, now: Instant) -> bool {
        if self
            .started
            .is_none_or(|started| now.saturating_duration_since(started) >= Duration::from_secs(1))
        {
            self.started = Some(now);
            self.emitted = 0;
        }
        if self.emitted >= self.limit {
            return false;
        }
        self.emitted += 1;
        true
    }
}

#[derive(Clone, Copy)]
pub(super) enum LagReason {
    PositionOverwrite,
    ByteEviction,
}

struct RingSnapshot {
    head: u64,
    tail: u64,
    capacity: usize,
    bytes_total: usize,
    bytes_limit: usize,
    head_slot: Option<Slot>,
    tail_slot: Option<Slot>,
    first_available_slot: Option<Slot>,
    last_available_slot: Option<Slot>,
}

impl RingSnapshot {
    fn capture(shared: &Shared, state: &State) -> Self {
        let slot_at = |position| {
            let item = shared.buffer_idx(shared.get_idx(position));
            item.data.as_ref().map(|_| item.slot)
        };
        let has_messages = state.head <= state.tail;
        Self {
            head: state.head,
            tail: state.tail,
            capacity: shared.buffer.len(),
            bytes_total: state.bytes_total,
            bytes_limit: state.bytes_max,
            head_slot: has_messages.then(|| slot_at(state.head)).flatten(),
            tail_slot: has_messages.then(|| slot_at(state.tail)).flatten(),
            first_available_slot: state.slots.first_key_value().map(|(slot, _)| *slot),
            last_available_slot: state.slots.last_key_value().map(|(slot, _)| *slot),
        }
    }
}

pub(super) struct ErrorEvidence {
    error: &'static str,
    reason: &'static str,
    next_position: Option<u64>,
    next_after_error: Option<u64>,
    observed_position: Option<u64>,
    observed_slot: Option<Slot>,
    requested_replay_slot: Option<Slot>,
    ring: RingSnapshot,
}

impl ErrorEvidence {
    pub(super) fn lagged(
        shared: &Shared,
        state: &State,
        reason: LagReason,
        next_position: u64,
        next_after_error: u64,
        observed: (u64, Slot),
    ) -> Self {
        Self {
            error: "lagged",
            reason: match reason {
                LagReason::PositionOverwrite => "position_overwrite",
                LagReason::ByteEviction => "byte_eviction",
            },
            next_position: Some(next_position),
            next_after_error: Some(next_after_error),
            observed_position: Some(observed.0),
            observed_slot: Some(observed.1),
            requested_replay_slot: None,
            ring: RingSnapshot::capture(shared, state),
        }
    }

    pub(super) fn replay(shared: &Shared, state: &State, requested: Slot) -> Self {
        let ring = RingSnapshot::capture(shared, state);
        let reason = match (ring.first_available_slot, ring.last_available_slot) {
            (Some(first), _) if requested < first => "old",
            (_, Some(last)) if requested > last => "future",
            (Some(_), Some(_)) => "numeric_gap",
            _ => "uninitialized",
        };
        Self {
            error: if ring.first_available_slot.is_some() {
                "slot_not_available"
            } else {
                "not_initialized"
            },
            reason,
            next_position: None,
            next_after_error: None,
            observed_position: None,
            observed_slot: None,
            requested_replay_slot: Some(requested),
            ring,
        }
    }

    pub(super) fn emit(self, reader: Option<&mut ErrorRateLimit>) {
        if !log::log_enabled!(target: LOG_TARGET, log::Level::Warn) {
            return;
        }
        let now = Instant::now();
        let reader_id = reader.as_ref().map_or(0, |reader| reader.id);
        if reader.is_some_and(|reader| !reader.admit(now)) {
            return;
        }
        let admitted = GLOBAL_LIMIT
            .try_lock()
            .is_ok_and(|mut limit| limit.admit(now));
        if !admitted {
            return;
        }
        log::warn!(
            target: LOG_TARGET,
            "evidence=plugin_channel pid={} reader_id={} error={} reason={} next_position={} next_after_error={} observed_position={} observed_slot={} requested_replay_slot={} head={} tail={} capacity={} bytes_total={} bytes_limit={} head_slot={} tail_slot={} first_available_slot={} last_available_slot={}",
            std::process::id(),
            reader_id,
            self.error,
            self.reason,
            Optional(self.next_position),
            Optional(self.next_after_error),
            Optional(self.observed_position),
            Optional(self.observed_slot),
            Optional(self.requested_replay_slot),
            self.ring.head,
            self.ring.tail,
            self.ring.capacity,
            self.ring.bytes_total,
            self.ring.bytes_limit,
            Optional(self.ring.head_slot),
            Optional(self.ring.tail_slot),
            Optional(self.ring.first_available_slot),
            Optional(self.ring.last_available_slot),
        );
    }
}

struct Optional(Option<u64>);

impl fmt::Display for Optional {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            Some(value) => value.fmt(formatter),
            None => formatter.write_str("none"),
        }
    }
}
