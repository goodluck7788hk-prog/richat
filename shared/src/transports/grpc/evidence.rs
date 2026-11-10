use {
    crate::transports::{RecvError, RecvItem},
    serde::Serialize,
    std::{
        collections::VecDeque,
        net::SocketAddr,
        sync::{
            Arc, Mutex, Weak,
            atomic::{AtomicU64, Ordering::Relaxed},
        },
        task::Poll,
        time::{Duration, Instant, SystemTime},
    },
    tokio::time::{MissedTickBehavior, interval},
};

const MAX_STREAMS: usize = 8;
const HISTORY_WINDOW: Duration = Duration::from_secs(120);
const MAX_SAMPLES: usize = 121;
const BATCH_POLLS: u64 = 256;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
struct Counters {
    polls: u64,
    pending: u64,
    messages: u64,
    yielded_bytes: u64,
}

#[derive(Default)]
struct Published {
    polls: AtomicU64,
    pending: AtomicU64,
    messages: AtomicU64,
    yielded_bytes: AtomicU64,
}

impl Published {
    fn store(&self, counters: Counters) {
        self.pending.store(counters.pending, Relaxed);
        self.messages.store(counters.messages, Relaxed);
        self.yielded_bytes.store(counters.yielded_bytes, Relaxed);
        self.polls.store(counters.polls, Relaxed);
    }

    fn load(&self) -> Counters {
        Counters {
            polls: self.polls.load(Relaxed),
            pending: self.pending.load(Relaxed),
            messages: self.messages.load(Relaxed),
            yielded_bytes: self.yielded_bytes.load(Relaxed),
        }
    }
}

#[derive(Default)]
struct StreamState {
    published: Published,
    history: Mutex<VecDeque<(Instant, Counters)>>,
}

#[derive(Default)]
pub(super) struct Recorder {
    streams: Mutex<Vec<Weak<StreamState>>>,
    last_emit: Mutex<Option<Instant>>,
}

impl Recorder {
    pub(super) fn register(self: &Arc<Self>, peer: Option<SocketAddr>) -> Option<Probe> {
        let peer = peer.filter(|peer| peer.ip().is_loopback())?;
        let mut streams = self.streams.lock().ok()?;
        streams.retain(|stream| stream.strong_count() > 0);
        if streams.len() >= MAX_STREAMS {
            return None;
        }
        let state = Arc::new(StreamState::default());
        streams.push(Arc::downgrade(&state));
        Some(Probe {
            recorder: Arc::clone(self),
            state,
            peer_port: peer.port(),
            counters: Counters::default(),
            terminal: false,
        })
    }

    pub(super) async fn sample(&self) {
        let mut tick = interval(Duration::from_secs(1));
        tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
        loop {
            tick.tick().await;
            self.sample_at(Instant::now());
        }
    }

    fn sample_at(&self, now: Instant) {
        let Ok(mut streams) = self.streams.try_lock() else {
            return;
        };
        streams.retain(|stream| {
            let Some(stream) = stream.upgrade() else {
                return false;
            };
            if let Ok(mut history) = stream.history.try_lock() {
                while history.front().is_some_and(|(sampled, _)| {
                    now.saturating_duration_since(*sampled) > HISTORY_WINDOW
                }) || history.len() >= MAX_SAMPLES
                {
                    history.pop_front();
                }
                history.push_back((now, stream.published.load()));
            }
            true
        });
    }

    fn admit_event(&self, now: Instant) -> bool {
        let Ok(mut last) = self.last_emit.try_lock() else {
            return false;
        };
        if last.is_some_and(|previous| now.saturating_duration_since(previous).as_secs() < 1) {
            return false;
        }
        *last = Some(now);
        true
    }
}

pub(super) struct Probe {
    recorder: Arc<Recorder>,
    state: Arc<StreamState>,
    peer_port: u16,
    counters: Counters,
    terminal: bool,
}

#[derive(Serialize)]
pub(super) struct Incident {
    captured_unix_ms: u64,
    peer_port: u16,
    batch_uncertainty_polls: u64,
    history_window_seconds: u64,
    terminal: Counters,
    history: Option<Vec<Sample>>,
}

#[derive(Serialize)]
struct Sample {
    age_ms: u64,
    counters: Counters,
}

impl Probe {
    pub(super) fn observe(&mut self, item: &Poll<Option<Result<RecvItem, RecvError>>>) {
        self.counters.polls += 1;
        match item {
            Poll::Pending => self.counters.pending += 1,
            Poll::Ready(Some(Ok(message))) => {
                self.counters.messages += 1;
                self.counters.yielded_bytes += message.len() as u64;
            }
            _ => {}
        }
        if self.counters.polls.is_multiple_of(BATCH_POLLS) {
            self.state.published.store(self.counters);
        }
    }

    pub(super) fn lagged(&mut self, now: Instant) -> Option<Incident> {
        if std::mem::replace(&mut self.terminal, true) || !self.recorder.admit_event(now) {
            return None;
        }
        let history = self.state.history.try_lock().ok().map(|history| {
            history
                .iter()
                .filter_map(|(sampled, counters)| {
                    let age = now.saturating_duration_since(*sampled);
                    (age <= HISTORY_WINDOW).then_some(Sample {
                        age_ms: age.as_millis() as u64,
                        counters: *counters,
                    })
                })
                .collect()
        });
        Some(Incident {
            captured_unix_ms: SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as u64,
            peer_port: self.peer_port,
            batch_uncertainty_polls: BATCH_POLLS - 1,
            history_window_seconds: HISTORY_WINDOW.as_secs(),
            terminal: self.counters,
            history,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn loopback() -> Option<SocketAddr> {
        Some("127.0.0.1:31004".parse().unwrap())
    }

    #[test]
    fn only_loopback_gets_a_probe_and_registry_is_bounded() {
        let recorder = Arc::new(Recorder::default());
        assert!(recorder.register(None).is_none());
        assert!(
            recorder
                .register(Some("192.0.2.1:31004".parse().unwrap()))
                .is_none()
        );
        let mut probes = (0..MAX_STREAMS)
            .map(|_| recorder.register(loopback()).unwrap())
            .collect::<Vec<_>>();
        assert!(recorder.register(loopback()).is_none());
        probes.pop();
        assert!(recorder.register(loopback()).is_some());
    }

    #[test]
    fn history_is_batched_and_terminal_counts_include_the_partial_batch() {
        let recorder = Arc::new(Recorder::default());
        let mut probe = recorder.register(loopback()).unwrap();
        let now = Instant::now();
        let message = Poll::Ready(Some(Ok(Arc::new(vec![1, 2, 3]))));
        for _ in 0..BATCH_POLLS - 1 {
            probe.observe(&message);
        }
        recorder.sample_at(now);
        probe.observe(&Poll::Pending);
        recorder.sample_at(now + Duration::from_secs(1));
        probe.observe(&message);
        probe.observe(&Poll::Ready(Some(Err(RecvError::Lagged))));
        let event = probe.lagged(now + Duration::from_secs(2)).unwrap();
        let history = event.history.unwrap();
        assert_eq!(history[0].counters, Counters::default());
        assert_eq!(history[1].counters.polls, BATCH_POLLS);
        assert_eq!(history[1].counters.pending, 1);
        assert_eq!(event.terminal.messages, BATCH_POLLS);
        assert_eq!(event.terminal.yielded_bytes, BATCH_POLLS * 3);
        assert_eq!(event.terminal.polls, BATCH_POLLS + 2);
        assert!(probe.lagged(now + Duration::from_secs(3)).is_none());
    }

    #[test]
    fn event_expires_history_even_when_the_sampler_stopped() {
        let recorder = Arc::new(Recorder::default());
        let mut probe = recorder.register(loopback()).unwrap();
        let now = Instant::now();
        for _ in 0..MAX_SAMPLES + 10 {
            recorder.sample_at(now);
        }
        assert_eq!(probe.state.history.lock().unwrap().len(), MAX_SAMPLES);
        let event = probe.lagged(now + Duration::from_secs(121)).unwrap();
        assert!(event.history.unwrap().is_empty());
    }

    #[test]
    fn lagged_evidence_rate_limits_across_connections() {
        let recorder = Arc::new(Recorder::default());
        let now = Instant::now();
        let mut first = recorder.register(loopback()).unwrap();
        let mut second = recorder.register(loopback()).unwrap();
        let mut later = recorder.register(loopback()).unwrap();
        assert!(first.lagged(now).is_some());
        assert!(second.lagged(now + Duration::from_millis(200)).is_none());
        assert!(later.lagged(now + Duration::from_secs(1)).is_some());
    }
}
