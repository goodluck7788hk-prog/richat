use super::*;

pub(crate) fn queued_events(recorder: &Recorder) -> Vec<serde_json::Value> {
    let mut events = Vec::new();
    while let Some(event) = recorder.inner.events.pop() {
        events.push(serde_json::from_str(&event.payload).unwrap());
    }
    events
}

#[test]
fn batch_visibility_is_explicit_and_final_residue_is_flushed() {
    let recorder = Recorder::new(true);
    let source = recorder.source("fixture", 16).unwrap();
    let mut writer = source.ingress(Some(42));
    for _ in 0..1023 {
        writer.count(Count::Frames, 1);
        writer.count(Count::Enqueued, 1);
        writer.flush_batch();
    }
    assert!(source.observation().ingress.is_none());
    writer.count(Count::Frames, 1);
    writer.count(Count::Enqueued, 1);
    writer.flush_batch();
    let observation = source.observation();
    assert_eq!(
        observation.ingress.unwrap().counts[Count::Enqueued as usize],
        1024
    );
    writer.count(Count::Frames, 1);
    drop(writer);
    let observation = source.observation();
    assert_eq!(
        observation.ingress.unwrap().counts[Count::Frames as usize],
        1025
    );
    assert!(observation.ingress_finished);
}

#[test]
fn history_is_bounded_and_reconnects_have_distinct_generations() {
    let recorder = Recorder::new(true);
    let source = recorder.source("fixture", 16).unwrap();
    let first = source.ingress(Some(42));
    let first_id = source.observation().generation;
    drop(first);
    let second = source.ingress(Some(43));
    assert_ne!(source.observation().generation, first_id);
    assert_eq!(source.observation().requested_slot, Some(43));
    for _ in 0..125 {
        recorder.sample();
    }
    assert_eq!(source.history().len(), 121);
    drop(second);
}

#[test]
fn two_minute_history_survives_incident_serialization_without_early_trimming() {
    let recorder = Recorder::new(true);
    let source = recorder.source("fixture", 16384).unwrap();
    let mut writer = source.ingress(Some(42));
    let mut publisher = source.publisher();
    writer.count(Count::Frames, 1024);
    writer.flush();
    publisher.count(Count::Dequeued, 1024);
    publisher.flush();
    for _ in 0..121 {
        recorder.sample();
    }
    source.emit("upstream_lagged", None, None);
    let event = recorder.inner.events.pop().unwrap();
    let payload: serde_json::Value = serde_json::from_str(&event.payload).unwrap();
    assert_eq!(payload["history"].as_array().unwrap().len(), 121);
    assert_eq!(payload["history_trimmed"], 0);
    assert_eq!(payload["history_window_seconds"], 120);
    assert!(event.payload.len() <= 262144);
}

#[test]
fn history_expires_by_age_even_if_sampling_stops() {
    let mut recorder = Recorder::new(true);
    Arc::get_mut(&mut recorder.inner).unwrap().origin = Instant::now() - Duration::from_secs(180);
    let source = recorder.source("fixture", 1).unwrap();
    let mut expired = source.observation();
    expired.sampled_at_ns = 59_000_000_000;
    source.inner.history.lock().unwrap().push_back(expired);
    assert!(source.history().is_empty());
}

#[test]
fn maximum_numeric_snapshots_keep_the_full_two_minute_incident_history() {
    let recorder = Recorder::new(true);
    let source = recorder
        .source("maximum-numeric-fixture", usize::MAX)
        .unwrap();
    let mut observation = source.observation();
    let maximum = Snapshot {
        counts: [u64::MAX; COUNTS],
        sampled_max_ns: [u64::MAX; TIMINGS],
        published_at_ns: u64::MAX,
    };
    observation.ingress = Some(maximum);
    observation.publisher = Some(maximum);
    observation.ingress_operation = Some(Operation {
        timing: 3,
        started_at_ns: u64::MAX,
    });
    observation.publisher_operation = observation.ingress_operation;
    observation.ingress_progress = Some(Progress {
        record: u64::MAX >> 3,
        phase: Phase::Publish,
        observed_since_ns: u64::MAX,
    });
    observation.publisher_progress = observation.ingress_progress;
    source
        .inner
        .history
        .lock()
        .unwrap()
        .extend(std::iter::repeat_n(observation, 121));
    source.emit("replay_failed", Some(u64::MAX), None);
    let event = recorder.inner.events.pop().unwrap();
    let payload: serde_json::Value = serde_json::from_str(&event.payload).unwrap();
    assert_eq!(payload["history"].as_array().unwrap().len(), 121);
    assert_eq!(payload["history_trimmed"], 0);
    assert!(event.payload.len() <= MAX_EVENT_BYTES);
}

#[test]
fn stable_unsampled_stage_emits_early_without_treating_idle_receive_as_failure() {
    for phase in [
        Phase::Parse,
        Phase::Enqueue,
        Phase::Publish,
        Phase::Receive,
        Phase::Idle,
    ] {
        let mut recorder = Recorder::new(true);
        Arc::get_mut(&mut recorder.inner).unwrap().origin = Instant::now() - Duration::from_secs(5);
        let source = recorder.source("fixture", 16384).unwrap();
        let mut writer = source.ingress(None);
        for _ in 0..1026 {
            writer.count(Count::Frames, 1);
        }
        assert!(!writer.sample_due());
        writer.mark(phase);
        recorder.sample();
        {
            let mut history = source.inner.history.lock().unwrap();
            history
                .back_mut()
                .unwrap()
                .ingress_progress
                .as_mut()
                .unwrap()
                .observed_since_ns = 0;
        }
        recorder.sample();
        let expected = usize::from(matches!(
            phase,
            Phase::Parse | Phase::Enqueue | Phase::Publish
        ));
        assert_eq!(recorder.inner.events.len(), expected);
        if let Some(event) = recorder.inner.events.pop() {
            assert!(event.payload.contains("ingress_stage_stalled"));
        }
        assert!(source.observation().ingress_operation.is_none());
        assert_eq!(source.observation().ingress_progress.unwrap().record, 1026);
    }
}

#[test]
fn reconnect_does_not_inherit_the_old_ingress_stage_age() {
    let recorder = Recorder::new(true);
    let source = recorder.source("fixture", 1).unwrap();
    let old = source.ingress(None);
    old.mark(Phase::Parse);
    recorder.sample();
    source
        .inner
        .history
        .lock()
        .unwrap()
        .back_mut()
        .unwrap()
        .ingress_progress
        .as_mut()
        .unwrap()
        .observed_since_ns = 0;
    let new = source.ingress(None);
    new.mark(Phase::Parse);
    assert!(
        source
            .observation()
            .ingress_progress
            .unwrap()
            .observed_since_ns
            > 0
    );
    drop(old);
    assert_eq!(
        source.observation().ingress_progress.unwrap().phase,
        Phase::Parse
    );
}

#[test]
fn concurrent_progress_reads_keep_phase_and_record_in_one_atomic_word() {
    let probe = Probe::new();
    let writing = probe.clone();
    let task = std::thread::spawn(move || {
        let mut writer = Writer::new(writing, Instant::now());
        for record in 1..=100000 {
            writer.count(Count::Frames, 1);
            writer.mark(if record % 2 == 0 {
                Phase::Parse
            } else {
                Phase::Enqueue
            });
        }
    });
    while !task.is_finished() {
        if let Some(progress) = probe.progress(0) {
            match progress.phase {
                Phase::Parse => assert_eq!(progress.record % 2, 0),
                Phase::Enqueue => assert_eq!(progress.record % 2, 1),
                Phase::Finished => assert_eq!(progress.record, 100000),
                other => panic!("unexpected marker {other:?}"),
            }
        }
    }
    task.join().unwrap();
    assert_eq!(probe.progress(0).unwrap().phase, Phase::Finished);
}

#[test]
fn disabled_recorder_does_not_register_or_emit() {
    let recorder = Recorder::new(false);
    assert!(recorder.source("fixture", 1).is_none());
    assert_eq!(recorder.live_sources(), 0);
}

#[test]
fn dropping_source_releases_registry_without_any_channel_endpoints() {
    let recorder = Recorder::new(true);
    let source = recorder.source("fixture", 16).unwrap();
    let writer = source.ingress(None);
    assert_eq!(recorder.live_sources(), 1);
    drop(writer);
    drop(source);
    recorder.sample();
    assert_eq!(recorder.live_sources(), 0);
}

#[test]
fn incident_queue_is_bounded_and_never_waits_for_a_logger() {
    let recorder = Recorder::new(true);
    let source = recorder.source("fixture", 16).unwrap();
    for _ in 0..20 {
        source.emit("upstream_lagged", None, None);
    }
    assert!(recorder.inner.events.len() <= 4);
    assert!(recorder.inner.suppressed.load(Ordering::Relaxed) > 0);
    let event = recorder.inner.events.pop().unwrap();
    assert!(event.payload.len() <= MAX_EVENT_BYTES);
    let decoded: serde_json::Value = serde_json::from_str(&event.payload).unwrap();
    assert_eq!(decoded["batch_uncertainty_records"], 1023);
    assert_eq!(decoded["reason"], "upstream_lagged");
}

#[tokio::test]
async fn background_sampler_and_logger_stop_with_the_owned_cancellation_token() {
    let recorder = Recorder::new(true);
    let shutdown = tokio_util::sync::CancellationToken::new();
    let task = tokio::spawn(recorder.clone().run(shutdown.clone()));
    shutdown.cancel();
    tokio::time::timeout(std::time::Duration::from_secs(1), task)
        .await
        .unwrap()
        .unwrap();
}

#[test]
fn sampled_inflight_operation_is_visible_without_fabricating_batch_counts() {
    let recorder = Recorder::new(true);
    let source = recorder.source("fixture", 1).unwrap();
    let mut writer = source.ingress(None);
    let started = writer.start(Timing::Enqueue);
    let observation = source.observation();
    assert!(observation.ingress.is_none());
    assert_eq!(
        observation.ingress_operation.unwrap().timing,
        Timing::Enqueue as usize
    );
    writer.finish(Timing::Enqueue, started);
    assert!(source.observation().ingress_operation.is_none());
}

#[test]
fn contended_snapshot_returns_unknown_without_waiting() {
    let recorder = Recorder::new(true);
    let source = recorder.source("fixture", 1).unwrap();
    let mut writer = source.ingress(None);
    writer.flush();
    writer.probe.sequence.store(3, Ordering::Release);
    assert!(source.observation().ingress.is_none());
    writer.probe.sequence.store(4, Ordering::Release);
    let held = source.inner.session.lock().unwrap();
    assert!(!source.observation().session_available);
    drop(held);
}

#[test]
fn terminal_replay_failure_is_not_suppressed_by_the_initial_lagged_event() {
    let recorder = Recorder::new(true);
    let source = recorder.source("fixture", 1).unwrap();
    source.emit("upstream_lagged", None, None);
    source.emit(
        "replay_failed",
        Some(42),
        Some(Rejection {
            kind: "slot_not_available",
            grpc_code: Some(3),
            first_available_slot: Some(43),
        }),
    );
    let first = recorder.inner.events.pop().unwrap();
    let second = recorder
        .inner
        .events
        .pop()
        .expect("fatal context was suppressed");
    assert!(first.payload.contains("upstream_lagged"));
    assert!(second.payload.contains("replay_failed"));
    assert!(second.payload.contains("first_available_slot\":43"));
}

#[test]
fn old_ingress_event_keeps_its_own_generation_after_a_new_connection_starts() {
    let recorder = Recorder::new(true);
    let source = recorder.source("fixture", 1).unwrap();
    let mut old = source.ingress(Some(42));
    old.count(Count::Frames, 3);
    old.flush();
    let _new = source.ingress(Some(43));
    source.emit_ingress("upstream_lagged", Some(42), None, Some(&old));
    let payload: serde_json::Value =
        serde_json::from_str(&recorder.inner.events.pop().unwrap().payload).unwrap();
    assert_eq!(payload["event_generation"], old.generation);
    assert_ne!(
        payload["event_generation"],
        payload["current"]["generation"]
    );
    assert_eq!(payload["event_ingress"]["counts"][0], 3);
}

#[test]
fn repeated_rejections_are_limited_but_terminal_keeps_the_latest_numeric_bound() {
    let recorder = Recorder::new(true);
    let source = recorder.source("fixture", 1).unwrap();
    for bound in 100..120 {
        source.emit(
            "subscribe_replay_rejected",
            Some(42),
            Some(Rejection {
                kind: "slot_not_available",
                grpc_code: Some(3),
                first_available_slot: Some(bound),
            }),
        );
    }
    assert_eq!(recorder.inner.events.len(), 1);
    source.emit("replay_failed", Some(42), None);
    recorder.inner.events.pop();
    let event = recorder.inner.events.pop().unwrap();
    assert!(event.payload.contains("119"));
}

#[test]
fn concurrent_batch_snapshots_do_not_mix_counter_fields() {
    let probe = Probe::new();
    let writer_probe = probe.clone();
    let task = std::thread::spawn(move || {
        let mut writer = Writer::new(writer_probe, Instant::now());
        for _ in 0..100_000 {
            writer.count(Count::Frames, 1);
            writer.count(Count::Bytes, 3);
            writer.count(Count::Enqueued, 1);
            writer.flush();
        }
    });
    while !task.is_finished() {
        if let Some(snapshot) = probe.read() {
            assert_eq!(
                snapshot.counts[Count::Frames as usize],
                snapshot.counts[Count::Enqueued as usize]
            );
            assert_eq!(
                snapshot.counts[Count::Bytes as usize],
                snapshot.counts[Count::Frames as usize] * 3
            );
        }
    }
    task.join().unwrap();
}

#[tokio::test(start_paused = true)]
async fn flush_budget_does_not_confuse_a_newer_event_id_with_queue_drain() {
    let recorder = Recorder::new(true);
    let source = recorder.source("fixture", 1).unwrap();
    source.emit("replay_failed", Some(42), None);
    recorder.inner.flushed.store(99, Ordering::Release);
    let started = tokio::time::Instant::now();
    recorder.flush_budget().await;
    assert!(started.elapsed() >= Duration::from_millis(50));
    assert_eq!(recorder.inner.events.len(), 1);
}
