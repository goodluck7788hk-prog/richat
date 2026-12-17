> Historical 4.4.1 repair record. The [4.5.0 candidate](AGAVE-450.md) keeps the functional fixes and removes the incident recorder.

# Producer restart below the reconnect checkpoint

Local repair on `agave-4.4.1`, based on `c027142`, 2026-11-15.

## Demonstrated failure

During the paired rollout, the daemon retained checkpoint 469748403 while the
restarted plugin had only recovered through slot 469748334. The plugin reported
`reason=future` but returned `SlotNotAvailable`. Native gRPC encoded this as
`InvalidArgument`, and the daemon correctly treated that code as an explicit
replay refusal. Single-source replay then failed and the paired controller
detected an unexpected daemon restart and rolled back.

The producer-side classification was wrong: a checkpoint ahead of the recovered
producer is not evidence of evicted history. This explains this rollout failure;
it does not establish the cause of the historical spontaneous stream stalls.

## Repair and integrity boundary

- Under the existing subscription lock, a missing requested slot greater than
  the producer's monotonic observed-slot maximum returns
  `SlotNotReady { slot, last_observed }`.
- The observed maximum is maintained only when the existing slot-index insertion
  creates an entry. It survives eviction and lower-slot callbacks. Using the
  maximum *retained* slot instead would misclassify already-evicted history as
  future when the retained range regresses.
- Native gRPC maps it to `Unavailable`. Existing consumers already retry that
  status with their configured backoff and the unchanged checkpoint.
- QUIC maps it to the existing retryable `NotInitialized` wire code. No protobuf
  schema change or coordinated client upgrade is required for this status.
- Missing slots within or before the retained range still return
  `SlotNotAvailable`. If a previously future checkpoint becomes a numeric gap or
  is evicted before a retry, replay must fail explicitly.
- An empty producer retains its existing `NotInitialized` behavior. Successful
  replay starts at the requested slot. No checkpoint clearing, live fallback,
  weakened restart detection or deployment rollback changes were introduced.

The repair requires the new plugin to be loaded; a daemon-only rollout cannot
correct the old plugin's permanent-refusal response. Plugin replacement requires
the separately authorized paired rollout and validator restart.

## Performance and lifecycle

Production changes are subscription refusal classification, transport error
mapping and one scalar maximum update inside the existing new-slot insertion
closure. Messages for an indexed slot do not execute that update. There is no
new per-message lookup, lock, atomic, allocation, clock read or logging. Encoding,
receiver polling, daemon receive/FIFO/publication and dedup remain unchanged.
Existing error-path evidence and rate limiting remain unchanged. This is a
structural review, not a release performance measurement.

Retry uses existing bounded exponential backoff, not a busy loop. A permanently
future request can wait until cancellation; this repair does not invent a timeout
or silently move its checkpoint. A real buffer overrun during recovery can still
cause an explicit failure. Cancellation drops the retrying source and its tasks.

## Validation

All commands used the local Rust 1.98.1 debug toolchain with locked, offline
dependencies. Both lockfiles and unrelated pre-existing edits were preserved.

- RED: both plugin regressions and the native gRPC producer-reset tests failed
  against the original classification. Native failures reproduced `ReplayFailed`
  while the checkpoint was still ahead of the producer.
- GREEN: eleven targeted regressions passed: three plugin boundary tests and eight
  source tests, including native producer reset, zero-sized FIFO, exact account
  replay/dedup, future-to-gap/eviction refusal (including a regressing retained
  range), cancellation and QUIC recovery.
  The native test also asserts the actual `Unavailable` wire status.
- Dragon's Mouth coverage uses a real Tonic protocol peer returning an in-stream
  `Unavailable`, with FIFO sizes 0 and 1. It verifies unchanged checkpoint retry;
  it is not a native-plugin/Dragon's Mouth server interoperability claim.
- QUIC producer-reset recovery is a compatibility control. It passed before the
  repair too, so it is not independent RED proof of the new wire error mapping.
- Independent review identified non-monotonic eviction as a missing boundary.
  Real plugin and native transport regressions reproduced the defect before the
  observed-maximum correction: with capacity 2, `[100, 101, 99, 100, 100]` retains
  only slot 100 but must permanently refuse slot 101. The native test uses the
  equivalent capacity-64 sequence after waiting on a future checkpoint.
  The second independent review confirmed this P2 was resolved and found no
  remaining actionable introduced defect. It was a read-only code review;
  validation commands were run separately by the implementer.
- `cargo test --offline --locked --workspace -- --test-threads=1`: **272 passed,
  0 failed, 13 ignored**. This also retains existing transaction/V1 and complete
  block reconnect coverage. New producer-reset data assertions cover accounts
  and slots; they do not separately encode real Agave transaction fixtures.
- `python3 -B scripts/tests/test_cutover_richat_pair.py` in the operator workspace:
  **59 passed**, with existing restart and automatic rollback gates intact.
- Workspace `--all-targets` and plugin fuzz `--bins` debug checks passed.
- Scoped rustfmt and `git diff --check` passed. Stable rustfmt reports the existing
  nightly-only import-formatting options as unsupported.

Private command logs and pre-edit snapshots are retained in the operator repair
backup directory. Linux comparison remains deferred. No release build, production
access/change, restart, commit or push was performed for this repair.
