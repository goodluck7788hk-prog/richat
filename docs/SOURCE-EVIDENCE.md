# Source-lag evidence

Status: local source and debug validation only. No release build, production
inspection, deployment, restart, commit or push is part of this work.

## Enablement and deployment boundary

The daemon accepts an optional top-level configuration member:

```json
{"source_evidence": true}
```

This is an excerpt, not a complete configuration. The default is false; existing
configurations remain valid. Changing it requires a separately authorized daemon
restart. Source reload does not toggle the recorder. Plugin error snapshots are
part of the new plugin binary and require a separately authorized validator
restart to become active. Swapping its file without restarting does not load it.
Both components remain pinned to Agave 4.4.1 / interface 5.0.0 / Rust 1.98.1 /
proto 14.0.1. Root and fuzz locks are unchanged.

## Plugin evidence

Only lag/replay-refusal paths copy scalar evidence. Logging happens after every
business lock has been released. Records include process/reader identity,
next/observed position, ring head/tail/capacity, bytes/limit, slot bounds and
requested replay slot. Reasons distinguish position overwrite, absent-payload
byte eviction, old/future/numeric-gap replay requests and uninitialized state.
These are the observed rejection conditions, not proof of an input-rate cause.
Reader IDs are process-local, not daemon subscription IDs or shared transport IDs.
There is no new per-message callback instrumentation. Limits are one event per
reader per second and 16 globally per second; original error logs remain intact.

## Daemon evidence and cost

When enabled, ingress and publisher keep task-local counts and publish atomic
snapshots every 1024 records. Only selected operations are timed. A FIFO send
that actually polls Pending additionally exposes its wait until completion;
this is a slow-path clock/atomic cost, not a clock on every Ready send. If most
sends are backpressured, that cost can consequently occur frequently. Disabled
mode keeps the original direct send await and starts no diagnostic tasks.

The existing app runtime samples once per second into a 60-entry history. This
means 60 samples, not a guaranteed uninterrupted 60-second time window. Actual
monotonic timestamps and source-runtime heartbeat identify sampling gaps.
There is no normal periodic log or disk write. Registration is bounded at 64
live source objects; only weak registration references enter receive tasks, so
removed subscriptions do not consume registry/history slots. No channel endpoint
is retained for observation. Registration-cap rejection increments suppression.

Counters are frames, wire bytes, parsed business, control messages, parse errors,
successful FIFO enqueues, source-lifetime dequeues, publish attempts, returned
publish calls and publish errors. Returned calls include normal dedup outcomes;
they do not certify downstream delivery. Ingress counts belong to a connection
generation, whereas publisher counts belong to a source lifetime. Never subtract
them across reconnects to invent an exact FIFO depth.

Batch uncertainty is up to 1023 not-yet-published records. Missing/contended
snapshots are null/unavailable, not zero. Sampled maxima are cumulative for the
probe lifetime, not a current delay or P99. An absent operation marker means no
observed sampled/pending operation; it does not prove the task is idle. Different
probes and heartbeat are not one transactional cross-thread snapshot.

Persistent observed handoff/publish waits can trigger an incident after one
second; a previously established source heartbeat older than three seconds can
also trigger one. Repeated stall notices are limited to one per source per 30
seconds. Receive waiting alone is not classified as a fault: it can be idle.

## Incident output and security

Receive/parse/subscribe/replay failures enqueue bounded JSON evidence. Ordinary
events are limited before serialization to one/source/second and four globally
per second. Actual terminal failures retain priority; retryable replay rejection
does not bypass the rate limit. The latest sanitized numeric rejection remains
available to the terminal event even when its retry event was suppressed.

There are four queued events, each no more than 64 KiB. Output is performed by
the app-side task, never while holding a channel/registry/history lock. Fatal
source exit gives delivery a cooperative 50-ms budget, not an unlimited flush;
the scheduler/logging backend can still affect when it runs. Suppression and
history availability/trimming are explicit. SIGKILL/OOM/power failure can lose
the in-memory history; evidence delivery is best effort, not a WAL.

Records contain no authentication headers, tokens or business payloads. Rejection
details preserve recognized numeric bounds and a fixed category/code, not raw
status text. A delayed old ingress event carries its original generation and
snapshot separately from the current generation. Separate plugin/daemon events
can be correlated using process/time/context, not assumed to share reader IDs.

## Findings and limits

The real loopback gRPC fixture distinguishes a held publication from an actual
Pending FIFO send, then verifies all 2100 input slots remain ordered and intact.
Enabled/disabled controls exercise actual receiving, decoding and publishing.
Tiny-ring/byte-limit plugin tests distinguish both retention mechanisms. None
of these intentionally injected conditions identifies the historical incident.

One independent pre-existing lifecycle issue was reproduced with evidence both
off and on: after `Subscriptions` is dropped while an upstream is idle, the
spawned receive task can remain in `stream.next().await`. Dropping the FIFO
receiver does not wake that await; its closure is noticed only on a subsequent
send/end/error/idle timeout. The characterization confirms the upstream stays
open during the bounded observation and deliberately closes it during cleanup.
The new evidence state is released immediately via weak references, but this
patch does not change original upstream-task cancellation behavior.

This may matter to source removal/reload. There is no evidence establishing
that it initiated the reported lag/replay/restart incident. A separate fix needs
explicit lifetime/cancellation regressions and review; no recovery-policy change
was mixed into the recorder. The initiating historical stall remains unresolved.

## Local verification

Use the repository's locked local debug commands, never release builds:

```sh
cargo test --locked --offline --workspace
cargo test --locked --offline -p richat --lib evidence
cargo test --locked --offline -p richat --lib dmouth_ingestion_tests -- --include-ignored --test-threads=1
cargo test --locked --offline -p richat --lib debug_evidence_enabled_disabled_timing_controls -- --include-ignored --nocapture --test-threads=1
cargo check --locked --offline --workspace --all-targets
cargo check --locked --offline --manifest-path plugin-agave/fuzz/Cargo.toml --bins
```

The timing control alternates three on/off pairs, 2100 real loopback gRPC business
frames each, including handshake/teardown. Its debug timing is not a Linux
release throughput, CPU-cost, allocation or P99 certification. Atomic snapshot
stress runs on the local machine; it is not formal weak-memory model checking.
Publication barriers follow the installed Crossbeam sequence-lock pattern.

Final local validation on 2026-11-07: 234 workspace tests passed, 11 intentionally
ignored; all 10 Dragon's Mouth pressure cases passed explicitly, as did the
debug timing control. The pressure cases overlap the normal suite. All-target
debug and fuzz-bin checks, scoped formatting and whitespace checks passed.
Three alternating enabled/disabled timing pairs produced median elapsed ratio
0.9929227503; the shortest runs were about 0.12 seconds and one disabled run was
about 0.34 seconds, illustrating startup/scheduling noise rather than certifying
the hot path. A fresh source review found no remaining scoped blocker after
corrections. Nothing was committed, pushed, built as release or deployed.
