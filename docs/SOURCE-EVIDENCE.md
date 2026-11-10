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

The plugin's gRPC configuration can also opt into `"stream_evidence": true`.
This is off by default and instruments at most eight active loopback streams.
It keeps local poll, Pending, yielded-message and yielded-byte counters,
publishes them every 256 polls, and samples published counters once per second
into at most 121 observations covering no more than 120 seconds. Normal polls
do not read the clock, allocate, lock or log. Each lagged event includes an exact
terminal count, the connection's loopback peer port and transport stream ID,
plus history if available. At most one evidence event per server per second is
emitted. Original lagged errors and ring snapshots are unchanged.

Historical counters can lag by up to 255 polls and their independent atomic
reads are not a transactional snapshot. Yielded bytes are pre-transport bytes,
not TCP/H2 bytes sent or acknowledged. A quiet interval can reflect batching,
transport backpressure or scheduling; compare it against ring progress,
receiver history and contemporaneous OS data. The sampler runs on the existing
server runtime, so stalls can also leave sampling gaps. No H2 credits, headers
or payloads are collected.

## Daemon evidence and cost

When enabled, ingress and publisher keep task-local counts and publish atomic
snapshots every 1024 records. Only selected operations are timed. A FIFO send
that actually polls Pending additionally exposes its wait until completion;
this is a slow-path clock/atomic cost, not a clock on every Ready send. If most
sends are backpressured, that cost can consequently occur frequently. Disabled
mode keeps the original direct send await and starts no diagnostic tasks.

The existing app runtime samples once per second into a history that expires
after **120 seconds**, with a hard cap of 121 observations including the window
endpoints. Age expiry also applies when history is requested without a new
sample; a sampling gap cannot turn this into a longer retained window. This
does not guarantee uninterrupted sampling. Actual monotonic timestamps and
source-runtime heartbeat identify gaps.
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

Enabled ingress additionally stores a packed phase/record marker at receive,
parse and FIFO handoff boundaries. The publisher marks every call as publish,
then idle when it returns. These are single relaxed 64-bit stores without a
per-message clock, allocation, registry lookup, lock or log. The ordinal is
61-bit diagnostic progress, not a business identity or exact cross-generation
FIFO depth. Phase changes are not duration measurements; the sampler records
when it first observed the unchanged phase/ordinal. Short operations can happen
between samples and remain invisible. Disabled mode performs no marker stores.

Persistent observed handoff/publish waits can trigger an incident after one
second; a previously established source heartbeat older than three seconds can
also trigger one. Repeated stall notices are limited to one per source per 30
seconds. Receive waiting alone is not classified as a fault: it can be idle.
An unchanged parse/enqueue/publish phase observed across at least one second can
also emit an early incident, including calls outside the 1/1024 timing sample.
The reported age is an observation age, not the exact operation start.
Ingress ages are not carried across reconnect generations. Finished/idle/receive
markers alone do not trigger this new incident rule.

## Incident output and security

Receive/parse/subscribe/replay failures enqueue bounded JSON evidence. Ordinary
events are limited before serialization to one/source/second and four globally
per second. Actual terminal failures retain priority; retryable replay rejection
does not bypass the rate limit. The latest sanitized numeric rejection remains
available to the terminal event even when its retry event was suppressed.

There are four queued events, each no more than 256 KiB. The increased byte cap
prevents ordinary two-minute histories from losing the earliest samples just
because the former 64-KiB JSON budget was exceeded. Trimming remains explicit
if the hard byte budget is nevertheless exhausted. Output is performed by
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

## Independent Linux evidence collector

`ops/slv/scripts/collect-richat-evidence.py` is a separate, explicit foreground
collector. It is **not installed, started or scheduled** by these code changes.
Later production use needs separate authorization; do not pipe it into SSH as
part of tests. It requires Linux plus existing `systemctl`/`ss`, and has no
service-management or restart command.

Example for a separately authorized operator invocation on the target host:

```sh
python3 collect-richat-evidence.py --output /private/operator-chosen-directory --duration 300
```

It keeps only the latest 120 seconds, at most 121 snapshots, in memory. Each
one-second iteration records daemon thread state/CPU/runqueue and Richat-named
plugin threads, process start ticks, PSI totals, service restart counters,
cgroup CPU/memory events and numeric TCP queue/retransmit/drop information for
the selected loopback port (default 31004). Each process contributes at most
64 threads, with omitted/scan-truncated counts explicit. Missing or truncated
command results are unavailable, not zero. A replaced process is distinguished
by PID plus start ticks. TCP inode/ports identify a new connection; compare
counters only within that identity, not across reconnects.

A detected process identity change saves the rolling history. SIGUSR1 requests
a manual capture; termination or the bounded duration saves a final capture and
exits. There are at most four private capture files of 8 MiB each, with explicit
history trimming if necessary; directory mode is 0700 and files 0600. The normal
sampler does not create an accumulating on-disk time series. Each owned command
has a deadline and a 256-KiB output bound, and its process group is killed/reaped
on completion or timeout. The collector never signals unrelated processes.

This tool does not capture packets, headers, tokens, payloads or arbitrary
journal text. It reads no production inventory, SSH configuration or plugin
credentials. It writes only its explicit evidence directory and bounded
temporary command-output buffers. Failure/scheduler delay may leave gaps; this
is not a crash-proof recorder or a replacement for application evidence.

### Remaining transport visibility boundary

The new phase markers close the demonstrated unsampled-publication blind spot.
They do **not** expose raw H2 DATA bytes before Tonic assembles a complete gRPC
message, internal stream/connection credit, SETTINGS/ACK evolution or lock/drop
subphases inside `Sender::push`. `ss` cannot expose those H2 values. A marker
stuck in receive plus healthy runtime therefore still requires the independent
socket/thread evidence and a targeted local transport reproducer; it does not
by itself prove a flow-control bug. No H2 dependency patch, keepalive change,
live-tip fallback, larger business ring or recovery-policy change is included.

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

Initial recorder validation on 2026-11-07: 234 workspace tests passed, 11 intentionally
ignored; all 10 Dragon's Mouth pressure cases passed explicitly, as did the
debug timing control. The pressure cases overlap the normal suite. All-target
debug and fuzz-bin checks, scoped formatting and whitespace checks passed.
Three alternating enabled/disabled timing pairs produced median elapsed ratio
0.9929227503; the shortest runs were about 0.12 seconds and one disabled run was
about 0.34 seconds, illustrating startup/scheduling noise rather than certifying
the hot path. A fresh source review found no remaining scoped blocker after
corrections. Nothing was committed, pushed, built as release or deployed.

### Two-minute extension validation, 2026-11-07

The updated workspace passed **244 tests**, with 12 intentionally ignored.
All 12 independent collector regressions passed, including mixed socket states,
bounded task enumeration, backward wall-clock rotation, command deadlines and
output limits, symlink rejection, process/connection replacement, SIGUSR1 and
termination, and the foreground run deadline. An independent code review found
three collector P2 issues; all three were reproduced by failing tests and fixed.

The actual native gRPC/Prost/FIFO/publisher fixture verified identical ordered
output for 32768 records with evidence off/on and a 16384-record FIFO. The
unsampled publication control now holds the real publish call for more than one
second and verifies the early `publish_stage_stalled` incident, not just marker
visibility. A separate concurrent test checks atomic phase/ordinal consistency.
The 12-scenario ingress pressure matrix passed explicitly (393216 records), as
did the alternating evidence timing control. Debug timing is not evidence of
zero production overhead. All-target and fuzz-bin debug checks, scoped rustfmt
and whitespace checks passed. Existing stable-rustfmt warnings about the
repository's nightly-only import options remain informational.

No online capture, release build, production configuration/recovery-policy
change, deployment, restart, commit or push occurred in this extension. Existing
uncommitted investigation work was retained. H2/raw-body visibility and the
initiating production stall remain unresolved as described above.
