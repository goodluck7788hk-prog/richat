# Dragon's Mouth upstream-lag investigation

## Status and boundary

Baseline: `99b0ee6`, exact Agave 4.3.2 / Rust 1.97.1. Production access for
this follow-up is read-only. All experiments are local debug tests: no release
build, deployment, restart, configuration change, commit or push.

**The historical initiating trigger is not established.** The evidence proves
that a plugin reader lost retained records, but not why that reader stopped
advancing or could not keep pace. No additional production-code repair is
justified by the findings below. Passing isolation tests must not be described
as a reproduction or repair of the historical incident.

## Historical evidence

The operator retained two independently matching producer/consumer events on
2026-10-24. Times here are UTC, with HKT equivalents:

| Plugin reports `channel lagged` | Daemon receives upstream error | HKT |
| --- | --- | --- |
| 03:07:22.435 | 03:07:42 | 11:07:22 → 11:07:42 |
| 22:39:57.882 | 22:40:15 | Oct 25 06:39:57 → 06:40:15 |

The daemon error identifies `source: plugin-grpc` and upstream
`OutOfRange("lagged")`; it is not a downstream subscriber's `DataLoss` status.
These events occurred before and after CPU-only isolation, so that placement
change cannot by itself explain both incidents.

The 22:30–22:40 sysstat interval averages show CPUs 28–30 about 96.5% idle,
CPU31 busy polling, approximately 172 GiB available memory, no swap activity and
negligible CPU iowait. This does not support sustained aggregate CPU/memory
exhaustion, but **ten-minute averages cannot exclude short spikes**, scheduler
stalls or a temporarily slower source. Loopback traffic averages cannot be
treated as encoded plugin payload rate or notification count.

The validator log contains the plugin lagged line in each incident window,
without another nearby validator warning/error establishing a replay cause.
Daemon journals contain no non-startup native-gRPC/QUIC/WebSocket connection
lines across the examined period; current sockets/metrics show eleven external
Dragon's Mouth streams, no native daemon or WebSocket clients, and one local
plugin consumer. These observations are not a complete historical connection
trace. Filter-update log gaps do not prove a blocked server: the client may
simply not have submitted an update.

## Actual data path and audited mechanisms

```text
Agave synchronous Geyser callbacks
  → plugin encode + bounded ring
  → native upstream gRPC / HTTP2
  → source transport poll + synchronous Prost parse
  → bounded parsed-message FIFO
  → channel Sender::push
  → Dragon's Mouth worker/cache/filter/encoding
  → per-client output queue → HTTP2 → downstream client
```

- Agave's account and transaction notifiers synchronously invoke plugin bank-aware
  callbacks. They do not wait for Dragon's Mouth clients to acknowledge data.
- Plugin limits are both **2,097,152 notifications** and **16 GiB encoded data**.
  The count/byte crossover is 8 KiB per notification. All published notification
  types count, including ones later excluded by a transport filter. A byte limit
  alone does not specify seconds or slots of retention.
- Plugin `Receiver::recv_ref` reports missing ring position or evicted data;
  shared transport maps that directly to `OutOfRange("lagged")`. Its locked
  wait-registration/recheck was audited; no new lost-wakeup interleaving was
  demonstrated. Existing ring-wrap/byte-eviction tests retain explicit failure.
- The source polls transport, parses synchronously, then awaits submission to a
  bounded FIFO, whose production default is 16,384 records. A full FIFO stops
  further transport reads; flow control can then stop plugin-stream polling.
  This is a real backpressure path, not proof of its initiating defect.
- Source publication and application serving use separate runtimes. Application
  filter/state-lock contention is not sufficient evidence of source-runtime
  starvation. The Dragon's Mouth channel read clones the existing Arc and drops
  its ring-item guard before filtering/encoding. The native receiver's previously
  repaired lock must not be attributed to this different path.
- Current serving has one Dragon's Mouth worker, 100 inputs per tick, 16 MiB live
  output budget, 256 MiB replay budget and 30-second pings. Storage is disabled.
  Audit includes client state/control/error lifetimes, message cache, unary
  metadata, channel publication/eviction, replay locks and optional PubSub readers.

The 17–20-second reporting delay does not measure the original stall. Pinned
Tonic/Hyper code permits buffered output and flow-control-delayed status delivery;
the daemon also sends errors through the same FIFO as parsed data. Likewise,
a message larger than the HTTP2 window does not inherently deadlock: credit can
return while frames are assembled, before complete-message Prost parsing.

## Local experiments

`richat/src/grpc/server/dmouth_ingestion_tests.rs` exercises actual sockets and
the real plugin sender, shared upstream gRPC, `source::Subscriptions`, publisher
and Dragon's Mouth server/client codec. Source/apps have independent four-worker
runtimes and the production-default single busy-poll distribution worker.
Reconnect and storage are absent, so they cannot conceal missing input.

The fixture uses eleven independent HTTP2 connections, ten unread responses and
one healthy reader. Small 64 KiB non-adaptive windows and a 1 MiB application
budget deliberately establish downstream pressure. It checks positive pending
bytes and cursor lag for all ten clients, including a bounded single-message
budget overshoot at the observed snapshot. This is **not** a lifetime memory
bound, a production-equivalent retention interval or a throughput guarantee.

Each account workload offers 256 versions with 512 KiB payloads. The source and
healthy client independently verify every version and payload in order. Slow
clients retain a correct accepted prefix and ultimately receive their own
`DataLoss("lagged")`, while ingestion and the healthy stream continue.

Coverage includes Prost/Limited parsing, repeated filter updates, dropping five
blocked connections, and unary metadata service during pressure. The opt-in
independent producer sleeps 20 ms between offers without waiting for source or
healthy-client acknowledgements; the ordinary cases coordinate each offer to
test isolation, not sustained-rate capacity.

Current output metrics include transaction, account, slot and block-metadata
messages, with transaction bytes dominant. Account-only success is therefore not
treated as coverage of the whole serving path. Additional Prost/Limited cases
publish actual plugin transaction notifications using a small Legacy transaction
and **synthetic 512 KiB log metadata**. They validate index, signature, bank,
alternating success/error status, balances, fee and exact log payloads. Such
oversized logs are adversarial codec stress, not a claim about valid normal
mainnet transaction logs or a replay of the incident's input.

Both request/response zstd are negotiated, including an asserted response
`grpc-encoding` header. A deterministic printable-ASCII payload compresses to
434,614 bytes, still larger than the 64 KiB window, so compression cannot make
the backpressure check vacuous. A separate opt-in independent transaction
producer also offers input without publication/delivery acknowledgements.

Thread-join timeouts report failure but cannot kill a stuck native thread.
Pressure repetitions therefore run under an **external subprocess deadline**.
No production pause, disconnect, fault injection or traffic load is performed.

## Verification of the final test-only tree

- Workspace debug tests: **200 passed, zero failed, four intentionally ignored**.
  The ignores are the existing forwarding profile/native paced workload and the
  two explicit Dragon's Mouth independent-producer workloads.
- All eight Dragon's Mouth pressure cases, including both opt-in workloads, ran
  **three complete rounds: 24 passes, zero failures**, approximately 96.6 seconds
  total. Each directly executed debug-test process had a 60-second external
  deadline. Earlier fixtures were also exercised, but are not substituted for
  this final busy-poll configuration's results.
- Ten slow streams had positive queued bytes above the soft 1 MiB application
  budget and cursor lag 93 at the required pressure snapshot. Source and healthy
  readers retained all 256 inputs in each case. Queues were checked against the
  one-message-over-budget bound at that snapshot; no lifetime maximum is claimed.
- All-target debug test compilation, locked/offline fuzz-bin debug checking,
  configured formatting and whitespace checks passed. Fuzz compilation is not a
  fuzz campaign; local debug timing is not Linux release performance evidence.
- Independent review found no P1 blocker in the fixture/source-error checks and
  explicitly retained the paced-load, native-thread cleanup and attribution
  limitations. No production-code, dependency or hot-path modification was made;
  the only existing source edit is a `cfg(test)` module declaration.

Reproduce from the official source directory (warm debug cache recommended):

```sh
cargo test --locked --offline --workspace
cargo test --locked --offline -p richat --lib dmouth_ingestion_tests -- --include-ignored --nocapture --test-threads=1
```

Use an external process deadline around the test executable for pressure or
deadlock campaigns; an in-process timeout cannot terminate a blocked thread.

## What is still missing

Historical plugin publication rate, that plugin reader's cursor/distance and
the active eviction limit were not recorded together. No userspace stack exists
for the original stalled/slow source. Occupancy gauges, a final error string,
coarse host averages and a later healthy process cannot reconstruct those facts.

Consequently this investigation does not distinguish a transient input burst or
throughput deficit from an undiscovered progress bug with sufficient evidence.
Forcing a consumer pause would trivially cause retention expiry but would not
identify the historical trigger. Increasing buffers, replaying lost data,
silently jumping to live or adding metrics is not presented as a root-cause fix.

## October 27 follow-up

A later producer lag again propagated as upstream `OutOfRange("lagged")`, then
`ReplayFailed` and the existing deliberate exit-code-2 branch. The initiating
reader-progress loss remains unproven. Do not describe the prior isolation
release as eliminating this condition.

`source/incident_20261027_tests.rs` now exercises the actual plugin ring and
native gRPC rejection path. A deliberately small ring with publication during
subscription reproduces the lag/reconnect/replay-failure cascade without any
downstream client; it is a mechanism check, not a replay of the incident's input.
Separate cases show identical replay failure for a retained numeric slot gap,
a not-yet-produced checkpoint, and truly evicted history. Consequently
`ReplayFailed` alone does not prove a request was older than available history.
Neither choosing the next slot nor silently joining the live tip is established
as safe. Without storage, a fresh process resets the replay checkpoint to `None`;
a diagnostic test pins that reset without changing recovery policy.

The plugin tests add 50,000 concurrent pending/publication cycles with only one
outstanding notification. The Dragon's Mouth fixture additionally exercises
Prost/Limited independent 2-ms account offers across 16 finalized slot groups,
including numeric gaps, while ten clients remain unread and a healthy client
checks all 256 updates. The source and healthy reader preserve their exact
sequence in these local cases. Debug timing is not Linux release capacity proof,
and these negative reproductions do not establish the historical trigger.

Follow-up verification: workspace debug tests **206 passed, zero failed, six
intentionally ignored**; all ten Dragon's Mouth pressure cases passed explicitly,
and the five incident diagnostic cases passed three consecutive rounds. The
workspace all-target debug check, scoped configured formatting and whitespace
check passed. Whole-workspace formatting reports two pre-existing unrelated
import-layout differences; those files were left unchanged. No production-code,
dependency, release artifact or live configuration change was made.

## Ingress progress and scheduling follow-up

`source/ingress_progress_tests.rs` isolates actual plugin/native-gRPC ingestion,
the production subscribe/Prost task, bounded Kanal FIFO and actual publisher.
Test-only counters observe ring reads, FIFO occupancy, publisher duration and
runtime heartbeat gaps. Accepted identities are also verified in the emitted
Processed channel. No production instrumentation or recovery change is made.

Wire-SETTINGS tests show that enabling adaptive HTTP/2 windows overrides the
explicit initial stream size: 65,535 bytes rather than the configured 16 MiB.
This is the initial window, not a claim that adaptation never increases it.
Fixed/adaptive controls, 1/4 source workers, FIFO capacities 1/16,384, 9-MiB
messages and 24 concurrent producer callbacks complete without persistent
ingress loss in the finite workloads. An intentional publisher hold fills the
FIFO and stops plugin polling after buffered transport credit is consumed;
releasing it drains all retained input. That calibration does not identify the
historical initiating pause.

Three final rounds cover 36 scenarios and 1,179,648 accepted/emitted records.
Workspace debug tests: 208 passed, zero failed, ten intentionally ignored;
all-target debug checking and scoped formatting pass. The initiating incident
still lacks contemporaneous reader/transport/FIFO/publisher evidence. Neither
these passing finite workloads nor an upstream issue with similar symptoms
establishes its root cause, and no speculative release fix is proposed.
