# Plugin-to-daemon lagged isolation investigation

## Scope and conclusion

Baseline: operator branch `agave-4.3`, commit `912baad`; exact Agave 4.3.2,
Rust 1.97.1 and existing security dependency versions are preserved.

The work targets preventing downstream readers from stalling ingestion, not
recovering after history has been lost. No WAL, replay fallback, larger production
buffer, skipped business input, source configuration change or per-message
observability was added. Work is local debug only: no SSH, production operation,
release build, deployment, restart, commit or push.

One complete causal failure path was reproduced and repaired. It is **not proof
of the historical production trigger**: the blocking reader is a native Richat
subscriber, whereas the previously inspected external subscriptions used Dragon's
Mouth. The native and Dmouth implementations must not be conflated.

## Reproduced shared-lock failure

`channel::ReceiverAsync::recv_ref` borrowed a `ParsedMessage` from a mutex-protected
ring item and performed protobuf allocation/encoding before releasing the guard.
This is the daemon's native gRPC/QUIC reader, not the plugin's separate receiver.

If that encoder was slow or preempted, publication eventually wrapped onto or
byte-evicted that same item and waited for its mutex. Source ingestion stopped
publishing; its bounded parsed-message queue filled, upstream polling stalled,
and continued plugin publication could overwrite the upstream reader's position.
The plugin then emitted `Lagged`, mapped by shared gRPC transport to
`OutOfRange("lagged")`.

Two reproductions were observed before accepting the repair:

- A deterministic paused encoder retained the ring-item mutex and prevented a
  producer from completing 64 writes through a four-item ring.
- The actual `plugin-agave::channel::Sender`, its gRPC server, and
  `source::Subscriptions` were connected over loopback. With 512 KiB account
  payloads, a four-item daemon ring and a one-item source handoff queue, source
  publication stopped at account version 5 while native encoding was paused.
  Continuing plugin publication produced the actual upstream gRPC lagged error.

The publication-paced diagnostic deliberately injects a retention-overwriting
burst only after observing a source timeout. A separate opt-in paced test instead
offers the **same** workload before and after repair, independently of publication
acknowledgements: account versions 2 through 129, 512 KiB each, with a 20 ms sleep
between publications. Encoding and scheduling time are additional to that sleep.
Temporarily removing only the owned-message/unlock repair reproduced the stall
at version 5 and upstream lagged in this independent-producer test as well.

Reconnect and storage are disabled in these reproductions. They cannot conceal
an ingestion failure through retries, replays or a jump to the live tip.

### Repair

Retain the message using its existing Arc-backed ownership while holding the
item mutex, release the mutex, then encode the retained message. Cursor checks,
filter skips, bytes and ordering stay unchanged. The retained original account
remains valid even after its ring entry is overwritten.

This adds one Arc retain/release per encoded native output, not a payload clone,
new allocation or extra producer mutex. Normal plugin publication, source parsing
and Dmouth data-forwarding loops are otherwise unchanged. Linux release CPU/P99
performance has not been measured; debug results do not establish that guarantee.

## Independent slow-Dmouth resource defects

Periodic pings and request-triggered pongs previously called the unrestricted
enqueue function, bypassing the data worker's subscriber-byte budget. An unread
response with a 64-byte budget accumulated 240 bytes in 16 acknowledged timer
ticks. A queued terminal error also did not cancel its idle request reader until
the response was polled or dropped.

Control enqueueing now checks the applicable live/replay budget under the
existing client-state mutex. Over-budget control frames are coalesced/skipped;
business output is not drained or discarded. This matters when a replay hands
off to memory with accepted output still above the smaller live budget. Fresh
pings/pongs resume after dequeue; skipped pongs are not deferred promises.

Explicit terminal errors mark the client finished, cancel its existing token
and drain only payloads actually removed from its queue. Callers already holding
the state mutex use a locked helper to avoid recursive locking. Normal data
enqueueing and the response-delivery prefix gain no new atomics or locks.
Finished subscriptions disappear from backlog scrapes immediately, even if the
remote response has not yet consumed its terminal status.

## Regression and pressure coverage

The 13 isolation cases include:

- Ring-wrap and byte-eviction publication while native encoding is paused.
- Real plugin/gRPC/source ingestion with Prost and Limited parsing.
- 256 x 512 KiB account inputs, with every version checked by a healthy reader;
  the slow native reader retains its original payload and later gets its own
  lagged error, without stopping ingestion.
- The independent paced producer described above, run explicitly rather than
  imposing a machine-speed threshold on normal CI.
- Eleven Dmouth worker subscriptions: ten responses left unread and one read
  normally. All 257 healthy outputs arrive; draining the ten slow responses
  produces subscriber-local DataLoss errors without terminating the worker.
  This is a worker/response harness, not eleven remote HTTP/2 connections.
- Control-frame bounds, positive heartbeat production and resumption, zero and
  exact limits, one-byte-over rejection, replay-to-memory backlog preservation,
  and cancellation without response polling.

Default workspace validation has 194 passing tests and two intentionally ignored
workloads. The paced isolation workload is separately executed. All-target debug
compilation, locked/offline fuzz-bin checking and formatting checking pass.
The fuzz check is compilation evidence, not a fuzz campaign.

The complete 13-case suite, including the paced workload, is repeated ten times
under a 60-second **external subprocess deadline per round**. In-process joins
alone do not guarantee bounded failure cleanup. Pause points are test-only,
require explicit release, and fail rather than silently resume after 30 seconds.
The ordinary forwarding profile remains intentionally ignored.

Final repeated run: **130 successful case executions, zero failures**, about
49.3 seconds wall time across ten rounds. The first isolated debug test process
reported a 100,712,448-byte maximum resident set. This is the local fixture's
observed process RSS, not a production memory or throughput target. The final
workspace run has 194 passes, zero failures and the two intentional ignores;
all-target debug and formatting checks pass on the final source tree.

Commands from the official source directory:

```sh
cargo test --locked --offline --workspace
cargo test --locked --offline --workspace --all-targets --no-run
cargo test --locked --offline -p richat --lib isolation_tests -- --include-ignored --test-threads=1
cargo check --locked --offline --manifest-path plugin-agave/fuzz/Cargo.toml --bins
cargo fmt --all --check
```

The ignored paced command should run under an external process deadline after
debug compilation is complete. The new plugin/interface dependencies of the
daemon are dev-dependencies only; the root lock changes only their two local
dependency edges, not any package version or checksum. The fuzz lock is unchanged.

## Evidence boundary and further investigation

Small rings and injected encoder pauses make the lock coupling deterministic;
they do not recreate production retention, scheduling or traffic. The tests do
not establish that a native subscriber was active at the historical incident,
or prove that every possible source-throughput bottleneck has been removed.
The Dmouth-only isolation workload did not reproduce an upstream ingestion stall.
Historical attribution still needs evidence of the actual triggering reader or
another source-side stall; this patch must not be presented as that attribution.

Separate review findings were not mixed into this prevention patch: an auxiliary
blockmeta cache reader can propagate its own lag as a daemon-fatal error, and a
failed disk-to-memory replay handoff can strand a subscription without delivering
its stored error. Neither establishes the plugin-originated OutOfRange cause;
their recovery/error-policy changes require separately scoped tests and work.
