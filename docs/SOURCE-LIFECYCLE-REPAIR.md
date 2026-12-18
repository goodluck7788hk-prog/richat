> Historical 4.4.1 repair record. The [4.5.0 candidate](AGAVE-450.md) keeps the functional fixes and removes the incident recorder.

# Daemon source lifecycle repair — 2026-11-15

This repair was developed on the official `agave-4.4.1` checkout,
based on `4674fd1`. Nothing in the repair or staging build changes deployed services.
The separate Linux TCP/H2/scheduler reproduction is deferred because no
comparison host is available. The initiating cause of the November 14 slow
flow remains unresolved; see `INCIDENT-20261114-2312.md`.

## Changes

`richat/src/source.rs` now retains a gRPC client inside its ingress task for
both native Richat and Dragon's Mouth sources. Previously, subscription setup
dropped the client while the response stream remained readable. With Hyper's
idle classification and `keep_alive_while_idle=false`, that suppressed the
configured idle HTTP/2 PINGs. Retaining the client restores that existing
configuration's behavior; it does not introduce or shorten any timeout.

A private `SourceReceiver` owns the Kanal FIFO receiver and its ingress task's
JoinHandle. Dropping a source aborts that task, including when the task is
waiting for a silent upstream and would never notice FIFO closure. Both
reconnecting state and the non-reconnecting stream retain this owner. Task
cancellation is cooperative at Tokio cancellation points; it is not forced
preemption of an arbitrarily blocked synchronous poll.

The client and response stream are dropped on EOF, configured idle timeout,
task cancellation or panic unwinding. The completed task does not retain its
client just because the caller still holds the FIFO receiver. Early setup
failures still release their local resources. The existing QUIC replay-refusal
path returns an owner without a task; its evidence and classification are
unchanged.

Normal message processing keeps the same parse, enqueue and evidence loop.
The added state is one retained client and task handle per active source;
`recv` is a trivial inline delegation to the existing FIFO. There is no new
per-record allocation, clone, lock, clock read, log or evidence counter.
Actual Linux release performance has not been measured.

The repair preserves:

- Existing two-minute application evidence and its opt-in settings.
- Reconnect backoff, checkpoint selection, deduplication and original account
  versions; bank identity and replay completeness rules.
- Strict rejection of unavailable history, rather than silently jumping live.
- Plugin, shared wire schema, dependency locks, CPU placement and all production
  settings. The candidate no-evidence branch was not merged wholesale.

## Regression evidence

`richat/src/source/lifecycle_tests.rs` exercises the real native server and
real Dragon's Mouth fanout server through a local frame-observing TCP relay.
It uses the actual daemon subscription path, not a mock client. PING and ACK
counts must increase at least twice *after* setup, with adaptive windows off
and idle PING disabled, so BDP and handshake activity cannot satisfy the check.
Filter installation is established with delivered fixture records before the
idle baseline. Test deadlines and owned-task cleanup are bounded.

| Check | Before repair | After repair |
| --- | --- | --- |
| Native post-setup keepalive | Expected failure | Pass |
| Dragon's Mouth post-setup keepalive | Expected failure | Pass |
| Native idle source cancellation | Expected failure | Pass |
| Dragon's Mouth idle source cancellation | Expected failure | Pass |
| Native and Dragon's Mouth full-FIFO cancellation | Pass | Pass |
| EOF and configured idle timeout release the client while receiver survives | Pass | Pass |

The final lifecycle module contains ten passing tests, including Dragon's
Mouth terminal cleanup after its configured idle timeout. Independent review
found a readiness-helper race: a delayed earlier marker could satisfy readiness
while a newer marker was still outstanding. A deterministic delayed-marker
regression reproduced this; readiness now drains through the latest sent marker
before taking an idle baseline. This correction affects test fixtures only.

The full-FIFO cases use existing evidence to establish an actual pending enqueue.
Connection closure must happen before global fixture shutdown. Initial fixture
errors (serde spelling and asynchronous filter readiness) were corrected before
accepting the four expected RED failures.

The older evidence-pipeline test deliberately characterized the idle-task leak;
it failed after this repair because it expected the old bug. It is now
`dropping_idle_subscription_closes_upstream_with_or_without_evidence`, covering
reconnect enabled/disabled × evidence enabled/disabled and verifying both
upstream closure and diagnostic deregistration. A mutation control disabling
only `task.abort()` made this new cleanup assertion fail as expected.

Local commands:

```sh
cargo test --offline --locked -p richat --lib source::tests::lifecycle::
cargo test --offline --locked -p richat --lib source::tests::evidence_pipeline::dropping_idle_subscription_closes_upstream_with_or_without_evidence -- --exact
cargo test --offline --locked --workspace
cargo check --offline --locked --workspace --all-targets
cargo check --offline --locked --manifest-path plugin-agave/fuzz/Cargo.toml --bins
cargo test --offline --locked -p richat --lib source::tests::ingress_progress:: -- --ignored --nocapture --test-threads=1
```

Final local debug results on 2026-11-15:

- Workspace: 262 passed, zero failed, 13 ignored by default. The lifecycle
  module's ten tests and the four-way evidence/reconnect cleanup case are included.
- Four explicitly enabled ingress pressure tests: 12 scenarios, 393,216 records,
  all produced/polled/published counts equal, no missing/duplicate records and
  zero lagged. Controls cover concurrent producers, worker/window settings,
  oversized records and deliberate full-FIFO backpressure followed by recovery.
  These short macOS debug controls are not a Linux soak or performance comparison.
- All-target debug check and fuzz-bin compilation check passed; the latter is
  not a fuzzing campaign. The standalone source-contract script passed 33 checks,
  using the existing Ansible Python because the default Python lacks Jinja2.
- `git diff --check` and scoped formatting of the new lifecycle test file passed.
  Stable rustfmt warns about existing nightly-only configuration options.
- Before-snapshot comparison confirms the entire per-record ingress loop is
  unchanged, both dependency locks and unrelated dirty files are preserved, and
  HEAD is unchanged. No matching test/build processes remained after completion.

A subsequent read-only review reran 48 source and 41 channel tests: all 89
passed, with eight pressure/timing cases ignored by default. No introduced
defect was found. The real Dragon's Mouth combination of an HTTP/2 timeout,
reconnect and complete replay has not been separately tested end-to-end.

Tests were run under an owned-process-group supervisor. Compiler and test logs,
the expected failures and before-snapshots are kept privately in the operator
workspace, not in the source repository.

## Remaining boundary

Keepalive detects silence or a missing PING response under its configured
conditions; DATA arriving slowly can keep refreshing its activity time.
This repair therefore does not prevent every `lagged` or repair the unknown
initiating throughput collapse. The Linux reproduction and any ensuing
TCP/HTTP/2/scheduler repair remain separate work. After local review, the operator
authorized a local commit of the nine lifecycle repair/test/documentation files
and a release staging build on the target host from a clean copy of that commit.
Unrelated pending evidence work is excluded. No push, deployment, cutover,
restart or production pin change is authorized by that staging step. Build
completion and artifact checks are recorded separately by the operator.

Review also identified a separate pre-existing QUIC setup issue: replay refusal
with `channel_size=0` awaits a rendezvous-channel send before returning its
receiver, so that particular setup can hang. This is unchanged from the baseline
and is not part of the two approved gRPC lifecycle repairs. Reload/reconnect
ownership and partial setup-error cleanup were inspected; tests do not enumerate
every possible socket-teardown interleaving.
