# Native ingress: November 7 follow-up

This investigation uses the official checkout at `17395c8`, the locked
dependencies and local debug tests only. No release artifacts, dependency,
production source, configuration or recovery-policy changes are included.
Production journal payloads remain outside this repository.

## What the evidence can establish

The incident's plugin reader was overtaken by a full message-ring capacity.
The retained byte budget had not been exhausted. Ingress/publisher batch
counters stopped advancing substantially while the source-runtime heartbeat
continued. Those facts establish lost forward progress before ring overwrite;
they do not distinguish every synchronous wait, task-scheduling or HTTP/2 cause.

### Empty operation fields are not proof of idle execution

The existing publication timer covers one operation per 1024 records. The new
real-gRPC/FIFO/publisher calibration holds publication at zero-based index 1025,
outside that sample. An independent observer sees flat batch counters, no
ingress/publisher operation and a healthy heartbeat. Holding index 1024 instead
exposes the Publish operation. Both release all 2100 input slots to the actual
Processed channel, checked individually in order with no extra output.

The calibration deliberately has finite input below the 16384-record FIFO
capacity. It does not explain why a continuously producing upstream would also
avoid a sustained Enqueue Pending marker. It invalidates an exclusion based on
empty operation fields, not identifies the historical initiating call.

### Configured windows are not the initial wire settings

The existing SETTINGS controls were rerun: adaptive mode starts with a 65535-byte
stream window even when the configured initial size is 16 MiB. Fixed mode
preserves 16 MiB. BDP can grow the adaptive window; a small initial value alone
does not establish a persistent stall or justify a production configuration
change. The historical connection's window/credit evolution was not recorded.

### Client lifetime affects keepalive

The native source creates a `GrpcClient`, obtains its response stream and drops
the client at the end of the connection branch. A transparent loopback HTTP/2
relay reproduces a lifetime-dependent difference with the current lock:

| Client retained | `keep_alive_while_idle` | PING / ACK in a 450 ms idle control |
| --- | --- | --- |
| no | false | 0 / 0 |
| yes | false | 4 / 4 |
| no | true | 4 / 4 |

This fast control disables adaptive mode so BDP cannot generate the observed
PINGs; keepalive interval is 100 ms and timeout is 1 second. All three controls
retain and poll the same native response stream. Dropping the client does not
itself prove a data-flow stall. Keeping it or enabling idle PINGs is a control,
not a repair for the incident.

The relevant locked primary implementation is Hyper **1.9.0**,
`src/proto/h2/ping.rs`: `Ponger::is_idle` uses the recorder's Arc strong count,
and `KeepAlive::maybe_ping` suppresses idle PINGs unless requested. The client
task and active body hold recorders in `src/proto/h2/client.rs`. H2 is 0.4.16,
Tonic 0.14.5, Tokio 1.53.1 and Kanal 0.1.1. Do not substitute other installed
registry versions when tracing this behavior.

Thus the configured 30s/10s keepalive is not evidence of an effective business
progress watchdog. Even a successful PING/PONG would establish transport liveness,
not successful business decoding, FIFO handoff or publication.
The saved production settings extract omitted `keep_alive_while_idle`; its
historical effective value must not be inferred solely from a local template.

## Long-lived transport controls

`source/incident_20261107_tests.rs` also contains an explicitly ignored bounded
integration test through the actual plugin ring, native gRPC, Prost parser,
16384-record FIFO and SingleSource publisher. Its HTTP/2 relay forwards each
frame unchanged and counts only numeric settings, PING/ACK, WINDOW_UPDATE and
DATA bytes. It never logs payloads and introduces no artificial receive pause.

Three controls vary fixed/adaptive windows and idle PING enablement. Each uses
real 30s/10s keepalive timing, three 2048-record bursts, two 35-second idle
intervals and 9-MiB account updates among small updates. Accepted identities,
ordering, bank IDs, output bytes and absence of additional output are checked.
The initial small adaptive window must actually grow in the adaptive controls.
The run has an external process-group deadline as well as per-burst and
per-scenario deadlines; owned Tokio tasks are cancelled and joined.

Passing this workload cannot certify Linux scheduling, affinity, long-running
allocator state or all HTTP/2 interleavings. No natural reproduction of the
historical initiating stall has yet been established.

The explicit run passed all three controls in 214.15 seconds: 18432 emitted
records checked, with no missing/extra records or receive errors. The adaptive
controls grew their initial 65535-byte window to 1703920 and 393212 bytes,
respectively. In each 35-second idle interval, default-lifetime controls added
zero PINGs; enabling idle PINGs added one acknowledged PING. This demonstrates
both adaptive growth and effective keepalive in the positive control, not an
all-workload guarantee or the incident's historical window size.

The existing ingress pressure matrix also passed all 12 scenarios / 393216
accepted and emitted records, including its intentionally full FIFO calibration.
The final workspace debug suite passed **237 tests**, with 12 intentionally
ignored cases. The long-lived case and four pressure tests were separately run
explicitly. Workspace all-target and fuzz-bin debug checks, configured scoped
formatting and whitespace checks passed. Only tests and documentation changed;
there is no runtime repair to deploy from these findings alone.

## Reproduction commands

Run only local debug commands with the existing debug target cache. Bound the
ignored long-lived test externally (at least 300 seconds for compilation and
three controls), killing only that invocation's own process group on timeout.

```sh
cargo test --locked --offline -p richat --lib source::tests::incident_20261107 -- --nocapture
cargo test --locked --offline -p richat --lib source::tests::incident_20261107::native_idle_bursts_compare_windows_and_client_lifetime_keepalive -- --exact --ignored --nocapture
cargo test --locked --offline -p richat --lib source::tests::ingress_progress -- --ignored --nocapture --test-threads=1
cargo test --locked --offline --workspace
cargo check --locked --offline --workspace --all-targets
```
