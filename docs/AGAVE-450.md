# Agave 4.5.0 maintenance without the incident recorder

Use the `agave-4.5.0` branch in the independent `richat-agave-4.5.0` checkout.
The source baseline is `ffba82ca60ff7c3580a8485b9683f12bedb22756`. This branch
also takes the eviction fence, idle connection cleanup and recorder removal
from the local 4.4.1 no-evidence work. The main checkout keeps its unrelated
investigation work.

The [release source](https://github.com/goodluck7788hk-prog/richat/commit/d68be5a85847aca491b8d0372a526f9a1afe4d11)
has identical build inputs to the release recorded below. The branch history
omits local instructions and planning files. The original build identity and
rollback receipts remain unchanged. For future builds, run the current
controller policy on a full checkout and derive a fresh label from its HEAD.

## Compatibility

Match [Agave v4.5.0](https://github.com/anza-xyz/agave/releases/tag/v4.5.0)
commit `889c59a6add6f8f9ee10aa604d8efd93cd788353` and stable Rust 1.99.1.
Both lockfiles use Geyser 6.0.0, solana-message and solana-transaction 6.0.0,
solana-transaction-status 4.5.0 and Yellowstone proto 14.0.1. The controller
checks the Geyser package and all direct dependency checksums against the
[validator lock](https://github.com/anza-xyz/agave/blob/v4.5.0/Cargo.lock)
when given that file. The Linux release at
`41d0b3ebf90c1df22ca1dd4bf962d31745c7542b` passed plugin loading and
daemon streaming checks. Two complete blocks matched RPC by transaction
index, signature and V1 classification. Neither sample contained a positive
vote-filter case or a reward with type 7. Repeat those checks when present.

The launcher for this transition removes the obsolete initial account
cleaning flag and changes a 100 million data-shred limit into a 200 million
total-shred limit. The conversion uses the measured ratio at rollout.
Estimate retained history separately for each ledger. The private controller verifies the full argument list and
keeps the saved launcher for rollback.

- [Agave account notifications](https://github.com/anza-xyz/agave/blob/v4.5.0/geyser-plugin-manager/src/accounts_update_notifier.rs)
  use V3. This path passes its original reference. The V4 projection
  borrows the fields representable on the existing wire. The Yellowstone
  schema lacks the optional account transaction index. The signature,
  write version and bank ID remain intact.
- Both encoders and the decoder preserve [block revenue sharing](https://github.com/anza-xyz/agave/blob/v4.5.0/storage-proto/proto/confirmed_block.proto)
  as reward number 7. The Rust helper `convert_to::create_reward_type` returns
  the raw i32. Consumers using Yellowstone 14 must read the numeric field,
  since generated enum accessors can turn unknown values into the default.
  Typed conversion rejects unknown numbers.
- Preserve transaction V1 config presence, bank ownership, gRPC keepalive,
  bounded ingress, drop cancellation, replay at the requested checkpoint,
  incomplete-history rejection, QUIC cleanup and scrape-only subscriber metrics.
  The standard RPC subscription filters still recognize historical vote traffic.
- The plugin and daemon no longer record incident history or sample their
  processing stages. Old `source_evidence` and `stream_evidence` booleans
  are validated and discarded on config load. Keep the original configuration
  intact so rollback can use it.
- Both workspaces pin [Anza SDK #1076](https://github.com/anza-xyz/solana-sdk/pull/1076)
  at `67bb9576664d3d453b3f141e8509c99a21b757e9` to remove the transitive
  dalek 4 dependency. Staging needs public Git access to this revision.
  The patch affects the SPL dependency tree. The validator lock remains original.
  Richat suppresses no advisories.

## Replay and connection lifecycle

The daemon tracks evicted slot heads per commitment under the existing slot
index lock. Late notifications still flow to live readers. Native replay
rejects a lost prefix. Dragon's Mouth can fall back to the matching retained
disk head when storage is enabled. A missing checkpoint never authorizes a
jump to the live tail.

The disk cursor denotes the next record to deliver, including index zero.
Prefetch resumes after the last queued record. At the boundary, replay
resumes after a retained predecessor or at the exact next journal index.
If neither can be established the client receives a terminal data-loss error.
Reopening storage advances the append cursor past every journal record, even
when finalization or a late footer excludes it from replay deduplication.
Held accounts acquire a journal head on first output.

With an idle timeout configured, QUIC connect, opening the control stream,
exchanging the request and accepting each incoming unidirectional stream
have separate idle deadlines. Progress on one reader allows another reader
to arrive without exhausting the original connection deadline.
A silent upstream is released and retried with the original checkpoint.
With no timeout configured, the existing indefinite wait remains available.
The FIFO cancellation test observes an actual pending send in test builds only.

## Local verification

Use Python 3.11 or later, the pinned Rust toolchain and the controller's
Ansible Python environment for the offline integration tests.

~~~sh
python3 -B ops/slv/scripts/agave450.py . --debug --agave-lock /path/to/verified/Agave/Cargo.lock
cargo fmt --all -- --check
cargo check --workspace --all-targets --locked
cargo check --manifest-path plugin-agave/fuzz/Cargo.toml --bins --locked
cargo test --workspace --locked
cargo test --locked -p richat --lib -- --ignored --test-threads=1
cargo +stable audit --file Cargo.lock
cargo +stable audit --file plugin-agave/fuzz/Cargo.lock
python3 -B -m unittest discover -s ops/slv/tests
~~~

Run the separate local pressure suite with an external process-group timeout.
The controller's private cutover tests exercise the systemd and disk state
machine with temporary files and mocked processes. Debug timing does not
predict production throughput. A release requires a clean successor commit,
a paired label and explicit build authorization.
