# Agave 4.4.1 integration

## Provenance

The official independent checkout remains the maintenance and staged-build source.
This integration carries the functional delta from Shyft
`feat/agave-4.4.1-upgrade`, commit
`07152a39a3cb059b29b62cebf1c96d36a3e50b62`, relative to the existing Shyft
`3a14a3d` ancestor. Operator repairs through `99b0ee6`, backlog metrics, reconnect
integrity, bank ownership, slow-subscriber isolation and existing diagnostic tests
are retained. Upstream dependency locks are not copied wholesale.

## Exact compatibility

| Component | Version |
| --- | --- |
| Agave | 4.4.1, commit `5bb304027fe1a166b02cb26dc8c161593f416fca` |
| Geyser plugin interface | 5.0.0, not an Agave 5 release |
| Rust compiler | 1.98.1 |
| Yellowstone protobuf | 14.0.1 |
| Solana account/message/transaction | 5.0.0 |
| Solana transaction-error/instruction-error | 4.0.0 / 3.0.0 |
| Cross-boundary log trait | 0.4.34 |

Both root and fuzz locks use the validator-compatible instruction shim 3.5.1,
pubkey 4.3.0, hash 4.6.0, signature 3.5.2, clock 4.0.0, BLS 4.0.0 and reward-info
7.0.0. Older crates retained only by unrelated dependencies are not evidence of a
Geyser ABI mismatch. The staged policy maps validator, interface and compiler
versions independently and still accepts reviewed historical rollback artifacts.

## Data and performance boundaries

Transaction callback V0_0_4, block callback V0_0_5 and footer envelope V0_0_2 use
borrowed metadata from interface 5.0.0. Footer content remains VersionedBlockFooter
V1. Encoding completes synchronously inside the callback; only owned encoded bytes
enter the plugin channel. The raw hot path does not allocate owned metadata mirrors.
Owned conversion helpers in CLI/fixtures are not validator callback work.

Regressions cover raw/mirror-Prost/owned parity, fee/CU/cost optional zero and maximum
values, appended BailOut error variants, bank IDs, V1 config, reward commission basis
points, absent metadata collections and opt-in footer/parent callbacks. Fixture
metadata must be remirrored after an owned value changes; cached fixture mirrors do
not follow mutations automatically. Local debug pressure tests are not production
throughput or latency certification.

## Dependency security

Preserve quinn-proto 0.11.18, rustls 0.23.46 and h2 0.4.16. The November audit also
requires patched zstd 0.13.4 / 0.14.3, zstd-safe 7.4.0 / 8.2.0,
pulldown-cmark 0.13.6 and libz-sys 1.1.31 where present. No vulnerability ignore is
added. Unmaintained/unsound/yanked warnings remain separate from vulnerability
counts; zero vulnerabilities is build-time evidence, not perpetual approval.

## Release gates

Use only unused staged labels containing the exact Agave patch. Build plugin and
daemon together on the destination CPU with the same compiler as Agave. Require
clean committed source, both lock audits, complete BUILD_INFO/checksums and no
incomplete marker. Review both switches and retain private rollback backups before
activation. Restart the new consumer before the new producer and verify persisted
CPU placement without changing IRQ/default/RPS/XPS.

A bank-hash mismatch does not establish that replacing binaries alone repairs local
state. Snapshot recovery is a separately authorized operation: download and validate
matching full/incremental snapshots before any cleanup, preserve identities/config
and contact-info, then verify RPC health and advancing source data. Source tests and
artifact compilation alone do not certify live activation or recovery.
