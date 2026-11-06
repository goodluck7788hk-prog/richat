# SLV source-selection and preflight integration

These are sanitized snapshots of the operator's existing SLV controller files,
versioned with the source they select. They are not a complete SLV installation,
and copying or committing them does not run Ansible or contact any host.

## Scope

- `scripts/build-richat-staged.sh` and `scripts/switch-richat.sh` are the Richat
  staged-build and dry-run-by-default switch entry points.
- `build_agave_staged.yml` and `switch_agave_staged.yml` provide the corresponding
  Agave stages; their controller wrappers are supplied by the existing SLV installation.
- `template/2026.5.1.1510/ansible/mainnet-rpc/build_richat_staged.yml` selects
  `~/dev/claude-project/richat-shyft-4.3` and validates portable Git metadata,
  clean source, exact toolchain/interface pairing, QUIC safety and both locks.
- `switch_richat_staged.yml` checks complete paired releases and saves an
  independently usable checksummed rollback script before modifying live paths.
- `staged_compatibility.yml` holds the shared Agave/interface/compiler policy.
- `install_richat.yml` and `geyser_richat_build.yml` reject the historical
  tag-clone route for Agave 4.3/4.4 labels or known target versions before cloning.
  They remain snapshots of legacy
  installers, not an alternative way to deploy this maintenance branch.

Production inventories, keys, passwords, tokens, live service configuration and
controller-specific documentation are deliberately absent. The host in examples
is a placeholder. Other SLV tasks, templates and role dependencies must come from
an existing separately managed controller installation.

## Updating the controller

Review and copy only the corresponding files into an existing `~/.slv` tree.
Do not replace inventories or production version pins. The wrapper intentionally
uses that controller tree, not this bundle, when actually invoked. It builds
both plugin and daemon on a selected host, but does not switch live links or
restart services. A clean committed source is still not authorization to build.

Keep a self-contained ordinary clone: rsync includes `.git`, so linked-worktree
pointers, metadata symlinks, object alternates and Git-context overrides are
rejected. Dirty source remains rejected unless explicitly authorized separately.
The prepared target is Agave **4.4.1**, Geyser interface **5.0.0** and Rust **1.98.1**.
The interface package version does not mean Agave 5. Agave is pinned to
`5bb304027fe1a166b02cb26dc8c161593f416fca`; the Shyft migration reference is
`feat/agave-4.4.1-upgrade` at `07152a39a3cb059b29b62cebf1c96d36a3e50b62`.
Record the actual repaired local commit and both lock audits separately.
Use an explicit unused `agave4.4.1` release label and the matching source.
Reviewed 4.3.0/4.3.2 rollback metadata remains supported.

Finish both staged builds, retain both BUILD_INFO/SHA256SUMS sets, pass both
dry-runs and save the Agave active_release backup plus Richat's rollback script.
Restart the consumer daemon before the validator/plugin producer. Rollback
restores the complete matching old set, then restarts the old producer before
the old consumer. The switches are separate transactions and never restart
services themselves. Preparation and offline tests do not certify a successful
build, deployment, plugin load or stream acceptance. Production pins are not
changed by these snapshots.

## Local-only regression checks

Use the Python environment of an existing Ansible installation, which supplies
Ansible, PyYAML and Jinja2:

```sh
python3 ops/slv/tests/test_source_contract.py
python3 ops/slv/tests/test_staged_441.py -v
```

The source-contract harness creates only temporary local Git clones, a synthetic inventory and
transport stubs. It does not use production inventory, run real playbooks, build
artifacts, or connect over SSH. It covers default source selection, nonportable
metadata rejection, corrupt-index failure, wrapper quoting/dirty flags and both
legacy-route guards. Wrapper tests use `/bin/bash`, including macOS Bash 3.2.
The staged regression additionally executes preflight shells and the Richat
switch/rollback transaction against temporary local fixtures using Ansible's
local connection. It covers the explicit 4.4.1/interface-5 pairing, wrong
compiler/commit rejection, complete checksum coverage, audit receipts, historical
rollback metadata, partial failures and corrupt-backup rejection. Fixture
artifacts are never executed or loaded; SSH, service and compiler commands are
blocked. GNU coreutils are required for the Linux shell operations, with `g*`
tools used when installed on macOS. Neither test uses production inventory or
the real build/deploy entry points.

## Source-only publication

Keep branch `agave-4.3` in the existing operator fork; publication needs its own authorization.
The inherited workflows select `master`, `agave-v*` or release tags for push
builds; `agave-4.3` does not match them. Local commit authorization does not
authorize pushing. Do not push tags implicitly through
`push.followTags`. Source publication does not authorize any release build,
deployment, production service operation or activation.
