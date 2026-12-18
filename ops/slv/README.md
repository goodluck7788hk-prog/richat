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
  the source matching the selected label and validates portable Git metadata,
  clean source, exact toolchain/interface pairing, QUIC safety and both locks.
- `switch_richat_staged.yml` checks the staged release. The generic activation
  and standalone rollback path is reserved for earlier, unpaired versions.
- `staged_compatibility.yml` holds the shared Agave/interface/compiler policy.
- `install_richat.yml` and `geyser_richat_build.yml` reject the historical
  tag-clone route for Agave 4.3 through 4.5 labels or known target versions before cloning.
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

Use a self-contained checkout. For the 4.5.0 label the wrapper selects
`~/dev/claude-project/richat-agave-4.5.0`. Use the `agave-4.5.0` branch
descended from `ffba82ca60ff`. The controller verifies the commit, checks both
locks, and rejects a dirty checkout even when an override was requested.
The label format is `richat-v11.0.0-agave4.5.0-clean-<12 hex commit prefix>`.
Install the matching `scripts/agave450.py` for new builds and update any
controller digest pin after review. Keep the original build IDs, labels
and policy files in previously sealed rollback bundles.
Direct Ansible calls select the same checkout from the resolved label.
For Agave, explicit `agave_version` overrides the host `version_agave`, which
in turn overrides the group default. See
[Agave 4.5 compatibility](../../docs/AGAVE-450.md).

For 4.5.0 the build playbooks store one private SHA-256 digest per manifest
in the controller's `~/.slv/build-receipts/<host>/` directory. Preserve both
`agave-v4.5.0.sha256` and `<label>.sha256` independently of the staging tree.
Include the original files in the private transaction directory. Stop on a
missing or mismatched receipt.

Run both preview playbooks. The controller's private cutover script handles
the daemon, validator, launch script, plugin and CLI links in one recoverable plan.
Use its matching rollback operation to restore the original set. Generic
standalone activation is disabled for this transition.

## Offline checks

Use a Python environment with Ansible, PyYAML and Jinja2.

```sh
python3 ops/slv/tests/test_source_contract.py
python3 ops/slv/tests/test_staged_441.py -v
python3 ops/slv/tests/test_staged_450.py -v
```

The source-contract harness creates only temporary local Git clones, a synthetic inventory and
transport stubs. It does not use production inventory, run real playbooks, build
artifacts, or connect over SSH. It covers default source selection, nonportable
metadata rejection, corrupt-index failure, wrapper quoting/dirty flags and both
legacy-route guards. Wrapper tests use `/bin/bash`, including macOS Bash 3.2.
The staged regression additionally executes preflight shells and the Richat
switch/rollback transaction against temporary local fixtures using Ansible's
local connection. It covers the 4.4.1/interface-5 and 4.5.0/interface-6 pairings, wrong
compiler/commit rejection, complete checksum coverage, audit receipts, historical
rollback metadata, partial failures and corrupt-backup rejection. Fixture
artifacts are never executed or loaded; SSH, service and compiler commands are
blocked. GNU coreutils are required for the Linux shell operations, with `g*`
tools used when installed on macOS. Neither test uses production inventory or
the real build/deploy entry points.

## Source-only publication

Publish the `agave-4.5.0` branch only when authorized.
The inherited workflows select `master`, `agave-v*` or release tags for push
builds. The `agave-4.5.0` branch does not match them. Local commit authorization does not
authorize pushing. Do not push tags implicitly through
`push.followTags`. Source publication does not authorize any release build,
deployment, production service operation or activation.
