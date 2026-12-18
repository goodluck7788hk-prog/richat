#!/usr/bin/env bash
# Build richat (geyser plugin .so + fanout daemon binary) into a staged release
# directory on <host>, from the LOCALLY MAINTAINED source tree (rsync — richat
# is our fork; no git clone). Native codegen (-C target-cpu=native).
# Does NOT touch the live plugin symlink, /home/solv/richat, geyser.json or any
# service — the node keeps running the OLD plugin/daemon until you run
# switch-richat.sh + restart.
#
# Usage:
#   ~/.slv/scripts/build-richat-staged.sh <host> [label] [--allow-dirty] [--src <path>]
#
# Examples:
#   ~/.slv/scripts/build-richat-staged.sh <host> richat-v11.0.0-agave4.3.2
#   ~/.slv/scripts/build-richat-staged.sh example-rpc          # label = mainnet_rpcs.richat_version

set -euo pipefail

usage() {
  cat <<USAGE
Usage: $0 <host> [label] [--allow-dirty] [--src <path>]

Build richat on <host> into:
  /home/solv/richat-geyser/releases/<label>/{librichat_plugin_agave.so, richat, BUILD_INFO}

What this script DOES:
  - rsync the local richat tree selected by the resolved label, including .git
    to /home/solv/richat-staging/<label>/src on <host>
  - cargo build --locked --release -p richat-plugin-agave AND -p richat (daemon),
    with RUSTFLAGS="-C target-cpu=native", toolchain from rust-toolchain.toml
  - copy both artifacts + BUILD_INFO and SHA256SUMS into the release dir

What this script does NOT do (intentionally):
  - swap /home/solv/librichat_plugin_agave.so / richat-geyser/current
  - replace /home/solv/richat (richat.service)
  - touch geyser.json / richat-config.yml
  - restart solv.service or richat.service
  - update versions.yml

Refuses to build when:
  - the local tree has uncommitted changes (use --allow-dirty to override)
  - Git metadata depends on a linked worktree, symlink or external object store
  - <label> is the release that is live right now (pick a new label)

Agave 4.5.0 selects ~/dev/claude-project/richat-agave-4.5.0, clean pair only.
This includes a 4.5.0 label resolved from inventory or versions.yml.
Older labels default to ~/dev/claude-project/richat-shyft-4.3.
Agave 4.4.1 requires interface 5.0.0 / Rust 1.98.1. Select its reviewed source
with --src and an explicit unused agave4.4.1 release label;
the default production version pins are intentionally not updated automatically.

Activate with (dry-run first, for hosts without a pair startup hook):
  ~/.slv/scripts/switch-richat.sh <host> <label>
  ~/.slv/scripts/switch-richat.sh <host> <label> --apply
  ssh <host> 'sudo systemctl restart richat.service'   # daemon FIRST
  ssh <host> 'sudo systemctl restart solv.service'     # then plugin
For example-rpc with a pair startup hook, see the cutover-richat-pair.py
workflow in ~/.slv/UPGRADE.md.

Arguments:
  <host>          Inventory hostname (e.g. example-rpc)
  [label]         Release label, e.g. richat-v11.0.0-agave4.3.2. If omitted, uses
                  mainnet_rpcs.richat_version from ~/.slv/versions.yml.
  --allow-dirty   Build even if the local tree has uncommitted changes.
  --src <path>    Local richat tree (default ~/dev/claude-project/richat-shyft-4.3).
USAGE
}

HOST=""; VERSION_ARG=""; SRC_GIVEN=no; DIRTY=no; EXTRA_ARGS=(-e '{"allow_dirty":"no"}')
while [[ $# -gt 0 ]]; do
  case "$1" in
    -h|--help)     usage; exit 0 ;;
    --allow-dirty) DIRTY=yes; EXTRA_ARGS+=(-e '{"allow_dirty":"yes"}'); shift ;;
    --src)         SRC_GIVEN=yes; EXTRA_ARGS+=(-e "$(python3 -c 'import json,os,sys; print(json.dumps({"richat_local_src": os.path.abspath(os.path.expanduser(sys.argv[1]))}))' "${2:?--src needs a path}")"); shift 2 ;;
    -*)            echo "unknown option: $1" >&2; usage; exit 1 ;;
    *)             if [[ -z "$HOST" ]]; then HOST="$1"; elif [[ -z "$VERSION_ARG" ]]; then VERSION_ARG="$1"; else echo "unexpected arg: $1" >&2; exit 1; fi; shift ;;
  esac
done

if [[ -z "$HOST" ]]; then
  usage
  exit 1
fi

if [[ ! "$HOST" =~ ^[A-Za-z0-9][A-Za-z0-9._-]*$ ]]; then
  echo "ERROR: expected a single inventory hostname" >&2
  exit 1
fi
if [[ -n "$VERSION_ARG" && ! "$VERSION_ARG" =~ ^[A-Za-z0-9][A-Za-z0-9._+-]*$ ]]; then
  echo "ERROR: invalid Richat release label: $VERSION_ARG" >&2
  exit 1
fi

if [[ "$VERSION_ARG" == *agave4.5* ]]; then
  [[ "$DIRTY" == no && "$VERSION_ARG" =~ ^richat-v11\.0\.0-agave4\.5\.0-clean-[0-9a-f]{12}$ ]] || {
    echo "4.5 requires clean committed source and a unique paired label ending in 12 hex digits" >&2
    exit 1
  }
  if [[ "$SRC_GIVEN" == no ]]; then
    EXTRA_ARGS+=(-e "$(python3 -c 'import json,os; print(json.dumps({"richat_local_src": os.path.expanduser("~/dev/claude-project/richat-agave-4.5.0")}))')")
  fi
fi

INV=~/.slv/inventory.mainnet.rpcs.yml
ANSIBLE_BASE=~/.slv/template/2026.5.1.1510/ansible
PLAYBOOK="$ANSIBLE_BASE/mainnet-rpc/build_richat_staged.yml"

if [[ ! -f "$INV" ]]; then
  echo "ERROR: inventory not found: $INV" >&2
  exit 2
fi
if [[ ! -f "$PLAYBOOK" ]]; then
  echo "ERROR: playbook not found: $PLAYBOOK" >&2
  exit 2
fi

ansible-inventory -i "$INV" --list | python3 -c '
import json,sys
inventory = json.load(sys.stdin)
hosts = {hostname for group_name, group in inventory.items() if group_name != "_meta" for hostname in group.get("hosts", [])}
sys.exit(0 if sys.argv[1] in hosts and sys.argv[1] not in inventory else "ERROR: expected an existing inventory host, not a group or pattern")
' "$HOST"

if [[ -n "$VERSION_ARG" ]]; then
  EXTRA_ARGS+=(-e "$(python3 -c 'import json,sys; print(json.dumps({"richat_version": sys.argv[1]}))' "$VERSION_ARG")")
  echo "==> Staging build of richat $VERSION_ARG (plugin + daemon) on $HOST"
else
  echo "==> Staging richat build on $HOST (label from versions.yml: mainnet_rpcs.richat_version)"
fi

echo "==> Playbook: $PLAYBOOK"
echo "==> No production state on $HOST will be modified by this run."
echo

ansible-playbook -i "$INV" "$PLAYBOOK" --limit "$HOST" "${EXTRA_ARGS[@]}"

echo "==> Staged only. Use the paired controller for 4.5.0. Live services are unchanged."
