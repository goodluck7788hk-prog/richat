#!/usr/bin/env bash
# Switch the active richat plugin symlinks on <host> to a previously staged
# release. Default mode is DRY-RUN — only prints the plan.
#
# Geyser plugins are loaded at validator startup, so the swap takes effect
# only after `sudo systemctl restart solv.service`. This script does NOT
# restart the service.
#
# Usage:
#   ~/.slv/scripts/switch-richat.sh <host> [version] [--apply|apply]
#
# Examples:
#   # 1) preview switch on example-rpc to version from versions.yml
#   ~/.slv/scripts/switch-richat.sh example-rpc
#
#   # 2) preview switch to a specific version
#   ~/.slv/scripts/switch-richat.sh example-rpc richat-v11.0.0
#
#   # 3) actually swap the symlinks (does NOT restart validator)
#   ~/.slv/scripts/switch-richat.sh example-rpc richat-v11.0.0 --apply

set -euo pipefail

HOST="${1:-}"
ARG2="${2:-}"
ARG3="${3:-}"

usage() {
  cat <<USAGE
Usage: $0 <host> [version] [--apply|apply]

Repoint two richat symlinks to a previously staged release:
  /home/solv/librichat_plugin_agave.so  -> releases/<version>/librichat_plugin_agave.so
  /home/solv/richat-geyser/current      -> releases/<version>/

If the release includes a daemon binary, also replace /home/solv/richat
with a timestamped backup and atomic rename. No service is restarted.
All releases require completed BUILD_INFO + SHA256SUMS verification.
Agave 4.4.1 requires interface 5.0.0 / Rust 1.98.1 and clean audited metadata.
Hosts with a Richat pair startup hook require a paired cutover for a changed
daemon. See the cutover-richat-pair.py workflow in ~/.slv/UPGRADE.md.

Arguments:
  <host>       Inventory hostname (e.g. example-rpc)
  [version]    Optional. e.g. richat-v11.0.0. If omitted, uses
               mainnet_rpcs.richat_version from ~/.slv/versions.yml.
  [--apply]    Required to actually swap symlinks. Without it, dry-run only.

Pre-requirement:
  Run build-richat-staged.sh for the same <host> + version first, so the
  artifact exists at:
    /home/solv/richat-geyser/releases/<version>/librichat_plugin_agave.so

After --apply, restart the updated daemon first, then the validator:
  ssh <host> 'sudo systemctl restart richat.service'
  ssh <host> 'sudo systemctl restart solv.service'
USAGE
}

if [[ -z "$HOST" || "$HOST" == "-h" || "$HOST" == "--help" ]]; then
  usage
  exit 1
fi

if [[ ! "$HOST" =~ ^[A-Za-z0-9][A-Za-z0-9._-]*$ || $# -gt 3 ]]; then
  echo "ERROR: expected one inventory hostname and valid arguments" >&2
  exit 1
fi

APPLY="no"
VERSION_ARG=""
for a in "$ARG2" "$ARG3"; do
  case "$a" in
    "")            ;;
    --apply|apply) APPLY="yes" ;;
    -*)            echo "ERROR: unknown option: $a" >&2; exit 1 ;;
    *)             if [[ -n "$VERSION_ARG" ]]; then echo "ERROR: duplicate version argument" >&2; exit 1; fi; VERSION_ARG="$a" ;;
  esac
done

if [[ -n "$VERSION_ARG" && ! "$VERSION_ARG" =~ ^[A-Za-z0-9][A-Za-z0-9._+-]*$ ]]; then
  echo "ERROR: invalid Richat release label: $VERSION_ARG" >&2
  exit 1
fi

if [[ "$VERSION_ARG" == *agave4.5* && "$APPLY" == yes ]]; then
  echo "Use cutover-richat-pair.py for Agave 4.5 and Richat" >&2
  exit 1
fi

INV=~/.slv/inventory.mainnet.rpcs.yml
ANSIBLE_BASE=~/.slv/template/2026.5.1.1510/ansible
PLAYBOOK="$ANSIBLE_BASE/mainnet-rpc/switch_richat_staged.yml"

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

EXTRA_ARGS=(-e "$(python3 -c 'import json,sys; print(json.dumps({"confirm": sys.argv[1]}))' "$APPLY")")
if [[ -n "$VERSION_ARG" ]]; then
  EXTRA_ARGS+=(-e "$(python3 -c 'import json,sys; print(json.dumps({"richat_version": sys.argv[1]}))' "$VERSION_ARG")")
fi

if [[ "$APPLY" == "yes" ]]; then
  echo "==> APPLY mode: richat symlinks and any changed staged daemon WILL be replaced on $HOST"
  echo "==> Neither service will be restarted (do that manually)"
else
  echo "==> DRY-RUN mode: no changes will be made"
fi

if [[ -n "$VERSION_ARG" ]]; then
  echo "==> Target version: $VERSION_ARG"
else
  echo "==> Target version: from versions.yml (mainnet_rpcs.richat_version)"
fi
echo "==> Playbook: $PLAYBOOK"
echo

ansible-playbook -i "$INV" "$PLAYBOOK" --limit "$HOST" "${EXTRA_ARGS[@]}"
if [[ "$VERSION_ARG" == *agave4.5* ]]; then
  echo "Preview only. Use cutover-richat-pair.py for the paired 4.5 transition."
  exit 0
fi


if [[ "$APPLY" != "yes" && -z "$VERSION_ARG" ]]; then
  echo "Check the resolved target. Agave 4.5 requires cutover-richat-pair.py."
  exit 0
fi

if [[ "$APPLY" != "yes" ]]; then
  echo
  echo "==> Dry-run complete. Re-run with --apply to perform the switch:"
  CMD="$0 $HOST"
  [[ -n "$VERSION_ARG" ]] && CMD="$CMD $VERSION_ARG"
  CMD="$CMD --apply"
  echo "==>   $CMD"
fi
