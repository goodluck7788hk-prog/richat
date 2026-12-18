"""Offline compatibility policy used by the controller and the sealed rollout."""
import argparse
import hashlib
from pathlib import Path
import re
import subprocess

# Git ancestry only. Sealed artifacts retain their original build IDs.
BASE = "ffba82ca60ff7c3580a8485b9683f12bedb22756"
BRANCH = "agave-4.5.0"
TAG = "v4.5.0"
AGAVE = "889c59a6add6f8f9ee10aa604d8efd93cd788353"
AGAVE_LOCK = "79584b6b820e0db497b724504965262f0cf58d11546c8758da64c573a7265999"
LOCKS = {
    "Cargo.lock": "f54440644a1306ee5772c7293ab4587a23c689ff36c43a841f06aa6be99a74d7",
    "plugin-agave/fuzz/Cargo.lock": "7db63b9331ddea3b98077312fb237006fa0dca393dd9b2f55ea065e9a85aaf00",
}
RUST = "1.99.1"
INTERFACE = "6.0.0"
SDK_PATCH = "67bb9576664d3d453b3f141e8509c99a21b757e9"
PROTO = "14.0.1"
OLD_VALIDATOR = "ee4315b620bf8025d248dc3552fd06e529a0f9c42a8754099b3b6266c80488e1"


def label(commit):
    return "richat-v11.0.0-agave4.5.0-clean-" + commit[:12]


def check(condition, reason):
    if not condition:
        raise ValueError(reason)


def source_preflight(root, debug=False, release=None, expected_commit=None, agave_lock=None):
    import tomllib

    def git(*args):
        return subprocess.check_output(["git", "--no-optional-locks", "-C", str(root), *args],
                                       text=True).strip()

    meta = root / ".git"
    check(meta.is_dir() and not meta.is_symlink() and not (meta / "commondir").exists()
          and not (meta / "objects/info/alternates").exists(), "independent Git checkout required")
    head = git("rev-parse", "HEAD^{commit}")
    git("merge-base", "--is-ancestor", BASE, head)
    check(git("branch", "--show-current") == BRANCH, "wrong source branch")
    if not debug:
        check(head != BASE and head == expected_commit and label(head) == release,
              "commit and paired release label must agree")
        check(not git("status", "--porcelain", "--untracked-files=all"), "dirty source")
    else:
        check(release is None and expected_commit is None, "debug cannot authorize a release")
    manifest = tomllib.loads((root / 'Cargo.toml').read_text())
    deps = manifest['workspace']['dependencies']
    check(deps['agave-geyser-plugin-interface'] == '=' + INTERFACE and
          deps['solana-version'] == '=' + TAG[1:] and deps['yellowstone-grpc-proto'] == '=' + PROTO,
          'wrong release dependencies')
    check(all(deps[n] == '=6.0.0' for n in ('solana-message', 'solana-transaction')),
          'wrong transaction dependencies')
    compiler = tomllib.loads((root / "rust-toolchain.toml").read_text())["toolchain"]["channel"]
    check(compiler == RUST, "compiler differs")
    for path in ("richat/src/evidence.rs", "plugin-agave/src/channel/evidence.rs",
                 "shared/src/transports/grpc/evidence.rs", "ops/slv/scripts/collect-richat-evidence.py"):
        check(not (root / path).exists(), "retired recorder present: " + path)
    for component in ("plugin-agave", "richat", "shared"):
        for path in (root / component / "src").rglob("*.rs"):
            check(not re.search(r"\bmod evidence\b|\bevidence::|subscribe_instrumented|\b(?:source|stream)_evidence\s*:", path.read_text()),
                  "unexpected diagnostic path: " + str(path))
    for lock, digest in LOCKS.items():
        content = (root / lock).read_bytes()
        check(hashlib.sha256(content).hexdigest() == digest, "unreviewed lock: " + lock)
        packages = tomllib.loads(content.decode())["package"]
        for name, version in (("agave-geyser-plugin-interface", INTERFACE),
                              ("solana-message", "6.0.0"), ("solana-transaction", "6.0.0"),
                              ("solana-transaction-status", "4.5.0"), ("solana-reward-info", "9.0.0"),
                              ("yellowstone-grpc-proto", PROTO), ("quinn-proto", "0.11.19"),
                              ("quinn-udp", "0.5.16")):
            check([p["version"] for p in packages if p["name"] == name] == [version], name + " mismatch")
        check([p.get("source","").split("#")[-1] for p in packages if p["name"] == "solana-curve25519"]
              == [SDK_PATCH], "Anza dependency revision mismatch")
        if agave_lock:
            upstream = agave_lock.read_bytes()
            check(hashlib.sha256(upstream).hexdigest() == AGAVE_LOCK, "unreviewed Agave lock")
            check(abi_packages(packages) == abi_packages(tomllib.loads(upstream.decode())["package"]),
                  "Geyser or its direct dependencies differ")
    return head


def abi_packages(packages):
    def resolve(dep):
        name, *version = dep.split()
        matches = [p for p in packages if p["name"] == name and (not version or p["version"] == version[0])]
        check(len(matches) == 1, "missing or ambiguous dependency: " + dep)
        return matches[0]
    interface = resolve("agave-geyser-plugin-interface")
    return sorted((p["name"], p["version"], p["checksum"])
                  for p in [interface] + [resolve(d) for d in interface["dependencies"]])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("--debug", action="store_true")
    parser.add_argument("--label")
    parser.add_argument("--commit")
    parser.add_argument("--agave-lock", type=Path)
    args = parser.parse_args()
    print(source_preflight(args.source, args.debug, args.label, args.commit, args.agave_lock))
