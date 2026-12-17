"""Exercise staged build and authorization boundaries using temporary local fixtures."""
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

import yaml

if __package__:
    from . import test_staged_441 as staged
else:
    import test_staged_441 as staged


LABEL = 'richat-v11.0.0-agave4.5.0-clean-aaaaaaaaaaaa'
PLUGIN = 'librichat_plugin_agave.so'


class LocalStage(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory(prefix='staged-450-')
        self.addCleanup(directory.cleanup)
        self.home = Path(directory.name).resolve()
        self.tools = self.home / 'tools'
        self.tools.mkdir()
        for name in ('date', 'readlink', 'sha256sum', 'sort'):
            (self.tools / name).symlink_to(shutil.which('g' + name) or shutil.which(name))
        for name in ('ssh', 'sudo', 'systemctl', 'cargo', 'rustup', 'rustc', 'rsync', 'git',
                     'ansible-inventory', 'ansible-playbook'):
            self.stub(name, 'touch "$HOME/forbidden"; exit 99')
        config = self.home / 'ansible.cfg'
        config.write_text('[defaults]\nretry_files_enabled = False\n')
        self.env = dict(HOME=str(self.home), PATH=str(self.tools) + os.pathsep + os.environ['PATH'],
                        ANSIBLE_CONFIG=str(config), ANSIBLE_NOCOWS='1', CARGO_NET_OFFLINE='true',
                        LANG='en_US.UTF-8' if sys.platform == 'darwin' else 'C.UTF-8')

    def stub(self, name, body):
        path = self.tools / name
        path.write_text('#!/bin/bash\nset -eu\n' + body + '\n')
        path.chmod(0o755)

    def play(self, tasks, variables, extra=None):
        fixture = self.home / 'fixture.yml'
        fixture.write_text(yaml.safe_dump([dict(
            hosts='localhost', connection='local', gather_facts=False, become=False,
            vars={**staged.POLICY, 'ansible_python_interpreter': sys.executable, **variables},
            environment={'PATH': self.env['PATH']}, tasks=tasks,
        )], sort_keys=False).replace('/home/solv/', str(self.home) + '/'))
        result = subprocess.run(
            [shutil.which('ansible-playbook'), '-i', 'localhost,', '-c', 'local', str(fixture),
             '-e', json.dumps(extra or {})],
            env=self.env, cwd=self.home, text=True, stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT, timeout=60)
        self.assertFalse((self.home / 'forbidden').exists(), result.stdout)
        return result


class SwitchTests(LocalStage):
    def gate(self, component, paired=True, **extra):
        # Preserve task order and real extra-var precedence. Substitute a marker for all writes.
        steps = []
        for task in staged.tasks(f'switch_{component}_staged.yml'):
            name = task['name']
            if name.startswith(('Ensure active_release/bin', 'Apply Richat switch')):
                break
            if name.startswith(('Resolve ', 'Ensure ', 'Prevent standalone', 'Deny standalone',
                                'Compute paths', 'Compute daemon', 'Inspect Richat pair',
                                'Reject standalone', 'Report verified')) or 'meta' in task:
                if 'shell' in task:
                    self.assertTrue(name.startswith('Prevent standalone'))
                    task['shell'] = task['shell'].replace('/home/solv', str(self.home))
                if 'stat' in task:
                    task['stat']['path'] = str(self.home / 'hook')
                steps.append(task)
        else:
            self.fail('Missing switch boundary')
        steps.append({'debug': {'msg': 'REACHED_WRITES'}})
        return self.play(steps, dict(
            mainnet_rpcs={'version_agave': '4.5.0' if paired else '4.4.1',
                          'richat_version': LABEL if paired else 'richat-v11-agave4.4.1'},
            bin_layout_stat={'stat': {'exists': True}}, staging_root=str(self.home),
            active_release=str(self.home), ansible_date_time={'iso8601_basic_short': 'now'},
            richat_install_root=str(self.home), richat_lib_name=PLUGIN,
            target_daemon_stat={'stat': {'exists': True, 'checksum': 'new'}},
            live_daemon_stat={'stat': {'exists': True, 'checksum': 'old'}},
        ), extra)

    def test_preview_ignores_conflicting_confirmed_extra_var(self):
        for component in ('agave', 'richat'):
            for paired in (True, False):
                with self.subTest(component=component, paired=paired):
                    r = self.gate(component, paired, confirm='no', confirmed='no')
                    self.assertEqual(r.returncode, 0, r.stdout)
                    self.assertNotIn('REACHED_WRITES', r.stdout)
                    if paired:
                        self.assertIn('cutover-richat-pair.py', r.stdout)

    def test_hook_permits_preview_but_blocks_changed_daemon(self):
        (self.home / 'hook').touch()
        r = self.gate('richat', confirm='no')
        self.assertEqual(r.returncode, 0, r.stdout)
        self.assertIn('cutover-richat-pair.py', r.stdout)
        self.assertNotIn('REACHED_WRITES', r.stdout)
        r = self.gate('richat', paired=False, confirm='yes')
        self.assertNotEqual(r.returncode, 0, r.stdout)
        self.assertIn('cutover-richat-pair.py', r.stdout)
        self.assertNotIn('REACHED_WRITES', r.stdout)

    def test_only_literal_confirmation_allows_legacy_switch(self):
        for component in ('agave', 'richat'):
            for values in ({}, {'confirm': True}, {'confirm': 'YES'}, {'confirm': 'yes'}):
                with self.subTest(component=component, values=values):
                    r = self.gate(component, paired=False, confirmed=True, **values)
                    self.assertEqual(r.returncode, 0, r.stdout)
                    self.assertEqual('REACHED_WRITES' in r.stdout, values.get('confirm') == 'yes', r.stdout)

    def test_wrapper_argument_guards_stop_before_inventory_access(self):
        # Only parse the argument-checking prefix in a temporary HOME. No wrapper is invoked.
        for role, version in (('agave', 'v4.5.0'), ('richat', LABEL)):
            wrapper = staged.CONTROL / 'scripts' / f'switch-{role}.sh'
            if role == 'agave' and staged.CONTROL.name == 'slv':
                continue  # the shareable snapshot contains only the Richat wrapper
            checks, boundary, _ = wrapper.read_text().partition('INV=')
            self.assertTrue(boundary)
            for args in ([version], [version, '--apply'], ['apply', version]):
                with self.subTest(role=role, args=args):
                    result = subprocess.run(['/bin/bash', '-c', checks + 'echo PASSED', 'fixture',
                                             'localhost', *args], env=self.env, cwd=self.home,
                                            capture_output=True, text=True)
                    self.assertEqual(result.returncode, int(len(args) > 1), result.stderr)
                    self.assertEqual('PASSED' in result.stdout, len(args) == 1)
                    if len(args) > 1:
                        self.assertIn('cutover-richat-pair.py', result.stderr)

    def test_paired_apply_rejected_in_both_directions(self):
        for component in ('agave', 'richat'):
            with self.subTest(component=component, direction='forward'):
                r = self.gate(component, confirm='yes', confirmed=False)
                self.assertNotEqual(r.returncode, 0, r.stdout)
                self.assertIn('paired Agave', r.stdout)
            for link, target in (
                ('.local/share/solana/install/active_release/bin/agave-validator',
                 'agave-staging/v4.5.0/src/bin/agave-validator'),
                ('.local/share/solana/install/active_release/bin/solana',
                 'agave-staging/v4.5.0/src/bin/solana'),
                ('richat-geyser/current', f'richat-geyser/releases/{LABEL}'),
                (PLUGIN, f'richat-geyser/releases/{LABEL}/{PLUGIN}'),
                ('richat', f'richat-geyser/releases/{LABEL}/richat'),
            ):
                with self.subTest(component=component, direction='reverse', link=link):
                    path = self.home / link
                    path.parent.mkdir(parents=True, exist_ok=True)
                    (self.home / target).parent.mkdir(parents=True, exist_ok=True)
                    path.symlink_to(self.home / target)
                    r = self.gate(component, paired=False, confirm='yes')
                    path.unlink()
                    self.assertNotEqual(r.returncode, 0, r.stdout)
                    self.assertIn('paired rollback', r.stdout)
                    self.assertNotIn('REACHED_WRITES', r.stdout)


class PreviewTests(LocalStage):
    """Run the entire read-only switch section, replacing only version queries and writes."""

    def setUp(self):
        super().setUp()
        self.stub('timeout', '''echo "$@" >> "$HOME/versions"
            case "$2" in
              */v4.4.1/*) echo "agave-validator 4.4.1" ;;
              *) echo "agave-validator 4.5.0" ;;
            esac''')
        self.versions = self.home / 'versions'
        self.receipts = self.home / '.slv/build-receipts/localhost'
        self.receipts.mkdir(parents=True, mode=0o700)
        (self.home / 'richat').write_bytes(b'old daemon')

    def release(self, role, paired):
        fixture = staged.SwitchPreflightTests()
        version = '4.5.0' if paired else '4.4.1'
        label = LABEL if paired else 'richat-v11-agave4.4.1'
        if role == 'agave':
            fixture.release = self.home / 'agave-staging' / ('v' + version)
            fixture.release.mkdir(parents=True)
            fixture.agave_fixture(version, {
                'rustc': 'rustc 1.99.1', 'geyser_interface': '6.0.0',
                'git_commit': staged.POLICY['staged_agave_commits']['4.5.0'],
                'lock_sha256': staged.POLICY['staged_agave_lock_checksums']['4.5.0'],
            } if paired else {})
        else:
            fixture.release = self.home / 'richat-geyser/releases' / label
            fixture.release.mkdir(parents=True)
            if paired:
                fixture.richat_fixture(label, '6.0.0', '1.99.1', {
                    'git_commit': 'a' * 40, 'agave_version': 'v4.5.0', 'diagnostics': 'removed',
                    'quinn-proto': '0.11.19', 'quinn-udp': '0.5.16', 'solana-transaction': '6.0.0',
                    'solana-message': '6.0.0', 'yellowstone-grpc-proto': '14.0.1',
                    'lock_sha256': staged.POLICY['staged_450_richat_lock'],
                    'fuzz_lock_sha256': staged.POLICY['staged_450_fuzz_lock'],
                })
            else:
                fixture.richat_fixture()
        return fixture.release

    def preview(self, role, paired=True, replace_before_probe=None, **extra):
        play = yaml.safe_load((staged.PLAYBOOKS / f'switch_{role}_staged.yml').read_text())[0]
        steps = []
        for task in play['tasks']:
            if task['name'].startswith(('Ensure active_release/bin', 'Apply Richat switch')):
                break
            if task['name'].startswith('Inspect Richat pair'):
                task['stat']['path'] = str(self.home / 'hook')
            if task['name'] == 'Read staged binary version' and replace_before_probe:
                steps.append({'copy': {'dest': str(replace_before_probe), 'content': 'different'}})
            steps.append(task)
        else:
            self.fail('Missing switch boundary')
        steps.append({'debug': {'msg': 'REACHED_WRITES'}})
        self.versions.unlink(missing_ok=True)
        return self.play(steps, {
            **play['vars'], 'ansible_date_time': {'iso8601_basic_short': '20260101T010101'},
            'agave_version': '4.5.0' if paired else '4.4.1',
            'richat_version': LABEL if paired else 'richat-v11-agave4.4.1',
        }, extra)

    def test_receipt_required_before_preview_and_version_probes(self):
        (self.home / 'hook').touch()
        for role, name in (('agave', 'agave-v4.5.0'), ('richat', LABEL)):
            root = self.release(role, True)
            receipt = self.receipts / (name + '.sha256')
            expected = hashlib.sha256((root / 'SHA256SUMS').read_bytes()).hexdigest()
            for fault in ('missing', 'wrong', 'missing-lf', 'symlink', 'valid'):
                with self.subTest(role=role, receipt=fault):
                    receipt.unlink(missing_ok=True)
                    if fault == 'symlink':
                        other = root / 'untrusted'
                        other.write_text(expected + '\n')
                        receipt.symlink_to(other)
                    elif fault != 'missing':
                        receipt.write_text({'wrong': '0' * 64 + '\n', 'missing-lf': expected}
                                           .get(fault, expected + '\n'))
                    r = self.preview(role)
                    self.assertEqual(self.versions.exists(), role == 'agave' and fault == 'valid', r.stdout)
                    self.assertEqual(r.returncode == 0, fault == 'valid', r.stdout)
                    self.assertNotIn('REACHED_WRITES', r.stdout)
                    if fault == 'valid':
                        self.assertIn('cutover-richat-pair.py', r.stdout)

    def test_version_probe_refuses_changes_after_the_preflight_task(self):
        root = self.release('agave', True)
        expected = hashlib.sha256((root / 'SHA256SUMS').read_bytes()).hexdigest()
        (self.receipts / 'agave-v4.5.0.sha256').write_text(expected + '\n')
        for file in (root / 'src/bin/agave-validator', root / 'SHA256SUMS'):
            with self.subTest(file=file.name):
                original = file.read_bytes()
                r = self.preview('agave', replace_before_probe=file)
                file.write_bytes(original)
                self.assertFalse(self.versions.exists(), r.stdout)
                self.assertNotEqual(r.returncode, 0, r.stdout)

    def test_legacy_apply_rejects_conflicting_inputs_and_destinations(self):
        for role in ('richat', 'agave'):
            self.release(role, False)
            paired = self.release(role, True)
            r = self.preview(role, False, confirm='yes')
            self.assertEqual(r.returncode, 0, r.stdout)
            self.assertIn('REACHED_WRITES', r.stdout)
            conflicts = {
                'target_so': str(paired / PLUGIN), 'live_daemon': str(paired / 'richat'),
                'richat_daemon_name': '../' + LABEL + '/richat', 'live_so_link': str(paired / PLUGIN),
                'do_daemon': False, 'daemon_next': str(paired / 'richat'),
            } if role == 'richat' else {
                'bin_src': str(paired / 'src/bin'), 'deps_src': str(paired / 'src/target/release/deps'),
                'active_bin': str(paired / 'src/bin'), 'active_lib': str(paired / 'src/target/release/deps'),
            }
            for key, value in conflicts.items():
                with self.subTest(role=role, override=key):
                    r = self.preview(role, False, confirm='yes', **{key: value})
                    self.assertNotIn('REACHED_WRITES', r.stdout)
                    self.assertFalse(self.versions.exists(), r.stdout)
                    self.assertNotEqual(r.returncode, 0, r.stdout)

    def test_matching_manifest_cannot_redirect_legacy_artifact_to_paired_tree(self):
        for role, artifact in (('richat', PLUGIN), ('agave', 'src/bin/agave-validator')):
            with self.subTest(role=role):
                root = self.release(role, False)
                paired = self.release(role, True)
                # Fixture artifacts have identical bytes. Their symlink destinations matter.
                (root / artifact).unlink()
                (root / artifact).symlink_to(paired / artifact)
                r = self.preview(role, False, confirm='yes')
                self.assertNotIn('REACHED_WRITES', r.stdout)
                self.assertFalse(self.versions.exists(), r.stdout)
                self.assertNotEqual(r.returncode, 0, r.stdout)


class BuildTests(LocalStage):
    def setUp(self):
        super().setUp()
        (self.home / '.cargo').mkdir()
        (self.home / '.cargo/env').write_text('export CARGO_TARGET_DIR="$HOME/redirected"\n')
        (self.home / '.slv').mkdir()
        self.receipts = self.home / '.slv/build-receipts/localhost'
        self.stub('rustc', 'if [[ $1 == --version ]]; then echo "rustc 1.99.1 (fixture)"; fi')
        self.stub('lscpu', 'echo "Model name: fixture"')
        self.stub('cargo', r"""
            output=$CARGO_TARGET_DIR
            while (( $# )); do
              case $1 in
                --target-dir) output=$2; shift ;;
                -p) package=$2; shift ;;
              esac
              shift
            done
            case "$package" in
              richat-plugin-agave) name=librichat_plugin_agave.so ;;
              richat) name=richat ;;
              *) exit 83 ;;
            esac
            mkdir -p "$output/release"
            if [[ ! -e $HOME/omit-$name ]]; then
              printf 'new %s' "$name" > "$output/release/$name"
              chmod 755 "$output/release/$name"
            fi
        """)

    def build(self, role, paired=True, replace_before_seal=None, **extra):
        version = '4.5.0' if paired else '4.4.1'
        label = LABEL if paired else 'richat-v11-agave4.4.1'
        if role == 'agave':
            self.stage = self.home / 'agave-staging' / ('v' + version)
            self.src = self.stage / 'src'
        else:
            self.stage = self.home / 'richat-geyser/releases' / label
            self.src = self.home / 'richat-staging' / label / 'src'
        self.stage.mkdir(parents=True, exist_ok=True)
        self.marker = self.stage / '.build-incomplete'
        self.marker.touch()
        output = self.src / 'target/release'
        output.mkdir(parents=True, exist_ok=True)
        (self.src / 'bin').mkdir(exist_ok=True)
        for name in (PLUGIN, 'richat', 'agave-validator', 'solana'):
            (output / name).write_text('stale')
        (self.src / 'bin/agave-validator').write_text('stale')
        (self.src / 'scripts').mkdir(exist_ok=True)
        if role == 'agave' and paired:
            prior = self.src / 'dev-bins/target/release'
            prior.mkdir(parents=True, exist_ok=True)
            (prior/'agave-ledger-tool').write_text('stale dev tool')
        installer = self.src / 'scripts/cargo-install-all.sh'
        installer.write_text("""#!/bin/bash
set -eu
mkdir -p "$CARGO_TARGET_DIR/release" bin
for name in agave-validator solana; do
    if [[ ! -e $HOME/omit-$name ]]; then
        printf 'new %s' "$name" > "$CARGO_TARGET_DIR/release/$name"
        chmod 755 "$CARGO_TARGET_DIR/release/$name"
    fi
    cp "target/release/$name" bin/
done
if [[ -d dev-bins ]]; then
    if [[ ! -e $HOME/omit-agave-ledger-tool ]]; then
        printf 'new dev tool' > "$CARGO_TARGET_DIR/release/agave-ledger-tool"
        chmod 755 "$CARGO_TARGET_DIR/release/agave-ledger-tool"
    fi
    cp dev-bins/target/release/agave-ledger-tool bin/
fi
""")
        installer.chmod(0o755)

        # Run path validation and the build-to-seal section with local tool doubles.
        lock = b'name = "agave-geyser-plugin-interface"\nversion = "6.0.0"\n'
        (self.src / 'Cargo.lock').write_bytes(lock)
        (self.src / 'plugin-agave/fuzz').mkdir(parents=True, exist_ok=True)
        (self.src / 'plugin-agave/fuzz/Cargo.lock').write_bytes(lock)
        sha = hashlib.sha256(lock).hexdigest()
        commit = 'a' * 40 if role == 'richat' else staged.POLICY['staged_agave_commits']['4.5.0']
        self.stub('git', 'if [[ $1 == rev-parse ]]; then echo ' + commit + '; fi')
        if 'src_dir' in extra:
            shutil.copytree(self.src, extra['src_dir'])
        play = yaml.safe_load((staged.PLAYBOOKS / f'build_{role}_staged.yml').read_text())[0]
        variables = dict(
            **play['vars'], ansible_env={'PATH': self.env['PATH']},
            agave_version=version, richat_version=label,
            src_facts=dict(commit=commit, dirty='no', branch="test'$HOME", describe='tag$(printf expanded)',
                           lock_sha256=sha, quinn_versions='0.11.11', quinn_proto_versions='0.11.19'),
            staged_450_richat_lock=sha, staged_450_fuzz_lock=sha, staged_agave_lock_checksums={'4.5.0': sha},
        )
        variables.update(richat_local_src="/src/$HOME/it's local", richat_rustflags='-C $HOME',
                         agave_rustflags='-C $HOME')
        steps = []
        preparing = True
        for task in play['tasks']:
            name = task['name']
            if name.startswith(('Refuse to overwrite active or running Agave', 'Inspect local richat')):
                preparing = False
            if name.startswith(('Validate build concurrency', 'Build and install Agave')):
                preparing = True
            if not preparing:
                continue
            if name.startswith('Read current live plugin') or name.startswith('Read version reported by current'):
                break
            if name.startswith('Read version reported by built'):
                task = {'set_fact': {'built_ver': {'stdout': 'agave-validator ' + version}}}
            if name.startswith('Write BUILD_INFO') and replace_before_seal:
                steps.append({'copy': {'dest': str(self.stage / replace_before_seal), 'content': 'replaced'}})
            task.pop('become_user', None)
            if 'environment' in task:
                task['environment']['PATH'] = self.env['PATH']
            if 'copy' in task:
                task['copy'].pop('owner', None)
                task['copy'].pop('group', None)
            steps.append(task)
        self.assertTrue(steps)
        return self.play(steps, variables, extra)

    def check_receipt(self, name):
        receipt = self.receipts / (name + '.sha256')
        manifest = self.stage / 'SHA256SUMS'
        digest = hashlib.sha256(manifest.read_bytes()).hexdigest()
        self.assertEqual(receipt.read_bytes(), (digest + '\n').encode())
        self.assertEqual(receipt.stat().st_mode & 0o777, 0o600)
        for directory in (self.receipts, self.receipts.parent):
            self.assertEqual(directory.stat().st_mode & 0o777, 0o700)
        self.assertFalse(self.marker.exists())

    def test_richat_publishes_both_current_outputs_and_private_receipt(self):
        r = self.build('richat')
        self.assertEqual(r.returncode, 0, r.stdout)
        for name in (PLUGIN, 'richat'):
            self.assertEqual((self.stage / name).read_text(), 'new ' + name)
        self.check_receipt(LABEL)

    def test_dev_tool_uses_current_cargo_output_and_leaves_no_mapping(self):
        r = self.build('agave')
        self.assertEqual(r.returncode, 0, r.stdout)
        self.assertEqual((self.src/'bin/agave-ledger-tool').read_text(), 'new dev tool')
        self.assertFalse(os.path.lexists(self.src/'dev-bins/target/release'))
        self.check_receipt('agave-v4.5.0')

    def test_missing_dev_tool_cannot_reuse_stale_ledger_tool(self):
        (self.home/'omit-agave-ledger-tool').touch()
        r = self.build('agave')
        self.assertNotEqual(r.returncode, 0, r.stdout)
        self.assertTrue(self.marker.exists())
        self.assertFalse(self.receipts.exists())
        self.assertFalse((self.src/'bin/agave-ledger-tool').exists())
        self.assertFalse(os.path.lexists(self.src/'dev-bins/target/release'))

    def test_agave_installer_reads_current_target_and_seals_private_receipt(self):
        r = self.build('agave')
        self.assertEqual(r.returncode, 0, r.stdout)
        for name in ('agave-validator', 'solana'):
            self.assertEqual((self.src / 'bin' / name).read_text(), 'new ' + name)
        self.check_receipt('agave-v4.5.0')

    def test_metadata_is_literal_even_with_shell_metacharacters(self):
        for role in ('richat', 'agave'):
            with self.subTest(role=role):
                r = self.build(role)
                self.assertEqual(r.returncode, 0, r.stdout)
                info = dict((k, v.strip()) for k, v in (line.split(':', 1) for line in
                            (self.stage / 'BUILD_INFO').read_text().splitlines()))
                self.assertEqual(info['RUSTFLAGS'], '-C $HOME')
                if role == 'richat':
                    target = Path(info['build_target_dir'])
                    self.assertEqual(target.parent, self.home / 'richat-staging' / LABEL)
                    self.assertRegex(target.name, r'^cargo-target-[a-zA-Z0-9_-]+$')
                    self.assertEqual(info['source'], "/src/$HOME/it's local (test'$HOME)")
                    self.assertEqual(info['git_describe'], 'tag$(printf expanded)')
                    for key, name in (('plugin_artifact', PLUGIN), ('daemon_artifact', 'richat')):
                        artifact = Path(info[key])
                        self.assertEqual(artifact, Path(info['build_target_dir']) / 'release' / name)
                        self.assertEqual(artifact.read_bytes(), (self.stage / name).read_bytes())
                else:
                    self.assertEqual(info['build_target_dir'], str(self.src / 'target'))
                    self.assertEqual(info['validator_artifact'], str(self.src / 'bin/agave-validator'))

    def test_agave_cannot_build_elsewhere_and_seal_stale_outputs(self):
        r = self.build('agave', src_dir=str(self.home / 'different-source'))
        self.assertNotEqual(r.returncode, 0, r.stdout)
        self.assertFalse((self.stage / 'SHA256SUMS').exists())
        self.assertFalse(self.receipts.exists())

    def test_richat_cannot_override_fresh_cargo_target(self):
        stale = self.home / 'richat-staging' / LABEL / 'cargo-target-stale'
        (stale / 'release').mkdir(parents=True)
        (stale / 'release' / PLUGIN).write_text('stale')
        (self.home / ('omit-' + PLUGIN)).touch()
        for extra in ({'richat_target_dir': str(stale)}, {'paired_target': {'path': str(stale)}}):
            with self.subTest(extra=extra):
                r = self.build('richat', **extra)
                self.assertNotEqual(r.returncode, 0, r.stdout)
                self.assertFalse((self.stage / PLUGIN).exists())
                self.assertFalse(self.receipts.exists())

    def test_missing_output_cannot_fall_back_to_previous_build(self):
        for role, name in (('richat', PLUGIN), ('richat', 'richat'), ('agave', 'agave-validator')):
            with self.subTest(role=role, omitted=name):
                omit = self.home / ('omit-' + name)
                omit.touch()
                r = self.build(role)
                omit.unlink()
                self.assertNotEqual(r.returncode, 0, r.stdout)
                self.assertTrue(self.marker.exists())
                self.assertFalse(self.receipts.exists())

    def test_controller_write_failure_leaves_build_incomplete(self):
        self.receipts.parent.write_text('not a directory')
        for role in ('agave', 'richat'):
            with self.subTest(role=role):
                r = self.build(role)
                self.assertNotEqual(r.returncode, 0, r.stdout)
                self.assertTrue(self.marker.exists())

    def test_receipt_must_be_a_file_at_the_exact_path(self):
        for role, name in (('agave', 'agave-v4.5.0'), ('richat', LABEL)):
            with self.subTest(role=role):
                destination = self.receipts / (name + '.sha256')
                destination.mkdir(parents=True)
                r = self.build(role)
                self.assertNotEqual(r.returncode, 0, r.stdout)
                self.assertTrue(self.marker.exists())
                self.assertEqual(list(destination.iterdir()), [])

    def test_changed_artifact_cannot_be_sealed_after_inspection(self):
        for role, artifact in (('agave', 'src/bin/agave-validator'), ('agave', 'src/bin/solana'),
                               ('richat', PLUGIN), ('richat', 'richat')):
            with self.subTest(role=role, artifact=artifact):
                r = self.build(role, replace_before_seal=artifact)
                self.assertNotEqual(r.returncode, 0, r.stdout)
                self.assertTrue(self.marker.exists())
                receipt = 'agave-v4.5.0' if role == 'agave' else LABEL
                self.assertFalse((self.receipts / (receipt + '.sha256')).exists())

    def test_legacy_build_has_no_paired_receipt(self):
        for role in ('agave', 'richat'):
            with self.subTest(role=role):
                r = self.build(role, paired=False)
                self.assertEqual(r.returncode, 0, r.stdout)
                self.assertFalse(self.marker.exists())
                self.assertFalse(self.receipts.parent.exists())


if __name__ == '__main__':
    unittest.main()
