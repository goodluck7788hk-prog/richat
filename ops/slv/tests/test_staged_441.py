import copy
import hashlib
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

import yaml
from ansible.parsing.dataloader import DataLoader
from ansible.template import Templar


CONTROL = Path(__file__).resolve().parents[1]
if CONTROL.name == 'scripts':
    CONTROL = CONTROL.parent
PLAYBOOKS = CONTROL / 'template/2026.5.1.1510/ansible/mainnet-rpc'
POLICY = yaml.safe_load((PLAYBOOKS / 'staged_compatibility.yml').read_text())


def tasks(filename):
    return yaml.safe_load((PLAYBOOKS / filename).read_text())[0]['tasks']


def task_named(filename, prefix):
    return next(task for task in tasks(filename) if task.get('name', '').startswith(prefix))


def template(value, **variables):
    return Templar(loader=DataLoader(), variables={**POLICY, **variables}).template(value)


def assertions_pass(task, **variables):
    return all(template('{{ ' + condition + ' }}', **variables) is True
               for condition in task['assert']['that'])


class PairingTests(unittest.TestCase):
    def test_agave_host_pin_precedes_group_in_build_and_preview(self):
        for name in ('build_agave_staged.yml', 'switch_agave_staged.yml'):
            resolve = task_named(name, 'Resolve agave version')['set_fact']['agave_version_resolved']
            group = dict(mainnet_rpcs={'version_agave': '4.5.0'})
            self.assertEqual(template(resolve, **group), 'v4.5.0')
            self.assertEqual(template(resolve, **group, version_agave='4.4.1'), 'v4.4.1')
            self.assertEqual(template(resolve, **group, version_agave='4.4.1', agave_version='4.4.2'), 'v4.4.2')

    def test_default_source_follows_resolved_richat_label(self):
        name = 'build_richat_staged.yml'
        resolve = task_named(name, 'Resolve richat release label')['set_fact']['richat_version_resolved']
        source = yaml.safe_load((PLAYBOOKS / name).read_text())[0]['vars']['richat_local_src']
        current = 'richat-v11.0.0-agave4.5.0-clean-aaaaaaaaaaaa'
        legacy = 'richat-v11.0.0-agave4.4.1'
        for group, override, expected in [(current, {}, 'richat-agave-4.5.0'),
                                         (current, {'richat_version': legacy}, 'richat-shyft-4.3'),
                                         (legacy, {'richat_version': current}, 'richat-agave-4.5.0')]:
            label = template(resolve, mainnet_rpcs={'richat_version': group}, **override)
            self.assertEqual(Path(template(source, richat_version_resolved=label)),
                             Path.home() / 'dev/claude-project' / expected)

    def test_450_reviewed_version_label_and_standalone_guards(self):
        label = "richat-v11.0.0-agave4.5.0-clean-aaaaaaaaaaaa"
        for name in ("switch_agave_staged.yml", "build_agave_staged.yml"):
            gate = task_named(name, "Ensure agave version is resolved")
            for tag, ok in (("v4.5.0", True), ("v4.5.0-rc.1", False), ("v4.5.1", False)):
                self.assertEqual(assertions_pass(gate, agave_version_resolved=tag),ok)
        for name in ("switch_agave_staged.yml", "switch_richat_staged.yml"):
            gate = task_named(name, "Deny standalone 4.5")
            values = dict(agave_version_resolved="v4.5.0",richat_version_resolved=label)
            self.assertTrue(assertions_pass(gate,confirm="no",**values))
            self.assertFalse(assertions_pass(gate,confirm="yes",**values))
        build = task_named("build_richat_staged.yml", "Validate source toolchain")
        for tag, source, rust, ok in [(label,"6.0.0","1.99.1",True),
                                      (label,"5.0.0","1.98.1",False),
                                      (label,"6.0.0","1.98.1",False),
                                      (label.replace("4.5.0","4.5.1"),"6.0.0","1.99.1",False),
                                      ("generic","6.0.0","1.99.1",False)]:
            self.assertEqual(assertions_pass(build, richat_version_resolved=tag,
                src_facts=dict(toolchain=rust,geyser_interface=source)),ok)

    def test_agave_rejects_unreviewed_44_patch(self):
        for filename in ('build_agave_staged.yml', 'switch_agave_staged.yml'):
            guard = task_named(filename, 'Ensure agave version is resolved')
            with self.subTest(filename=filename):
                self.assertTrue(assertions_pass(guard, agave_version_resolved='v4.4.1'))
                self.assertTrue(assertions_pass(guard, agave_version_resolved='v4.4.2'))
                self.assertFalse(assertions_pass(guard, agave_version_resolved='v4.4.3'))

    def test_agave_checkout_requires_441_toolchain_and_commit(self):
        task = task_named('build_agave_staged.yml', 'Validate staged Agave toolchain')
        self.assertTrue(template('{{ ' + task['when'] + ' }}', agave_version_resolved='v4.4.1'))
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory)
            binary = source / 'stub-bin'
            binary.mkdir()
            git_stub = binary / 'git'
            git_stub.write_text('#!/bin/sh\nprintf "%s\\n" "$STAGED_TEST_COMMIT"\n')
            git_stub.chmod(0o755)
            environment = dict(os.environ, PATH=str(binary) + os.pathsep + os.environ['PATH'])
            for rust, commit, accepted in (
                ('1.98.1', '5bb304027fe1a166b02cb26dc8c161593f416fca', True),
                ('1.97.1', '5bb304027fe1a166b02cb26dc8c161593f416fca', False),
                ('1.98.1', 'a' * 40, False),
            ):
                with self.subTest(rust=rust, commit=commit):
                    (source / 'rust-toolchain.toml').write_text('[toolchain]\nchannel = "' + rust + '"\n')
                    script = template(task['shell'], src_dir=str(source), agave_version_resolved='v4.4.1')
                    result = subprocess.run(['/bin/bash', '-c', script], text=True, capture_output=True,
                                            env=dict(environment, STAGED_TEST_COMMIT=commit))
                    self.assertEqual(result.returncode == 0, accepted, result.stderr)

    def test_agave_441_interface_500_rust_1981_build_pairing(self):
        guard = task_named('build_richat_staged.yml', 'Validate source toolchain')
        self.assertTrue(assertions_pass(
            guard, richat_version_resolved='richat-v11.0.0-agave4.4.1',
            src_facts={'toolchain': '1.98.1', 'geyser_interface': '5.0.0'}))

    def test_reviewed_pairings_reject_wrong_rust_interface_and_ambiguous_labels(self):
        guard = task_named('build_richat_staged.yml', 'Validate source toolchain')
        for label, interface, rust, accepted in (
            ('richat-v11-agave4.3', '4.3.0', '1.97.1', True),
            ('richat-v11-agave4.3.2', '4.3.2', '1.97.1', True),
            ('richat-v11-agave4.4.1', '5.0.0', '1.98.1', True),
            ('richat-v11-agave4.4.1', '5.0.0', '1.97.1', False),
            ('richat-v11-agave4.4.1', '4.4.1', '1.98.1', False),
            ('richat-v11-agave4.4.2', '5.0.0', '1.98.1', False),
            ('richat-v11-agave4.4.0', '4.4.0', '1.98.1', False),
            ('richat-v11-agave4.4.2', '5.0.0', '1.98.1', False),
            ('richat-v11-agave4.3.2', '5.0.0', '1.98.1', False),
            ('richat-v11-agave5.0.0', '5.0.0', '1.98.1', False),
            ('candidate', '5.0.0', '1.98.1', False),
            ('candidate', '5.1.0', '1.98.1', False),
            ('candidate', '4.3.2', '1.97.1', True),
            ('candidate', '4.3.1', '1.97.1', False),
        ):
            with self.subTest(label=label, interface=interface, rust=rust):
                self.assertEqual(assertions_pass(guard, richat_version_resolved=label,
                    src_facts={'toolchain': rust, 'geyser_interface': interface}), accepted)

    def test_legacy_clone_refuses_44_before_clone(self):
        for filename in ('install_richat.yml', 'geyser_richat_build.yml'):
            with self.subTest(filename=filename):
                guard = task_named(filename, 'Refuse the legacy tag-clone route')
                self.assertLess(tasks(filename).index(guard), next(
                    index for index, task in enumerate(tasks(filename)) if 'git' in task))
                self.assertFalse(assertions_pass(
                    guard, richat_version_resolved='richat-v11.0.0-agave4.4.1'))

    def test_legacy_generic_label_cannot_bypass_explicit_agave_target(self):
        for filename in ('install_richat.yml', 'geyser_richat_build.yml'):
            guard = task_named(filename, 'Refuse the legacy tag-clone route')
            for variables in ({'solana_version': '4.4.1'}, {'agave_version': 'v4.4.1'},
                              {'version_agave': '4.4.1'}, {'mainnet_rpcs': {'version_agave': '4.4.1'}}):
                with self.subTest(filename=filename, variables=variables):
                    self.assertFalse(assertions_pass(guard, richat_version_resolved='richat-v11.0.0', **variables))

    def test_quic_minimum_and_default_dirty_guard_remain_strict(self):
        quic = task_named('build_richat_staged.yml', 'Validate QUIC dependency safety')
        for version, accepted in (('0.11.18', True), ('0.11.19', True), ('0.11.17', False),
                                  ('0.11.18-rc.1', False), ('', False)):
            with self.subTest(version=version):
                self.assertEqual(assertions_pass(quic, item=version), accepted)
        dirty = task_named('build_richat_staged.yml', 'Refuse to build an uncommitted tree')
        self.assertTrue(assertions_pass(dirty, src_facts={'dirty': 'no'}, allow_dirty='no'))
        self.assertFalse(assertions_pass(dirty, src_facts={'dirty': 'yes'}, allow_dirty='no'))


class SwitchPreflightTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory(prefix='slv-staged-441-')
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name).resolve()
        self.release = self.root / 'release'
        self.release.mkdir()
        self.tools = self.root / 'tools'
        self.tools.mkdir()
        (self.tools / 'sort').symlink_to('/opt/homebrew/bin/gsort' if Path('/opt/homebrew/bin/gsort').exists() else '/usr/bin/sort')
        self.environment = dict(os.environ, PATH=str(self.tools) + os.pathsep + os.environ['PATH'])

    def manifest(self, artifacts):
        (self.release / 'SHA256SUMS').write_text(''.join(
            hashlib.sha256((self.release / artifact).read_bytes()).hexdigest() + '  ' + artifact + '\n'
            for artifact in artifacts))
        # This shell-only fixture models the build-time receipt. test_staged_450
        # exercises the separate controller file and complete preview ordering.
        self.receipt = {'stdout': hashlib.sha256((self.release / 'SHA256SUMS').read_bytes()).hexdigest()}

    def richat_fixture(self, label='richat-v11-agave4.4.1', interface='5.0.0', rust='1.98.1', extra=None):
        (self.release / 'librichat_plugin_agave.so').write_bytes(b'offline plugin fixture; never loaded')
        (self.release / 'richat').write_bytes(b'offline daemon fixture; never executed')
        metadata = {
            'label': label, 'agave_version': 'v4.4.1',
            'agave-geyser-plugin-intf': interface, 'rustc': 'rustc ' + rust,
            'dirty': 'no', 'audit-vulnerabilities': '0', 'quinn-proto': '0.11.18',
        }
        metadata.update(extra or {})
        (self.release / 'BUILD_INFO').write_text(''.join(
            key + ': ' + value + '\n' for key, value in metadata.items() if value is not None))
        self.manifest(['librichat_plugin_agave.so', 'richat', 'BUILD_INFO'])

    def richat_preflight(self, label='richat-v11-agave4.4.1'):
        task = task_named('switch_richat_staged.yml', 'Verify staged Richat build completion')
        script = template(task['shell'], richat_release_dir=str(self.release),
            paired_preview_receipt=self.receipt,
            richat_version_resolved=label, richat_lib_name='librichat_plugin_agave.so', richat_daemon_name='richat')
        return subprocess.run(['/bin/bash', '-c', script], env=self.environment, text=True, capture_output=True)

    def test_450_pair_preflight_with_corrupt_metadata(self):
        label = 'richat-v11.0.0-agave4.5.0-clean-aaaaaaaaaaaa'
        extra = {'git_commit':'a'*40,'agave_version':'v4.5.0','diagnostics':'removed',
                 'quinn-proto':'0.11.19', 'quinn-udp':'0.5.16','solana-transaction':'6.0.0',
                 'solana-message':'6.0.0','yellowstone-grpc-proto':'14.0.1',
                 'lock_sha256':POLICY["staged_450_richat_lock"],'fuzz_lock_sha256':POLICY["staged_450_fuzz_lock"]}
        for key in [None,*extra]:
            values = extra.copy()
            if key: values[key]='mismatch'
            self.richat_fixture(label,'6.0.0','1.99.1',values)
            r=self.richat_preflight(label)
            self.assertEqual(r.returncode==0,key is None,(key,r.stderr))
        good = {'rustc':'rustc 1.99.1', 'geyser_interface':'6.0.0',
                'git_commit':POLICY['staged_agave_commits']['4.5.0'],
                'lock_sha256':POLICY['staged_agave_lock_checksums']['4.5.0']}
        for key in [None,*good]:
            values = good.copy()
            if key: values[key]='mismatch'
            self.agave_fixture('4.5.0',values)
            r=self.agave_preflight('4.5.0')
            self.assertEqual(r.returncode==0,key is None,(key,r.stderr))

    def test_richat_441_switch_accepts_explicit_pair(self):
        self.richat_fixture()
        result = self.richat_preflight()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_agave_only_review_does_not_authorize_relabelled_richat(self):
        label = 'richat-v11-agave4.4.2'
        self.richat_fixture(label=label, extra={'agave_version': 'v4.4.2'})
        self.assertNotEqual(self.richat_preflight(label).returncode, 0)

    def test_richat_generic_interface5_cannot_bypass_review(self):
        self.richat_fixture(label='candidate')
        self.assertNotEqual(self.richat_preflight('candidate').returncode, 0)

    def test_richat_441_requires_pairing_audit_rust_and_clean_metadata(self):
        for metadata in (
            {'agave_version': None}, {'agave_version': 'v5.0.0'},
            {'audit-vulnerabilities': None}, {'audit-vulnerabilities': '1'},
            {'dirty': 'yes'}, {'dirty': None}, {'rustc': 'rustc 1.97.1'},
            {'quinn-proto': None}, {'quinn-proto': '0.11.17'},
            {'quinn-proto': '0.11.18,0.11.17'}, {'quinn-proto': '0.11.18-rc.1'},
            {'label': 'wrong-release'},
        ):
            with self.subTest(metadata=metadata):
                self.richat_fixture(extra=metadata)
                self.assertNotEqual(self.richat_preflight().returncode, 0)

    def test_richat_switch_requires_complete_checksums_and_paired_daemon(self):
        for fault in ('incomplete', 'corrupt', 'missing-info', 'missing-manifest', 'missing-daemon', 'uncovered-daemon'):
            with self.subTest(fault=fault):
                self.richat_fixture()
                if fault == 'incomplete':
                    (self.release / '.build-incomplete').touch()
                elif fault == 'corrupt':
                    (self.release / 'richat').write_bytes(b'corrupted')
                elif fault == 'missing-info':
                    (self.release / 'BUILD_INFO').unlink()
                elif fault == 'missing-manifest':
                    (self.release / 'SHA256SUMS').unlink()
                elif fault == 'missing-daemon':
                    (self.release / 'richat').unlink()
                    self.manifest(['librichat_plugin_agave.so', 'BUILD_INFO'])
                else:
                    self.manifest(['librichat_plugin_agave.so', 'BUILD_INFO'])
                self.assertNotEqual(self.richat_preflight().returncode, 0)
                (self.release / '.build-incomplete').unlink(missing_ok=True)

    def test_historical_430_and_432_rollback_metadata_still_pass(self):
        for label, interface, extra in (
            ('richat-v11-agave4.3', '4.3.0', {'audit-vulnerabilities': None, 'quinn-proto': None, 'agave_version': None, 'dirty': None}),
            ('richat-v11-agave4.3.2', '4.3.2', {'agave_version': None, 'dirty': None}),
        ):
            with self.subTest(label=label):
                self.richat_fixture(label, interface, '1.97.1', extra)
                result = self.richat_preflight(label)
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def agave_fixture(self, version='4.4.1', extra=None):
        binary = self.release / 'src/bin'
        binary.mkdir(parents=True, exist_ok=True)
        (binary / 'agave-validator').write_bytes(b'offline validator fixture; never executed')
        metadata = {
            'agave_version': 'v' + version, 'rustc': 'rustc 1.98.1',
            'git_commit': '5bb304027fe1a166b02cb26dc8c161593f416fca',
            'geyser_interface': '5.0.0',
        }
        metadata.update(extra or {})
        (self.release / 'BUILD_INFO').write_text(''.join(
            key + ': ' + value + '\n' for key, value in metadata.items() if value is not None))
        self.manifest(['src/bin/agave-validator', 'BUILD_INFO'])

    def agave_preflight(self, version='4.4.1'):
        staging = self.root / 'staging'
        staging.mkdir(exist_ok=True)
        target = staging / ('v' + version)
        if not target.exists():
            target.symlink_to(self.release, target_is_directory=True)
        task = task_named('switch_agave_staged.yml', 'Verify staged Agave build completion')
        script = template(task['shell'], staging_root=str(staging), agave_version_resolved='v' + version,
            paired_preview_receipt=self.receipt,
            bin_src=str(target / 'src/bin'), do_link_libs=False)
        return subprocess.run(['/bin/bash', '-c', script], env=self.environment, text=True, capture_output=True)

    def test_agave_441_requires_reviewed_provenance(self):
        self.agave_fixture()
        result = self.agave_preflight()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        for extra in ({'git_commit': 'a' * 40}, {'git_commit': None},
                      {'geyser_interface': '4.4.1'}, {'geyser_interface': None},
                      {'rustc': 'rustc 1.97.1'}, {'agave_version': 'v4.3.2'}):
            with self.subTest(extra=extra):
                self.agave_fixture(extra=extra)
                self.assertNotEqual(self.agave_preflight().returncode, 0)

    def test_agave_442_switch_checks_upstream_commit_compiler_interface_and_lock(self):
        good = {'git_commit': '1def29ed73e3b6ab84dae0a0df02658b412ae67a',
                'lock_sha256': 'b1a9d09e8c34be62f0ed88b6b54872138bdcbb2b3820d5100198caf0f0822951'}
        self.agave_fixture('4.4.2', good)
        result = self.agave_preflight('4.4.2')
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        for change in ({'git_commit': '5bb304027fe1a166b02cb26dc8c161593f416fca'},
                       {'lock_sha256': None}, {'lock_sha256': '0' * 64},
                       {'geyser_interface': '4.4.2'}, {'rustc': 'rustc 1.97.1'},
                       {'agave_version': 'v4.4.1'}):
            with self.subTest(change=change):
                self.agave_fixture('4.4.2', {**good, **change})
                self.assertNotEqual(self.agave_preflight('4.4.2').returncode, 0)

    def test_agave_only_switch_backup_restores_the_441_bin_directory(self):
        active = self.root / 'active' / 'bin'
        old = self.root / 'v4.4.1' / 'bin'
        candidate = self.root / 'v4.4.2' / 'bin'
        backup = self.root / 'backup'
        for directory in (active, old, candidate, backup):
            directory.mkdir(parents=True)
        for name in ('agave-validator', 'solana'):
            (old / name).touch()
            (candidate / name).touch()
            (active / name).symlink_to(old / name)
        (active / 'previous-only').write_text('preserve')
        (candidate / 'solana-new-cli').touch()
        for prefix in ('Backup current active_release/bin', 'Symlink staged binaries into active_release/bin'):
            task = task_named('switch_agave_staged.yml', prefix)
            script = template(task['shell'], active_bin=str(active), bin_src=str(candidate), backup_dir=str(backup))
            subprocess.run(['/bin/bash', '-ec', script], check=True, capture_output=True)
        self.assertEqual((active / 'agave-validator').resolve(), candidate / 'agave-validator')
        self.assertTrue((active / 'solana-new-cli').exists())
        restore = active.with_name('bin.restore')
        subprocess.run(['cp', '-a', str(backup / 'bin'), str(restore)], check=True)
        self.assertEqual((restore / 'agave-validator').resolve(), old / 'agave-validator')
        active.rename(active.with_name('bin.candidate'))
        restore.rename(active)
        for name in ('agave-validator', 'solana'):
            self.assertEqual((active / name).resolve(), old / name)
        self.assertEqual((active / 'previous-only').read_text(), 'preserve')
        self.assertFalse((active / 'solana-new-cli').exists())

    def test_agave_44_cannot_skip_completion_and_cli_checksum_coverage(self):
        for fault in ('incomplete', 'missing-manifest', 'missing-info', 'corrupt', 'extra-cli', 'symlink-cli'):
            with self.subTest(fault=fault):
                self.agave_fixture()
                if fault == 'incomplete':
                    (self.release / '.build-incomplete').touch()
                elif fault == 'missing-manifest':
                    (self.release / 'SHA256SUMS').unlink()
                elif fault == 'missing-info':
                    (self.release / 'BUILD_INFO').unlink()
                elif fault == 'corrupt':
                    (self.release / 'src/bin/agave-validator').write_bytes(b'corrupt')
                elif fault == 'extra-cli':
                    (self.release / 'src/bin/solana').write_bytes(b'uncovered CLI')
                else:
                    (self.release / 'src/bin/solana').symlink_to('agave-validator')
                self.assertNotEqual(self.agave_preflight().returncode, 0)
                (self.release / '.build-incomplete').unlink(missing_ok=True)
                (self.release / 'src/bin/solana').unlink(missing_ok=True)

    def test_agave_historical_rollback_needs_no_new_interface_field(self):
        for version in ('4.3.0', '4.3.2'):
            with self.subTest(version=version):
                self.agave_fixture(version, {'rustc': 'rustc 1.97.1', 'geyser_interface': None, 'git_commit': None})
                result = self.agave_preflight(version)
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)


class RichatRollbackTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory(prefix='slv-441-rollback-')
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name).resolve()
        self.tools = self.root / 'tools'
        self.tools.mkdir()
        for name in ('cp', 'mv', 'readlink'):
            executable = shutil.which('g' + name) or shutil.which(name)
            (self.tools / name).symlink_to(executable)
        install = self.tools / 'install'
        install.write_text('#!/bin/bash\narguments=()\nwhile [ "$#" -gt 0 ]; do\n'
            'case "$1" in -o|-g) shift 2;; *) arguments+=("$1"); shift;; esac\ndone\n'
            'exec ' + (shutil.which('ginstall') or shutil.which('install')) + ' "${arguments[@]}"\n')
        install.chmod(0o755)
        self.forbidden = self.root / 'forbidden-operation'
        for name in ('ssh', 'systemctl', 'cargo', 'rustup'):
            stub = self.tools / name
            stub.write_text('#!/bin/sh\ntouch "' + str(self.forbidden) + '"\nexit 99\n')
            stub.chmod(0o755)
        self.environment = dict(os.environ, PATH=str(self.tools) + os.pathsep + os.environ['PATH'],
            ANSIBLE_CONFIG=str(self.root / 'ansible.cfg'), ANSIBLE_NOCOWS='1')
        (self.root / 'ansible.cfg').write_text('[defaults]\nretry_files_enabled = False\n')

    def run_switch(self, fault=None, original='links', do_daemon=True, pair_hook=False):
        install_root = self.root / 'installation'
        live = self.root / 'live'
        release = self.root / 'release'
        for directory in (install_root, live, release):
            directory.mkdir()
        plugin = live / 'plugin.so'
        current = live / 'current'
        daemon = live / 'richat'
        if original == 'links':
            plugin.symlink_to('../old/plugin.so')
            current.symlink_to(self.root / 'old-release', target_is_directory=True)
        elif original == 'file':
            plugin.write_bytes(b'old ordinary plugin')
        daemon.write_bytes(b'old daemon')
        staged_plugin = release / 'librichat_plugin_agave.so'
        staged_plugin.write_bytes(b'new plugin')
        (release / 'richat').write_bytes(b'new daemon')
        transaction = copy.deepcopy(task_named('switch_richat_staged.yml', 'Apply Richat switch'))
        guard_tasks = []
        if pair_hook:
            hook = self.root / '42-slv-richat-pair.conf'
            hook.symlink_to(self.root / 'unavailable-pinned-hook.conf')
            guard_tasks = [copy.deepcopy(task_named('switch_richat_staged.yml', name)) for name in (
                'Inspect Richat pair startup hook', 'Reject standalone daemon replacement',
            )]
            guard_tasks[0]['stat']['path'] = str(hook)
            play_tasks = tasks('switch_richat_staged.yml')
            names = [task.get('name', '') for task in play_tasks]
            self.assertLess(names.index(guard_tasks[0]['name']), names.index(guard_tasks[1]['name']))
            self.assertLess(names.index(guard_tasks[1]['name']), names.index(transaction['name']))
        if fault:
            position = next(index for index, task in enumerate(transaction['block'])
                            if task['name'].startswith(fault))
            transaction['block'].insert(position, {'name': 'Inject offline failure', 'fail': {'msg': 'offline fault'}})

        def localize(task):
            task.pop('become_user', None)
            for section in ('block', 'rescue', 'always'):
                for child in task.get(section, []):
                    localize(child)

        localize(transaction)
        variables = {
            'ansible_python_interpreter': sys.executable, 'richat_install_root': str(install_root),
            'live_so_link': str(plugin), 'live_current_link': str(current), 'live_daemon': str(daemon),
            'richat_release_dir': str(release), 'target_so': str(staged_plugin), 'richat_daemon_name': 'richat',
            'do_daemon': do_daemon,
            'target_daemon_stat': {'stat': {'checksum': hashlib.sha256(b'new daemon').hexdigest()}},
        }
        playbook = self.root / 'offline.yml'
        playbook.write_text(yaml.safe_dump([{
            'name': 'Offline Richat transaction fixture', 'hosts': 'localhost', 'connection': 'local',
            'gather_facts': False, 'become': False, 'vars': variables,
            'environment': {'PATH': self.environment['PATH']}, 'tasks': [*guard_tasks, transaction],
        }], sort_keys=False))
        result = subprocess.run([shutil.which('ansible-playbook'), '-i', 'localhost,', '-c', 'local', str(playbook)],
            env=self.environment, text=True, capture_output=True, timeout=60)
        self.assertFalse(self.forbidden.exists(), result.stdout + result.stderr)
        backups = list(install_root.glob('switch-backup-*'))
        if pair_hook and do_daemon:
            self.assertEqual(backups, [], result.stdout + result.stderr)
            return result, plugin, current, daemon, None
        self.assertEqual(len(backups), 1, result.stdout + result.stderr)
        return result, plugin, current, daemon, backups[0]

    def assert_restored(self, plugin, current, daemon, original='links'):
        if original == 'links':
            self.assertEqual(os.readlink(plugin), '../old/plugin.so')
            self.assertEqual(os.readlink(current), str(self.root / 'old-release'))
        elif original == 'file':
            self.assertFalse(plugin.is_symlink())
            self.assertEqual(plugin.read_bytes(), b'old ordinary plugin')
            self.assertFalse(current.exists() or current.is_symlink())
        else:
            self.assertFalse(plugin.exists() or plugin.is_symlink())
            self.assertFalse(current.exists() or current.is_symlink())
        self.assertEqual(daemon.read_bytes(), b'old daemon')

    def test_failed_activation_restores_plugin_current_and_daemon(self):
        result, plugin, current, daemon, backup = self.run_switch(fault='Verify new live target')
        self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assert_restored(plugin, current, daemon)
        self.assertTrue((backup / 'ROLLBACK_COMPLETE').exists())

    def test_pair_startup_hook_blocks_generic_switch_before_any_mutation(self):
        result, plugin, current, daemon, _ = self.run_switch(pair_hook=True)
        self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn('cutover-richat-pair.py', result.stdout)
        self.assert_restored(plugin, current, daemon)

    def test_pair_startup_hook_allows_plugin_only_switch(self):
        result, plugin, current, daemon, _ = self.run_switch(do_daemon=False, pair_hook=True)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(plugin.resolve(), self.root / 'release/librichat_plugin_agave.so')
        self.assertEqual(current.resolve(), self.root / 'release')
        self.assertEqual(daemon.read_bytes(), b'old daemon')

    def test_partial_link_switch_restores_original_files(self):
        result, plugin, current, daemon, backup = self.run_switch(fault="Repoint 'current'", original='file')
        self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assert_restored(plugin, current, daemon, 'file')
        self.assertTrue((backup / 'ROLLBACK_COMPLETE').exists())

    def test_prepared_daemon_failure_does_not_change_live_paths(self):
        result, plugin, current, daemon, backup = self.run_switch(fault='Prepare daemon beside')
        self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assert_restored(plugin, current, daemon)
        self.assertFalse((backup / 'SWITCH_STARTED').exists())

    def test_rename_failure_restores_both_links(self):
        result, plugin, current, daemon, backup = self.run_switch(fault='Activate prepared daemon')
        self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assert_restored(plugin, current, daemon)
        self.assertTrue((backup / 'ROLLBACK_COMPLETE').exists())

    def test_unchanged_daemon_is_not_owned_by_rollback(self):
        result, plugin, current, daemon, backup = self.run_switch(do_daemon=False)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertFalse((backup / 'daemon.original').exists())
        daemon.write_bytes(b'new independent daemon')
        rollback = subprocess.run(['/bin/bash', str(backup / 'rollback.sh')],
            env=self.environment, text=True, capture_output=True)
        self.assertEqual(rollback.returncode, 0, rollback.stdout + rollback.stderr)
        self.assertEqual(os.readlink(plugin), '../old/plugin.so')
        self.assertEqual(os.readlink(current), str(self.root / 'old-release'))
        self.assertEqual(daemon.read_bytes(), b'new independent daemon')

    def test_manual_rollback_is_repeatable_and_preserves_absent_links(self):
        result, plugin, current, daemon, backup = self.run_switch(original='absent')
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertTrue((backup / 'SWITCH_COMPLETE').exists())
        self.assertEqual(daemon.read_bytes(), b'new daemon')
        for attempt in range(2):
            with self.subTest(attempt=attempt):
                rollback = subprocess.run(['/bin/bash', str(backup / 'rollback.sh')],
                    env=self.environment, text=True, capture_output=True)
                self.assertEqual(rollback.returncode, 0, rollback.stdout + rollback.stderr)
                self.assert_restored(plugin, current, daemon, 'absent')

    def test_corrupt_backup_refuses_rollback_before_any_restoration(self):
        result, plugin, current, daemon, backup = self.run_switch()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        (backup / 'daemon.original').write_bytes(b'corrupt backup')
        rollback = subprocess.run(['/bin/bash', str(backup / 'rollback.sh')],
            env=self.environment, text=True, capture_output=True)
        self.assertNotEqual(rollback.returncode, 0)
        self.assertEqual(os.readlink(plugin), str(self.root / 'release/librichat_plugin_agave.so'))
        self.assertEqual(os.readlink(current), str(self.root / 'release'))
        self.assertEqual(daemon.read_bytes(), b'new daemon')

    def test_corrupt_link_snapshot_refuses_rollback_before_any_restoration(self):
        result, plugin, current, daemon, backup = self.run_switch()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        (backup / 'plugin.original').unlink()
        (backup / 'plugin.original').symlink_to('../untrusted/plugin.so')
        rollback = subprocess.run(['/bin/bash', str(backup / 'rollback.sh')],
            env=self.environment, text=True, capture_output=True)
        self.assertNotEqual(rollback.returncode, 0)
        self.assertEqual(os.readlink(plugin), str(self.root / 'release/librichat_plugin_agave.so'))
        self.assertEqual(os.readlink(current), str(self.root / 'release'))
        self.assertEqual(daemon.read_bytes(), b'new daemon')


if __name__ == '__main__':
    unittest.main()
