import importlib.util
from unittest.mock import patch
from pathlib import Path
import tomllib
import unittest


SOURCE = Path(__file__).resolve().parents[3]


class Agave450SourceTests(unittest.TestCase):
    def test_validator_interface_and_compiler_have_explicit_independent_versions(self):
        manifest = tomllib.loads((SOURCE / 'Cargo.toml').read_text())
        dependencies = manifest['workspace']['dependencies']
        self.assertEqual(dependencies['agave-geyser-plugin-interface'], '=6.0.0')
        self.assertEqual(dependencies['solana-version'], '=4.5.0')
        self.assertEqual(dependencies['yellowstone-grpc-proto'], '=14.0.1')
        toolchain = tomllib.loads((SOURCE / 'rust-toolchain.toml').read_text())
        self.assertEqual(toolchain['toolchain']['channel'], '1.99.1')

    def test_plugin_consumes_borrowed_interface_callbacks_without_removing_footer_gate(self):
        plugin = (SOURCE / 'plugin-agave/src/plugin.rs').read_text()
        self.assertIn('ReplicaTransactionInfoVersions::V0_0_4(transaction)', plugin)
        self.assertIn('ReplicaBlockInfoVersions::V0_0_5(blockinfo)', plugin)
        self.assertIn('ReplicaBlockFooterInfoVersions::V0_0_2(footer)', plugin)
        self.assertIn('if inner.block_footer {', plugin)

    def test_fuzz_interface_matches_runtime_and_locks_keep_security_floor(self):
        fuzz = tomllib.loads((SOURCE / 'plugin-agave/fuzz/Cargo.toml').read_text())
        self.assertEqual(fuzz['dependencies']['agave-geyser-plugin-interface'], '=6.0.0')
        for relative in ['Cargo.lock', 'plugin-agave/fuzz/Cargo.lock']:
            packages = tomllib.loads((SOURCE / relative).read_text())['package']
            protocol_versions = [package['version'] for package in packages if package['name'] == 'quinn-proto']
            self.assertTrue(protocol_versions)
            for version in protocol_versions:
                self.assertNotIn('-', version)
                self.assertGreaterEqual(tuple(map(int, version.split('.'))), (0, 11, 19))


    def test_retired_recorders_are_absent(self):
        for path in ["plugin-agave/src/channel/evidence.rs", "richat/src/evidence.rs",
                     "shared/src/transports/grpc/evidence.rs", "ops/slv/scripts/collect-richat-evidence.py"]:
            self.assertFalse((SOURCE / path).exists())
        for crate in ["richat","shared","plugin-agave"]:
            for path in (SOURCE / crate / "src").rglob("*.rs"):
                self.assertNotRegex(path.read_text(), r"\bmod evidence\b|evidence::|subscribe_instrumented|\b(?:source|stream)_evidence\s*:", str(path))

    def test_build_requires_committed_successor_and_exact_label(self):
        spec = importlib.util.spec_from_file_location("policy450", SOURCE / "ops/slv/scripts/agave450.py")
        policy = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(policy)
        self.assertTrue(policy.source_preflight(SOURCE, debug=True))
        head = 'a'*40
        branch = 'agave-4.5.0'
        def git(args, **kw):
            if args[4] == 'merge-base':
                self.assertEqual(args[5:], ['--is-ancestor', policy.BASE, head])
            return {'rev-parse': head, 'merge-base':'', 'branch':branch, 'status':''}[args[4]]
        with patch.object(policy.subprocess, 'check_output', side_effect=git):
            self.assertEqual(policy.source_preflight(SOURCE,release=policy.label(head),expected_commit=head),head)
            for label, commit in [(policy.label('b'*40),head), (policy.label(head),'b'*40)]:
                with self.assertRaises(ValueError):
                    policy.source_preflight(SOURCE,release=label,expected_commit=commit)
            branch = 'richat-agave-4.5.0'
            with self.assertRaisesRegex(ValueError, 'wrong source branch'):
                policy.source_preflight(SOURCE, release=policy.label(head), expected_commit=head)
            branch = 'agave-4.5.0'
            with patch.object(policy.subprocess, 'check_output',
                              side_effect=[head, policy.subprocess.CalledProcessError(1, 'git merge-base')]):
                with self.assertRaises(policy.subprocess.CalledProcessError):
                    policy.source_preflight(SOURCE, release=policy.label(head), expected_commit=head)
            head = policy.BASE
            with self.assertRaises(ValueError):
                policy.source_preflight(SOURCE,release=policy.label(head),expected_commit=head)

if __name__ == '__main__':
    unittest.main()
