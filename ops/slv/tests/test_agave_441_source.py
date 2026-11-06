from pathlib import Path
import tomllib
import unittest


SOURCE = Path(__file__).resolve().parents[3]


class Agave441SourceTests(unittest.TestCase):
    def test_validator_interface_and_compiler_have_explicit_independent_versions(self):
        manifest = tomllib.loads((SOURCE / 'Cargo.toml').read_text())
        dependencies = manifest['workspace']['dependencies']
        self.assertEqual(dependencies['agave-geyser-plugin-interface'], '=5.0.0')
        self.assertEqual(dependencies['solana-version'], '=4.4.1')
        self.assertEqual(dependencies['yellowstone-grpc-proto'], '=14.0.1')
        toolchain = tomllib.loads((SOURCE / 'rust-toolchain.toml').read_text())
        self.assertEqual(toolchain['toolchain']['channel'], '1.98.1')

    def test_plugin_consumes_borrowed_interface_callbacks_without_removing_footer_gate(self):
        plugin = (SOURCE / 'plugin-agave/src/plugin.rs').read_text()
        self.assertIn('ReplicaTransactionInfoVersions::V0_0_4(transaction)', plugin)
        self.assertIn('ReplicaBlockInfoVersions::V0_0_5(blockinfo)', plugin)
        self.assertIn('ReplicaBlockFooterInfoVersions::V0_0_2(footer)', plugin)
        self.assertIn('if inner.block_footer {', plugin)

    def test_fuzz_interface_matches_runtime_and_locks_keep_security_floor(self):
        fuzz = tomllib.loads((SOURCE / 'plugin-agave/fuzz/Cargo.toml').read_text())
        self.assertEqual(fuzz['dependencies']['agave-geyser-plugin-interface'], '=5.0.0')
        for relative in ['Cargo.lock', 'plugin-agave/fuzz/Cargo.lock']:
            packages = tomllib.loads((SOURCE / relative).read_text())['package']
            protocol_versions = [package['version'] for package in packages if package['name'] == 'quinn-proto']
            self.assertTrue(protocol_versions)
            for version in protocol_versions:
                self.assertNotIn('-', version)
                self.assertGreaterEqual(tuple(map(int, version.split('.'))), (0, 11, 18))


if __name__ == '__main__':
    unittest.main()
