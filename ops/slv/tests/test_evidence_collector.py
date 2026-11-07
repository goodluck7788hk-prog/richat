import importlib.util
import io
import json
import os
from pathlib import Path
import subprocess
import tempfile
import time
import unittest
from unittest import mock


SCRIPT = Path(__file__).resolve().parents[1] / 'scripts/collect-richat-evidence.py'


class EvidenceCollectorTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        if not SCRIPT.is_file():
            raise AssertionError('the independent bounded collector is not implemented')
        spec = importlib.util.spec_from_file_location('evidence_collector', SCRIPT)
        cls.module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(cls.module)

    def test_history_expires_by_monotonic_age_and_has_a_sample_cap(self):
        history = self.module.History()
        for second in range(181):
            history.append({'monotonic_ns': second * 1_000_000_000})
        self.assertEqual(len(history.items(180_000_000_000)), 121)
        self.assertEqual(history.items(180_000_000_000)[0]['monotonic_ns'], 60_000_000_000)
        self.assertEqual(history.items(301_000_000_000), [])

    def test_loopback_tcp_parser_keeps_numeric_metadata_only(self):
        text = ('ESTAB 0 23 127.0.0.1:31004 127.0.0.1:34402 ino:456\n'
                ' skmem:(r0,rb2858572,t0,tb12582912,f0,w0,o0,bl0,d4455) '
                'bytes_sent:1000 bytes_retrans:10 bytes_received:25 retrans:0/4 token=must-not-appear\n'
                'ESTAB 0 0 192.0.2.9:31004 198.51.100.1:4555 ino:789\n'
                ' bytes_sent:999999\n')
        values = self.module.parse_tcp(text)
        self.assertEqual(len(values), 1)
        self.assertEqual(values[0]['inode'], 456)
        self.assertEqual(values[0]['socket_drops'], 4455)
        self.assertEqual(values[0]['bytes_retrans'], 10)
        encoded = json.dumps(values)
        self.assertNotIn('must-not-appear', encoded)
        self.assertNotIn('192.0.2.9', encoded)
        self.assertNotIn('198.51.100.1', encoded)

    def test_process_identity_includes_start_time_and_missing_pid_is_unknown(self):
        with tempfile.TemporaryDirectory() as temporary:
            proc = Path(temporary)
            path = proc / '123'
            path.mkdir()
            fields = ['S'] + ['0'] * 49
            fields[19] = '100'
            (path / 'stat').write_text('123 (richat) ' + ' '.join(fields))
            first = self.module.process_snapshot(proc, 123)
            fields[19] = '200'
            (path / 'stat').write_text('123 (richat) ' + ' '.join(fields))
            second = self.module.process_snapshot(proc, 123)
            self.assertNotEqual(first['start_ticks'], second['start_ticks'])
            self.assertIsNone(self.module.process_snapshot(proc, 999)['start_ticks'])

    def test_hung_owned_command_is_bounded_and_reports_no_arbitrary_output(self):
        started = time.monotonic()
        result = self.module.run_command(['python3', '-c', 'import time; time.sleep(30)'], timeout=0.05)
        self.assertTrue(result['timed_out'])
        self.assertLess(time.monotonic() - started, 2)

    def test_private_artifact_rotates_and_trimming_is_explicit(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary)
            for index in range(6):
                self.module.write_capture(path, {'history': [{'index': index, 'padding': 'x' * 1000}] * 10}, limit=2048)
            files = list(path.glob('capture-*.json'))
            self.assertEqual(len(files), 4)
            for entry in files:
                self.assertLessEqual(entry.stat().st_size, 2048)
                self.assertEqual(entry.stat().st_mode & 0o777, 0o600)
                data = json.loads(entry.read_text())
                self.assertGreater(data['history_trimmed'], 0)
            self.assertEqual(path.stat().st_mode & 0o777, 0o700)

    def test_command_output_is_bounded_before_it_is_read_into_memory(self):
        result = self.module.run_command(['python3', '-c', 'print("x" * 2000000)'], timeout=1)
        self.assertLessEqual(len(result['stdout'].encode()), self.module.MAX_COMMAND_BYTES)
        self.assertTrue(result['truncated'])

    def test_symlink_output_is_refused_without_changing_the_target(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            target = root / 'target'
            target.mkdir(mode=0o755)
            original_mode = target.stat().st_mode & 0o777
            link = root / 'link'
            link.symlink_to(target, target_is_directory=True)
            with self.assertRaises(ValueError):
                self.module.write_capture(link, {'history': []})
            self.assertEqual(target.stat().st_mode & 0o777, original_mode)
            self.assertEqual(list(target.iterdir()), [])

    def test_a_different_socket_state_cannot_corrupt_the_previous_identity(self):
        text = ('ESTAB 0 0 127.0.0.1:31004 127.0.0.1:34402 ino:456\n'
                ' bytes_sent:1000\n'
                'CLOSE-WAIT 7 8 127.0.0.1:31004 127.0.0.1:34403 ino:789\n'
                ' bytes_sent:9999\n')
        values = self.module.parse_tcp(text)
        self.assertEqual(values[0]['inode'], 456)
        self.assertEqual(values[0]['bytes_sent'], 1000)

    def test_task_enumeration_is_limited_before_materializing_and_sorting(self):
        with tempfile.TemporaryDirectory() as temporary:
            proc = Path(temporary)
            process = proc / '123'
            process.mkdir()
            fields = ['S'] + ['0'] * 49
            fields[19] = '100'
            (process / 'stat').write_text('123 (richat) ' + ' '.join(fields))
            consumed = []

            def entries(path):
                for number in range(5000):
                    consumed.append(number)
                    yield path / str(number)

            with mock.patch.object(Path, 'iterdir', entries):
                result = self.module.process_snapshot(proc, 123)
            self.assertTrue(result['task_scan_truncated'])
            self.assertEqual(len(consumed), 4097)

    def test_clock_rollback_does_not_rotate_away_the_new_capture(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            timestamps = [1700000000000000000 + index for index in range(4)] + [1600000000000000000]
            with mock.patch.object(self.module.time, 'time_ns', side_effect=timestamps):
                for index in range(5):
                    latest = self.module.write_capture(directory, {'history': [{'index': index}]})
            self.assertTrue(latest.is_file())
            self.assertEqual(len(list(directory.glob('capture-*.json'))), 4)
            self.assertEqual(json.loads(latest.read_text())['history'][0]['index'], 4)

    def run_foreground_fixture(self, signal_exit):
        with tempfile.TemporaryDirectory() as temporary:
            now = [0.0]
            handlers = {}
            snapshots = []

            def sleep(duration):
                now[0] += duration

            def collect(port):
                sample = {'monotonic_ns': int(now[0] * 1_000_000_000),
                          'processes': {'richat.service': {'pid': 100 + len(snapshots), 'start_ticks': 1}},
                          'tcp': [{'inode': 10 + len(snapshots), 'bytes_received': 100}]}
                snapshots.append(sample)
                if signal_exit:
                    handlers[self.module.signal.SIGUSR1](None, None)
                    handlers[self.module.signal.SIGTERM](None, None)
                return sample

            with mock.patch.object(self.module.sys, 'platform', 'linux'), \
                 mock.patch.object(self.module.sys, 'argv', [str(SCRIPT), '--output', temporary, '--duration', '2']), \
                 mock.patch.object(self.module.time, 'monotonic', side_effect=lambda: now[0]), \
                 mock.patch.object(self.module.time, 'monotonic_ns', side_effect=lambda: int(now[0] * 1_000_000_000)), \
                 mock.patch.object(self.module.time, 'sleep', side_effect=sleep), \
                 mock.patch.object(self.module.signal, 'signal', side_effect=lambda number, handler: handlers.update({number: handler})), \
                 mock.patch.object(self.module, 'collect', side_effect=collect), \
                 mock.patch.object(self.module.sys, 'stdout', io.StringIO()):
                self.module.main()
            return snapshots, [json.loads(path.read_text()) for path in Path(temporary).glob('capture-*.json')]

    def test_foreground_deadline_retains_process_and_connection_generations(self):
        snapshots, captures = self.run_foreground_fixture(False)
        self.assertEqual(len(snapshots), 2)
        changed = next(capture for capture in captures if capture['reason'] == 'process_identity_changed')
        self.assertEqual([sample['tcp'][0]['inode'] for sample in changed['history']], [10, 11])
        self.assertEqual([sample['processes']['richat.service']['pid'] for sample in changed['history']], [100, 101])
        self.assertTrue(any(capture['reason'] == 'collector_stopped' for capture in captures))

    def test_manual_capture_and_termination_save_history_then_exit(self):
        snapshots, captures = self.run_foreground_fixture(True)
        self.assertEqual(len(snapshots), 1)
        self.assertEqual({capture['reason'] for capture in captures}, {'manual_signal', 'collector_stopped'})


if __name__ == '__main__':
    unittest.main()
