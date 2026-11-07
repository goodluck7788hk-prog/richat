import argparse
from collections import deque
import json
from itertools import islice
import os
from pathlib import Path
import re
import resource
import signal
import subprocess
import sys
import tempfile
import time


WINDOW_NS = 120_000_000_000
MAX_SAMPLES = 121
MAX_CAPTURE_BYTES = 8 * 1024 * 1024
MAX_COMMAND_BYTES = 256 * 1024
MAX_THREADS = 64


class History:
    def __init__(self):
        self.samples = deque(maxlen=MAX_SAMPLES)

    def append(self, sample):
        self.samples.append(sample)
        self.items(sample['monotonic_ns'])

    def items(self, now):
        cutoff = now - WINDOW_NS
        while self.samples and self.samples[0]['monotonic_ns'] < cutoff:
            self.samples.popleft()
        return list(self.samples)


def run_command(arguments, timeout=0.5):
    def limit_output():
        resource.setrlimit(resource.RLIMIT_FSIZE, (MAX_COMMAND_BYTES, MAX_COMMAND_BYTES))

    with tempfile.TemporaryFile() as output:
        try:
            process = subprocess.Popen(arguments, stdout=output, stderr=subprocess.DEVNULL,
                                       start_new_session=True, preexec_fn=limit_output)
        except OSError as error:
            return {'exit': None, 'error': type(error).__name__, 'stdout': '', 'timed_out': False}
        timed_out = False
        try:
            process.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            timed_out = True
        finally:
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            process.wait()
        output.seek(0)
        data = output.read(MAX_COMMAND_BYTES)
        return {'exit': process.returncode, 'timed_out': timed_out,
                'truncated': len(data) == MAX_COMMAND_BYTES,
                'stdout': data.decode('utf-8', errors='replace')}


def read_text(path, limit=16384):
    try:
        with path.open() as stream:
            return stream.read(limit)
    except (OSError, ValueError):
        return None


def numeric_file(path):
    text = read_text(path)
    if text is None:
        return None
    result = {}
    for line in text.splitlines():
        fields = line.split()
        if len(fields) == 2 and re.fullmatch(r'[a-z_]+', fields[0]) and fields[1].isdigit():
            result[fields[0]] = int(fields[1])
    return result


def parse_stat(text):
    if text is None or ')' not in text:
        return None
    fields = text[text.rfind(')') + 2:].split()
    try:
        return {'state': fields[0], 'cpu_ticks': int(fields[11]) + int(fields[12]),
                'start_ticks': int(fields[19]), 'cpu': int(fields[36])}
    except (IndexError, ValueError):
        return None


def process_snapshot(proc, pid, plugin_only=False):
    path = proc / str(pid)
    stat = parse_stat(read_text(path / 'stat'))
    result = {'pid': pid, 'start_ticks': None, 'threads': [], 'threads_omitted': 0}
    if stat is None:
        return result
    result.update(stat)
    try:
        tasks = list(islice((path / 'task').iterdir(), 4097))
    except (OSError, ValueError):
        tasks = []
    for task in sorted(tasks[:4096], key=lambda item: int(item.name)):
        name = read_text(task / 'comm', 32)
        if name is None or (plugin_only and not name.startswith('richat')):
            continue
        if len(result['threads']) == MAX_THREADS:
            result['threads_omitted'] += 1
            continue
        thread = parse_stat(read_text(task / 'stat'))
        if thread is None:
            continue
        thread.update({'tid': int(task.name), 'name': re.sub(r'[^a-zA-Z0-9_-]', '', name)[:16]})
        schedstat = read_text(task / 'schedstat', 128)
        thread['schedstat'] = [int(value) for value in schedstat.split()[:3]] if schedstat and re.fullmatch(r'[\d\s]+', schedstat) else None
        wchan = read_text(task / 'wchan', 64)
        thread['wchan'] = wchan.strip() if wchan and re.fullmatch(r'[a-zA-Z0-9_\s]+', wchan) else None
        result['threads'].append(thread)
    result['task_scan_truncated'] = len(tasks) > 4096
    after = parse_stat(read_text(path / 'stat'))
    if after is None or after['start_ticks'] != result['start_ticks']:
        return {'pid': pid, 'start_ticks': None, 'threads': [], 'identity_changed_during_sample': True}
    return result


def parse_tcp(text):
    connections = []
    current = None
    for line in text.splitlines():
        header = re.match(r'^(\S+)\s+(\d+)\s+(\d+)\s+(\S+)\s+(\S+)(.*)$', line)
        if header:
            current = None
            if header[1] not in ('ESTAB', 'CLOSE-WAIT', 'FIN-WAIT-1', 'FIN-WAIT-2',
                                 'LAST-ACK', 'SYN-SENT', 'SYN-RECV', 'TIME-WAIT', 'CLOSING'):
                continue
            local, peer = header[4].rsplit(':', 1), header[5].rsplit(':', 1)
            if local[0] not in ('127.0.0.1', '[::1]', '::1') or peer[0] not in ('127.0.0.1', '[::1]', '::1'):
                continue
            if len(connections) >= 8:
                continue
            current = {'state': header[1], 'recv_q': int(header[2]), 'send_q': int(header[3]),
                       'local_port': int(local[1]), 'peer_port': int(peer[1])}
            connections.append(current)
        if current is None:
            continue
        for name in ('bytes_sent', 'bytes_acked', 'bytes_received', 'bytes_retrans', 'segs_in', 'segs_out'):
            match = re.search(r'\b' + name + r':(\d+)', line)
            if match:
                current[name] = int(match[1])
        for source, name in [('ino', 'inode'), ('rb', 'receive_buffer'), ('d', 'socket_drops')]:
            pattern = r'\bino:(\d+)' if source == 'ino' else r'[,(:]' + source + r'(\d+)(?:[,)]|$)'
            match = re.search(pattern, line)
            if match:
                current[name] = int(match[1])
        retrans = re.search(r'\bretrans:(\d+)/(\d+)', line)
        if retrans:
            current['retrans_pending'], current['retrans_total'] = map(int, retrans.groups())
    return connections


def services_snapshot():
    command = run_command(['systemctl', 'show', 'solv.service', 'richat.service',
                           '-p', 'Id', '-p', 'MainPID', '-p', 'NRestarts'])
    if command['exit'] != 0 or command.get('truncated'):
        return None
    services = {}
    for block in command['stdout'].strip().split('\n\n'):
        fields = dict(line.split('=', 1) for line in block.splitlines() if '=' in line)
        if fields.get('Id') in ('solv.service', 'richat.service'):
            services[fields['Id']] = {name: int(fields[name]) if fields.get(name, '').isdigit() else None
                                      for name in ('MainPID', 'NRestarts')}
    return services


def collect(port):
    started = time.monotonic_ns()
    services = services_snapshot()
    result = {'monotonic_ns': started, 'unix_ms': time.time_ns() // 1_000_000,
              'services': services, 'processes': {}, 'cgroups': {}, 'pressure': {}}
    if services:
        for name, info in services.items():
            pid = info['MainPID']
            result['processes'][name] = process_snapshot(Path('/proc'), pid, plugin_only=name == 'solv.service') if pid else None
            cgroup = Path('/sys/fs/cgroup/system.slice') / name
            result['cgroups'][name] = {field: numeric_file(cgroup / field) for field in ('cpu.stat', 'memory.events')}
    for name in ('cpu', 'memory', 'io'):
        text = read_text(Path('/proc/pressure') / name)
        result['pressure'][name] = {key: int(value) for key, value in re.findall(r'(some|full).*?total=(\d+)', text or '')} if text is not None else None
    tcp = run_command(['ss', '-tinemH', f'( sport = :{port} or dport = :{port} )'])
    result['tcp_available'] = tcp['exit'] == 0 and not tcp.get('truncated')
    result['tcp'] = parse_tcp(tcp['stdout']) if result['tcp_available'] else None
    result['collection_ns'] = time.monotonic_ns() - started
    return result


def identity(sample):
    processes = sample['processes']
    return tuple((name, value['pid'], value['start_ticks'])
                 for name, value in sorted(processes.items()) if value and value['start_ticks'] is not None)


def write_capture(directory, payload, limit=MAX_CAPTURE_BYTES):
    if directory.is_symlink():
        raise ValueError('capture directory must not be a symlink')
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    directory.chmod(0o700)
    payload = dict(payload, history=list(payload.get('history', [])), history_trimmed=0)
    while True:
        data = (json.dumps(payload, ensure_ascii=True, separators=(',', ':')) + '\n').encode()
        if len(data) <= limit:
            break
        if not payload['history']:
            raise ValueError('capture metadata exceeds the artifact budget')
        payload['history'].pop(0)
        payload['history_trimmed'] += 1
    descriptor, temporary = tempfile.mkstemp(prefix='.capture-', dir=directory)
    try:
        with os.fdopen(descriptor, 'wb') as stream:
            stream.write(data)
        suffix = Path(temporary).name.removeprefix('.capture-')
        target = directory / f'capture-{time.monotonic_ns():020d}-{suffix}.json'
        os.replace(temporary, target)
    finally:
        if os.path.exists(temporary):
            os.unlink(temporary)
    for old in sorted(path for path in directory.glob('capture-*.json') if path != target)[:-3]:
        old.unlink()
    return target


def main():
    parser = argparse.ArgumentParser(description='Explicit, foreground, read-only Linux evidence capture; no service management.')
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--duration', type=int, default=300)
    parser.add_argument('--port', type=int, default=31004)
    options = parser.parse_args()
    if sys.platform != 'linux' or not 1 <= options.duration <= 3600 or not 1 <= options.port <= 65535:
        parser.error('requires Linux, duration 1..3600 and port 1..65535')
    stopping = False
    requested = False

    def stop(signum, frame):
        nonlocal stopping
        stopping = True

    def capture(signum, frame):
        nonlocal requested
        requested = True

    for signum in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
        signal.signal(signum, stop)
    signal.signal(signal.SIGUSR1, capture)
    history = History()
    previous = None
    deadline = time.monotonic() + options.duration
    print(f'collector_pid={os.getpid()} history_seconds=120', flush=True)
    while not stopping and time.monotonic() < deadline:
        tick = time.monotonic()
        sample = collect(options.port)
        current = identity(sample)
        changed = previous is not None and current and current != previous
        history.append(sample)
        if changed or requested:
            path = write_capture(options.output, {'reason': 'process_identity_changed' if changed else 'manual_signal',
                                                 'history_window_seconds': 120, 'history': history.items(time.monotonic_ns())})
            print(str(path), flush=True)
            requested = False
        if current:
            previous = current
        time.sleep(max(0, 1 - (time.monotonic() - tick)))
    path = write_capture(options.output, {'reason': 'collector_stopped', 'history_window_seconds': 120,
                                         'history': history.items(time.monotonic_ns())})
    print(str(path), flush=True)


if __name__ == '__main__':
    main()
