"""Bounded paired HTTP qualification. Run analysis only after this process exits."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import signal
import socket
import statistics
import subprocess
import sys
import time

from support import (Client, QualificationError, Workload, digest, noise, order,
                     physical_cpus, process_stats, quiet_probe, require, system_stats, sample_quality, cleanup_all)

PROFILES = {'http-16': {'rules': 16, 'batch': 500},
            'http-300': {'rules': 300, 'batch': 2000},
            'http-large': {'rules': 16, 'batch': 4000}}


def save(path, value):
    temporary = path.with_suffix('.tmp')
    temporary.write_text(json.dumps(value, indent=2) + '\n')
    temporary.replace(path)


def wait(predicate, child, seconds=120):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        require(child.poll() is None, 'daemon exited before completion')
        try:
            result = predicate()
            if result:
                return result
        except (ConnectionError, TimeoutError):
            pass
        time.sleep(.002)
    raise QualificationError('daemon readiness/output deadline exceeded')


class Daemon:
    def __init__(self, directory, binary, workload, contract):
        directory.mkdir()
        workload.write_rules(directory / 'rules.yml')
        (directory / 'config.yml').write_text('{}\n')
        self.output = directory / 'alerts.ndjson'
        self.offset = self.rows = self.rounds = 0
        self.workload = workload
        self.contract = contract
        with socket.socket() as sock:
            sock.bind(('127.0.0.1', 0))
            port = sock.getsockname()[1]
        self.client = Client(port, contract['transport'])
        self.command = ['taskset', '-c', ','.join(map(str, contract['engine_cpus'])), str(binary),
                        'engine', 'daemon', '--config', str(directory / 'config.yml'),
                        '--rules', str(directory / 'rules.yml'), '--api-addr', f'127.0.0.1:{port}',
                        '--input', 'http', '--input-format', 'json', '--output', f'file://{self.output}',
                        '--include-event', '--batch-size', '500', '--sink-batch-max', '500', '--sink-batch-flush-ms', '10']
        env = {k: v for k, v in os.environ.items() if not k.startswith('RSIGMA')}
        env.update(TOKIO_WORKER_THREADS='2', RAYON_NUM_THREADS='2')
        self.log = (directory / 'daemon.log').open('wb')
        try:
            self.child = subprocess.Popen(self.command, stdout=self.log, stderr=self.log, env=env)
        except BaseException:
            self.log.close()
            raise

    def ready(self):
        start = time.perf_counter()
        wait(lambda: self.client.request('/readyz'), self.child, 120)
        return (time.perf_counter() - start) * 1000

    def drained(self, expected):
        if self.output.exists():
            with self.output.open('rb') as stream:
                stream.seek(self.offset)
                while block := stream.read(1024 * 1024):
                    self.offset += len(block)
                    self.rows += block.count(b'\n')
        return self.rows >= expected

    def sample(self, physical):
        w = self.workload
        expected = (self.rounds + 1) * w.hits
        sys_before = system_stats(physical)
        daemon_before = process_stats(self.child.pid)
        client_before = process_stats(os.getpid())
        connects = self.client.connection.connects
        latency = []
        start = time.perf_counter()
        for body, count in zip(w.bodies, w.counts):
            request_start = time.perf_counter()
            require(self.client.request('/api/v1/events', body) == {'accepted': count}, 'wrong HTTP acceptance count')
            latency.append((time.perf_counter() - request_start) * 1000)
        self.rounds += 1
        expected_events = self.rounds * w.events
        status = wait(lambda: (s if (s := self.client.request('/api/v1/status'))['events_processed'] >= expected_events else None), self.child)
        wait(lambda: self.drained(expected), self.child)
        wall = time.perf_counter() - start
        daemon_after = process_stats(self.child.pid)
        client_after = process_stats(os.getpid())
        sys_after = system_stats(physical)
        require(status['events_processed'] == expected_events and self.rows == expected, 'wrong processed/output count')
        require(daemon_before['start_ticks'] == daemon_after['start_ticks'], 'process identity changed')
        cpu = daemon_after['cpu_seconds'] - daemon_before['cpu_seconds']
        client_cpu = client_after['cpu_seconds'] - client_before['cpu_seconds']
        result = {'cpu_ms': cpu * 1000, 'wall_ms': wall * 1000, 'client_cpu_ms': client_cpu * 1000,
                'events_per_second': w.events / wall, 'events': w.events, 'output_rows': w.hits,
                'acceptance_p95_ms': statistics.quantiles(latency, n=100, method='inclusive')[94],
                'connection_opens': self.client.connection.connects - connects,
                'workload_sha256': w.sha256, 'max_request_bytes': w.max_request_bytes,
                'monotonic_interval_ns': [sys_before['monotonic_ns'], sys_after['monotonic_ns']],
                'system_before': sys_before, 'system_after': sys_after,
                'daemon_before': daemon_before, 'daemon_after': daemon_after,
                'client_before': client_before, 'client_after': client_after}
        result['quality'] = sample_quality(result, self.contract, physical)
        return result

    def finish(self):
        self.client.close()
        self.child.send_signal(signal.SIGINT)
        self.child.wait(timeout=20)
        require(self.child.returncode == 0, 'daemon shutdown failed')
        return self.workload.audit(self.output, self.rounds)

    def close(self):
        def stop():
            if self.child.poll() is None:
                self.child.kill()
                self.child.wait(timeout=20)
        cleanup_all([self.client.close, stop, self.log.close])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--baseline', type=Path, required=True)
    parser.add_argument('--candidate', type=Path, required=True)
    parser.add_argument('--provenance', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--transport', choices=('close', 'keepalive'), default='close')
    parser.add_argument('--profiles', default=','.join(PROFILES))
    parser.add_argument('--engine-cpus', default='0,2')
    parser.add_argument('--client-cpu', type=int, default=4)
    parser.add_argument('--events', type=int, default=500000)
    parser.add_argument('--sessions', type=int, default=2)
    parser.add_argument('--control-blocks', type=int, default=4)
    parser.add_argument('--comparison-blocks', type=int, default=8)
    parser.add_argument('--diagnostic', action='store_true', help='permit busy host; never qualify')
    args = parser.parse_args()
    engine = sorted(int(x) for x in args.engine_cpus.split(','))
    require(len(engine) == 2, 'exactly two worker cores required')
    physical = physical_cpus(engine, args.client_cpu)
    require(1 <= args.sessions <= 4 and 1 <= args.control_blocks <= 16 and 1 <= args.comparison_blocks <= 16,
            'campaign dimensions outside bounds')
    names = args.profiles.split(',')
    require(len(set(names)) == len(names) and set(names) <= PROFILES.keys(), 'invalid profiles')
    require(10000 <= args.events <= 1000000 and args.events % 10 == 0, 'invalid event count')
    binaries = {'baseline': args.baseline.resolve(strict=True), 'candidate': args.candidate.resolve(strict=True)}
    hashes = {k: digest(p) for k, p in binaries.items()}
    provenance = json.loads(args.provenance.read_text())
    require(hashes == {'baseline': provenance['baseline_binary_sha256'], 'candidate': provenance['final_binary_sha256']},
            'binaries disagree with build provenance')
    require(provenance['features'] == ['daemon', 'stix-enrich'], 'different build features')
    root = Path(__file__).resolve().parent
    source_hash = hashlib.sha256(''.join(digest(root / name) for name in ('run.py', 'support.py', 'analyze.py')).encode()).hexdigest()
    args.output.mkdir(parents=True, exist_ok=False)
    output = args.output.resolve()
    c = {'sessions': args.sessions, 'control_blocks': args.control_blocks, 'comparison_blocks': args.comparison_blocks,
         'events': args.events, 'profiles': {name: PROFILES[name] for name in names}, 'transport': args.transport,
         'engine_cpus': engine, 'client_cpu': args.client_cpu, 'warmups': 2, 'minimum_seconds': 1.0}
    manifest = {'schema': 1, 'contract': c, 'binary_sha256': hashes, 'harness_sha256': source_hash,
                'build_provenance_sha256': digest(args.provenance), 'physical_cpus': physical}
    report = dict(manifest, status='running', diagnostic=args.diagnostic, runs=[],
                  physical_cpus=physical, schedstats_enabled=Path('/proc/sys/kernel/sched_schedstats').read_text().strip() == '1',
                  clocks='HTTP send to processed count and file-sink newline count; exact content audited after shutdown; not durable delivery')
    (output / 'build-provenance.json').write_bytes(args.provenance.read_bytes())
    (output / 'harness').mkdir()
    for name in ('run.py', 'support.py', 'analyze.py'):
        (output / 'harness' / name).write_bytes((root / name).read_bytes())
    save(output / 'manifest.json', manifest)
    report['preflight'] = quiet_probe(physical, 3)
    save(output / 'report.json', report)
    if not report['preflight']['acceptable'] and not args.diagnostic:
        report['status'] = 'environment_refused'
        save(output / 'report.json', report)
        print(json.dumps({'status': report['status'], 'preflight': report['preflight']}, indent=2))
        return 2
    workloads = {name: Workload(p['rules'], args.events, p['batch']) for name, p in c['profiles'].items()}
    manifest['workloads'] = {name: w.sha256 for name, w in workloads.items()}
    save(output / 'manifest.json', manifest)
    original_affinity = os.sched_getaffinity(0)
    os.sched_setaffinity(0, {args.client_cpu})
    def cancelled(signum, frame):
        raise KeyboardInterrupt(f'qualification interrupted by signal {signum}')
    previous_term = signal.signal(signal.SIGTERM, cancelled)
    try:
        for session in range(args.sessions):
            for name, w in workloads.items():
                stages = ['control', 'comparison'] if session % 2 == 0 else ['comparison', 'control']
                for stage in stages:
                    children = {}
                    records = {}
                    try:
                        for variant in (['baseline', 'candidate'] if session % 2 == 0 else ['candidate', 'baseline']):
                            source = 'baseline' if stage == 'control' else variant
                            daemon = Daemon(output / f'{session}-{name}-{stage}-{variant}', binaries[source], w, c)
                            children[variant] = daemon
                            record = {'stage': stage, 'profile': name, 'session': session, 'variant': variant,
                                      'binary_sha256': hashes[source], 'status': 'running', 'samples': [], 'warmups': [],
                                      'command': daemon.command, 'startup_ms': daemon.ready()}
                            records[variant] = record
                            report['runs'].append(record)
                        for _ in range(c['warmups']):
                            for variant, daemon in children.items():
                                records[variant]['warmups'].append(daemon.sample(physical))
                        for block in range(c[f'{stage}_blocks']):
                            occurrences = {'baseline': 0, 'candidate': 0}
                            for variant in order(session, block):
                                sample = children[variant].sample(physical)
                                sample.update(block=block, occurrence=occurrences[variant])
                                occurrences[variant] += 1
                                records[variant]['samples'].append(sample)
                                save(output / 'report.json', report)
                            print(json.dumps({'session': session, 'profile': name, 'stage': stage, 'block': block,
                                              'sample_count': sum(len(r['samples']) for r in records.values())}), flush=True)
                        for variant, daemon in children.items():
                            records[variant]['verified_alerts'] = daemon.finish()
                            records[variant]['status'] = 'passed'
                    finally:
                        try:
                            cleanup_all([d.close for d in children.values()], sys.exc_info()[1])
                        finally:
                            save(output / 'report.json', report)
        report['status'] = 'passed'
    except BaseException as exc:
        report['status'] = 'failed'
        report['failure'] = {'type': type(exc).__name__, 'message': str(exc)}
        raise
    finally:
        signal.signal(signal.SIGTERM, previous_term)
        os.sched_setaffinity(0, original_affinity)
        save(output / 'report.json', report)
    print(json.dumps({'status': report['status'], 'diagnostic': args.diagnostic,
                      'note': 'exact output gates passed; run analyzer separately for qualification'}))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
