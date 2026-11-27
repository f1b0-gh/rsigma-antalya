"""Failure-oriented tests for the HTTP qualification evidence boundary."""
import copy
import json
from pathlib import Path
import tempfile
import unittest

from support import QualificationError, Workload, noise, order, sample_quality, cleanup_all
from analyze import validate, decide


class WorkloadTests(unittest.TestCase):
    def test_exact_wire_reused_and_mutations_refused(self):
        w = Workload(16, 100, 50)
        self.assertEqual(sum(body.count(b'\n') for body in w.bodies), 100)
        rows = [dict(rule_id=w.ids[(i // 10) % 16], event=w.event(i)) for i in range(0, 100, 10)]
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'alerts'
            def write(items):
                path.write_text(''.join(json.dumps(x) + '\n' for x in items))
            write(rows * 2)
            self.assertEqual(w.audit(path, 2), 20)
            for bad in [rows[:-1], rows + [rows[0]], [dict(rows[0], rule_id=w.ids[1])] + rows[1:],
                        [dict(rows[0], event=dict(rows[0]['event'], padding='wrong'))] + rows[1:]]:
                write(bad)
                with self.assertRaises(QualificationError):
                    w.audit(path, 1)

    def test_smt_rotation_and_noise(self):
        self.assertEqual(order(0, 0), ['baseline', 'candidate', 'candidate', 'baseline'])
        self.assertEqual(order(0, 1), ['candidate', 'baseline', 'baseline', 'candidate'])
        self.assertEqual(order(1, 0), order(0, 1))
        quiet = noise(2, 6, 2.5, 2.0, 0.5, 0, 0)
        self.assertEqual(quiet['external_busy_fraction'], 0)
        self.assertTrue(quiet['acceptable'])
        self.assertFalse(noise(2, 6, 5, 2, .5, 0, 0)['acceptable'])
        self.assertFalse(noise(2, 6, 3, 2, .5, 0, 0)['acceptable'])
        with self.assertRaises(QualificationError):
            noise(2, 6, 0, 2, .5, 0, 0)
        with self.assertRaises(QualificationError):
            noise(0, 6, 5, 2, .5, 0, 0)


def sample_fixture(contract, cpu=2.0):
    physical = list(range(6))
    cores = {k: dict(busy=0., iowait=0., steal=0., total=0.) for k in physical}
    after = copy.deepcopy(cores)
    for d in after.values(): d['total'] = 2.001
    after[0]['busy'] = after[2]['busy'] = cpu / 2
    after[4]['busy'] = .1
    def process(affinity, seconds):
        return {'cpu_seconds': seconds, 'start_ticks': 1, 'affinity': affinity,
                'threads': {'1': {'affinity': affinity}}}
    sample = dict(cpu_ms=cpu * 1000, wall_ms=2000., client_cpu_ms=100., acceptance_p95_ms=1.,
                  events=500000, output_rows=50000, workload_sha256='d' * 64,
                  monotonic_interval_ns=[1000000000, 3001000000],
                  system_before={'monotonic_ns': 1000000000, 'cores': cores},
                  system_after={'monotonic_ns': 3001000000, 'cores': after},
                  daemon_before=process([0, 2], 0), daemon_after=process([0, 2], cpu),
                  client_before=process([4], 0), client_after=process([4], .1))
    sample['quality'] = sample_quality(sample, contract, physical)
    return sample


def fixture():
    contract = {'sessions': 2, 'control_blocks': 4, 'comparison_blocks': 8,
                'events': 500000, 'profiles': {'http-16': {'rules': 16, 'batch': 500}},
                'transport': 'close', 'engine_cpus': [0, 2], 'client_cpu': 4,
                'warmups': 2, 'minimum_seconds': 1.0}
    expected = {'contract': contract, 'binary_sha256': {'baseline': 'a' * 64, 'candidate': 'b' * 64},
                'harness_sha256': 'c' * 64, 'workloads': {'http-16': 'd' * 64}, 'physical_cpus': list(range(6))}
    report = dict(copy.deepcopy(expected), status='passed', diagnostic=False, preflight={'acceptable': True}, runs=[])
    for stage in ('control', 'comparison'):
        for session in range(2):
            for variant in ('baseline', 'candidate'):
                report['runs'].append({'stage': stage, 'session': session, 'profile': 'http-16', 'variant': variant,
                    'binary_sha256': expected['binary_sha256']['baseline' if stage == 'control' else variant],
                    'status': 'passed', 'verified_alerts': (contract[stage + '_blocks'] * 2 + 2) * 50000,
                    'warmups': [sample_fixture(contract) for _ in range(2)],
                    'samples': [dict(sample_fixture(contract), block=b, occurrence=o)
                                for b in range(contract[stage + '_blocks']) for o in range(2)]})
    return report, expected


class AdmissionTests(unittest.TestCase):
    def test_valid_control_and_comparison(self):
        r, expected = fixture()
        self.assertEqual(validate(r, expected), [])
        self.assertTrue(decide(r)['qualified'])

    def test_diagnostic_noise_and_short_samples_never_qualify(self):
        for mutation in ('diagnostic', 'noise', 'short', 'preflight'):
            r, expected = fixture()
            if mutation == 'diagnostic': r['diagnostic'] = True
            if mutation == 'noise':
                sample = r['runs'][0]['samples'][0]
                sample['system_after']['cores'][1]['busy'] = .5
                sample['quality'] = sample_quality(sample, r['contract'], r['physical_cpus'])
            if mutation == 'short':
                sample = r['runs'][0]['samples'][0]
                sample['wall_ms'] = 300
                sample['quality'] = sample_quality(sample, r['contract'], r['physical_cpus'])
            if mutation == 'preflight': r['preflight']['acceptable'] = False
            self.assertTrue(validate(r, expected), mutation)

    def test_incomplete_substituted_or_duplicate_evidence_is_refused(self):
        for mutation in ('missing', 'duplicate', 'binary', 'events', 'oracle', 'hash', 'nan', 'warmup', 'contract', 'telemetry', 'dishonest_quality', 'accounting'):
            r, expected = fixture()
            if mutation == 'missing': r['runs'].pop()
            if mutation == 'duplicate': r['runs'][0]['samples'][1] = copy.deepcopy(r['runs'][0]['samples'][0])
            if mutation == 'binary': r['runs'][0]['binary_sha256'] = 'f' * 64
            if mutation == 'events': r['runs'][0]['samples'][0]['events'] = 400000
            if mutation == 'oracle': r['runs'][0]['verified_alerts'] -= 1
            if mutation == 'hash': r['runs'][0]['samples'][0]['workload_sha256'] = 'f' * 64
            if mutation == 'warmup': r['runs'][0]['warmups'].pop()
            if mutation == 'contract': r['contract']['transport'] = 'keepalive'
            if mutation == 'telemetry': del r['runs'][0]['samples'][0]['system_before']
            if mutation == 'dishonest_quality': r['runs'][0]['samples'][0]['system_after']['cores'][1]['busy'] = .5
            if mutation == 'accounting': r['runs'][0]['samples'][0]['daemon_after']['cpu_seconds'] = 30
            if mutation == 'nan': r['runs'][0]['samples'][0]['cpu_ms'] = float('nan')
            with self.assertRaises(QualificationError, msg=mutation): validate(r, expected)

    def test_empty_profile_contract_cannot_qualify_vacuously(self):
        report, manifest = fixture()
        report['runs'] = []
        report['contract']['profiles'] = {}
        manifest['contract']['profiles'] = {}
        manifest['workloads'] = {}
        with self.assertRaises(QualificationError): validate(report, manifest)

    def test_real_regression_fails_even_with_quiet_measurements(self):
        r, expected = fixture()
        for run in r['runs']:
            if run['stage'] == 'comparison' and run['variant'] == 'candidate':
                for s in run['samples']:
                    s.update(sample_fixture(r['contract'], cpu=2.2))
        self.assertEqual(validate(r, expected), [])
        self.assertFalse(decide(r)['qualified'])



class TransportTests(unittest.TestCase):
    def test_connection_policy_is_real_not_just_a_label(self):
        from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
        import threading
        from support import Client
        class Handler(BaseHTTPRequestHandler):
            protocol_version = 'HTTP/1.1'
            def do_GET(self):
                self.send_response(200)
                self.send_header('Content-Length', '2')
                self.end_headers()
                self.wfile.write(b'{}')
            def log_message(self, *args):
                pass
        server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            for mode, connects in [('keepalive', 1), ('close', 3)]:
                client = Client(server.server_address[1], mode)
                try:
                    for _ in range(3): self.assertEqual(client.request('/status'), {})
                    self.assertEqual(client.connection.connects, connects)
                finally: client.close()
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=2)
            self.assertFalse(thread.is_alive())

    def test_connection_recovers_after_readiness_connection_refusal(self):
        import socket
        import threading
        from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
        from support import Client
        class Handler(BaseHTTPRequestHandler):
            protocol_version = 'HTTP/1.1'
            def do_GET(self):
                self.send_response(200)
                self.send_header('Content-Length', '2')
                self.end_headers()
                self.wfile.write(b'{}')
            def log_message(self, *args): pass
        with socket.socket() as reservation:
            reservation.bind(('127.0.0.1', 0))
            port = reservation.getsockname()[1]
            client = Client(port, 'keepalive')
            with self.assertRaises(ConnectionError): client.request('/readyz')
        server = ThreadingHTTPServer(('127.0.0.1', port), Handler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            self.assertTrue(client.request('/readyz'))
        finally:
            client.close()
            server.shutdown()
            server.server_close()
            thread.join(timeout=2)

    def test_actual_linux_process_accounting_is_monotonic(self):
        import os
        from support import process_stats, system_stats
        before = process_stats(os.getpid())
        sum(i * i for i in range(10000))
        after = process_stats(os.getpid())
        self.assertEqual(before['start_ticks'], after['start_ticks'])
        self.assertGreaterEqual(after['cpu_seconds'], before['cpu_seconds'])
        self.assertEqual(after['affinity'], sorted(os.sched_getaffinity(0)))
        cores = list(os.sched_getaffinity(0))[:2]
        self.assertEqual(set(system_stats(cores)['cores']), set(cores))

class CleanupAndAffinityTests(unittest.TestCase):
    def test_worker_cannot_escape_observed_cores(self):
        report, _ = fixture()
        sample = report['runs'][0]['samples'][0]
        sample['daemon_after']['threads']['other'] = {'affinity': [8]}
        self.assertFalse(sample_quality(sample, report['contract'], report['physical_cpus'])['acceptable'])

    def test_every_cleanup_runs_and_original_failure_survives(self):
        attempted = []
        original = RuntimeError('original')
        def bad():
            attempted.append('first')
            raise OSError('cleanup')
        def good(): attempted.append('second')
        with self.assertRaises(ExceptionGroup) as caught:
            cleanup_all([bad, good], original)
        self.assertEqual(attempted, ['first', 'second'])
        self.assertIs(caught.exception.exceptions[0], original)
        self.assertIsInstance(caught.exception.exceptions[1], OSError)


if __name__ == '__main__':
    unittest.main()
