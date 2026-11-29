#!/usr/bin/env python3
"""Run local container transport, supervision and retained SQLite checks."""
import argparse
import json
import os
from pathlib import Path
import socket
import ssl
import subprocess
import time
import urllib.error
import urllib.request
import uuid

ROOT = Path(__file__).resolve().parents[2]


def command(args):
    return subprocess.check_output(args, text=True, stderr=subprocess.STDOUT, timeout=90).strip()


def require(actual, expected, boundary):
    if actual != expected:
        raise AssertionError(f'{boundary}: expected {expected!r}, got {actual!r}')


def port():
    with socket.socket() as listener:
        listener.bind(('127.0.0.1', 0))
        return listener.getsockname()[1]


def eventually(read, predicate, description):
    deadline = time.monotonic() + 30
    last = None
    while time.monotonic() < deadline:
        try:
            last = read()
            if predicate(last):
                return last
        except (urllib.error.URLError, ConnectionError, TimeoutError):
            pass
        time.sleep(.1)
    raise AssertionError(f'{description}: deadline, last={last!r}')


def run(image, output, nats_image):
    output.mkdir(parents=True, exist_ok=False)
    output = output.resolve()
    fixture = output / 'fixture'
    fixture.mkdir()
    state = output / 'state'
    state.mkdir()
    for name, source in [('rules.yml', ROOT / 'tests/deployment/rules.yml'),
                         ('daemon.yml', ROOT / 'deploy/daemon/daemon.yml')]:
        (fixture / name).write_bytes(source.read_bytes())
    command(['openssl', 'req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-days', '1',
             '-subj', '/CN=qualification-ca', '-addext', 'basicConstraints=critical,CA:TRUE',
             '-keyout', str(fixture / 'ca-key.pem'), '-out', str(fixture / 'ca.pem')])
    command(['openssl', 'req', '-newkey', 'rsa:2048', '-nodes', '-subj', '/CN=localhost',
             '-keyout', str(fixture / 'key.pem'), '-out', str(fixture / 'leaf.csr')])
    (fixture / 'extensions.cnf').write_text('basicConstraints=critical,CA:FALSE\n'
        'subjectAltName=IP:127.0.0.1\nextendedKeyUsage=serverAuth,clientAuth\n'
        'keyUsage=digitalSignature,keyEncipherment\n')
    command(['openssl', 'x509', '-req', '-in', str(fixture / 'leaf.csr'), '-days', '1',
             '-CA', str(fixture / 'ca.pem'), '-CAkey', str(fixture / 'ca-key.pem'), '-CAcreateserial',
             '-extfile', str(fixture / 'extensions.cnf'), '-out', str(fixture / 'cert.pem')])
    context = ssl.create_default_context(cafile=str(fixture / 'ca.pem'))
    context.load_cert_chain(str(fixture / 'cert.pem'), str(fixture / 'key.pem'))
    untrusted = ssl.create_default_context()
    missing_client = ssl.create_default_context(cafile=str(fixture / 'ca.pem'))
    prefix = 'rsigma-deploy-' + uuid.uuid4().hex[:12]
    owned = []
    report = {'scope': 'local container qualification', 'performance_qualified': False,
              'image': command(['docker', 'image', 'inspect', image, '--format', '{{.Id}}']),
              'checks': {}, 'enqueue_is_durable': False}
    api_port = port()
    base = f'https://127.0.0.1:{api_port}'

    def request(path, value=None, ctx=context):
        payload = None if value is None else json.dumps(value).encode()
        req = urllib.request.Request(base + path, data=payload, headers={'Content-Type': 'application/json'})
        with urllib.request.urlopen(req, context=ctx, timeout=3) as response:
            body = response.read()
            return json.loads(body) if body[:1] in (b'{', b'[') else body.decode()

    def start(name, source, stream, generation='fixture-v1'):
        full = prefix + '-' + name
        owned.append(full)
        command(['docker', 'run', '-d', '--name', full, '--network=host', '--cpus=2',
                 '--memory=512m', '--memory-swap=512m', '--read-only', '--cap-drop=ALL',
                 '--security-opt=no-new-privileges', '--user', f'{os.getuid()}:{os.getgid()}',
                 '--mount', f'type=bind,src={fixture},dst=/fixture,readonly',
                 '--mount', f'type=bind,src={state},dst=/state', image,
                 'engine', 'daemon', '--config', '/fixture/daemon.yml', '--rules', '/fixture/rules.yml',
                 '--input', source, '--api-addr', f'127.0.0.1:{api_port}',
                 '--tls-cert', '/fixture/cert.pem', '--tls-key', '/fixture/key.pem',
                 '--tls-client-ca', '/fixture/ca.pem', '--timestamp-field', 'timestamp',
                 '--state-db', '/state/state.db', '--state-save-interval', '1',
                 '--state-source-namespace', 'local-qualification', '--state-source-stream', stream,
                 '--state-source-generation', generation, '--output', 'file:///state/alerts.ndjson'])
        eventually(lambda: request('/readyz'), lambda value: True, 'daemon ready')
        return full

    def entries():
        return sum(group['entries'] for group in request('/api/v1/correlations/state')['groups'])

    try:
        first = start('http', 'http', 'http')
        report['checks']['supervision'] = {path: request(path) for path in ['/healthz', '/readyz', '/api/v1/status']}
        metrics = request('/metrics')
        if 'rsigma_' not in metrics:
            raise AssertionError('Prometheus metrics absent')
        (output / 'metrics.txt').write_text(metrics)
        for name, ctx in [('untrusted_server', untrusted), ('missing_client_certificate', missing_client)]:
            try:
                request('/readyz', ctx=ctx)
            except urllib.error.HTTPError:
                raise  # A completed HTTP exchange is not a TLS handshake refusal.
            except (urllib.error.URLError, ssl.SSLError, ConnectionError):
                report['checks'][name] = 'refused'
            else:
                raise AssertionError(f'{name} accepted')
        now = int(time.time())
        event = {'source_id': 'http-one', 'kind': 'recovery', 'host': 'fixture', 'timestamp': now}
        report['checks']['http_enqueue'] = request('/api/v1/events', event)
        eventually(entries, lambda n: n == 1, 'HTTP evaluated')
        otlp = {'resourceLogs': [{'scopeLogs': [{'logRecords': [{'body': {'kvlistValue': {'values': [
            {'key': key, 'value': {'stringValue': str(value)}} for key, value in dict(event, source_id='otlp-two').items()
        ]}}}]}]}]}
        report['checks']['otlp_enqueue'] = request('/v1/logs', otlp)
        eventually(entries, lambda n: n == 2, 'OTLP evaluated')
        # Wait for the actual SQLite checkpoint rather than equating enqueue with durability.
        import sqlite3
        def checkpoint():
            with sqlite3.connect(f'file:{state / "state.db"}?mode=ro', uri=True) as db:
                row = db.execute('SELECT snapshot FROM rsigma_correlation_state').fetchone()
                if row is None:
                    return 0
                snapshot = json.loads(row[0])
                return sum(len(value['EventCount']['timestamps'])
                           for groups in snapshot['windows'].values() for _, value in groups)
        eventually(checkpoint, lambda n: n == 2, 'checkpoint includes both occurrences')
        command(['docker', 'kill', '--signal=KILL', first])
        second = start('restart', 'http', 'http')
        require(entries(), 2, 'retained correlation state after hard restart')
        report['checks']['persistent_sqlite_restart_entries'] = 2
        command(['docker', 'stop', '--time=10', second])
        third = start('generation', 'http', 'http', 'fixture-v2')
        require(entries(), 0, 'different source generation refuses old snapshot')
        log = command(['docker', 'logs', third])
        if 'snapshot source differs from the loaded source identity' not in log:
            raise AssertionError('Expected source-specific snapshot refusal diagnostic')
        report['checks']['changed_source_generation'] = 'old state refused'
        command(['docker', 'stop', '--time=10', third])
        nats_port = port()
        nats_name = prefix + '-nats'
        owned.append(nats_name)
        command(['docker', 'run', '-d', '--name', nats_name, '--network=host', '--cpus=1', '--memory=128m',
                 nats_image, '-a', '127.0.0.1', '-p', str(nats_port), '-js'])
        report['nats_image'] = command(['docker', 'image', 'inspect', nats_image, '--format', '{{.Id}}'])
        nats = start('nats-input', f'nats://127.0.0.1:{nats_port}/qualification.events', 'nats')
        # The daemon logs this only after NatsSource::connect has subscribed.
        eventually(lambda: command(['docker', 'logs', nats]),
                   lambda log: 'NATS source started' in log, 'NATS subscription ready')
        # Publish once. A missing outcome is a failure, never an automatic resend.
        with socket.create_connection(('127.0.0.1', nats_port), timeout=5) as connection:
            connection.recv(8192)
            payload = json.dumps(dict(event, source_id='nats-three')).encode()
            connection.sendall(b'CONNECT {}\r\nPUB qualification.events ' + str(len(payload)).encode() + b'\r\n' + payload + b'\r\nPING\r\n')
            connection.recv(8192)
        eventually(entries, lambda n: n == 1, 'NATS evaluated')
        report['checks']['nats_input'] = 'evaluated one occurrence'
        command(['docker', 'stop', '--time=10', nats])
        report['status'] = 'passed'
    except BaseException as error:
        report['status'] = 'failed'
        report['error'] = repr(error)
        raise
    finally:
        cleanup_errors = []
        for name in reversed(owned):
            try:
                (output / f'{name}.log').write_text(command(['docker', 'logs', name]))
            except (OSError, subprocess.SubprocessError) as error:
                cleanup_errors.append(repr(error))
            try:
                command(['docker', 'rm', '-f', '-v', name])
            except (OSError, subprocess.SubprocessError) as error:
                cleanup_errors.append(repr(error))
        report['cleanup_errors'] = cleanup_errors
        (output / 'report.json').write_text(json.dumps(report, indent=2) + '\n')
        if cleanup_errors:
            report['status'] = 'failed'
            (output / 'report.json').write_text(json.dumps(report, indent=2) + '\n')
            raise RuntimeError(f'Owned resource cleanup failed: {cleanup_errors}')
    return report


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--image', required=True)
    parser.add_argument('--nats-image', default='nats:2.10.14')
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    run(args.image, args.output, args.nats_image)
