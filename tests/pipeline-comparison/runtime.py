"""Bounded local process and HTTP helpers for the disposable campaign."""
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import time
import urllib.error
import urllib.request


class CampaignError(RuntimeError):
    """A fixture, process or completion barrier failed."""


def command(args, directory, *, stdin=None, timeout=60):
    directory = Path(directory)
    with directory.with_suffix('.stdout').open('wb') as out, directory.with_suffix('.stderr').open('wb') as err:
        try:
            result = subprocess.run([str(a) for a in args], input=stdin, stdout=out,
                                    stderr=err, timeout=timeout, check=False)
        except (OSError, subprocess.TimeoutExpired) as error:
            raise CampaignError(f'process unavailable or timed out: {args[0]}') from error
    if result.returncode:
        raise CampaignError(f'process failed ({result.returncode}); see {directory}.stderr')
    data = directory.with_suffix('.stdout').read_bytes()
    if len(data) > 8 * 1024 * 1024:
        raise CampaignError('process output exceeds fixture bound')
    return data


def http(url, data=None, token=None):
    headers = {'Content-Type': 'application/x-ndjson'}
    if token:
        headers['Authorization'] = 'Bearer ' + token
    request = urllib.request.Request(url, data=data, headers=headers)
    # No ambient HTTP proxy or redirects for local fixture traffic.
    class NoRedirect(urllib.request.HTTPRedirectHandler):
        def redirect_request(self, *args, **kwargs):
            return None
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), NoRedirect())
    with opener.open(request, timeout=10) as response:
        body = response.read(8 * 1024 * 1024 + 1)
        if len(body) > 8 * 1024 * 1024:
            raise CampaignError('HTTP response exceeds fixture bound')
        return body


class Daemon:
    def __init__(self, binary, directory, rules):
        self.binary, self.directory, self.rules = binary, Path(directory), rules
        self.generation = 0
        self.process = None
        self.stopped = False
        self.logs = []
        self.outputs = []
        (self.directory / 'empty.yaml').write_text('{}\n')

    def start(self):
        with socket.socket() as sock:
            sock.bind(('127.0.0.1', 0))
            port = sock.getsockname()[1]
        self.url = f'http://127.0.0.1:{port}'
        self.generation += 1
        self.stopped = False
        self.processed = 0
        output = self.directory / f'alerts-{self.generation}.ndjson'
        self.outputs.append(output)
        log = (self.directory / f'daemon-{self.generation}.log').open('wb')
        self.logs.append(log)
        args = [self.binary, 'engine', 'daemon', '--config', self.directory / 'empty.yaml',
                '--rules', self.rules, '--api-addr', f'127.0.0.1:{port}', '--input', 'http',
                '--input-format', 'json', '--output', f'file://{output}', '--include-event',
                '--timestamp-field', 'timestamp', '--correlation-event-mode', 'refs',
                '--max-correlation-events', '64', '--state-db', self.directory / 'state.sqlite',
                '--state-save-interval', '1', '--batch-size', '1',
                '--sink-batch-max', '1', '--sink-batch-flush-ms', '1']
        environment = {k: v for k, v in os.environ.items() if not k.startswith('RSIGMA')}
        self.process = subprocess.Popen([str(a) for a in args], stdout=log, stderr=log, env=environment)
        self.wait(lambda: http(self.url + '/readyz'), 'readiness')

    def wait(self, predicate, label):
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            if self.process.poll() is not None:
                raise CampaignError(f'daemon exited before {label}')
            try:
                if predicate():
                    return
            except (urllib.error.URLError, ConnectionError):
                pass
            time.sleep(.025)
        raise CampaignError(f'daemon timeout waiting for {label}')

    def send(self, event):
        start = time.monotonic()
        result = json.loads(http(self.url + '/api/v1/events', json.dumps(event).encode() + b'\n'))
        if result != {'accepted': 1}:
            raise CampaignError('daemon did not acknowledge exactly one event')
        self.processed += 1
        self.wait(lambda: json.loads(http(self.url + '/api/v1/status'))['events_processed'] >= self.processed,
                  'evaluation completion')
        return {'accepted_to_processed_ms': (time.monotonic()-start)*1000}

    def stop(self):
        try:
            if self.process is None:
                return
            if self.process.poll() is not None:
                if not self.stopped or self.process.returncode != 0:
                    raise CampaignError('daemon exited before requested shutdown')
                return
            self.process.send_signal(signal.SIGINT)
            try:
                self.process.wait(timeout=20)
            except subprocess.TimeoutExpired as error:
                self.process.kill()
                self.process.wait()
                raise CampaignError('daemon did not finish graceful drain') from error
            if self.process.returncode != 0:
                raise CampaignError('daemon failed during shutdown')
            self.stopped = True
        finally:
            for log in self.logs:
                log.close()

    def alerts(self):
        # Read only after shutdown/drain: enqueue acknowledgement is not output delivery.
        return [json.loads(line) for path in self.outputs if path.exists()
                for line in path.read_text().splitlines() if line]
