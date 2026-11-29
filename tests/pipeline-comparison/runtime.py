"""Bounded fixture I/O with typed failures and explicit side-effect uncertainty."""
import json
import math
import os
from pathlib import Path
import signal
import socket
import subprocess
import time
import urllib.request

from failures import (FailureContext, HttpFailure, Operation, PipelineFailure,
                      ProtocolFailure, SchemaFailure, TimeoutFailure,
                      TransportFailure, from_exception)

# Compatibility for existing fixture callers; every subtype has a structured record.
CampaignError = PipelineFailure


def command(args, directory, *, stdin=None, timeout=60, context=None):
    directory = Path(directory)
    context = context or FailureContext('subprocess', object_ref=str(directory))
    try:
        with directory.with_suffix('.stdout').open('wb') as out, directory.with_suffix('.stderr').open('wb') as err:
            result = subprocess.run([str(a) for a in args], input=stdin, stdout=out,
                                    stderr=err, timeout=timeout, check=False)
        if result.returncode:
            raise subprocess.CalledProcessError(result.returncode, [str(a) for a in args])
        data = directory.with_suffix('.stdout').read_bytes()
        if len(data) > 8 * 1024 * 1024:
            raise ProtocolFailure('process output exceeds fixture bound', context=context)
        return data
    except BaseException as error:
        if isinstance(error, PipelineFailure):
            raise
        raise from_exception(error, context) from error


def http(url, data=None, token=None, *, context=None):
    context = context or FailureContext('http', object_ref=url,
                                       operation=Operation.READ if data is None else Operation.WRITE)
    headers = {'Content-Type': 'application/x-ndjson'}
    if token:
        headers['Authorization'] = 'Bearer ' + token
    class NoRedirect(urllib.request.HTTPRedirectHandler):
        def redirect_request(self, *args, **kwargs):
            return None

    try:
        request = urllib.request.Request(url, data=data, headers=headers)
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), NoRedirect())
        with opener.open(request, timeout=10) as response:
            body = response.read(8 * 1024 * 1024 + 1)
            if len(body) > 8 * 1024 * 1024:
                raise ProtocolFailure('HTTP response exceeds fixture bound', context=context)
            return body
    except BaseException as error:
        if isinstance(error, PipelineFailure):
            raise
        raise from_exception(error, context) from error


def json_response(body, context):
    def object_pairs(pairs):
        value = {}
        for key, item in pairs:
            if key in value:
                raise ValueError("duplicate JSON object key")
            value[key] = item
        return value
    def nonfinite(value):
        raise ValueError("nonfinite JSON number")
    def finite_float(text):
        value = float(text)
        if not math.isfinite(value):
            raise ValueError("JSON number exceeds finite float range")
        return value
    try:
        return json.loads(body, object_pairs_hook=object_pairs, parse_constant=nonfinite,
                          parse_float=finite_float)
    except (ValueError, TypeError, UnicodeError) as error:
        raise ProtocolFailure(context, cause=error) from error


class Daemon:
    def __init__(self, binary, directory, rules):
        self.binary, self.directory, self.rules = binary, Path(directory), rules
        self.generation = 0
        self.process = None
        self.stopped = False
        self.logs = []
        self.outputs = []
        self.transient_failures = []
        (self.directory / 'empty.yaml').write_text('{}\n')

    def start(self):
        context = FailureContext('daemon_start', object_ref=str(self.directory), operation=Operation.WRITE)
        try:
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
                    '--state-source-namespace', 'pipeline-comparison',
                    '--state-source-stream', str(self.directory.resolve()),
                    '--state-source-generation', '1',
                    '--sink-batch-max', '1', '--sink-batch-flush-ms', '1']
            environment = {k: v for k, v in os.environ.items() if not k.startswith('RSIGMA')}
            self.process = subprocess.Popen([str(a) for a in args], stdout=log, stderr=log, env=environment)
            self.wait(lambda: http(self.url + '/readyz', context=context), 'readiness', context)
        except BaseException as error:
            if isinstance(error, PipelineFailure):
                raise
            raise from_exception(error, context) from error

    def wait(self, predicate, label, context):
        deadline = time.monotonic() + 30
        retries = []
        while time.monotonic() < deadline:
            if self.process.poll() is not None:
                error = subprocess.CalledProcessError(self.process.returncode, self.process.args)
                raise from_exception(error, context) from error
            try:
                if predicate():
                    return
            except (TransportFailure, TimeoutFailure) as error:
                retries.append(error)
                self.transient_failures.append(error.to_record().to_dict())
            except HttpFailure as error:
                if error.http_status != 503:
                    raise
                retries.append(error)
                self.transient_failures.append(error.to_record().to_dict())
            time.sleep(.025)
        source = TimeoutError(f'daemon did not reach {label}')
        failure = TimeoutFailure(context, cause=source)
        failure.exceptions = tuple(retries)
        raise failure from source

    def send(self, event, *, context=None):
        context = context or FailureContext('daemon_evaluation', occurrence_id=event.get('event_id'),
                                           attempt_id=str(self.processed + 1), operation=Operation.WRITE)
        start = time.monotonic()
        result = json_response(http(self.url + '/api/v1/events', json.dumps(event).encode() + b'\n',
                                    context=context), context)
        if result != {'accepted': 1}:
            raise ProtocolFailure('daemon did not acknowledge exactly one event', context=context)
        self.processed += 1

        def completed():
            status = json_response(http(self.url + '/api/v1/status', context=context), context)
            count = status.get('events_processed') if isinstance(status, dict) else None
            if type(count) is not int or count < 0:
                raise ProtocolFailure('invalid processing counter', context=context)
            return count >= self.processed

        self.wait(completed, 'evaluation completion', context)
        return {'accepted_to_processed_ms': (time.monotonic()-start)*1000,
                'isolated_processed_counter': self.processed}

    def stop(self):
        context = FailureContext('daemon_shutdown', object_ref=str(self.directory), operation=Operation.WRITE)
        try:
            if self.process is None:
                return
            if self.process.poll() is not None:
                if not self.stopped or self.process.returncode != 0:
                    raise subprocess.CalledProcessError(self.process.returncode, self.process.args)
                return
            self.process.send_signal(signal.SIGINT)
            try:
                self.process.wait(timeout=20)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait()
                raise
            if self.process.returncode != 0:
                raise subprocess.CalledProcessError(self.process.returncode, self.process.args)
            self.stopped = True
        except BaseException as error:
            if isinstance(error, PipelineFailure):
                raise
            raise from_exception(error, context) from error
        finally:
            for log in self.logs:
                log.close()

    def alerts(self):
        context = FailureContext('daemon_output', object_ref=str(self.directory))
        try:
            return [json_response(line, context) for path in self.outputs if path.exists()
                    for line in path.read_text().splitlines() if line]
        except BaseException as error:
            if isinstance(error, PipelineFailure):
                raise
            raise from_exception(error, context) from error
