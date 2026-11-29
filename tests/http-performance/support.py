"""Linux telemetry, exact workload oracle and explicit HTTP transport."""
import array
import hashlib
import http.client
import json
import math
import os
from pathlib import Path
import time
import uuid


class QualificationError(Exception):
    """A workload, execution or evidence contract was violated."""


def require(condition, message):
    if not condition:
        raise QualificationError(message)


def digest(path):
    h = hashlib.sha256()
    with Path(path).open('rb') as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b''):
            h.update(block)
    return h.hexdigest()


def order(session, block):
    return (['baseline', 'candidate', 'candidate', 'baseline'] if (session + block) % 2 == 0
            else ['candidate', 'baseline', 'baseline', 'candidate'])


class Workload:
    def __init__(self, rules, events, batch):
        require(1 <= rules <= 1000 and 10 <= events <= 1000000 and events % 10 == 0,
                'invalid bounded rule/event count')
        require(1 <= batch <= 5000, 'invalid batch size')
        self.rules, self.events, self.batch = rules, events, batch
        self.hits = events // 10
        self.ids = [str(uuid.UUID(int=i + 1)) for i in range(rules)]
        self.bodies = []
        pending = []
        h = hashlib.sha256()
        for i in range(events):
            line = json.dumps(self.event(i), separators=(',', ':')).encode() + b'\n'
            pending.append(line)
            h.update(line)
            if len(pending) == batch or i + 1 == events:
                self.bodies.append(b''.join(pending))
                pending.clear()
        self.sha256 = h.hexdigest()
        self.max_request_bytes = max(map(len, self.bodies))
        require(self.max_request_bytes <= 2 * 1024 * 1024, 'body exceeds common baseline admission')
        self.counts = [body.count(b'\n') for body in self.bodies]

    def event(self, i):
        return {'event_id': str(i), 'Action': f'rule{(i // 10) % self.rules}' if i % 10 == 0 else 'negative',
                'padding': 'x' * 256}

    def write_rules(self, path):
        Path(path).write_text('\n---\n'.join(f'''title: HTTP qualification rule {i}
id: {identity}
status: test
logsource:
  category: process_creation
detection:
  selection:
    Action: rule{i}
  condition: selection
level: high
''' for i, identity in enumerate(self.ids)))

    def audit(self, path, repetitions):
        seen = array.array('I', [0]) * self.hits
        count = 0
        with Path(path).open('rb') as stream:
            while line := stream.readline(65537):
                require(len(line) <= 65536 and line.endswith(b'\n'), 'oversized or truncated alert')
                try:
                    alert = json.loads(line)
                    event = alert['event']
                    i = int(event['event_id'])
                    require(0 <= i < self.events and i % 10 == 0, 'unexpected event occurrence')
                    require(event == self.event(i), 'original event was changed')
                    require(alert['rule_id'] == self.ids[(i // 10) % self.rules], 'wrong rule identity')
                except (ValueError, KeyError, TypeError) as exc:
                    raise QualificationError('malformed output alert') from exc
                seen[i // 10] += 1
                require(seen[i // 10] <= repetitions, 'duplicate alert occurrence')
                count += 1
        require(count == self.hits * repetitions and all(x == repetitions for x in seen),
                'missing alert occurrences')
        return count


class CountedConnection(http.client.HTTPConnection):
    def __init__(self, port):
        super().__init__('127.0.0.1', port, timeout=60)
        self.connects = 0

    def connect(self):
        super().connect()
        self.connects += 1


class Client:
    def __init__(self, port, transport):
        require(transport in ('close', 'keepalive'), 'unknown transport')
        self.connection = CountedConnection(port)
        self.transport = transport

    def request(self, path, body=None):
        headers = {'Content-Type': 'application/x-ndjson',
                   'Connection': 'close' if self.transport == 'close' else 'keep-alive'}
        try:
            self.connection.request('GET' if body is None else 'POST', path, body, headers)
            response = self.connection.getresponse()
            data = response.read(1024 * 1024 + 1)
            if self.transport == 'close':
                self.connection.close()
            require(len(data) <= 1024 * 1024, 'oversized HTTP response')
            if path == '/readyz' and response.status == 503:
                return False
            require(response.status == 200, f'HTTP request refused: {path}, status={response.status}')
            return True if path == '/readyz' else json.loads(data)
        except BaseException:
            # Reset http.client's Request-sent state after connect/read failure.
            # The caller decides whether a read-only operation is retryable;
            # ingestion POSTs are never retried by this transport.
            self.connection.close()
            raise

    def close(self):
        self.connection.close()


def physical_cpus(engine, client):
    selected = engine + [client]
    require(len(set(selected)) == len(selected), 'overlapping CPU affinity')
    require(set(selected) <= os.sched_getaffinity(0), 'CPU affinity is unavailable')
    groups = []
    for cpu in selected:
        group = set()
        for item in Path(f'/sys/devices/system/cpu/cpu{cpu}/topology/thread_siblings_list').read_text().strip().split(','):
            lo, _, hi = item.partition('-')
            group.update(range(int(lo), int(hi or lo) + 1))
        require(not any(group & prior for prior in groups), 'client/worker CPUs share a physical core')
        groups.append(group)
    return sorted(set.union(*groups))


def system_stats(cpus):
    clocks = os.sysconf('SC_CLK_TCK')
    cores = {}
    for line in Path('/proc/stat').read_text().splitlines():
        name, *values = line.split()
        if name.startswith('cpu') and name[3:].isdigit() and int(name[3:]) in cpus:
            v = [int(x) / clocks for x in values[:8]]
            cores[int(name[3:])] = {'busy': sum(v) - v[3] - v[4], 'iowait': v[4], 'steal': v[7], 'total': sum(v)}
    require(set(cores) == set(cpus), 'missing physical CPU counters')
    psi = Path('/proc/pressure/cpu').read_text().splitlines()[0].split()
    pressure_us = int(next(x.split('=', 1)[1] for x in psi if x.startswith('total=')))
    return {'cores': cores, 'pressure_us': pressure_us, 'monotonic_ns': time.monotonic_ns()}


def process_stats(pid):
    root = Path('/proc') / str(pid)
    v = (root / 'stat').read_text().rsplit(') ', 1)[1].split()
    status = dict(line.split(':', 1) for line in (root / 'status').read_text().splitlines())
    threads = {}
    for task in (root / 'task').iterdir():
        try:
            s = dict(line.split(':', 1) for line in (task / 'status').read_text().splitlines())
            threads[task.name] = {key: int(s[key]) for key in ('voluntary_ctxt_switches', 'nonvoluntary_ctxt_switches')}
            threads[task.name]['affinity'] = sorted(os.sched_getaffinity(int(task.name)))
        except (FileNotFoundError, ProcessLookupError):
            continue
    return {'cpu_seconds': (int(v[11]) + int(v[12])) / os.sysconf('SC_CLK_TCK'),
            'minor_faults': int(v[7]), 'major_faults': int(v[9]), 'start_ticks': int(v[19]),
            'rss_peak_kib': int(status['VmHWM'].split()[0]), 'threads': threads,
            'affinity': sorted(os.sched_getaffinity(pid))}


def noise(wall, cores, busy, daemon_cpu, client_cpu, iowait, steal):
    require(all(math.isfinite(x) and x >= 0 for x in (wall, busy, daemon_cpu, client_cpu, iowait, steal))
            and wall > 0 and cores > 0, 'invalid CPU accounting')
    # Do not dilute interference concentrated on one core by all selected CPUs.
    tolerance = (cores + 2) / os.sysconf('SC_CLK_TCK')
    require(busy + tolerance >= daemon_cpu + client_cpu, 'process CPU exceeds observed core activity')
    external = max(0, busy - daemon_cpu - client_cpu) / wall
    return {'external_busy_fraction': external, 'iowait_fraction': iowait / wall,
            'steal_fraction': steal / wall,
            'acceptable': external <= .05 and iowait / wall <= .01 and steal / wall <= .01}


def quiet_probe(cpus, seconds):
    before = system_stats(cpus)
    time.sleep(seconds)
    after = system_stats(cpus)
    elapsed = (after['monotonic_ns'] - before['monotonic_ns']) / 1e9
    fractions = {str(cpu): (after['cores'][cpu]['busy'] - before['cores'][cpu]['busy']) / elapsed for cpu in cpus}
    pressure = (after['pressure_us'] - before['pressure_us']) / 1e6 / elapsed
    return {'acceptable': max(fractions.values()) <= .20 and pressure <= .10,
            'physical_cpu_busy_fraction': fractions, 'cpu_pressure_fraction': pressure, 'seconds': elapsed}


def sample_quality(sample, contract, physical):
    """Recompute admission from raw counters, never from a supplied success flag."""
    try:
        before, after = sample['system_before'], sample['system_after']
        require(sample['monotonic_interval_ns'] == [before['monotonic_ns'], after['monotonic_ns']], 'inconsistent interval')
        interval = (after['monotonic_ns'] - before['monotonic_ns']) / 1e9
        wall = sample['wall_ms'] / 1000
        require(interval > 0 and 0 < wall <= interval, 'invalid measurement interval')
        bcores = {int(k): v for k, v in before['cores'].items()}
        acores = {int(k): v for k, v in after['cores'].items()}
        require(len(bcores) == len(before['cores']) and len(acores) == len(after['cores'])
                and set(bcores) == set(acores) == set(physical), 'missing/duplicate physical CPU evidence')
        deltas = {}
        for cpu in physical:
            deltas[cpu] = {}
            for k in ('busy', 'iowait', 'steal', 'total'):
                b, a = bcores[cpu][k], acores[cpu][k]
                require(all(math.isfinite(x) and x >= 0 for x in (a, b)) and a >= b, 'invalid core counter')
                deltas[cpu][k] = a - b
            require(deltas[cpu]['busy'] <= deltas[cpu]['total'] + .02, 'impossible core activity')
        cpu_times = []
        affinity_ok = True
        stable = True
        for owner, affinity in [('daemon', contract['engine_cpus']), ('client', [contract['client_cpu']])]:
            b, a = sample[f'{owner}_before'], sample[f'{owner}_after']
            require(b['start_ticks'] == a['start_ticks'] and b['start_ticks'] > 0, 'process identity changed')
            require(all(math.isfinite(x['cpu_seconds']) and x['cpu_seconds'] >= 0 for x in (a, b)), 'invalid process CPU')
            cpu_times.append(a['cpu_seconds'] - b['cpu_seconds'])
            for snapshot in (b, a):
                require(bool(snapshot['threads']), 'missing thread affinity evidence')
                affinity_ok &= snapshot['affinity'] == affinity
                affinity_ok &= all(t['affinity'] == affinity for t in snapshot['threads'].values())
            stable &= b['threads'].keys() == a['threads'].keys()
        require(math.isclose(sample['cpu_ms'], cpu_times[0] * 1000, abs_tol=1e-6)
                and math.isclose(sample['client_cpu_ms'], cpu_times[1] * 1000, abs_tol=1e-6), 'CPU clock disagrees with counters')
        sums = {k: sum(d[k] for d in deltas.values()) for k in ('busy', 'iowait', 'steal')}
        quality = noise(interval, len(physical), sums['busy'], *cpu_times, sums['iowait'], sums['steal'])
        assigned = set(contract['engine_cpus']) | {contract['client_cpu']}
        siblings = {str(k): d['busy'] / interval for k, d in deltas.items() if k not in assigned}
        quality.update(affinity_ok=affinity_ok, thread_set_stable=stable,
                       sibling_busy_fraction=siblings, snapshot_overhead_ms=(interval - wall) * 1000)
        quality['acceptable'] &= (affinity_ok and stable and max(siblings.values(), default=0) <= .05
                                  and interval - wall <= max(.02, wall * .01))
        return quality
    except (KeyError, TypeError, ValueError, IndexError) as exc:
        raise QualificationError('missing or malformed telemetry') from exc


def cleanup_all(operations, original=None):
    """Attempt every owned cleanup while preserving the original failure."""
    errors = []
    for operation in operations:
        try:
            operation()
        except BaseException as exc:
            errors.append(exc)
    if errors:
        raise BaseExceptionGroup('owned process cleanup failed', ([original] if original is not None else []) + errors)
