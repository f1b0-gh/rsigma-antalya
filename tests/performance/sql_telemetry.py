"""Linux host and owned cgroup counters for SQL measurement admission."""

import json
import math
import os
from pathlib import Path
import time

from services import command


def container_groups(names):
    groups = {}
    for name in names:
        info, = json.loads(command(['docker', 'inspect', name]))
        pid = info['State']['Pid']
        lines = Path(f'/proc/{pid}/cgroup').read_text().splitlines()
        unified, = [line[3:] for line in lines if line.startswith('0::')]
        path = Path('/sys/fs/cgroup') / unified.lstrip('/')
        if not path.resolve().is_relative_to('/sys/fs/cgroup'):
            raise ValueError('Container cgroup is outside the visible cgroup hierarchy')
        groups[name] = path
    return groups


def fields(path):
    return {k: int(v) for k, v in (line.split() for line in path.read_text().splitlines())}


def snapshot(groups):
    ticks = os.sysconf('SC_CLK_TCK')
    cores = {}
    for line in Path('/proc/stat').read_text().splitlines():
        name, *values = line.split()
        if name.startswith('cpu') and name[3:].isdigit():
            v = [int(x) / ticks for x in values[:8]]
            cores[name[3:]] = {'busy': sum(v) - v[3] - v[4], 'iowait': v[4], 'steal': v[7]}
    pressure = Path('/proc/pressure/cpu').read_text().splitlines()[0].split()
    containers = {name: {'cpu': fields(path / 'cpu.stat'),
                         'memory_events': fields(path / 'memory.events'),
                         'memory_bytes': int((path / 'memory.current').read_text())}
                  for name, path in groups.items()}
    return {'monotonic_ns': time.monotonic_ns(), 'client_cpu_ns': time.process_time_ns(),
            'ticks_per_second': ticks, 'cores': cores, 'containers': containers,
            'pressure_us': int(next(s.split('=')[1] for s in pressure if s.startswith('total=')))}


def delta(before, after):
    value = after - before
    if not math.isfinite(value) or value < 0:
        raise ValueError('Nonmonotone or nonfinite resource counter')
    return value


def quiet(before, after):
    seconds = delta(before['monotonic_ns'], after['monotonic_ns']) / 1e9
    if seconds <= 0 or not before['cores'] or set(before['cores']) != set(after['cores']):
        raise ValueError('Invalid host observation interval or CPU inventory')
    busy = {cpu: delta(v['busy'], after['cores'][cpu]['busy']) / seconds
            for cpu, v in before['cores'].items()}
    pressure = delta(before['pressure_us'], after['pressure_us']) / 1e6 / seconds
    return {'acceptable': max(busy.values()) <= .20 and pressure <= .10,
            'busy_fractions': busy, 'pressure_fraction': pressure, 'seconds': seconds}


def probe(seconds=3):
    before = snapshot({})
    time.sleep(seconds)
    after = snapshot({})
    return {'before': before, 'after': after, **quiet(before, after)}


def quality(before, after, measurement_seconds=None):
    host = quiet(before, after)
    interval = host['seconds']
    seconds = interval if measurement_seconds is None else measurement_seconds
    if not math.isfinite(seconds) or seconds <= 0 or not seconds <= interval <= seconds * 1.1:
        raise ValueError('Query clocks do not cover the observation interval')
    if not before['containers'] or set(before['containers']) != set(after['containers']):
        raise ValueError('Missing or changed owned service counters')
    if before['ticks_per_second'] != after['ticks_per_second'] or before['ticks_per_second'] <= 0:
        raise ValueError('Changed CPU clock resolution')
    owned = delta(before['client_cpu_ns'], after['client_cpu_ns']) / 1e9
    throttled = 0
    memory_events = 0
    for name, old in before['containers'].items():
        new = after['containers'][name]
        owned += delta(old['cpu']['usage_usec'], new['cpu']['usage_usec']) / 1e6
        throttled += delta(old['cpu']['nr_throttled'], new['cpu']['nr_throttled'])
        if set(old['memory_events']) != set(new['memory_events']):
            raise ValueError('Changed memory counter inventory')
        memory_events += sum(delta(v, new['memory_events'][k]) for k, v in old['memory_events'].items())
    totals = {k: sum(delta(v[k], after['cores'][cpu][k]) for cpu, v in before['cores'].items())
              for k in ('busy', 'iowait', 'steal')}
    tolerance = (len(before['cores']) + len(before['containers']) + 1) / before['ticks_per_second']
    if owned > totals['busy'] + tolerance:
        raise ValueError('Owned CPU exceeds observed host activity')
    external = max(0, totals['busy'] - owned) / seconds
    pressure = delta(before['pressure_us'], after['pressure_us']) / 1e6 / seconds
    acceptable = (external <= .05 and totals['iowait'] / seconds <= .01
                  and totals['steal'] / seconds <= .01 and pressure <= .10
                  and throttled == 0 and memory_events == 0)
    return {'acceptable': acceptable, 'external_cpu_fraction': external,
            'iowait_fraction': totals['iowait'] / seconds, 'steal_fraction': totals['steal'] / seconds,
            'pressure_fraction': pressure, 'throttle_events': throttled,
            'memory_events': memory_events, 'interval_seconds': interval}
