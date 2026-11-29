"""Independent fixture oracle and bounded concurrent workload driver."""
from concurrent.futures import ThreadPoolExecutor
import datetime
import hashlib
import json
import queue
import re
import time
import uuid

BASE_MICROS = 1_700_000_000_000_000


def rule_ids():
    return [str(uuid.UUID(int=i + 1)) for i in range(64)]


def selector(index):
    if index < 2:
        return 'E', 'match'
    if index == 2:
        return 'E', 'absent'
    if index < 32:
        return 'wide|contains', f'{index:02X}'
    if index < 60:
        return 'payload|re', '(?i)^[a-f0-9]{8,20}' + f'{index:02x}'
    return 'E|contains', 't'


def rows_for(ids):
    base = datetime.datetime(2023, 11, 14, 22, 13, 20)
    result = []
    for i in ids:
        wide = hashlib.md5(str(i).encode(), usedforsecurity=False).hexdigest().upper()
        result.append({'id': str(i), 'ts': (base + datetime.timedelta(seconds=i, microseconds=i % 7)).strftime('%Y-%m-%d %H:%M:%S.%f'),
                       'tenant': 'b' if i % 8 == 7 else 'a', 'E': 'match' if i % 64 == 0 else 'other',
                       'wide': wide, 'payload': wide * 8})
    return result


def fixture_cases(start, end, size, start_offset=0, end_offset=0):
    if size not in (1, 16) or not 0 <= start < end or not all(0 <= n < 1_000_000 for n in (start_offset, end_offset)):
        raise ValueError('Invalid combined fixture bounds/group size')
    documents = []
    for index, rule in enumerate(rule_ids()):
        field, value = selector(index)
        documents.append(f'title: combined {index}\nid: {rule}\nlogsource: {{category: test}}\n'
                         f'detection: {{s: {{{field}: {json.dumps(value)}}}, condition: s}}\n')
    width = 64 if size == 1 else size
    return [{'name': f'{size}-{offset}', 'yaml': '---\n'.join(documents[offset:offset+width]),
             'from': BASE_MICROS + start * 1_000_000 + start_offset, 'to': BASE_MICROS + end * 1_000_000 + end_offset,
             'history': 0, 'batch': size > 1} for offset in range(0, 64, width)]


def oracle(start, end, start_offset=0, end_offset=0):
    lower, upper = start*1_000_000+start_offset, end*1_000_000+end_offset
    rows = [row for row in rows_for(range(start, end+1)) if row['tenant'] == 'a'
            and lower <= int(row['id'])*1_000_000+int(row['id'])%7 < upper]
    result = []
    for index, rule in enumerate(rule_ids()):
        field, value = selector(index)
        for row in rows:
            if field == 'E':
                match = row['E'].lower() == value.lower()
            elif field.endswith('|contains'):
                match = value.lower() in row[field.partition('|')[0]].lower()
            else:
                match = re.search(value, row['payload']) is not None
            if match:
                result.append((rule, row))
    return sorted(result, key=lambda item: (item[0], item[1]['id']))


def verify_metrics(metrics, expected):
    paths = [m['path'] for m in metrics]
    if len(paths) != len(set(paths)) or set(paths) != set(expected):
        raise ValueError('Manifest does not cover exactly the generated files')
    for metric in metrics:
        if metric['null_count'] != 0 or any(metric[key] != expected[metric['path']][key]
                for key in ('rows', 'lower_micros', 'upper_micros')):
            raise ValueError('Manifest statistics differ from generated file bounds')


def verify_jobs(jobs, size):
    if len(jobs) != 64//size or any(len(members) != size for _, members in jobs):
        raise ValueError('Incomplete rule workload')
    if [rule for _, members in jobs for rule in members] != rule_ids():
        raise ValueError('Rule workload changed membership or order')


def verify_physical(rows, columns, pin):
    if not rows or [r[3:] for r in rows] != columns:
        raise ValueError('Incomplete physical column inventory')
    if any(row[:3] != [pin['physical_uuid'], 'IcebergS3', pin['engine_definition']] for row in rows):
        raise ValueError('Physical binding drift')


def verify_observation(current, accepted, pinned):
    meta, original = current['metadata'], accepted['metadata']
    if any(meta[key] != original[key] for key in ('table-uuid', 'location')):
        raise ValueError('Source identity/location drift')
    snapshot = original.get('current-snapshot-id', original['snapshots'][0]['snapshot-id'])
    if snapshot not in [s['snapshot-id'] for s in meta['snapshots']]:
        raise ValueError('Snapshot expired')
    # This immutable benchmark never advances metadata. A stricter equality gate
    # is intentional; production ReadPin also accepts retained metadata history.
    if pinned and current['metadata-location'] != accepted['metadata-location']:
        raise ValueError('Read-pin metadata drift')


def concurrent_jobs(jobs, concurrency, worker_factory):
    """Each worker owns its client/session. Queue time starts at catalog submission.

    Exceptions propagate after joining workers and closing their clients. No
    failed or partial workload can be admitted as a successful measurement.
    """
    if type(concurrency) is not int or concurrency not in (1, 2, 4) or not jobs:
        raise ValueError('Invalid bounded concurrency/workload')
    pending = queue.Queue()
    for index, job in enumerate(jobs):
        pending.put((index, job))
    began = time.perf_counter_ns()

    def worker():
        results = []
        with worker_factory() as execute:
            while True:
                try:
                    index, job = pending.get_nowait()
                except queue.Empty:
                    break
                started = time.perf_counter_ns()
                value = execute(job)
                ended = time.perf_counter_ns()
                results.append((index, value, {'queue_ns': started-began,
                    'service_ns': ended-started, 'completion_ns': ended-began}))
        return results

    with ThreadPoolExecutor(max_workers=concurrency) as pool:
        futures = [pool.submit(worker) for _ in range(concurrency)]
        results = [item for future in futures for item in future.result()]
    elapsed = time.perf_counter_ns() - began
    results.sort(key=lambda item: item[0])
    return [item[1] for item in results], [item[2] for item in results], elapsed
