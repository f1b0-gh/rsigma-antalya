"""Runner-query admission and owned Iceberg benchmark services."""
import datetime
import hashlib
import json
import time
import requests
import common  # Resolves the pinned performance helpers from this repository.
from services import Services, ServiceError, CH_IMAGE, command
from harness import Client, Query, equivalent

BASE_MICROS = 1_700_000_000_000_000
DETECTION_ID = '11111111-1111-4111-8111-111111111111'
CORRELATION_ID = '22222222-2222-4222-8222-222222222222'
DETECTION = f'''title: source
name: source
id: {DETECTION_ID}
logsource: {{category: test}}
detection: {{sel: {{E: match}}, condition: sel}}
'''
CORRELATION = DETECTION + f'''---
title: count
id: {CORRELATION_ID}
correlation: {{type: event_count, rules: [{DETECTION_ID}], timespan: 1s, condition: {{gte: 1}}}}
'''


class RunnerClient(Client):
    # Preparation reserves the fixed ArrowStream suffix in its parser ceiling.
    # Forward that bounded setting intact; all other benchmark caps are unchanged.
    query_size_limit = 1024**2 + len(' FORMAT ArrowStream')


def require_counters(counters, query_ids):
    if counters.get('status') != 'available':
        raise ValueError('Physical pruning counters unavailable')
    rows = {row[0]: row for row in counters.get('rows', []) if row}
    for query_id in query_ids:
        row = rows.get(query_id, [])
        if len(row) != 6 or not isinstance(row[5], dict):
            raise ValueError('Physical pruning counters missing for measured queries')
        activity = [row[5].get(name, 0) for name in ('ParquetReadRowGroups', 'ParquetPrunedRowGroups')]
        # All owned fixtures contain nonempty files. Omitted zero events are
        # normal, but each scan must either read or prune at least one group.
        if any(type(value) is not int or value < 0 for value in activity) or sum(activity) == 0:
            raise ValueError('Physical Parquet activity unavailable for measured queries')


def identity_refusal(error):
    diagnostic = str(error).partition('DB::Exception: ')[2]
    return diagnostic.startswith('RSigma: conflicting or empty event identity')


def prepared_query(exported, snapshot):
    if exported['settings'].get('iceberg_snapshot_id') != str(snapshot):
        raise ValueError('Exporter changed the pinned snapshot')
    settings = dict(exported['settings'])
    for key, value in exported['parameters'].items():
        if key == 'rsigma_tenant' and value == 'a':
            settings['param_' + key] = value
        elif key in ('rsigma_scan_from', 'rsigma_as_of', 'rsigma_emit_from') and type(value) is int:
            settings['param_' + key] = str(value)
        else:
            raise ValueError('Unexpected fixture parameter: ' + key)
    return Query(exported['sql'], settings)


def admit(rows, kind, ids):
    """Check original payloads or complete contribution identities, not counts alone."""
    expected = sorted(str(i) for i in ids)
    if kind == 'detection':
        equivalent(sorted(row.get('id', '') for row in rows), expected)
        for row in rows:
            event_id = row['id']
            timestamp = datetime.datetime(2023, 11, 14, 22, 13, 20) + datetime.timedelta(milliseconds=int(event_id))
            equivalent([row.get('tenant'), row.get('E'), row.get('wide'), row.get('ts')],
                       ['a', 'match', hashlib.md5(event_id.encode(), usedforsecurity=False).hexdigest().upper(),
                        timestamp.strftime('%Y-%m-%d %H:%M:%S.%f')])
    elif kind == 'correlation':
        equivalent(len(rows), 1 if ids else 0)
        if not rows:
            return
        row = rows[0]
        equivalent(row.get('event_count'), len(ids))
        evidence = row.get('__rsigma_contributions', [])
        equivalent(sorted(item.get('event_id', '') for item in evidence), expected)
        for item in evidence:
            equivalent(item.get('timestamp'), BASE_MICROS + int(item['event_id']) * 1000)
            equivalent(item.get('detection'), DETECTION_ID)
    else:
        raise ValueError('Unknown fixture result shape')


class IcebergServices(Services):
    """One query server; no unrelated Elasticsearch service or global Docker pruning."""
    def _server_mounts(self):
        return []

    def __enter__(self):
        try:
            self.network = True
            command(['docker', 'network', 'create', '--internal', self.prefix])
            name = self.prefix + '-ch'
            self.names.append(name)
            command(['docker', 'run', '-d', '--rm', '--name', name, '--network', self.prefix,
                     '--memory', '4g', '--memory-swap', '4g', '--cpus', '2',
                     '-e', 'CLICKHOUSE_SKIP_USER_SETUP=1', *self._server_mounts(), CH_IMAGE])
            info = json.loads(command(['docker', 'inspect', name]))[0]
            self.ch = 'http://' + info['NetworkSettings']['Networks'][self.prefix]['IPAddress'] + ':8123'
            deadline = time.monotonic() + 120
            while True:
                try:
                    if self.session.get(self.ch + '/ping', timeout=2).ok:
                        break
                except requests.RequestException:
                    pass
                if time.monotonic() >= deadline:
                    raise ServiceError('Iceberg query server readiness deadline')
                time.sleep(.5)
            self.metadata = {'image': CH_IMAGE, 'memory_bytes': 4 * 1024**3, 'cpus': 2,
                             'network': self.prefix, 'version': self.ch_query('SELECT version() FORMAT TSVRaw')}
            (self.output / 'services.json').write_text(json.dumps(self.metadata, indent=2) + '\n')
            return self
        except BaseException:
            import sys
            self.__exit__(*sys.exc_info())
            raise
