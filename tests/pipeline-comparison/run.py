#!/usr/bin/env python3
"""Real normalizer -> HTTP daemon / completion-verified Antalya campaign."""
import argparse
import ipaddress
import json
import math
import os
from pathlib import Path
import time
import urllib.parse
import uuid

from contract import compare_rows
from normalization import digest, normalize
from runtime import CampaignError, Daemon, command, http
from scenarios import SCENARIOS, deliveries, expected_sql, expected_trace


def write(path, value):
    Path(path).write_text(json.dumps(value, indent=2, allow_nan=False)+'\n')


def fixture():
    endpoint = os.environ.get('ANTALYA_TEST_URL', '')
    container = os.environ.get('ANTALYA_TEST_CONTAINER', '')
    url = urllib.parse.urlsplit(endpoint)
    try:
        address = ipaddress.IPv4Address(url.hostname)
    except (ValueError, TypeError) as error:
        raise CampaignError('run inside the pinned Antalya disposable fixture') from error
    suffix = container.removeprefix('antalya-rs-')
    if (url.scheme != 'http' or url.port != 8123 or url.path != '/' or url.query or url.fragment
            or url.username or url.password or not (address.is_private or address.is_loopback)
            or not container.startswith('antalya-rs-') or not suffix
            or any(c not in '0123456789abcdef' for c in suffix)
            or not os.environ.get('ANTALYA_TEST_TOKEN')):
        raise CampaignError('refusing endpoint outside disposable fixture profile')
    return endpoint, os.environ['ANTALYA_TEST_TOKEN']


def sql(endpoint, token, query):
    return http(endpoint, query.encode(), token)


def canonical_daemon(alerts, scenario, rows):
    labels = {row['event_id']: f'e{i}' for i, row in enumerate(rows)}
    stamps = {row['event_id']: row['timestamp'] for row in rows}
    result = []
    for alert in alerts:
        if alert.get('rule_id') != scenario.rule_id:
            raise CampaignError('unexpected emitted daemon rule')
        if scenario.name == 'detection':
            event = alert['event']
            if event not in rows:
                raise CampaignError('daemon returned a modified or unknown event')
            result.append({'event': labels[event['event_id']]})
        else:
            references = alert['event_refs']
            for ref in references:
                if ref['timestamp'] != stamps[ref['id']]:
                    raise CampaignError('daemon evidence timestamp differs from observation')
            if alert['timespan_secs'] != 5 or len(alert['group_key']) != 1:
                raise CampaignError('unexpected daemon correlation window/group')
            value = alert['aggregated_value']
            if type(value) not in (int, float) or not math.isfinite(value) or value != int(value):
                raise CampaignError('daemon aggregate must be a finite integral number')
            result.append({'group': dict(alert['group_key'])['host'],
                           'value': int(value),
                           'events': sorted(labels[ref['id']] for ref in references)})
    return result


def canonical_sql(response, scenario, rows):
    labels = {row['event_id']: f'e{i}' for i, row in enumerate(rows)}
    stamps = {row['event_id']: row['timestamp']*1_000_000 for row in rows}
    queries = response['queries']
    if len(queries) != 1 or queries[0]['rule_id'] != scenario.rule_id or queries[0]['completed'] is not True:
        raise CampaignError('SQL result lacks the expected completed root query')
    result = []
    for row in queries[0]['rows']:
        if scenario.name == 'detection':
            result.append({'event': labels[row['event_id']]})
        else:
            refs = row['__rsigma_contributions']
            for ref in refs:
                if ref['timestamp'] != stamps[ref['event_id']]:
                    raise CampaignError('SQL evidence timestamp differs from observation')
            value_keys = [key for key in ('event_count', 'distinct_rules') if key in row]
            if len(value_keys) != 1:
                raise CampaignError('unknown SQL aggregate output')
            result.append({'group': row['host'], 'value': row[value_keys[0]],
                           'events': sorted(labels[ref['event_id']] for ref in refs)})
    return result


def campaign(args, report):
    endpoint, token = fixture()
    report['tools'] = {name: {'path': str(path), 'sha256': digest(path)}
                       for name, path in [('normalizr', args.normalizr), ('rsigma', args.rsigma), ('query', args.query)]}
    report['upstream_lock_sha256'] = digest(Path(__file__).resolve().parents[2] / 'upstream.lock.json')
    report['clock'] = 'whole-second controlled event time; accelerated delivery; no capacity claim'
    report['source_identity'] = 'raw deliveries retained; SQL view removes exact retransmissions; daemon keeps them'
    report['resources'] = {'cpu_rss_io': 'not measured; timing covers this finite fixture only'}
    for scenario in SCENARIOS:
        for variant in ('nominal', 'late', 'restart'):
            for mode in ('paired', 'periodic'):
                name = f'{scenario.name}-{variant}-{mode}'
                directory = args.output / name
                directory.mkdir()
                base = int(time.time()) + 600
                rows = normalize(args.normalizr, scenario, directory, base)
                rules = directory / 'rules.yml'
                rules.write_text(scenario.rules)
                database = 'pipeline_' + uuid.uuid4().hex
                daemon = Daemon(args.rsigma, directory, rules)
                case = {'name': name, 'scenario': scenario.name, 'variant': variant,
                        'mode': mode, 'base_event_time': base, 'checkpoints': [], 'matched': False}
                report['cases'].append(case)
                try:
                    sql(endpoint, token, f'CREATE DATABASE {database}')
                    sql(endpoint, token, f"CREATE TABLE {database}.deliveries (event_id String, timestamp DateTime64(6, 'UTC'), data String) ENGINE=MergeTree ORDER BY event_id")
                    sql(endpoint, token, f'CREATE VIEW {database}.events AS SELECT DISTINCT event_id,timestamp,data FROM {database}.deliveries')
                    daemon.start()
                    expectations = expected_sql(scenario.name, variant)
                    for step, (index, offset, restart, checkpoint) in enumerate(deliveries(variant)):
                        if restart:
                            daemon.stop()
                            daemon.start()
                        event = rows[index]
                        timing = daemon.send(event)
                        record = {'event_id': event['event_id'], 'timestamp': event['timestamp']*1_000_000,
                                  'data': json.dumps(event, separators=(',', ':'))}
                        sql(endpoint, token, f'INSERT INTO {database}.deliveries FORMAT JSONEachRow\n'+json.dumps(record)+'\n')
                        current = {'step': step, 'event': f'e{index}', 'evaluation_offset': offset, **timing,
                                   'sql_executed': mode == 'paired' or checkpoint}
                        if current['sql_executed']:
                            request = {'rules': scenario.rules, 'database': database,
                                       'as_of_unix_micros': (base+offset)*1_000_000}
                            raw = command([args.query], directory / f'query-{step}', stdin=json.dumps(request).encode(), timeout=90)
                            response = json.loads(raw)
                            actual = canonical_sql(response, scenario, rows)
                            current['sql'] = compare_rows(actual, expectations[step])
                            current['sql_rows'] = actual
                            current['expected_sql_rows'] = expectations[step]
                        case['checkpoints'].append(current)
                    daemon.stop()
                    alerts = daemon.alerts()
                    write(directory / 'alerts.json', alerts)
                    trace = canonical_daemon(alerts, scenario, rows)
                    case['daemon'] = compare_rows(trace, expected_trace(scenario.name, variant))
                    case['daemon_rows'] = trace
                    case['matched'] = case['daemon']['matched'] and all(
                        point.get('sql', {'matched': True})['matched'] for point in case['checkpoints'])
                finally:
                    try:
                        daemon.stop()
                    finally:
                        sql(endpoint, token, f'DROP DATABASE IF EXISTS {database}')
                write(directory / 'comparison.json', case)
                write(args.output / 'report.json', report)
                print(name, 'PASS' if case['matched'] else 'FAIL', flush=True)
    report['summary'] = {'executed': len(report['cases']),
                         'passed': sum(case['matched'] for case in report['cases']),
                         'failed': sum(not case['matched'] for case in report['cases']),
                         'expected_refusals': 0, 'ignored': 0, 'unavailable': 0}
    return 0 if report['summary']['failed'] == 0 else 1


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for flag in ('normalizr', 'rsigma', 'query', 'output'):
        parser.add_argument('--'+flag, type=lambda value: Path(value).resolve(), required=True)
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=False)
    report = {'schema': 'pipeline-comparison/1', 'cases': [], 'status': 'running'}
    try:
        result = campaign(args, report)
        report['status'] = 'passed' if result == 0 else 'failed'
        return result
    except (CampaignError, OSError, ValueError, KeyError, TypeError) as error:
        report['status'] = 'incomplete'
        report['error'] = str(error)
        report['summary'] = {'executed': sum('daemon' in case for case in report['cases']),
                             'failed': 1, 'ignored': 0, 'unavailable': int(not report['cases'])}
        raise
    finally:
        write(args.output / 'report.json', report)


if __name__ == '__main__':
    raise SystemExit(main())
