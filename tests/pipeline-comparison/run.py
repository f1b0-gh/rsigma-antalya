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

from contract import DeliveryLedger, canonical_json, compare_rows, execution_contract
from audit import CaseAudit
from failures import (FailureContext, IdentityFailure, Operation, PipelineFailure,
                      ProtocolFailure, SchemaFailure, UnexpectedFailure, from_exception)
from normalization import digest, normalize
from replay import selection
from runtime import CampaignError, Daemon, command, http, json_response
from scenarios import OFFSETS, SCENARIOS, aggregate, deliveries, expected_sql, expected_trace


def write(path, value):
    target = Path(path)
    temporary = target.with_suffix(target.suffix + '.tmp')
    try:
        temporary.write_text(json.dumps(value, indent=2, allow_nan=False)+'\n')
        temporary.replace(target)
    except BaseException as error:
        if isinstance(error, PipelineFailure):
            raise
        raise from_exception(error, FailureContext('report_write', object_ref=str(target),
                                                  operation=Operation.WRITE)) from error


def fixture():
    endpoint = os.environ.get('ANTALYA_TEST_URL', '')
    container = os.environ.get('ANTALYA_TEST_CONTAINER', '')
    try:
        url = urllib.parse.urlsplit(endpoint)
        port = url.port
        address = ipaddress.IPv4Address(url.hostname)
    except (ValueError, TypeError) as error:
        raise SchemaFailure('run inside the pinned Antalya disposable fixture', context=FailureContext('fixture_config')) from error
    suffix = container.removeprefix('antalya-rs-')
    if (url.scheme != 'http' or port != 8123 or url.path != '/' or url.query or url.fragment
            or url.username or url.password or not (address.is_private or address.is_loopback)
            or not container.startswith('antalya-rs-') or not suffix
            or any(c not in '0123456789abcdef' for c in suffix)
            or not os.environ.get('ANTALYA_TEST_TOKEN')):
        raise SchemaFailure('refusing endpoint outside disposable fixture profile', context=FailureContext('fixture_config'))
    return endpoint, os.environ['ANTALYA_TEST_TOKEN']


def sql(endpoint, token, query, *, context=None):
    context = context or FailureContext('sql_fixture_command', operation=Operation.WRITE)
    return http(endpoint, query.encode(), token, context=context)


def canonical_daemon(alerts, scenario, rows):
    try:
        return _canonical_daemon(alerts, scenario, rows)
    except (KeyError, TypeError, ValueError, AttributeError, OverflowError) as error:
        raise ProtocolFailure(FailureContext('daemon_result', work_id=scenario.rule_id),
                              cause=error) from error


def _canonical_daemon(alerts, scenario, rows):
    context = FailureContext('daemon_result', work_id=scenario.rule_id)
    labels = {row['event_id']: f'e{i}' for i, row in enumerate(rows)}
    stamps = {row['event_id']: row['timestamp'] for row in rows}
    result = []
    for alert in alerts:
        if alert.get('rule_id') != scenario.rule_id:
            raise IdentityFailure('unexpected emitted daemon rule', context=context)
        if scenario.name == 'detection':
            event = alert['event']
            if event not in rows:
                raise IdentityFailure('daemon returned a modified or unknown event', context=context)
            result.append({'event': labels[event['event_id']]})
        else:
            references = alert['event_refs']
            for ref in references:
                if ref['timestamp'] != stamps[ref['id']]:
                    raise IdentityFailure('daemon evidence timestamp differs from observation', context=context)
            if alert['timespan_secs'] != 5 or len(alert['group_key']) != 1:
                raise ProtocolFailure('unexpected daemon correlation window/group', context=context)
            value = alert['aggregated_value']
            if type(value) not in (int, float) or not math.isfinite(value) or value != int(value):
                raise ProtocolFailure('daemon aggregate must be a finite integral number', context=context)
            result.append({'group': dict(alert['group_key'])['host.name'],
                           'value': int(value),
                           'events': sorted(labels[ref['id']] for ref in references)})
    return result


def canonical_sql(response, scenario, rows):
    try:
        return _canonical_sql(response, scenario, rows)
    except (KeyError, TypeError, ValueError, AttributeError, OverflowError) as error:
        raise ProtocolFailure(FailureContext('sql_result', work_id=scenario.rule_id),
                              cause=error) from error


def _canonical_sql(response, scenario, rows):
    context = FailureContext('sql_result', work_id=scenario.rule_id)
    labels = {row['event_id']: f'e{i}' for i, row in enumerate(rows)}
    stamps = {row['event_id']: row['timestamp']*1_000_000 for row in rows}
    queries = response['queries']
    if len(queries) != 1 or queries[0]['rule_id'] != scenario.rule_id or queries[0]['completed'] is not True:
        raise ProtocolFailure('SQL result lacks the expected completed root query', context=context)
    result = []
    for row in queries[0]['rows']:
        if scenario.name == 'detection':
            result.append({'event': labels[row['event_id']]})
        else:
            refs = row['__rsigma_contributions']
            for ref in refs:
                if ref['timestamp'] != stamps[ref['event_id']]:
                    raise IdentityFailure('SQL evidence timestamp differs from observation', context=context)
            value_keys = [key for key in ('event_count', 'distinct_rules') if key in row]
            if len(value_keys) != 1:
                raise ProtocolFailure('unknown SQL aggregate output', context=context)
            result.append({'group': row['host.name'], 'value': row[value_keys[0]],
                           'events': sorted(labels[ref['event_id']] for ref in refs)})
    return result



def assess_coverage(coverage, expected_missing_ids=()):
    context = FailureContext('coverage_assessment')
    if (not isinstance(coverage, dict)
            or any(type(coverage.get(key)) is not bool
                   for key in ('manifest_ready', 'all_accounted', 'all_successful'))
            or not isinstance(coverage.get('problems'), list)
            or any(not isinstance(item, dict) for item in coverage['problems'])):
        raise ProtocolFailure('invalid completeness report', context=context)
    if coverage['all_successful'] and (not coverage['manifest_ready']
                                      or not coverage['all_accounted'] or coverage['problems']):
        raise ProtocolFailure('inconsistent completeness success', context=context)
    expected = [{'event_id': identity, 'stage': 'sql_evaluation',
                 'failure_code': 'completeness.missing_receipt'} for identity in expected_missing_ids]
    actual = [{key: item.get(key) for key in ('event_id', 'stage', 'failure_code')}
              for item in coverage.get('problems', [])]
    comparison = compare_rows(actual, expected)
    complete = coverage.get('all_successful') is True
    return {'matched': coverage.get('manifest_ready') is True and comparison['matched']
            and complete == (not expected),
            'all_data_processed': complete, 'expected_gaps': expected,
            'problems': comparison}


def recover_periodic(args, endpoint, token, database, scenario, base, rows, delivered, audit):
    if (scenario.name not in ('count', 'ordered')
            or [row['timestamp'] for row in rows] != [base + value for value in OFFSETS]
            or audit.selected_ordinals != (0, 1, 2, 3)):
        raise SchemaFailure('recovery requires the declared periodic fixture',
                            context=FailureContext('sql_recovery', operation=Operation.READ))
    checkpoints = [(base + offset, [aggregate(['e0', 'e2'])] if offset == 2 else [])
                   for offset in OFFSETS]
    return recover_sql_inventory(args, endpoint, token, database, scenario, rows, delivered,
                                 audit, checkpoints)


def recover_late_window(args, endpoint, token, database, scenario, base, rows, delivered, audit):
    if (scenario.name != 'count'
            or [row['timestamp'] for row in rows] != [base + value for value in (10, 0, 11, 20)]
            or audit.selected_ordinals != (0, 1, 2)):
        raise SchemaFailure('recovery requires the declared late-window fixture',
                            context=FailureContext('sql_recovery', operation=Operation.READ))
    checkpoints = [(base, []), (base + 10, []), (base + 11, [aggregate(['e0', 'e2'])])]
    return recover_sql_inventory(args, endpoint, token, database, scenario, rows, delivered,
                                 audit, checkpoints)


def recover_sql_inventory(args, endpoint, token, database, scenario, rows, delivered, audit, checkpoints):
    """Re-evaluate this finite inventory at its original event times, without writes.

    The original periodic evidence remains separate. Only absent SQL read receipts
    are admitted here; uncertain ingestion or daemon effects require reconciliation
    by their owners, never a resend through this recovery path.
    Callers supply independent checkpoint expectations from the declared fixture.
    """
    context = FailureContext('sql_recovery', operation=Operation.READ)
    initial = audit.report()
    verified = selection(initial, initial['replay_manifest'], args.output)
    if (not verified['items']
            or any(item['stage'] != 'sql_evaluation'
                   or item['failure_code'] != 'completeness.missing_receipt'
                   or item['attempt_id'] is not None
                   for item in verified['items'])):
        raise SchemaFailure('recovery requires the finite original inventory and missing SQL reads', context=context)
    for name, evidence in (('initial-coverage.json', initial),
                           ('initial-replay.json', initial['replay_manifest'])):
        path = audit.directory / name
        if path.exists():
            raise IdentityFailure('recovery evidence already exists; retain the original attempt', context=context)
        write(path, evidence)
    # Validate every delivery against the normalized occurrence before retaining
    # physical multiplicities. The SQL view intentionally deduplicates exact
    # retransmissions; checking that view alone would hide extra physical writes.
    selected_rows = [rows[ordinal] for ordinal in audit.selected_ordinals]
    audit._eligible(max(row['timestamp'] for row in selected_rows), 'detection', delivered)
    expected_inventory = [{'event_id': row['event_id'], 'timestamp': row['timestamp'] * 1_000_000,
                           'data': canonical_json(row)} for row in delivered]
    if {row['event_id'] for row in delivered} != {row['event_id'] for row in selected_rows}:
        raise IdentityFailure('recovery inventory omits an admitted occurrence', context=context)

    def inventory(label):
        raw = sql(endpoint, token,
                  f'SELECT event_id,toUnixTimestamp64Micro(timestamp) AS timestamp,data '
                  f'FROM {database}.deliveries ORDER BY event_id '
                  'SETTINGS output_format_json_quote_64bit_integers=0 FORMAT JSONEachRow', context=context)
        actual = [json_response(line, context) for line in raw.splitlines() if line.strip()]
        write(audit.directory / f'recovery-inventory-{label}.json', actual)
        if not compare_rows(actual, expected_inventory)['matched']:
            raise IdentityFailure('recovery source differs from the complete admitted inventory', context=context)

    inventory('before')
    result = {'schema': 'pipeline-sql-recovery/1', 'matched': False,
              'policy': 'frozen inventory at original event-time checkpoints',
              'redelivered_inputs': 0, 'published_alerts': False, 'checkpoints': []}
    pending = []
    try:
        for index, (asof, expected) in enumerate(checkpoints):
            step = f'recovery-{index}'
            request = {'rules': scenario.rules, 'database': database,
                       'as_of_unix_micros': asof * 1_000_000}
            audit.sql_begin(step, asof, 'correlation', selected_rows)
            pending.append((step, asof))
            query_context = FailureContext('sql_evaluation', attempt_id=f'q{step}', operation=Operation.READ)
            raw = command([args.query], audit.directory / f'query-{step}',
                          stdin=json.dumps(request).encode(), timeout=90, context=query_context)
            actual = canonical_sql(json_response(raw, query_context), scenario, rows)
            comparison = compare_rows(actual, expected)
            result['checkpoints'].append({'event_time': asof, 'sql_rows': actual,
                                           'expected_rows': expected, 'comparison': comparison})
            if not comparison['matched']:
                raise ProtocolFailure('recovery query disagrees with declared event-time results', context=query_context)
        inventory('after')
        for step, asof in pending:
            audit.sql_completed(step, asof, 'correlation', selected_rows)
        result['matched'] = audit.report()['all_successful']
        if not result['matched']:
            raise ProtocolFailure('recovery leaves unresolved occurrence evidence', context=context)
    except BaseException as error:
        failure = from_exception(error, context)
        result['error'] = failure.to_record().to_dict()
        for step, asof in pending:
            # Verified receipts are immutable. A later reporting failure must not
            # turn completed reads into failed effects.
            if not any(receipt['stage'] == 'sql_evaluation'
                       and receipt['attempt_id'] == f'q{step}' and receipt['outcome'] == 'verified'
                       for receipt in audit.to_dict()['receipts']):
                audit.sql_failed(failure, step, asof, 'correlation', selected_rows)
        if failure is error:
            raise
        raise failure from error
    finally:
        write(audit.directory / 'recovery.json', result)
    return result


def finalize_case(case, report, directory, output, audit, cleanup_actions, primary_error=None):
    """Attempt every cleanup and retain failures before rethrowing incomplete work."""
    failures = [] if primary_error is None else [primary_error]
    cleanup_errors = []

    def capture(error, stage):
        failure = from_exception(error, FailureContext(stage, object_ref=str(directory),
                                                       operation=Operation.WRITE))
        failures.append(failure)
        return failure.to_record().to_dict()

    def mark_incomplete():
        if failures:
            case['matched'] = False
            case['status'] = report['status'] = 'incomplete'
            report['all_data_processed'] = False
            case['error'] = failures[0].to_record().to_dict()
            case['errors'] = [failure.to_record().to_dict() for failure in failures]

    for stage, cleanup in cleanup_actions:
        try:
            cleanup()
        except BaseException as error:
            cleanup_errors.append(capture(error, stage))
    if cleanup_errors:
        case['cleanup_errors'] = cleanup_errors
    try:
        case['coverage'] = audit.report()
    except BaseException as error:
        capture(error, 'coverage_report')
        case['coverage'] = {'manifest_ready': False, 'all_accounted': False,
                            'all_successful': False, 'problems': []}
    mark_incomplete()
    for path, value in ((Path(directory) / 'comparison.json', case),
                        (Path(output) / 'report.json', report)):
        try:
            write(path, value)
        except BaseException as error:
            capture(error, 'report_write')
            mark_incomplete()
    if len(failures) == 1:
        raise failures[0]
    if failures:
        combined = UnexpectedFailure(FailureContext('case_finalization', object_ref=str(directory),
                                                    operation=Operation.WRITE), cause=failures[0])
        combined.exceptions = tuple(failures[1:])
        raise combined from failures[0]


def run_case(args, endpoint, token, scenario, variant, mode, report):
    name = f'{scenario.name}-{variant}-{mode}'
    directory = args.output / name
    directory.mkdir()
    base = int(time.time()) + 600
    rules = directory / 'rules.yml'
    rules.write_text(scenario.rules)
    kind = 'detection' if scenario.name == 'detection' else 'correlation'
    ledger = DeliveryLedger(profile='exploratory', kind=kind)
    audit = CaseAudit(directory)
    database = 'pipeline_' + uuid.uuid4().hex
    daemon = Daemon(args.rsigma, directory, rules)
    case = {'name': name, 'scenario': scenario.name, 'variant': variant,
            'mode': mode, 'base_event_time': base,
            'execution_contract': execution_contract(digest(rules), kind=kind),
            'checkpoints': [], 'matched': False}
    report['cases'].append(case)
    database_attempted = False
    delivered = []
    primary_failure = None
    try:
        rows = normalize(args.normalizr, scenario, directory, base, audit=audit)
        database_attempted = True
        sql(endpoint, token, f'CREATE DATABASE {database}')
        sql(endpoint, token, f"CREATE TABLE {database}.deliveries (event_id String, timestamp DateTime64(6, 'UTC'), data String) ENGINE=MergeTree ORDER BY event_id")
        sql(endpoint, token, f'CREATE VIEW {database}.events AS SELECT DISTINCT event_id,timestamp,data FROM {database}.deliveries')
        daemon.start()
        expectations = expected_sql(scenario.name, variant)
        for step, (index, offset, restart, checkpoint) in enumerate(deliveries(variant)):
            if restart:
                daemon.stop()
                daemon.start()
            event, attempt = rows[index], f'd{step}'
            admission = ledger.admit(event, base+offset)
            context = audit.begin('daemon_evaluation', index, attempt)
            try:
                timing = daemon.send(event, context=context)
                proof = directory / f'processed-{step}.json'
                write(proof, {'event_id': event['event_id'], 'generation': daemon.generation, **timing})
                audit.verified('daemon_evaluation', index, attempt, proof,
                               'isolated_single_event_processing_counter')
            except BaseException as error:
                audit.failed('daemon_evaluation', index, attempt, error)
                raise
            record = {'event_id': event['event_id'], 'timestamp': event['timestamp']*1_000_000,
                      'data': canonical_json(event)}
            context = audit.begin('sql_ingestion', index, attempt)
            try:
                sql(endpoint, token, f'INSERT INTO {database}.deliveries FORMAT JSONEachRow\n'+json.dumps(record)+'\n', context=context)
                proof = directory / f'insert-{step}.json'
                write(proof, record)
                audit.verified('sql_ingestion', index, attempt, proof, 'successful_isolated_insert_response')
                delivered.append(event)
            except BaseException as error:
                audit.failed('sql_ingestion', index, attempt, error)
                raise
            current = {'step': step, 'event': f'e{index}', 'evaluation_offset': offset,
                       'admission': admission, **timing, 'sql_executed': mode == 'paired' or checkpoint}
            if current['sql_executed']:
                request = {'rules': scenario.rules, 'database': database,
                           'as_of_unix_micros': (base+offset)*1_000_000}
                context = FailureContext('sql_evaluation', attempt_id=f'q{step}', operation=Operation.READ)
                try:
                    audit.sql_begin(step, base+offset, kind, delivered)
                    raw = command([args.query], directory / f'query-{step}',
                                  stdin=json.dumps(request).encode(), timeout=90, context=context)
                    actual = canonical_sql(json_response(raw, context), scenario, rows)
                    audit.sql_completed(step, base+offset, kind, delivered)
                except BaseException as error:
                    audit.sql_failed(error, step, base+offset, kind, delivered)
                    raise
                current.update({'sql': compare_rows(actual, expectations[step]),
                                'sql_rows': actual, 'expected_sql_rows': expectations[step]})
            case['checkpoints'].append(current)
        daemon.stop()
        alerts = daemon.alerts()
        write(directory / 'alerts.json', alerts)
        trace = canonical_daemon(alerts, scenario, rows)
        case['daemon'] = compare_rows(trace, expected_trace(scenario.name, variant))
        case['daemon_rows'] = trace
        coverage = audit.report()
        # Literal schedule coverage: the unqueried positive event has expired
        # by the second periodic correlation snapshot. Detection is unwindowed.
        expected_missing = []
        if mode == 'periodic' and kind == 'correlation':
            expected_missing = [audit.raw_id(0 if variant == 'late' else 2)]
        case['initial_coverage_check'] = assess_coverage(coverage, expected_missing)
        if (expected_missing and not getattr(args, 'literal_periodic', False)
                and case['initial_coverage_check']['matched']
                and case['daemon']['matched']
                and all(point.get('sql', {'matched': True})['matched'] for point in case['checkpoints'])):
            case['recovery'] = recover_periodic(args, endpoint, token, database, scenario,
                                                base, rows, delivered, audit)
            coverage = audit.report()
            expected_missing = []
        case['coverage_check'] = assess_coverage(coverage, expected_missing)
        case['matched'] = case['daemon']['matched'] and case['coverage_check']['matched'] and all(
            point.get('sql', {'matched': True})['matched'] for point in case['checkpoints'])
    except BaseException as error:
        primary_failure = from_exception(error, FailureContext('case', object_ref=str(directory),
                                                               operation=Operation.WRITE))
    finally:
        cleanup = [('daemon_shutdown', daemon.stop)]
        if database_attempted:
            cleanup.append(('sql_cleanup', lambda: sql(endpoint, token, f'DROP DATABASE IF EXISTS {database}')))
        case['transient_failures'] = daemon.transient_failures
        finalize_case(case, report, directory, args.output, audit, cleanup, primary_failure)
    print(name, 'PASS' if case['matched'] else 'FAIL', flush=True)


def campaign(args, report):
    endpoint, token = fixture()
    report['tools'] = {name: {'path': str(path), 'sha256': digest(path)}
                       for name, path in [('normalizr', args.normalizr), ('rsigma', args.rsigma), ('query', args.query)]}
    report['upstream_lock_sha256'] = digest(Path(__file__).resolve().parents[2] / 'upstream.lock.json')
    report['clock'] = 'whole-second controlled event time; accelerated delivery; no capacity claim'
    report['source_identity'] = 'raw deliveries retained; SQL view removes exact retransmissions; daemon keeps them'
    report['resources'] = {'cpu_rss_io': 'not measured; timing covers this finite fixture only'}
    report['periodic_policy'] = ('literal snapshots only' if args.literal_periodic
                                else 'literal snapshots followed by verified event-time recovery')
    for scenario in SCENARIOS:
        for variant in ('nominal', 'late', 'restart'):
            for mode in ('paired', 'periodic'):
                run_case(args, endpoint, token, scenario, variant, mode, report)
    report['summary'] = {'executed': len(report['cases']),
                         'passed': sum(case['matched'] for case in report['cases']),
                         'failed': sum(not case['matched'] for case in report['cases']),
                         'cases_with_coverage_gaps': sum(not case['coverage']['all_successful'] for case in report['cases']),
                         'cases_recovered': sum('recovery' in case and case['recovery']['matched'] for case in report['cases']),
                         'expected_refusals': 0, 'ignored': 0, 'unavailable': 0}
    report['all_data_processed'] = report['summary']['cases_with_coverage_gaps'] == 0
    return 0 if report['summary']['failed'] == 0 else 1


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for flag in ('normalizr', 'rsigma', 'query', 'output'):
        parser.add_argument('--'+flag, type=lambda value: Path(value).resolve(), required=True)
    parser.add_argument('--literal-periodic', action='store_true',
                        help='reproduce the six original periodic gaps without recovery')
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=False)
    report = {'schema': 'pipeline-comparison/5', 'cases': [], 'status': 'running'}
    try:
        result = campaign(args, report)
        report['status'] = ('passed' if report['all_data_processed'] else 'qualified_with_coverage_gaps') if result == 0 else 'failed'
        return result
    except BaseException as error:
        failure = from_exception(error, FailureContext('controller', object_ref=str(args.output), operation=Operation.WRITE))
        report['status'] = 'incomplete'
        report['all_data_processed'] = False
        report['error'] = failure.to_record().to_dict()
        report['summary'] = {'executed': sum('daemon' in case for case in report['cases']),
                             'failed': 1, 'ignored': 0, 'unavailable': int(not report['cases'])}
        raise
    finally:
        write(args.output / 'report.json', report)


if __name__ == '__main__':
    raise SystemExit(main())
