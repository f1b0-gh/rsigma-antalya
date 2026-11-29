#!/usr/bin/env python3
"""Real event-time boundary campaign with independently specified expectations."""
import argparse
import json
from pathlib import Path
import time
import uuid

from contract import DeliveryLedger, canonical_json, compare_rows, execution_contract
from audit import CaseAudit
from failures import FailureContext, Operation, ProtocolFailure, from_exception
from normalization import digest, normalize
from run import assess_coverage, canonical_daemon, canonical_sql, fixture, recover_late_window, sql, write
from runtime import Daemon, command, http, json_response
from scenarios import ACCESS, COUNT, Scenario, aggregate


SCENARIO = Scenario('count', ACCESS + '---\n' + COUNT,
                    '641fc1f8-5a3a-4449-bc5c-169d363dc003', (2, 2, 2, 2))

# All labels refer to normalized occurrence order. The fourth observation is
# normalized and verified but never delivered. Expectations are literal fixtures,
# not a second implementation of either engine's window maintenance.
CASES = {
    'exact-cutoff': {
        'offsets': [0, 5, 6, 20], 'evaluation_offsets': [0, 5, 6],
        'base_shift': 600, 'restart_before': None, 'relation': 'agreement',
        'purpose': 'retain the inclusive cutoff, then expire the older occurrence',
        'daemon': [aggregate(['e0', 'e1']), aggregate(['e1', 'e2'])],
        'sql': [[], [aggregate(['e0', 'e1'])], [aggregate(['e1', 'e2'])]],
    },
    'late-outside-window': {
        'offsets': [10, 0, 11, 20], 'evaluation_offsets': [10, 10, 11],
        'base_shift': 600, 'restart_before': None, 'relation': 'agreement', 'delivery_profile': 'exploratory',
        'purpose': 'exclude expired late input without rewinding the evaluation watermark',
        'daemon': [aggregate(['e0', 'e2'])],
        'sql': [[], [], [aggregate(['e0', 'e2'])]],
    },
    'historical-restore': {
        'offsets': [0, 5, 11, 20], 'evaluation_offsets': [0, 5, 11],
        'base_shift': -3600, 'restart_before': 1, 'relation': 'agreement',
        'purpose': 'restore historical state without wall-clock expiry, then expire by incoming time',
        'daemon': [aggregate(['e0', 'e1'])],
        'sql': [[], [aggregate(['e0', 'e1'])], []],
    },
}

TIME_POLICY = {
    'precision': 'whole UTC seconds; SQL transport uses exact integer microseconds',
    'daemon': 'monotone maximum of timestamped inputs and explicit eviction times',
    'daemon_retention': 'inclusive [watermark minus 5s, watermark]; expire all positions, retain arrival order',
    'sql': 'inclusive [evaluation time minus 5s, evaluation time]',
    'restore': 'correlation snapshot import does not expire against wall clock',
}


def compare_case(name, daemon_rows, sql_checkpoints, restored_entries=None):
    case = CASES[name]
    if len(sql_checkpoints) != len(case['sql']):
        raise ProtocolFailure('window comparison requires every SQL checkpoint',
                              context=FailureContext('window_comparison'))
    daemon = compare_rows(daemon_rows, case['daemon'])
    checkpoints = [compare_rows(actual, expected)
                   for actual, expected in zip(sql_checkpoints, case['sql'])]
    restore = {'required': case['restart_before'] is not None,
               'expected_entries': 1, 'observed_entries': restored_entries}
    restore['matched'] = not restore['required'] or (
        type(restored_entries) is int and restored_entries == 1)
    return {'matched': daemon['matched'] and restore['matched']
            and all(point['matched'] for point in checkpoints),
            'daemon': daemon, 'sql': checkpoints, 'restore': restore,
            'relation': case['relation']}


def run_window_case(args, endpoint, token, name, definition, report):
    directory = args.output / name
    directory.mkdir()
    base = int(time.time()) + definition['base_shift']
    rules = directory / 'rules.yml'
    rules.write_text(SCENARIO.rules)
    profile = definition.get('delivery_profile', 'ordered')
    ledger = DeliveryLedger(profile=profile, kind='correlation')
    audit = CaseAudit(directory, selected_ordinals=[0, 1, 2])
    case = {'name': name, 'status': 'running', 'matched': False, 'all_data_processed': False,
            'definition': definition, 'base_event_time': base,
            'checkpoints': [], 'time_policy': TIME_POLICY, 'delivery_profile': profile,
            'execution_contract': execution_contract(digest(rules), kind='correlation')}
    report['cases'].append(case)
    database = 'pipeline_' + uuid.uuid4().hex
    daemon = Daemon(args.rsigma, directory, rules)
    database_attempted = False
    sql_rows, delivered = [], []
    restored_entries = None
    primary = None
    try:
        write(directory / 'manifest.json', case)
        rows = normalize(args.normalizr, SCENARIO, directory, base,
                         offsets=definition['offsets'], audit=audit)
        database_attempted = True
        sql(endpoint, token, f'CREATE DATABASE {database}')
        sql(endpoint, token, f"CREATE TABLE {database}.deliveries (event_id String, timestamp DateTime64(6, 'UTC'), data String) ENGINE=MergeTree ORDER BY event_id")
        sql(endpoint, token, f'CREATE VIEW {database}.events AS SELECT DISTINCT event_id,timestamp,data FROM {database}.deliveries')
        daemon.start()
        for step, offset in enumerate(definition['evaluation_offsets']):
            if step == definition['restart_before']:
                daemon.stop()
                daemon.start()
                context = FailureContext('daemon_restore', operation=Operation.READ)
                state = json_response(http(daemon.url + '/api/v1/correlations/state', context=context), context)
                write(directory / 'restored-state.json', state)
                entries = [group['entries'] for group in state['groups']]
                if any(type(value) is not int or value < 0 for value in entries):
                    raise ProtocolFailure('invalid restored correlation entry counts', context=context)
                restored_entries = sum(entries)
            event, attempt = rows[step], f'd{step}'
            admission = ledger.admit(event, base + offset)
            context = audit.begin('daemon_evaluation', step, attempt)
            try:
                timing = daemon.send(event, context=context)
                proof = directory / f'processed-{step}.json'
                write(proof, {'event_id': event['event_id'], 'generation': daemon.generation, **timing})
                audit.verified('daemon_evaluation', step, attempt, proof,
                               'isolated_single_event_processing_counter')
            except BaseException as error:
                audit.failed('daemon_evaluation', step, attempt, error)
                raise
            record = {'event_id': event['event_id'],
                      'timestamp': event['timestamp'] * 1_000_000, 'data': canonical_json(event)}
            context = audit.begin('sql_ingestion', step, attempt)
            try:
                sql(endpoint, token, f'INSERT INTO {database}.deliveries FORMAT JSONEachRow\n'
                    + json.dumps(record) + '\n', context=context)
                proof = directory / f'insert-{step}.json'
                write(proof, record)
                audit.verified('sql_ingestion', step, attempt, proof, 'successful_isolated_insert_response')
                delivered.append(event)
            except BaseException as error:
                audit.failed('sql_ingestion', step, attempt, error)
                raise
            request = {'rules': SCENARIO.rules, 'database': database,
                       'as_of_unix_micros': (base + offset) * 1_000_000}
            write(directory / f'query-{step}-request.json', request)
            context = FailureContext('sql_evaluation', attempt_id=f'q{step}', operation=Operation.READ)
            try:
                audit.sql_begin(step, base + offset, 'correlation', delivered)
                raw = command([args.query], directory / f'query-{step}',
                              stdin=json.dumps(request).encode(), timeout=90, context=context)
                actual = canonical_sql(json_response(raw, context), SCENARIO, rows)
                audit.sql_completed(step, base + offset, 'correlation', delivered)
            except BaseException as error:
                audit.sql_failed(error, step, base + offset, 'correlation', delivered)
                raise
            sql_rows.append(actual)
            case['checkpoints'].append({
                'step': step, 'event': f'e{step}', 'event_id': event['event_id'],
                'event_time': event['timestamp'], 'evaluation_time': base + offset,
                'admission': admission,
                'sql_rows': actual, 'expected_sql_rows': definition['sql'][step], **timing})
        daemon.stop()
        alerts = daemon.alerts()
        write(directory / 'alerts.json', alerts)
        trace = canonical_daemon(alerts, SCENARIO, rows)
        case['daemon_rows'] = trace
        case['comparison'] = compare_case(name, trace, sql_rows, restored_entries)
        expected_missing = [audit.raw_id(1)] if name == 'late-outside-window' else []
        case['initial_coverage_check'] = assess_coverage(audit.report(), expected_missing)
        if (expected_missing and not getattr(args, 'literal_windows', False)
                and case['initial_coverage_check']['matched'] and case['comparison']['matched']):
            case['recovery'] = recover_late_window(args, endpoint, token, database, SCENARIO,
                                                  base, rows, delivered, audit)
            expected_missing = []
        case['coverage_check'] = assess_coverage(audit.report(), expected_missing)
        case['all_data_processed'] = case['coverage_check']['all_data_processed']
        case['matched'] = case['comparison']['matched'] and case['coverage_check']['matched']
        case['status'] = ('passed' if case['all_data_processed'] else 'qualified_with_coverage_gaps') if case['matched'] else 'failed'
    except BaseException as error:
        primary = from_exception(error, FailureContext('window_case', object_ref=str(directory), operation=Operation.WRITE))
        case['error'] = primary.to_record().to_dict()
    finally:
        cleanups = [('daemon_cleanup', daemon.stop)]
        if database_attempted:
            cleanups.append(('database_cleanup', lambda: sql(endpoint, token, f'DROP DATABASE IF EXISTS {database}')))
        for stage, cleanup in cleanups:
            try:
                cleanup()
            except BaseException as error:
                failure = from_exception(error, FailureContext(stage, object_ref=str(directory), operation=Operation.WRITE))
                case.setdefault('cleanup_errors', []).append(failure.to_record().to_dict())
                if primary is None:
                    primary = failure
        try:
            case['coverage'] = audit.report()
        except BaseException as error:
            failure = from_exception(error, FailureContext('coverage_report', object_ref=str(directory), operation=Operation.WRITE))
            case.setdefault('cleanup_errors', []).append(failure.to_record().to_dict())
            case['coverage'] = audit.to_dict()
            if primary is None:
                primary = failure
        if primary is not None:
            case.update(status='incomplete', matched=False, all_data_processed=False)
            case.setdefault('error', primary.to_record().to_dict())
        write(directory / 'comparison.json', case)
        write(args.output / 'report.json', report)
    if primary is not None:
        raise primary
    print(name, 'PASS' if case['matched'] else 'FAIL', flush=True)


def campaign(args, report):
    endpoint, token = fixture()
    report['tools'] = {name: {'path': str(path), 'sha256': digest(path)}
                       for name, path in [('normalizr', args.normalizr),
                                          ('rsigma', args.rsigma), ('query', args.query)]}
    report['upstream_lock_sha256'] = digest(Path(__file__).resolve().parents[2] / 'upstream.lock.json')
    report['time_policy'] = TIME_POLICY
    report['scope'] = 'three finite window cases; graceful restore; no capacity or crash-durability claim'
    report['recovery_policy'] = ('literal windows only' if args.literal_windows
                                 else 'verified original-event-time recovery for expired late input')
    for name, definition in CASES.items():
        run_window_case(args, endpoint, token, name, definition, report)
    report['summary'] = {
        'executed': len(report['cases']),
        'passed': sum(case['matched'] for case in report['cases']),
        'failed': sum(not case['matched'] for case in report['cases']),
        'cases_with_coverage_gaps': sum(not case['coverage']['all_successful'] for case in report['cases']),
        'cases_recovered': sum('recovery' in case and case['recovery']['matched'] for case in report['cases']),
        'expected_refusals': 0, 'ignored': 0, 'unavailable': 0,
    }
    report['all_data_processed'] = report['summary']['cases_with_coverage_gaps'] == 0
    return 0 if report['summary']['failed'] == 0 else 1


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for flag in ('normalizr', 'rsigma', 'query', 'output'):
        parser.add_argument('--' + flag, type=lambda value: Path(value).resolve(), required=True)
    parser.add_argument('--literal-windows', action='store_true',
                        help='retain the original expired late-input coverage gap without recovery')
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=False)
    report = {'schema': 'pipeline-window-boundaries/4', 'cases': [], 'status': 'running'}
    try:
        result = campaign(args, report)
        report['status'] = ('passed' if report['all_data_processed'] else 'qualified_with_coverage_gaps') if result == 0 else 'failed'
        return result
    except BaseException as error:
        report['status'] = 'incomplete'
        report['all_data_processed'] = False
        report['error'] = from_exception(error, FailureContext('window_controller', object_ref=str(args.output),
                                                               operation=Operation.WRITE)).to_record().to_dict()
        report['summary'] = {
            'executed': sum('comparison' in case for case in report['cases']),
            'failed': 1, 'expected_refusals': 0, 'ignored': 0,
            'unavailable': int(not report['cases']),
        }
        raise
    finally:
        write(args.output / 'report.json', report)


if __name__ == '__main__':
    raise SystemExit(main())
