"""Run with unittest; a missing engine is an error, never an implicit skip."""
import collections
import copy
import importlib.util
import json
import os
from pathlib import Path
import re
import shlex
import subprocess
import tempfile
import unittest

HERE = Path(__file__).resolve().parent
IMAGE = 'altinity/clickhouse-server@sha256:aec9534624af9142abe87aab1b51ff5bcca9e74ca3b7e58fead2c1ec5e157cdf'
FIELDS = ['event.action.idx', 'host.name.idx', 'rule.name.idx', 'site.full_name.idx']
NEGATIVES = ['rule_0033', 'rule_0059', 'rule_0083', 'rule_0101', 'rule_0114', 'rule_0145', 'rule_0172', 'rule_0176', 'rule_0196', 'rule_0219', 'rule_0235', 'rule_0300']
HOT = ['rule_0028', 'rule_0105']


def event(identity, **values):
    result = dict.fromkeys(FIELDS, 'zzzz')
    result.update({'event.id': identity, 'tenant': 'tenant-a', 'event.kind': 'alert', '@timestamp': '2026-11-24 12:05:00.000000', 'ingest_ts': '2026-11-24 12:05:00.000000'})
    result.update(values)
    return result


def insert(rows):
    def literal(value):
        if value is None:
            return 'NULL'
        return "'" + value.replace('\\', '\\\\').replace("'", "\\'") + "'"
    columns = list(event(''))
    return 'INSERT INTO detect_ins (' + ', '.join('`' + c + '`' for c in columns) + ') VALUES ' + ','.join('(' + ','.join(literal(row[c]) for c in columns) + ')' for row in rows) + ';\n'


class EngineTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        parent = Path('/tmp/rsigma')
        parent.mkdir(mode=0o700, exist_ok=True)
        if parent.is_symlink() or parent.stat().st_uid != os.getuid():
            raise RuntimeError('Expected owned temporary directory')
        cls.evidence = Path(tempfile.mkdtemp(prefix='corpus-regressions-', dir=parent))
        print('Evidence:', cls.evidence, flush=True)
        cls.original = os.environ.get('CORPUS_ORIGINAL')
        cls.engine = shlex.split(os.environ.get('RSIGMA_CLICKHOUSE_LOCAL', f'docker run -i --rm --network=none --memory=1g --cpus=2 --entrypoint clickhouse {IMAGE} local --max_threads=1 --max_memory_usage=700000000'))
        if cls.original:
            cls.files = {p.name: p.read_text() for p in Path(cls.original).rglob('*.sql')}
            columns = ','.join(f'`{f}` Nullable(String)' for f in FIELDS)
            cls.files['schema.sql'] = f"CREATE TABLE detect_ins (`event.id` String, tenant String, `event.kind` String, `@timestamp` DateTime64(6,'UTC'), ingest_ts DateTime64(6,'UTC'), {columns}) ENGINE=Memory; CREATE VIEW detect AS SELECT * FROM detect_ins; CREATE TABLE alerts (event_id String, ts DateTime64(6,'UTC'), detected_at DateTime, rule_id String) ENGINE=Memory;"
        else:
            spec = importlib.util.spec_from_file_location('corpus_export', HERE / 'export.py')
            cls.exporter = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(cls.exporter)
            cls.exporter.export(cls.evidence / 'export')
            cls.files = {p.name: p.read_text() for p in (cls.evidence / 'export').glob('*.sql')}

    def execute(self, sql, suffix='', wm='2026-11-24 12:00:00', now='2026-11-24 12:10:00', success=True):
        stem = self.evidence / (self._testMethodName + suffix)
        stem.with_suffix('.sql').write_text(sql)
        cmd = self.engine + ['--param_tenant=tenant-a', '--param_wm=' + wm, '--param_now=' + now]
        proc = subprocess.run(cmd, input=sql, text=True, capture_output=True, timeout=180)
        stem.with_suffix('.stdout').write_text(proc.stdout)
        stem.with_suffix('.stderr').write_text(proc.stderr)
        if not success:
            self.assertNotEqual(proc.returncode, 0, 'invalid identity was accepted')
            self.assertIn('CONSTRAINT', proc.stderr)
            return []
        self.assertEqual(proc.returncode, 0, proc.stderr[:3000])
        return [json.loads(line) for line in proc.stdout.splitlines() if line.strip()]

    def query(self, file, suite):
        query = re.sub(r'^--.*\n', '', self.files[file], flags=re.M).strip().rstrip(';')
        query = re.sub(r'\s+SETTINGS max_threads = 8$', '', query)
        return f"SELECT '{suite}' AS suite, event_id, arrayJoin(matched) AS rule_id FROM ({query}) FORMAT JSONEachRow;\n"

    def test_window_and_tenant_scopes_agree(self):
        rows = [event('inside', **{'host.name.idx': 't'}), event('before', ingest_ts='2026-11-24 11:59:59.999999'), event('upper', ingest_ts='2026-11-24 12:10:00.000000'), event('other-tenant', tenant='tenant-b'), event('other-kind', **{'event.kind': 'event'})]
        sql = self.files['schema.sql'] + insert(rows)
        for name, file in [('naive', 'bundle_naif.sql'), ('hot', 'bundle_prefiltre.sql'), ('scheduled', 'planifie.sql')]:
            sql += self.query(file, name)
        rows = self.execute(sql)
        actual = {name: collections.Counter((r['event_id'], r['rule_id']) for r in rows if r['suite'] == name) for name in ('naive', 'hot', 'scheduled')}
        want = collections.Counter(('inside', rule) for rule in NEGATIVES + ['rule_0290'])
        self.assertEqual(actual['naive'], want)
        self.assertEqual(actual['hot'] + actual['scheduled'], want)

    def test_materialized_replay_has_one_logical_alert_per_identity(self):
        for flavor in ('bundle', 'individuelles'):
            with self.subTest(flavor=flavor):
                sql = self.files['schema.sql'] + self.files[f'mv_{flavor}.sql']
                if not self.original:
                    sql += 'SYSTEM STOP MERGES alerts_raw;\n'
                batch = insert([event('replayed', **{'event.action.idx': 'id_rsa'})])
                sql += batch + batch
                sql += 'SELECT event_id, rule_id FROM alerts ORDER BY rule_id FORMAT JSONEachRow;'
                if not self.original:
                    sql += 'SELECT count() AS raw_count FROM alerts_raw FORMAT JSONEachRow;'
                rows = self.execute(sql, '-' + flavor)
                if not self.original:
                    self.assertEqual(rows.pop(), {'raw_count': 4})
                self.assertEqual(rows, [{'event_id': 'replayed', 'rule_id': r} for r in HOT])

    def test_microseconds_and_empty_source(self):
        sql = self.files['schema.sql']
        rows = [event(str(n), ingest_ts=f'2026-11-24 12:00:00.00000{n}', **{'host.name.idx': 't'}) for n in range(5)]
        sql += insert(rows) + self.query('bundle_naif.sql', 'naive') + self.query('bundle_prefiltre.sql', 'hot') + self.query('planifie.sql', 'scheduled')
        output = self.execute(sql, wm='2026-11-24 12:00:00.000001', now='2026-11-24 12:00:00.000003')
        expected = collections.Counter((identity, rule) for identity in ('1', '2') for rule in NEGATIVES + ['rule_0290'])
        self.assertEqual(collections.Counter((r['event_id'], r['rule_id']) for r in output if r['suite'] == 'naive'), expected)
        self.assertEqual(collections.Counter((r['event_id'], r['rule_id']) for r in output if r['suite'] != 'naive'), expected)
        sql = self.files['schema.sql'] + ''.join(self.query(f, f) for f in ('bundle_all.sql', 'bundle_naif.sql', 'bundle_prefiltre.sql', 'planifie.sql'))
        self.assertEqual(self.execute(sql, '-empty'), [])

    def test_empty_null_and_case_semantics_are_preserved(self):
        rows = [event('empty', **dict.fromkeys(FIELDS, '')), event('null', **dict.fromkeys(FIELDS, None)), event('lower', **{'event.action.idx': 'id_rsa'}), event('upper', **{'event.action.idx': 'ID_RSA'})]
        output = self.execute(self.files['schema.sql'] + insert(rows) + self.query('bundle_naif.sql', 'naive'))
        expected = collections.Counter((name, rule) for name in ('empty', 'lower', 'upper') for rule in NEGATIVES)
        expected.update(('lower', rule) for rule in HOT)
        self.assertEqual(collections.Counter((r['event_id'], r['rule_id']) for r in output), expected)

    def test_history_overlap_and_tenant_collision(self):
        for flavor in ('bundle', 'individuelles'):
            sql = self.files['schema.sql'] + insert([event('historical', **{'event.action.idx': 'id_rsa'})])
            sql += self.files[f'mv_{flavor}.sql']
            sql += insert([event('live', **{'event.action.idx': 'id_rsa'}), event('live', tenant='tenant-b', **{'event.action.idx': 'id_rsa'})])
            sql += self.files['backfill.sql'] + self.files['backfill.sql']
            sql += 'SELECT tenant, event_id, rule_id FROM alerts FORMAT JSONEachRow;'
            rows = self.execute(sql, '-' + flavor)
            expected = collections.Counter(('tenant-a', identity, rule) for identity in ('historical', 'live') for rule in NEGATIVES + HOT)
            expected.update(('tenant-b', 'live', rule) for rule in HOT)
            self.assertEqual(collections.Counter((r['tenant'], r['event_id'], r['rule_id']) for r in rows), expected)

    def test_blank_identity_is_rejected(self):
        for field in ('tenant', 'event.id'):
            self.execute(self.files['schema.sql'] + insert([event('ok', **{field: ''})]), '-' + field.replace('.', '-'), success=False)

    def test_prefilter_counts_share_scope_and_empty_ratio_is_null(self):
        sql = self.files['schema.sql'] + self.files['prefilter_only.sql'].rstrip().rstrip(';') + ' FORMAT JSONEachRow;\n'
        sql += insert([event('match', **{'host.name.idx': 't'}), event('neutral'), event('foreign', tenant='tenant-b', **{'host.name.idx': 't'}), event('late', ingest_ts='2026-11-24 12:10:00.000000', **{'host.name.idx': 't'})])
        sql += self.files['prefilter_only.sql'].rstrip().rstrip(';') + ' FORMAT JSONEachRow;\n'
        self.assertEqual(self.execute(sql), [
            {'candidats': 0, 'attribution_candidates': 0, 'broad_only_candidates': 0, 'total': 0, 'pct': None},
            {'candidats': 1, 'attribution_candidates': 0, 'broad_only_candidates': 1, 'total': 2, 'pct': 50},
        ])

    def test_broad_only_event_does_not_evaluate_expensive_predicates(self):
        corpus = copy.deepcopy(self.exporter.load())
        # Fail if the exact attribution block is evaluated for a t-only event.
        # This is an engine-side probe, not a source-text assertion.
        corpus['rules']['rule_0028'] = "throwIf(`event.id` = 'cheap-only', 'expensive branch evaluated')"
        query = self.exporter.select(corpus, corpus['hot'], prefilter=True)
        sql = self.files['schema.sql'] + insert([event('cheap-only', **{'host.name.idx': 't'})])
        sql += query + ' FORMAT JSONEachRow;'
        rows = self.execute(sql)
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]['matched'], ['rule_0290'])

    def test_missing_timestamps_are_rejected(self):
        for field in ('@timestamp', 'ingest_ts'):
            row = event('missing-time')
            del row[field]
            sql = self.files['schema.sql'] + 'INSERT INTO detect_ins FORMAT JSONEachRow\n' + json.dumps(row) + '\n'
            self.execute(sql, '-' + field.replace('@', ''), success=False)

    def test_mixed_null_fields_match_on_both_hot_paths(self):
        rows = [event('null', **dict.fromkeys(FIELDS, None)),
                event('empty', **dict.fromkeys(FIELDS, '')),
                event('id', **(dict.fromkeys(FIELDS, None) | {'event.action.idx': 'id_rsa'})),
                event('t', **(dict.fromkeys(FIELDS, None) | {'host.name.idx': 't'}))]
        expected = collections.Counter([('id', 'rule_0028'), ('id', 'rule_0105'), ('t', 'rule_0290')])
        for flavor in ('bundle', 'individuelles'):
            sql = self.files['schema.sql'] + self.files[f'mv_{flavor}.sql'] + insert(rows)
            sql += self.query('bundle_prefiltre.sql', 'hot')
            sql += "SELECT 'mv' AS suite, event_id, rule_id FROM alerts FORMAT JSONEachRow;"
            output = self.execute(sql, '-' + flavor)
            for suite in ('hot', 'mv'):
                self.assertEqual(collections.Counter((r['event_id'], r['rule_id']) for r in output if r['suite'] == suite), expected)

    def test_mv_guard_skips_expensive_branch_with_insert_setting(self):
        corpus = copy.deepcopy(self.exporter.load())
        corpus['rules']['rule_0028'] = "throwIf(`event.id` = 'cheap-only', 'expensive branch evaluated')"
        files = self.exporter.render(corpus)
        sql = files['schema.sql'] + files['mv_bundle.sql']
        sql += "SET short_circuit_function_evaluation = 'force_enable';\n"
        sql += insert([event('cheap-only', **{'host.name.idx': 't'})])
        sql += 'SELECT event_id, rule_id FROM alerts FORMAT JSONEachRow;'
        self.assertEqual(self.execute(sql), [{'event_id': 'cheap-only', 'rule_id': 'rule_0290'}])

    def test_full_backfill_repairs_a_failed_hot_write(self):
        sql = self.files['schema.sql'] + self.files['mv_bundle.sql']
        # Force a target failure while retaining the source to exercise the
        # recovery boundary. The exporter never enables ignore_errors itself.
        sql += "SET materialized_views_ignore_errors = 1;\n"
        sql += "ALTER TABLE alerts_raw ADD CONSTRAINT injected_failure CHECK event_id != 'recover';\n"
        sql += insert([event('recover', **{'event.action.idx': 'id_rsa'})])
        sql += "ALTER TABLE alerts_raw DROP CONSTRAINT injected_failure;\n"
        sql += "SET materialized_views_ignore_errors = 0;\n"
        sql += "SELECT count() AS retained FROM detect_ins FORMAT JSONEachRow;\n"
        sql += self.files['scheduled_insert.sql']
        sql += "SELECT countIf(rule_id IN ('rule_0028','rule_0105')) AS hot FROM alerts FORMAT JSONEachRow;\n"
        sql += self.files['backfill.sql']
        sql += "SELECT countIf(rule_id IN ('rule_0028','rule_0105')) AS hot FROM alerts FORMAT JSONEachRow;\n"
        self.assertEqual(self.execute(sql), [{'retained': 1}, {'hot': 0}, {'hot': 2}])

    def test_rule_versions_do_not_collapse_each_other(self):
        sql = self.files['schema.sql'] + self.files['mv_bundle.sql']
        sql += insert([event('same', **{'event.action.idx': 'id_rsa'})])
        sql += "INSERT INTO alerts_raw SELECT * REPLACE ('previous-version' AS rule_version) FROM alerts;\n"
        sql += "SELECT rule_id, count() AS n FROM alerts GROUP BY rule_id ORDER BY rule_id FORMAT JSONEachRow;"
        self.assertEqual(self.execute(sql), [{'rule_id': rid, 'n': 2} for rid in HOT])

    def test_all_300_rules_and_both_mv_forms_agree(self):
        corpus = json.loads((HERE / 'corpus.json').read_text())
        # Construct one witness per supplied conjunction. Expected identity of
        # each witness is literal: positive-rule_N must match rule_N.
        witnesses = []
        for rid, expr in corpus['rules'].items():
            row = event('positive-' + rid)
            seen = set()
            for term in expr.split(' AND '):
                m = re.fullmatch(r"`([^`]+)` (!=|=) '([^']*)'", term)
                if m:
                    field, op, literal = m.groups()
                    value = literal if op == '=' else 'zzzz'
                else:
                    m = re.fullmatch(r"(position|startsWith|endsWith|match)\(`([^`]+)`, '([^']*)'\)( > 0)?", term)
                    self.assertIsNotNone(m, term)
                    op, field, literal, _ = m.groups()
                    value = {'position': lambda: 'zz' + literal + 'zz', 'startsWith': lambda: literal + 'zz', 'endsWith': lambda: 'zz' + literal, 'match': lambda: 'zz' + literal[2:-2].replace('.', 'X') + 'zz'}[op]()
                self.assertNotIn(field, seen)
                seen.add(field)
                row[field] = value
            witnesses.append(row)
        for flavor in ('bundle', 'individuelles'):
            with self.subTest(flavor=flavor):
                sql = self.files['schema.sql'] + self.files[f'mv_{flavor}.sql'] + insert(witnesses)
                for name, file in [('naive', 'bundle_naif.sql'), ('hot', 'bundle_prefiltre.sql'), ('scheduled', 'planifie.sql')]:
                    sql += self.query(file, name)
                sql += "SELECT 'mv' AS suite, event_id, rule_id FROM alerts FORMAT JSONEachRow;\n"
                sql += self.files['scheduled_insert.sql'] + self.files['scheduled_insert.sql']
                sql += "SELECT 'complete' AS suite, event_id, rule_id FROM alerts FORMAT JSONEachRow;\n"
                rows = self.execute(sql, '-' + flavor)
                actual = {suite: collections.Counter((r['event_id'], r['rule_id']) for r in rows if r['suite'] == suite) for suite in ('naive', 'hot', 'scheduled', 'mv', 'complete')}
                for rid in corpus['rules']:
                    self.assertEqual(actual['naive']['positive-' + rid, rid], 1)
                self.assertEqual(actual['naive'], actual['hot'] + actual['scheduled'])
                self.assertEqual(actual['hot'], actual['mv'])
                self.assertEqual(actual['naive'], actual['complete'])


if __name__ == '__main__':
    unittest.main()
