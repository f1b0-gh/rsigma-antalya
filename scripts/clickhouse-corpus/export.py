#!/usr/bin/env python3
"""Export the supplied synthetic SQL corpus with bounded replay semantics.

This exports checked-in SQL fixtures, not arbitrary SQL or Sigma rules. It never
contacts an engine. All installations target an empty, dedicated database.
"""
import argparse
import hashlib
import json
from pathlib import Path
import re

HERE = Path(__file__).resolve().parent
FIELDS = ('event.action.idx', 'host.name.idx', 'rule.name.idx', 'site.full_name.idx')
CONTRACT = 'rsigma-synthetic-sql-corpus/2'
BROAD_RULE = 'rule_0290'
SCOPE = "tenant = {tenant:String} AND `event.kind` = 'alert' AND ingest_ts >= {wm:DateTime64(6, 'UTC')} AND ingest_ts < {now:DateTime64(6, 'UTC')}"


def atoms(expression):
    result = []
    for term in expression.split(' AND '):
        eq = re.fullmatch(r"`([^`]+)` (!=|=) '([^'\\]*)'", term)
        fn = re.fullmatch(r"(position|startsWith|endsWith|match)\(`([^`]+)`, '([^'\\]*)'\)( > 0)?", term)
        if eq:
            field, op, literal = eq.groups()
        elif fn and (fn[1] == 'position') == bool(fn[4]):
            op, field, literal, _ = fn.groups()
        else:
            raise ValueError(f'Unsupported predicate grammar: {term}')
        if field not in FIELDS:
            raise ValueError(f'Unknown predicate field: {field}')
        result.append((op, field, literal))
    return result


def anchors(expression):
    if not expression.startswith('(') or not expression.endswith(')'):
        raise ValueError('Expected parenthesized positive OR prefilter')
    equalities, needles = {}, {}
    for term in re.split(r'\s+OR\s+', expression[1:-1].strip()):
        eq = re.fullmatch(r'`([^`]+)` IN \((.*)\)', term)
        fn = re.fullmatch(r'multiSearchAny\(`([^`]+)`, \[(.*)\]\)', term)
        match = eq or fn
        if not match or match[1] not in FIELDS:
            raise ValueError(f'Unsupported prefilter grammar: {term}')
        items = match[2]
        if not re.fullmatch(r"'[^'\\]*'(?:,\s*'[^'\\]*')*", items):
            raise ValueError('Unsupported prefilter literal list')
        values = re.findall(r"'([^']*)'", items)
        if fn and '' in values:
            # ClickHouse multiSearchAny('', ['']) is false, unlike Python's
            # substring relation or SQL position('', ''). It proves nothing.
            raise ValueError('Empty search needle is not a valid anchor')
        target = equalities if eq else needles
        target.setdefault(match[1], []).extend(values)
    return equalities, needles


def anchored(terms, equalities, needles):
    return any(
        (op == '=' and literal in equalities.get(field, [])) or
        (op in ('=', 'position', 'startsWith', 'endsWith') and
         any(needle in literal for needle in needles.get(field, [])))
        for op, field, literal in terms
    )


def selective_prefilter(corpus):
    equalities, needles = anchors(corpus['prefilter'])
    needles['host.name.idx'] = [n for n in needles['host.name.idx'] if n != 't']
    clauses = []
    for field, values in equalities.items():
        clauses.append(f"`{field}` IN (" + ', '.join("'" + v + "'" for v in values) + ')')
    for field, values in needles.items():
        if values:
            clauses.append(f"multiSearchAny(`{field}`, [" + ', '.join("'" + v + "'" for v in values) + '])')
    return '(' + '\n OR '.join(clauses) + ')'


def validate(corpus):
    rules, hot = corpus['rules'], corpus['hot']
    if set(rules) != {f'rule_{i:04}' for i in range(1, 301)}:
        raise ValueError('Expected the complete 300-rule corpus')
    if len(hot) != 263 or len(set(hot)) != len(hot) or not set(hot) <= rules.keys():
        raise ValueError('Invalid hot/scheduled partition')
    parsed = {rid: atoms(expr) for rid, expr in rules.items()}
    equalities, needles = anchors(corpus['prefilter'])
    for rid in hot:
        if not anchored(parsed[rid], equalities, needles):
            raise ValueError(f'No proven necessary prefilter anchor for {rid}')
    if BROAD_RULE not in hot or parsed[BROAD_RULE] != [('position', 'host.name.idx', 't')]:
        raise ValueError('The separately evaluated broad rule changed')
    equalities, needles = anchors(selective_prefilter(corpus))
    for rid in hot:
        if rid != BROAD_RULE and not anchored(parsed[rid], equalities, needles):
            raise ValueError(f'No selective anchor for {rid}')


def load():
    corpus = json.loads((HERE / 'corpus.json').read_text())
    validate(corpus)
    return corpus


def version(corpus):
    semantics = {key: corpus[key] for key in ('rules', 'hot', 'prefilter')}
    semantics['contract'] = CONTRACT
    return hashlib.sha256(json.dumps(semantics, sort_keys=True).encode()).hexdigest()


def select(corpus, ids, *, source='detect', scope=SCOPE, prefilter=False):
    def matches(selected):
        predicates = ',\n      '.join(f"if({corpus['rules'][rid]}, '{rid}', '')" for rid in selected)
        return f"arrayFilter(x -> x != '', [\n      {predicates}\n    ])"
    where = scope
    matched = matches(ids)
    settings = ''
    if prefilter:
        gate = selective_prefilter(corpus)
        broad = corpus['rules'][BROAD_RULE]
        where += f'\n    AND (ifNull({gate}, 0) OR ifNull({broad}, 0))'
        exact = matches([rid for rid in ids if rid != BROAD_RULE])
        matched = f"arraySort(arrayConcat(if(ifNull({gate}, 0), {exact}, []), if(ifNull({broad}, 0), ['{BROAD_RULE}'], [])))"
        settings = " SETTINGS short_circuit_function_evaluation = 'force_enable'"
    return f"""SELECT tenant, event_id, ts, matched FROM (
  SELECT tenant, `event.id` AS event_id, `@timestamp` AS ts,
    {matched} AS matched
  FROM {source}
  WHERE {where}
) WHERE notEmpty(matched){settings}"""


def alert_select(query, revision):
    return f"""SELECT tenant, event_id, ts, arrayJoin(matched) AS rule_id,
  '{revision}' AS rule_version, now64(6, 'UTC') AS detected_at
FROM ({query})"""


def render(corpus):
    revision = version(corpus)
    all_ids = list(corpus['rules'])
    hot = corpus['hot']
    cold = [rid for rid in all_ids if rid not in hot]
    columns = ',\n  '.join(f'`{field}` Nullable(String)' for field in FIELDS)
    schema = f"""-- Dedicated empty database; intentionally fail if already installed.
-- .idx values are canonical inputs: preserve NULL, empty string and case.
CREATE TABLE detect_ins (
  tenant String,
  `event.id` String,
  `event.kind` String,
  `@timestamp` Nullable(DateTime64(6, 'UTC')),
  ingest_ts Nullable(DateTime64(6, 'UTC')),
  {columns},
  CONSTRAINT tenant_required CHECK notEmpty(tenant),
  CONSTRAINT event_identity_required CHECK notEmpty(`event.id`),
  CONSTRAINT event_timestamp_required CHECK isNotNull(`@timestamp`),
  CONSTRAINT ingest_timestamp_required CHECK isNotNull(ingest_ts)
) ENGINE=MergeTree ORDER BY (tenant, assumeNotNull(ingest_ts), `event.id`);
CREATE VIEW detect AS SELECT * FROM detect_ins;
CREATE TABLE alerts_raw (
  tenant String,
  event_id String,
  ts DateTime64(6, 'UTC'),
  rule_id String,
  rule_version String,
  detected_at DateTime64(6, 'UTC')
) ENGINE=ReplacingMergeTree ORDER BY (tenant, rule_version, event_id, rule_id);
-- Consumers MUST read alerts, not alerts_raw. FINAL deduplicates before merges.
CREATE VIEW alerts AS SELECT * FROM alerts_raw FINAL;
"""
    naive = select(corpus, all_ids)
    hot_query = select(corpus, hot, prefilter=True)
    scheduled = select(corpus, cold)
    streaming = select(corpus, hot, source='detect_ins', scope="`event.kind` = 'alert'", prefilter=True)
    files = {
        'schema.sql': schema,
        'bundle_all.sql': '-- Comparable all-rule reference: same category, tenant and window.\n' + naive + ';\n',
        'bundle_naif.sql': naive + ';\n',
        'bundle_prefiltre.sql': hot_query + ';\n',
        'planifie.sql': scheduled + ';\n',
        'backfill.sql': 'INSERT INTO alerts_raw (tenant, event_id, ts, rule_id, rule_version, detected_at)\n' + alert_select(naive, revision) + ';\n',
        'scheduled_insert.sql': 'INSERT INTO alerts_raw (tenant, event_id, ts, rule_id, rule_version, detected_at)\n' + alert_select(scheduled, revision) + ';\n',
        'mv_bundle.sql': 'CREATE MATERIALIZED VIEW mv_bundle TO alerts_raw AS\n' + alert_select(streaming, revision) + ';\n',
    }
    views = []
    for rid in hot:
        query = select(corpus, [rid], source='detect_ins', scope="`event.kind` = 'alert'")
        views.append(f'CREATE MATERIALIZED VIEW mv_{rid} TO alerts_raw AS\n' + alert_select(query, revision) + ';\n')
    files['mv_individuelles.sql'] = ''.join(views)
    gate = selective_prefilter(corpus)
    broad = corpus['rules'][BROAD_RULE]
    files['prefilter_only.sql'] = f"""SELECT countIf(ifNull({corpus['prefilter']}, 0)) AS candidats,
  countIf(ifNull({gate}, 0)) AS attribution_candidates,
  countIf(ifNull({broad}, 0) AND NOT ifNull({gate}, 0)) AS broad_only_candidates,
  count() AS total, round(100.0 * candidats / nullIf(total, 0), 4) AS pct
FROM detect WHERE {SCOPE};
"""
    return files


def export(destination):
    corpus = load()
    files = render(corpus)
    manifest = {
        'format': CONTRACT, 'rule_version': version(corpus),
        'source_sha256': corpus['source_sha256'],
        'rules': {'all': 300, 'hot': 263, 'scheduled': 37},
        'input_policy': 'canonical .idx; case-sensitive; empty string distinct from NULL',
        'prefilter_strategy': 'rule_0290 directly; remaining 262 hot rules gated without host t needle, forced short-circuit',
        'streaming_session_setting': "short_circuit_function_evaluation = 'force_enable' for avoided branch evaluation",
        'batch_scope': 'tenant + alert + UTC microsecond [wm, now) ingestion window',
        'alert_identity': ['tenant', 'rule_version', 'event_id', 'rule_id'],
        'read_contract': 'Read alerts (FINAL view); alerts_raw may contain duplicates.',
        'files': {name: {'bytes': len(sql.encode()), 'sha256': hashlib.sha256(sql.encode()).hexdigest()} for name, sql in files.items()},
    }
    destination = Path(destination)
    destination.mkdir()  # Never overwrite an installation or previous evidence.
    for name, sql in files.items():
        (destination / name).write_text(sql)
    (destination / 'manifest.json').write_text(json.dumps(manifest, indent=2) + '\n')
    return manifest


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('destination', type=Path, help='New directory for generated SQL')
    args = parser.parse_args()
    export(args.destination)
    print(args.destination)
