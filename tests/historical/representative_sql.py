"""Generate physical layouts, finite reads and actual Sigma workload queries."""

import json
import subprocess
from pathlib import Path

from representative_data import FIELDS, HOT, OPTIONAL, decode, staging

MODELS = ('typed', 'json', 'hybrid')
COUNT_PIPELINE = Path(__file__).resolve().parents[1] / 'performance/detection-count.yml'
SETTINGS = (
    'SET output_format_json_quote_64bit_integers=0, input_format_try_infer_dates=0, '
    'input_format_try_infer_datetimes=0, input_format_json_try_infer_numbers_from_strings=0;'
)
RULES = {
    'seq_equal': '{audit.seq: 9007199254740993}',
    'seq_negative': "{'audit.seq|lt': -9007199254740992}",
    'tags_all': "{'tags|all': [a,b]}",
    'cmd_alias': "{process.command_line.text: 'sudo -l'}",
    'file_alias': '{linux.file.text: /etc/sudoers}',
    'positive_score': "{'audit.score|gt': 0}",
    'file_empty': "{linux.file: ''}",
    'name_alias': '{process.name.text: sudo}',
    'raw_absent_or_null': "{'linux.file|exists': false}",
}
JSON_TYPE = 'JSON(audit.codes Array(Int64), audit.steps Array(JSON))'
SCALE_RULES = ('seq_equal', 'tags_all')
RAW_RULES = ('seq_equal', 'seq_negative', 'positive_score', 'file_empty', 'raw_absent_or_null')
STATE_RULES = ('missing', 'null', 'exists', 'explicit_null')
STATES = ', '.join(name + '_state' for name in OPTIONAL)
STATE_DDL = ', '.join(name + '_state UInt8' for name in OPTIONAL)


def ddl(names):
    return ', '.join(f'{name} {FIELDS[name][1]}' for name in names)


def native(name):
    path = 'data.' + FIELDS[name][0]
    if name == 'steps':
        return (
            f"arrayMap((c,a) -> CAST((assumeNotNull(dynamicElement(c, 'Int64')), "
            "arrayMap(v -> assumeNotNull(v), dynamicElement(a,'Array(Nullable(String))'))) "
            f'AS Tuple(code Int64,args Array(String))), {path}.code, {path}.args)'
        )
    if name == 'codes':
        return path
    if name == 'tags':
        return f"arrayMap(v -> assumeNotNull(v), dynamicElement({path}, 'Array(Nullable(String))'))"
    variant = {
        'pid': 'Int64',
        'parent_pid': 'Int64',
        'auid': 'Int64',
        'seq': 'Int64',
        'flag': 'Bool',
        'score': 'Float64',
    }.get(name, 'String')
    value = f"dynamicElement({path}, '{variant}')"
    ty = FIELDS[name][1]
    if name not in OPTIONAL:
        value = f'assumeNotNull({value})'
    if ty.startswith('LowCardinality'):
        return f'toLowCardinality({value})'
    return f"accurateCast({value}, '{ty}')"


def declarations(rows, finite, fixture):
    templates = [
        staging(decode(line), i)
        for i, line in enumerate((fixture / 'events.ndjson').read_text().splitlines())
    ]
    if len({r['event_id'] for r in templates}) != 7 or len(templates) != 7:
        raise ValueError('Expected seven unique template identities')
    sql = [
        SETTINGS,
        (
            f'CREATE TABLE stage (ordinal UInt64, event_id String, observed_us Int64, '
            f'{ddl(FIELDS)}, {STATE_DDL}, body {JSON_TYPE}, cold {JSON_TYPE}) ENGINE=Memory;'
        ),
        'INSERT INTO stage FORMAT JSONEachRow',
        *(json.dumps(row, separators=(',', ':')) for row in templates),
        '',
    ]
    identity = 'b.event_id' if finite else "concat(b.event_id,'#',toString(intDiv(n.number,7)))"
    for model in MODELS:
        cols = list(FIELDS) if model == 'typed' else list(HOT) if model == 'hybrid' else []
        definitions = ['event_id String', "ts DateTime64(6, 'UTC')", STATE_DDL]
        projection = [identity, "fromUnixTimestamp64Micro(b.observed_us, 'UTC')", STATES]
        if cols:
            definitions.append(ddl(cols))
            projection.extend('b.' + name for name in cols)
        if model != 'typed':
            definitions.append('data ' + JSON_TYPE)
            projection.append('b.body' if model == 'json' else 'b.cold')
        sql += [
            f'CREATE TABLE {model} ({", ".join(definitions)}) ENGINE=MergeTree ORDER BY (ts,event_id);',
            f'SYSTEM STOP MERGES {model};',
            (
                f'INSERT INTO {model} SELECT {", ".join(projection)} FROM numbers({rows}) n '
                'INNER JOIN stage b ON modulo(n.number,7)=b.ordinal;'
            ),
        ]
        # Accumulating background merges compete with later inserts for the
        # local process memory limit. Qualify a fixed, unmerged part population.
        sql.append(
            receipt(
                model + '/inserted',
                f'SELECT count() AS parts, sum(rows) AS rows, max(level) AS max_merge_level, '
                f"(SELECT count() FROM system.merges WHERE database=currentDatabase() AND table='{model}') AS merging "
                f"FROM system.parts WHERE active AND database=currentDatabase() AND table='{model}'",
            )
        )
        values = [name if name in cols else f'{native(name)} AS {name}' for name in FIELDS]
        sql.append(
            f'CREATE VIEW values_{model} AS SELECT event_id, ts, {STATES}, {", ".join(values)} FROM {model};'
        )
        flat = [f'{name} AS `{path}`' for name, (path, _) in FIELDS.items() if name != 'steps']
        sql.append(
            f'CREATE VIEW flat_{model} AS SELECT event_id, ts, {", ".join(flat)}, '
            f'file AS `linux.file.text`, name AS `process.name.text`, cmd AS `process.command_line.text` FROM values_{model};'
        )
    return '\n'.join(sql)


def receipt(label, sql):
    return f"SELECT '{label}' AS receipt FORMAT JSON;\n{sql} FORMAT JSON;"


def generated(binary, path, table, options=(), pipeline=None):
    args = [str(binary), 'backend', 'convert', '-t', 'clickhouse', '-O', 'table=' + table]
    for option in options:
        args += ['-O', option]
    if pipeline:
        args += ['-p', str(pipeline)]
    return subprocess.check_output([*args, str(path)], text=True, timeout=30).strip().removesuffix(';')


def identities(query):
    body, sep, settings = query.rpartition(' SETTINGS ')
    return f'SELECT event_id FROM ({body if sep else query})' + (sep + settings if sep else '')


def rules(output):
    paths = {}
    for index, (name, selection) in enumerate(RULES.items(), 1):
        path = output / (name + '.yml')
        path.write_text(
            f'title: {name}\nid: 40000000-0000-4000-8000-{index:012}\n'
            f'logsource: {{category: test}}\ndetection:\n  sel: {selection}\n  condition: sel\n'
        )
        paths[name] = path
    return paths


def pair(label, query):
    return [receipt(label, query), receipt(label + '/plan', 'EXPLAIN indexes=1 ' + query)]


def state_queries(model, matrix, names):
    # Execute the matrix's verbatim compiler output on the exact six-column schema.
    template_ids = (
        '[' + ','.join("'" + name.replace('\\', '\\\\').replace("'", "\\'") + "'" for name in names) + ']'
    )
    sql = [
        (
            f'CREATE VIEW events AS SELECT ts AS timestamp, toUInt32(indexOf({template_ids},event_id)-1) AS id, '
            f'codes AS a, codes_state AS a_state, file AS s, file_state AS s_state FROM values_{model};'
        ),
        receipt(model + '/state_schema', 'DESCRIBE events'),
    ]
    for name in STATE_RULES:
        source = (matrix / f'data_state_{name}-columns/query.sql').read_text()
        setup, _, _ = source.partition('CREATE TABLE events')
        if not setup.strip() or not all(
            s.strip().startswith('SET ') for s in setup.strip().split(';') if s.strip()
        ):
            raise ValueError('Unexpected matrix settings')
        final = source.splitlines()[-1]
        if not final.startswith('SELECT id FROM (') or not final.endswith(' FORMAT JSONEachRow;'):
            raise ValueError('Unexpected matrix output')
        sql.append(setup)
        sql.extend(pair(model + '/state/' + name, final.removesuffix(' FORMAT JSONEachRow;')))
    sql.extend(
        (
            'DROP VIEW events;',
            'SET precise_float_parsing=DEFAULT, short_circuit_function_evaluation=DEFAULT, max_execution_time=DEFAULT;',
        )
    )
    return sql


def queries(inputs, paths, rows, finite, matrix, names):
    binary = inputs / 'rsigma'
    fixture = inputs / 'fixture'
    count_pipeline = inputs / 'count.yml'
    sql = [
        declarations(rows, finite, fixture),
        receipt('version', 'SELECT version() AS version'),
        receipt(
            'settings',
            'SELECT name,value FROM system.settings WHERE name IN '
            "('input_format_json_try_infer_numbers_from_strings','input_format_try_infer_dates',"
            "'input_format_try_infer_datetimes','output_format_json_quote_64bit_integers')",
        ),
    ]
    for model in MODELS:
        prefix = model + '/'
        fields = ', '.join(FIELDS)
        values = f'toUnixTimestamp64Micro(ts) AS observed_us, {fields}, [{STATES}] AS states'
        if finite:
            sql.extend(
                (
                    receipt(prefix + 'schema', f'DESCRIBE {model}'),
                    receipt(
                        prefix + 'values',
                        f'SELECT event_id, {values}, reinterpretAsUInt64(score) AS score_bits FROM values_{model}',
                    ),
                )
            )
            if model != 'typed':
                sql.append(
                    receipt(
                        prefix + 'native',
                        f'SELECT event_id, JSONAllPathsWithTypes(data) AS types, '
                        'arrayMap(v -> dynamicType(v), data.audit.steps.code) AS step_codes, '
                        'arrayMap(v -> dynamicType(v), data.audit.steps.args) AS step_args, '
                        f'toJSONString(data) AS body FROM {model}',
                    )
                )
            sql.extend(state_queries(model, matrix, names))
        else:
            # Cardinality plus min/max and canonical spelling proves each ordinal exactly once
            # for each full returned payload. Bitmap storage is bounded by the admitted UInt32 range.
            sql.append(
                receipt(
                    prefix + 'population',
                    f"WITH splitByChar('#',physical_id) AS pieces, accurateCast(pieces[2],'UInt32') AS cycle "
                    f'SELECT pieces[1] AS event_id, {values}, count() AS copies, groupBitmap(cycle) AS unique_cycles, '
                    "min(cycle) AS first, max(cycle) AS last, countIf(physical_id != concat(pieces[1],'#',toString(cycle))) "
                    f'AS malformed FROM (SELECT event_id AS physical_id, * EXCEPT(event_id) FROM values_{model}) '
                    + f'GROUP BY event_id, observed_us, {fields}, states',
                )
            )
            if model == 'json':
                sql.append(
                    receipt(
                        'json/embedded_clock',
                        "SELECT countIf(dynamicType(data.observed_us) != 'Int64' OR "
                        "assumeNotNull(dynamicElement(data.observed_us,'Int64')) != toUnixTimestamp64Micro(ts)) "
                        'AS mismatches FROM json',
                    )
                )
        active = [n for n in RULES if n != 'raw_absent_or_null'] if finite else SCALE_RULES
        for name in active:
            query = generated(
                binary,
                paths[name],
                'flat_' + model,
                ['array_fields=tags'],
                None if finite else count_pipeline,
            )
            sql.extend(pair(prefix + 'rule/' + name, identities(query) if finite else query))
        if finite:
            window = generated(
                binary,
                fixture / 'window.yml',
                'flat_' + model,
                [
                    'timestamp_field=ts',
                    'event_id_field=event_id',
                    'as_of_unix_micros=1',
                    'correlation_evidence_limit=7',
                ],
            )
            sql.extend(pair(prefix + 'window', window))
        sql.extend(
            pair(
                prefix + 'clock',
                f"SELECT count() AS matches FROM {model} WHERE ts=fromUnixTimestamp64Micro(1,'UTC')",
            )
        )
    for name in RAW_RULES if finite else ('seq_equal',):
        query = generated(
            binary, paths[name], 'json', ['json_field=data'], None if finite else count_pipeline
        )
        sql.extend(pair('raw/' + name, identities(query) if finite else query))
    sql.append(
        receipt(
            'storage',
            'SELECT table AS model, count() AS parts, sum(rows) AS rows, max(level) AS max_merge_level, '
            'sum(data_compressed_bytes) AS compressed_bytes, sum(bytes_on_disk) AS disk_bytes '
            "FROM system.parts WHERE active AND table IN ('typed','json','hybrid') GROUP BY table",
        )
    )
    return '\n'.join(sql) + '\n'
