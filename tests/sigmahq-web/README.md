# SigmaHQ Webserver qualification

This fixture identifies 85 reference rules at SigmaHQ commit
`ddf1d4f87fd283513ac1dbf7e178c8a4064047df` by path, rule UUID and SHA-256.
The pinned archive contains 87 YAML documents with
`logsource.category: webserver`. In sorted path order, the first 85 rules
outside `unsupported/` form the reference selection. The 86th, **Cross Site
Scripting Strings**, runs as a supplemental rule. The upstream-unsupported
**Multiple Suspicious Resp Codes Caused by Single Client** uses legacy
`selection | count() by clientip > 10` syntax. The CLI must refuse this
unchanged document during parsing. All three groups appear in the manifest
and report. The historical benchmark's rule identities remain unknown.

The harness reads original YAML from the digest-verified archive at run time
and preserves its metadata. The rules belong to their respective authors
under the Detection Rule License 1.1. Indicator examples in the fixture refer
to these rules. [SigmaHQ source and license](https://github.com/SigmaHQ/sigma/blob/ddf1d4f87fd283513ac1dbf7e178c8a4064047df/LICENSE)

## Run

Supply a retained copy of the pinned GitHub API tarball and binaries built
against this checkout's upstream lock. The required archive SHA-256 is
`2e4333dffb74f4f4618655842f5b9c96fa01c29da042a0710e68b40a253ed1f2`.
The archive contains the full commit in its PAX header.
[Commit-specific archive](https://api.github.com/repos/SigmaHQ/sigma/tarball/ddf1d4f87fd283513ac1dbf7e178c8a4064047df)

The run requires Python 3.11+, PyYAML, Docker, and a local copy of the pinned
Antalya image. Use a new output directory on a filesystem with space for the
private inputs and evidence plus a 4 GiB reserve. The output filesystem must
permit execution of the private binary copies. Each engine invocation uses an
isolated Memory table, one query thread, two CPUs, a 1 GiB container limit and no network. Generated SQL,
validation and qualification diagnostics, exact findings and input identities
go into the output directory. The harness copies both executables, the archive,
manifest, contract, events and oracle into a private directory before use.
The report binds each input role to the digest of its consumed copy and
records the original path separately. The private copies are removed on exit. [Pinned upstream build](../../docs/upstream.md)

```sh
docker pull altinity/clickhouse-server@sha256:aec9534624af9142abe87aab1b51ff5bcca9e74ca3b7e58fead2c1ec5e157cdf
python3 -m unittest discover -s tests/sigmahq-web -v
python3 tests/sigmahq-web/qualify.py \
  --archive /path/to/sigmahq.tar.gz --rsigma /path/to/rsigma \
  --data /path/to/rsigma-data --output local/sigmahq-web-run
```

## Request and keyword domain

`events.jsonl` supplies one original ECS-shaped request per line. The version
2 data contract projects these paths to the original Sigma field names. This
uses the same rule bytes for CLI validation, native evaluation, contract
qualification and ClickHouse conversion. Version 2 here identifies a data
contract. Registry governance uses its own version.

| Logical field | Source path | Meaning |
| --- | --- | --- |
| `cs-uri-query` | `url.original` | Full request target, with original escaping and query delimiter when present |
| `cs-uri-stem` | `url.path` | Path component, with original escaping |
| `query_component` | `url.query` | Query component without the delimiter, present when collected |
| `cs-method` | `http.request.method` | Request method |
| `sc-status` | `http.response.status_code` | Integer response status |
| `cs-user-agent` | `user_agent.original` | User agent |
| `cs-referer` | `http.request.referrer` | Referrer |
| `cs-username` | `user.name` | Request principal |
| `cs-host` | `url.domain` | Request host |
| `cs-content-type` | `http.request.mime_type` | Request media type |
| `observation` | `web.observation` | Synthetic nested body observations, including string and integer leaves |

The full-target mapping accommodates rules which use `cs-uri-query` to
search for paths. A source that supplies just the RFC query component there
has a different contract. Path, target and query remain independently
observable. For example, `moveit-in-query-only` contains the MOVEit marker in
the target's query while the named stem predicate sees `/download`. Percent
escapes remain literal, and JSON string escapes decode normally.

Both engines search string and numeric values in the complete projected
document for fieldless selectors. The corpus includes terms across separate
body leaves, numeric substring `200` inside `12003`, a retained nested key
named `.git/` with a benign value, a marker in an unprojected raw field, and
XSS controls that differ by a literal backslash before a quote. The occurrence
label and original record bytes are evidence outside the keyword domain.
Running these POST-body witnesses requires the declared request observations.

## Oracle and admission

`oracle.jsonl` binds each occurrence to its exact input-line hash (excluding
the newline), a canonical logical JSON hash (sorted keys, compact UTF-8) and
an explicit list of expected rule UUIDs. The labels were authored from the
rule predicates and request data. All 86 admitted rules have positive
witnesses. Coverage is measured per rule. Individual alternatives within a rule
can have additional unexercised inputs. Among 109 occurrences, 22 expect zero findings and nine expect
two. Two separately identified requests have identical original payloads and
produce two findings each. The oracle requires 95 reference findings and one
supplemental finding on each admitted route.

The harness checks CLI validation at warning severity for the 85-rule reference
collection, the single supplemental rule and their combined 86-rule collection. The native CLI
evaluates each occurrence against the entire collection with the matched
event included. The caller associates that evaluation with its original
line. The SQL route qualifies the rules and live column types through
`rsigma-data qualify`, converts the same collection for `json_string_field=payload`
and executes each complete generated query, including required settings,
against the same population. The engine returns the occurrence, original line
and canonical payload for each match. Each route independently compares the
multiset of occurrence, rule UUID, original hash and logical hash to the
oracle. Missing, extra, duplicated or changed matches fail the run.

The mismatch control supplies a native `JSON` column in place of the
contract's `String` payload. The qualification gate must reject this entire
collection with `payload_column_type_mismatch` before detection queries are
issued on that profile. The admitted SQL results apply to recursive JSON-text
value search. The corpus measures finite functional behavior on local inputs.
