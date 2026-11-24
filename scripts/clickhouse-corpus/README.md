# Supplied synthetic SQL corpus

This is a corrected derivative of the user-supplied `sql_and_sql_mv` corpus:
300 SQL predicates, with 263 streaming rules and 37 scheduled rules. The original
files contained no table schema, events or independent result oracle.
`corpus.json` preserves the original predicates, partition, prefilter and source
SHA-256 fingerprints. It is a checked-in fixture, not an arbitrary SQL importer
or the rsigma Sigma compiler.

## Export

Python 3.10+ and its standard library are sufficient. Choose a new output
directory under an owned, non-symlink `/tmp/rsigma/` parent:

```sh
python3 scripts/clickhouse-corpus/export.py /tmp/rsigma/corpus-corrected
```

The exporter refuses an existing destination. `manifest.json` records the corpus
version, input contract, source provenance and actual sizes/hashes of all SQL
files. The original Downloads files are not required or modified.

| Artifact | Contract |
| --- | --- |
| `schema.sql` | Creates the source, raw alert target and deduplicated read view |
| `bundle_all.sql`, `bundle_naif.sql` | Same bounded 300-rule reference; comparable scope |
| `bundle_prefiltre.sql` | One broad rule directly, 262 rules behind a narrower gate |
| `planifie.sql` | Bounded 37-rule result query |
| `prefilter_only.sql` | Original candidates, 262-rule candidates and broad-only candidates; empty ratio is NULL |
| `mv_bundle.sql` | Install one streaming view |
| `mv_individuelles.sql` | Alternative installation: one view per streaming rule |
| `backfill.sql` | Write all 300 rules for the bounded replay window |
| `scheduled_insert.sql` | Write only the 37 scheduled rules for a bounded window |

Batch queries require three ClickHouse parameters: `tenant:String`,
`wm:DateTime64(6, 'UTC')`, and `now:DateTime64(6, 'UTC')`. The scope is always
`tenant`, `event.kind = 'alert'`, and the half-open **ingestion-time** window
`[wm, now)`. Microseconds are preserved. The two all-rule reference filenames
intentionally contain the same query; the original unbounded baseline must not
be compared to a scoped query as if their outputs were equivalent.

## Source and normalization contract

Use a dedicated empty database. Installation intentionally fails on existing
objects, rather than silently replacing views or mixing incompatible schemas.
This is a reference schema to adapt to the real source, not a migration of an
existing installation.

- Insert into `detect_ins`; `detect` is its batch read view.
- Supply nonempty `tenant` and `event.id`, event kind, event timestamp, ingestion
  timestamp, and the four `.idx` fields. Identity constraints reject empty IDs.
- An event ID identifies **one immutable event within its tenant**. A different
  payload/event requires a new ID. Replays retain the same identity and values.
- The four `.idx` columns are `Nullable(String)`. NULL means absent, `''` means
  present but empty. Omitted `.idx` values default to NULL. Timestamps use
  nullable physical columns with `isNotNull` constraints: omitted or NULL
  timestamps are rejected instead of silently becoming the Unix epoch.
  No implicit lowercasing or empty-to-NULL conversion occurs.
- Comparisons preserve the original SQL's case sensitivity. Any upstream
  normalization must be identical for streaming and historical ingestion.

An empty string satisfying a negative predicate is part of the supplied rules'
meaning. For example, all-empty fields match 12 negative rules; all-NULL fields
match none. Globally turning empty strings into NULL would suppress existing
matches. If those matches are unwanted, revise the rules/input policy explicitly
and regenerate a new corpus version; do not silently change the data model.

## Installation, recovery and deduplication

1. Create the schema in an empty, dedicated database.
2. Install **one** streaming alternative (`mv_bundle.sql` or
   `mv_individuelles.sql`) before starting live ingestion. To resume an already
   populated retained source, install capture first, then backfill.
3. Choose an upper ingestion watermark whose source data is durably visible.
   Run `backfill.sql` for each tenant over the retained interval to this watermark.
   Materialized views alone never backfill preexisting data.
4. Run `scheduled_insert.sql` for subsequent committed intervals. Advance the
   external checkpoint only after successful completion. Retry failed intervals;
   overlapping replay windows are safe for logical alert identity.
5. Read **`alerts`**, never `alerts_raw`, for unique alert results.

After a failed or uncertain source/MV write, replay the affected retained
interval with **`backfill.sql` (all 300 rules)**. A source row can persist even
when its materialized-view target write fails. `scheduled_insert.sql` covers
only 37 rules and cannot repair missing streaming alerts. Check source durability
before replay; an event absent from the retained source must first be reingested.

Example parameters for a batch script passed to `clickhouse local` or a client:

```sh
--param_tenant=tenant-a \
--param_wm='2026-11-24 12:00:00.000001' \
--param_now='2026-11-24 12:10:00.000003'
```

The streaming views see newly inserted blocks for all tenants and do not have a
fixed replay window. Batch replay is tenant scoped. A successful scheduled run
does not establish visibility of delayed/out-of-order source inserts: use a
committed ingestion watermark, or overlap/revisit intervals according to the
source's lateness guarantee. The exporter does not implement a scheduler,
distributed checkpoint, tenant access control or an atomic rollout protocol.

Alert identity is `(tenant, rule_version, event_id, rule_id)`. `alerts_raw` uses
`ReplacingMergeTree` without partitions, so a repeated identity can be merged
even across replay windows. **The `alerts` view uses `FINAL`**, giving one logical
row immediately, without waiting for background merges. Physical duplicates can
still exist in the raw table. `detected_at` is processing metadata and may change
on replay; the stable contract is alert identity and the immutable event data.
This does not provide exactly-once webhook/message delivery.

The corpus version covers rules, partition, prefilter and the versioned SQL
contract. Bump `CONTRACT` in `export.py` when altering input or output semantics.
Different rule versions remain distinct alert identities. Consumers wanting only
one version must filter it explicitly. Do not install these files over live
objects as an implicit rule-update procedure.

## Prefilter limits

The exporter validates the supplied conjunction-only predicate grammar and
positive-OR prefilter grammar; unsupported edits fail rather than silently
weakening the proof. Each streaming rule must imply at least one prefilter anchor.

`rule_0290` is the only rule that needs the one-character `t` anchor. The bundled
query and MV evaluate this cheap predicate separately; the other 262 rules use a
gate without `t`. The exporter also proves that this narrower gate remains safe
for all 262 rules. No rule or alert is dropped, delayed or moved to the scheduled
path. Matched arrays retain their original sorted rule order.

For streaming inserts, set **`short_circuit_function_evaluation=force_enable`**
on the ingest session/profile to avoid evaluating the guarded attribution branch.
Batch SELECTs carry this setting themselves. An MV's SELECT setting does not
override a disabled insert-session setting on the pinned engine. With evaluation
disabled the output remains correct, but the expected work avoidance is lost.
The independent 263-view installation already evaluates one predicate per view;
it is retained as a reference alternative.

`prefilter_only.sql` reports `candidats` for the original necessary prefilter,
`attribution_candidates` for the narrower 262-rule gate, and
`broad_only_candidates` for events handled solely by the cheap rule. Its ratio
still describes the original candidate population and uses the same tenant/time
scope. The broad rule's matches are real detections; optimization avoids needless
attribution work for other rules rather than hiding those matches.

These small deterministic tests are correctness tests. They do not establish
production throughput, index pruning, peak memory, Iceberg or swarm performance.

## Tests

```sh
# Offline exporter/provenance/version checks:
python3 -m unittest discover -s scripts/clickhouse-corpus -p 'test_export.py' -v

# Real engine (Docker required by default):
python3 -m unittest discover -s scripts/clickhouse-corpus -v
```

The engine suite defaults to disposable, network-disabled Antalya containers,
pinned to the same digest as the ClickHouse CI lane, limited to 1 GiB and two
CPUs. `RSIGMA_CLICKHOUSE_LOCAL` can supply an alternative local command; it is
parsed without shell evaluation. A missing engine, timeout or nonzero exit fails
the suite. Each run retains generated SQL and stdout/stderr in a new owned
`/tmp/rsigma/corpus-regressions-*` directory, printed at startup.

Tests cover literal expected identities, NULL/empty/case distinctions, UTC
microsecond boundaries, cross-tenant identity collisions, all 300 positive rule
witnesses, prefilter equivalence, both streaming variants, historical backfill,
repeated scheduled writes, replay before background merges, version isolation,
empty identities, missing timestamps, empty input and export overwrite refusal.
Replay checks stop background merges and verify physical duplicate rows alongside
unique logical alerts. Engine-side failure probes verify skipped expensive
branches and recovery of a retained event after a failed hot-target write.

To reproduce the original scope and replay failures, if the supplied files are
available locally:

```sh
CORPUS_ORIGINAL=/path/to/sql_and_sql_mv \
python3 scripts/clickhouse-corpus/test_engine.py \
  EngineTests.test_window_and_tenant_scopes_agree \
  EngineTests.test_materialized_replay_has_one_logical_alert_per_identity -v
```

This command is expected to fail; ordinary tests use only the repository fixture.
