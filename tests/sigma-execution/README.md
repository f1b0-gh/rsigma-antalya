# Sigma execution matrix

Executable detection and correlation fixtures for our pinned RSigma and Antalya.
Each JSON file declares its rules, input events, storage schema, clock, and
independent expected rows. Both the Rust evaluator and the generated SQL must
match those expectations. Duplicate, missing and extra results fail the check.

Prepare upstream first with `python3 scripts/upstream.py prepare`, then run:

```sh
cargo test --locked --manifest-path tests/sigma-execution/Cargo.toml
cargo run --locked --manifest-path tests/sigma-execution/Cargo.toml -- \
  --engine --output local/sigma-execution-run
```

`--output` must name a new directory. Without `--engine`, only reference evaluation
and conversion are checked; that mode does **not** prove SQL execution.
Generated SQL is retained in either mode for inspection and byte comparisons.
`--filter ID_SUBSTRING` selects cases for debugging and fails if none match.
`--profile NAME` selects one exact storage profile and also fails if none match.
Use the unfiltered engine run for complete local qualification. To distribute
that same inventory, `--shard INDEX/COUNT` selects a zero-based partition of the
sorted fixture files. Each shard needs its own output directory and reports its
index/count. Run every shard without case/profile filters, then verify that the
combined reports contain every declared case/profile exactly once. A single
shard is partial qualification. Per-query engine limits remain identical.
Nested session chains can exhaust the 20-second query budget under concurrent
load. Preserve failed reports and verify isolated retries against identical SQL
and unchanged limits; a retry does not make the original campaign successful.

The engine command uses the pinned Antalya image from `src/process.rs` with an
isolated table per case (Memory, or MergeTree for tagged JSON), no network, two CPUs,
a 1 GiB container limit,
a 700 MB query memory limit, a 2 MiB SQL input/parser limit,
a 250,000-node parser AST limit and a 45-second deadline. Docker must be available.
`RSIGMA_MATRIX_ENGINE_JSON` optionally supplies an argv array for a local engine;
the report records this override and does not certify it as the pinned image.
Engine errors, malformed output and timeouts fail the run.

## Cases

| Family | Cases exercised |
| --- | --- |
| Data contract | Raw-event projection, mapped fields, null/missing/empty, large integer distinct counts and qualified sessions/chains (flat columns, explicit state and nested JSON text); qualified filters |
| Detection | AND/OR/NOT, 1/all/N of selectors, nested and negated counts, scoped root field references, exact JSON-text array/object references, lists, scalar arrays, missing/null/empty, case, wildcard, regex (including Unicode/CRLF assertions and large/nested counted repetitions), numeric and large integer predicates, field references, CIDR, field mapping |
| Aggregation | Event count, distinct value count (including tuples), sum, average, median and percentile; repeated values, numeric strings and invalid values |
| Thresholds | All six comparison operators, compound bounds and non-matching conditions |
| Grouping | Independent users, absent keys, global aggregation, aliases and an unfiltered multi-group/multi-bucket result |
| Temporal | Presence, ordered sequences, interleaving, missing steps, equal timestamps and nested boolean expressions |
| Windows | Sliding checkpoints, tumbling buckets, exact sessions for all eight kinds, gap/span splitting and inclusive boundaries, duplicate timestamps, global/empty input, historical session output, expiry and future exclusion |
| Triggering | Separate per-event sliding event-count expectations |
| Chaining | Multi-input count, distinct/numeric intermediates, count-to-temporal, three levels, shared children, ties, storage ordering, empty/missing groups, all window modes and field mapping |
| Temporal selectors | Any/all/N and name patterns over distinct declared references, hidden names, empty selections, negation, ordering and window modes |
| Explicit SQL refusals | Undeclared temporal references |

The base fixtures run in flat columns and native JSON. Selected detection and
correlation fixtures also execute the JSON-text profile. Object-scope fixtures
exercise same-member matching, all four quantifiers, nested/conditional blocks,
scalar members, null presence, positional paths, mixed numeric types, float
identity, signed zero and date-like strings. Data-contract fixtures exercise
flat-column, explicit-state and nested JSON-text qualification profiles, nullable
and mixed-type scalar references, and literal displayed names (including names
that resemble SQL or collide with the payload column). `report.json` lists each
case/profile with one of `executed`, `explicit_rejection`,
`reference_and_conversion_only`, or `failed`. SQL, stdout and stderr are preserved
for engine cases. Only `executed` establishes SQL execution; an explicit refusal
is a tested limitation, not supported behavior. Refusals must match the error
variant and payload exactly and must not emit a target query.

JSON-text keyword fixtures additionally cover keys versus values, nested leaves,
boolean/null exclusion, per-value wildcards, cross-value `all`, whole-event
negation, Unicode lowercase versus regex folding, numeric spelling, and exclusion
of physical metadata from qualified events. The Rust reference keeps projected
logical values separate from its replay IDs and clocks.

Declared native keyword fixtures cover scalar and nullable array values, explicit
whole-field states, exact UInt64/Float64 text, Unicode/cased matching, independent
array leaves and count correlations. Their logical event excludes undeclared
physical columns, as in the qualified JSON-text fixtures.

Version 3 tagged fixtures execute both physical `JSON` and encoded `String`
carriers. They cover nested/scoped reads, structured field references, literal
projections, keywords, numeric aggregation and all three correlation window modes.
A timestamp-boundary case checks that JSONEachRow microsecond ingestion and the
reference event clock agree. These profiles preserve the declared logical values
through the tagged envelope; they do not repair lossy natural JSON ingestion.

Field-predicate Unicode fixtures cover exact and substring comparisons, wildcard
case folding, cased controls, lists/negation, scalar arrays, scopes, positions and
qualified count correlations. Separate converter engine regressions check all
Unicode scalars against Rust lowercase and case-fold closures in large lists.

## Semantic contract and limits

The evaluator replays events by timestamp, then decimal textual event ID (so
`10` sorts before `2`), matching SQL tie ordering. By default, clocks use signed
integer seconds. A fixture may declare `time_unit: microseconds`; its `t` and
`as_of` values then use exact integer microseconds, and the reference scales every
rule duration and gap by 10^6. This dimensionally equivalent oracle tests SQL
without rounding fractional timestamps. It does not give the production daemon
a subsecond clock or establish arbitrary late-arrival parity. Storage insertion
order is deliberately separate from replay order.

`evaluation: last` checks evaluator emissions on the final processed event. Its
fixtures choose that event as the probe for the selected group/window. SQL evaluates
a checkpoint at `as_of`, optionally restricted by the declared group/bucket filter.
`evaluation: trace` checks every trigger and includes the triggering event ID.
The evaluator and SQL expectations are separate, explicit fixture fields; neither
is derived from the other's output. Empty input cannot produce an alert.

Exact sessions execute in both engines. Session fixtures either select the active
session or declare historical SQL aggregates separately from the final evaluator
emission. Additional converter engine tests cover microseconds, signed timestamps,
contributions, numeric/order refusals, finite-result checks and timestamp/hit limits.
Session regressions also cover Float64 summation order, near-zero equality, median
arithmetic, percentile clamping and incomplete ordered thresholds.
Bounded count chains replay intermediate emissions with their event/group
identities before computing the final correlation. Fixtures cover shared child
nodes and distinct detections sharing an ID but referenced by unique names.
Converter regressions separately check ambiguous references, graph/input limits
and unsupported runtime behavior. Approximate sessions are not used by this matrix.
Untagged native JSON cannot recover distinctions lost at ingestion, such as explicit
null versus an absent path for distinct counting. See the
[backend limits](../../docs/clickhouse.md).

The fixture set is finite regression coverage, not a claim that every Sigma rule,
modifier, stateful combination, or input distribution is supported. These local
table checks establish expression semantics; runner transport, Iceberg
snapshots, authorization, performance and durable scheduling have separate tests.

Signed-clock fixtures cover pre-epoch chains, epoch-aligned tumbling boundaries,
sliding/session windows, nested child metrics and original-event evidence. Fixture
`t` values use the declared unit. Microsecond fixtures include exact one-tick
expiry, negative bucket and session-gap boundaries. `correlation_events` fixtures
check every root alert across all eight kinds and three windows, same-event
dispatch, transient conditions, original evidence and suppression/reset.

`retention_` fixtures exercise computational entry caps for all eight correlation
kinds in sliding, tumbling and session replay, both at roots and through children.
Independent expectations cover ordered three-level original projections,
per-reference temporal retention, session span/gap
anchors, original-field projection batches, exact contribution IDs, invalid and
nonfinite inputs, repeated distinct keys, pipeline attributes and suppression/reset.
A separate checkpoint case verifies that a non-published capped child remains a
valid input to an uncapped aggregate parent.

The differential oracle explicitly selects `distinct_mode=exact`. Approximate
cardinality, threshold divergence and estimate provenance have separate converter
and runner regressions; passing this matrix is not an HLL error bound.
