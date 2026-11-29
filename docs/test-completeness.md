# Test completeness

The matrix follows the 15 requirements in `tests.txt` and the subsequent
qualification requests. Reproduction links identify current fixtures and
historical replays that require retained artifacts.
The original 101-event, four-million-event and attack inputs and their oracles
are unavailable. The deterministic replacements have their own input and output
contracts.

**Executed** records a functional result in the named context. **Historical**
records an earlier run against the inputs pinned for that run. **Expected refusal**
records a deliberately exercised unsupported or invalid case. Default-ignored
selectors require an explicit service run. **Unqualified** means the required
evidence is missing or the measurement failed admission.

## Reproduction context

- Reconstruct RSigma with `python3 scripts/upstream.py prepare` and use locked
  Cargo builds. The current manifest pins upstream
  `59d20e22830ba2c5dc941df34c3de544c55d33b6` and patched tree
  `1f4ee6011f906965e0cd38e64cf441dcf898502b`. Select daemon features as
  specified per test. Record the wrapper revision, actual executable hashes,
  lockfiles, effective service image digests and exact fixture manifests.
  [Upstream lock](../upstream.lock.json) · [Build and export](upstream.md)
- The SigmaHQ reference uses the manifest at
  `ddf1d4f87fd283513ac1dbf7e178c8a4064047df`; the manifest pins each rule's
  path, UUID and digest. The historical Enterprise ATT&CK reference is
  `a8db2f52eb933c9c99060c123e088b3326d3a607`, bundle SHA-256
  `539a843a7b53ed9749740b2123dddae3726b1a4831841c32aca740b011b910b5`.
  Check the actual reference bytes and imported catalogue identity.
  [Web fixture](../tests/sigmahq-web/README.md#run) · [ATT&CK reference contract](attack-detection-strategies.md#reference-and-version-semantics)
- The integrated native and Iceberg checks used RSigma `a5d1025db5708ef65b278c83fd92e88090dd12cc`,
  Pipelinr `058f38d4e1c85415cc854d5ab4e8e00497e3c32c` and
  Detectr `3fbf6a86cd3c31a133d785205d48659c3ddc5d37`. The governed fixture
  uses canonical Lookout Store V1 and Normalizr's trusted route projection.
  Preserve Normalizr `ca56ee47c7c35de3a7958f4957a038cbc660d791`, the canonical
  Store bytes qualified in snapshot `e25e67d74eed9c9f4ef739c4395dbf461ccfec93`,
  the published Promise `0c5889b21b3822b4eb76bf7104ec4a0097f2578c`
  and GNAP `8d78ffd28a7472ae1bb5c58d90610e31a4deee24` in the relevant
  locked graphs. Each approval binds its actual compiler and field-access
  context. PostgreSQL and Elasticsearch each qualified native
  `3922dc608706e1c5e8eaa5e19490d085874431877a02f20d33c26aab647dda00`
  and SQL `31cd96fec4e771278b509cca1b4efab970f5eaca9b18aa0c3b0acef89e8edaf3`.
  Standalone SQL results retain their verified executable and build inputs.
  [V1 lifecycle fixture](../tests/registry-lifecycle/README.md) · [Host contract](continuous-host.md#registry-admission-and-qualification-limits)

## Original requirements

| ID | Requirement | Result and remaining scope | Reproduce |
|---|---|---|---|
| T01 | 101 events, 21 matches, 17 nulls, empty values and dotted paths | **Historical synthetic.** Typed, native JSON and hybrid models retained 101 rows, the same 21 matching identities, 17 null files and one empty outcome. **Executed.** A current scalar-count smoke reproduced those counts; the representative seven-row fixture also checked exact types, state sidecars and dotted text aliases. | [Synthetic functional fixture](deployment-qualification.md#synthetic-recreation-of-historical-scenarios) · [Representative storage](deployment-qualification.md#representative-numeric-and-nested-storage) |
| T02 | 50M rows, bytes per event, pruning, shadow index and 50-iteration latency | **Historical synthetic.** The nine-field string model passed 50M rows per layout with the expected aggregates. The reports retained storage and plans. **Executed.** The signed-clock, numeric and nested fixture completed seven rows, a 1M probe and 50M rows per layout. It checked every template's values and ordinal coverage, with actual read counters and plans from 383 unmerged level-zero parts per layout. A separate string-layout shadow check preserved every full-rule decision at 50M rows; its rare suffix read 65,536 rows on typed/hybrid while the common prefix and full rule still read 50M. The original typed/hybrid DDL refused its nullable text index; a 101-row correction preserved the original types/partitions and all matching identities after post-load shadow materialization. **Unqualified.** Large-volume backfill on those original layouts and the 50-iteration latency comparison remain open. Storage and pruning observations apply to their declared layouts and payloads. | [Historical amplification](deployment-qualification.md#synthetic-recreation-of-historical-scenarios) · [Representative storage](deployment-qualification.md#representative-numeric-and-nested-storage) · [Shadow-column checks](optimizations.md#shadow-column-pruning) |
| T03 | 4M events, 300 rules, naïve/category/prefilter bundles and MVs | **Executed synthetic.** The 303 templates amplified to 4M rows passed exact input identity/value checks and per-occurrence rule, identity, tenant and timestamp checks across the full, 263-rule streaming and 37-rule scheduled bundles. All 300 per-rule counts remain exact (55,458,751 total matches). One bundled MV stored all 6,561,060 streaming alerts with exact attribution and rule versions, using strict 32,768-row blocks. All 263 individual MVs passed the same full-scale oracle with forty 100,000-row requests and the same limits. Seven corruption controls were refused. The separate finite corpus exercises replay and both MV alternatives. **Refused.** The individual MVs exceeded the 1 GiB query memory cap for a single 4M-row request, leaving partial writes. **Unqualified.** A matched comparison of the original strategies, ingest rates and resources remains open. | [4M generator and qualifier](deployment-qualification.md#synthetic-recreation-of-historical-scenarios) · [MV memory boundary](known-issues.md#corpus-mv-001-materialized-ingestion-memory-limits) · [Corpus engine tests](../scripts/clickhouse-corpus/README.md#tests) |
| T04 | 85 real SigmaHQ rules, attack/noise/control detections, correlations and chain | **Historical synthetic.** The 24-rule recreation returned 77 attack and 12 noise detections, zero legitimate detections and two correlation groups independently in finite evaluation and the daemon. **Executed.** The pinned 85 Webserver rules plus one supplemental rule produced 96 findings on each native/SQL route across 109 labeled occurrences. **Expected refusals.** One legacy aggregation and an incompatible SQL payload type. Historical rule identities and the original bucket-to-alert latency remain unverified. | [Attack recreation](deployment-qualification.md#synthetic-recreation-of-historical-scenarios) · [Pinned Webserver fixture](../tests/sigmahq-web/README.md#run) · [Scenar replay](#historical-scenar-replay) |
| T05 | Configurable bounded HTTP body, exact limit and precedence | **Historical.** Ten feature-enabled admission cases passed. The limit applies to event ingestion, defaults to 2 MiB and honors the CLI override. Exact-limit acceptance and limit-plus-one rejection, zero rejection, no partial enqueue, and separate control-plane and OTLP limits are covered by the maintained suites. | [HTTP contract](daemon-operations.md#bounded-http-ingestion) · [Daemon test selectors](daemon-operations.md#reproduce-the-operational-checks) |
| T06 | Supervision, reload, rejected input and durable restart | **Historical.** Tests covered health/readiness/status/metrics, retention of working rules after an invalid reload, DLQ, and five local SQLite kill/restart cases including changed-source refusal. Packaged tests separately observed evaluation and a checkpoint before hard restart. Deployed storage, power loss and cluster supervision are unqualified. | [Daemon operations](daemon-operations.md#supervision-reload-and-state) · [SQLite crash profile](../experimental/promise-recovery/README.md#run) · [Local packaging](deployment-qualification.md) |
| T07 | Analyst dispositions and usable tuning filters | **Historical.** Three capture and 11 tuning tests passed, including true-positive protection and generated filters. Production analyst workflow quality remains unqualified. | [Analyst capture and tuning](daemon-operations.md#optional-transports-and-enrichment) · [Daemon test selectors](daemon-operations.md#reproduce-the-operational-checks) |
| T08 | Rule lint, validation, exemplars and coverage | **Historical.** Eight actual-CLI gate tests passed, including deliberately invalid rules, missing examples and coverage gaps. Local Git/Jujutsu satisfies the requested versioning and gate workflow. The optional GitLab template has no service-run result. | [Local gates](rule-quality.md#local-use) · [Verification](rule-quality.md#verify-the-gates) |
| T09 | Live dynamic IP lists and failed refresh policy | **Historical.** Sixteen dynamic-source integration tests passed for refresh, cached fallback and a required-source refusal. The daemon distinguishes retained cached values from newly admitted revisions. | [Dynamic sources and test selectors](daemon-operations.md#optional-transports-and-enrichment) |
| T10 | MITRE reference import and exact technique attachment | **Historical.** The pinned Enterprise bundle passed import; four daemon alert oracles verified exact external references, including parent and child techniques. Attachment uses the first technique tag. Remote TAXII synchronization and continuous refresh are unqualified. | [Bundle import and daemon checks](daemon-operations.md#optional-transports-and-enrichment) |
| T11 | NATS, OTLP and TLS in a feature-enabled daemon | **Historical.** Eight NATS, 11 OTLP and 11 TLS cases ran with no service skip. Linux packaging separately passed NATS, OTLP/HTTP JSON and mTLS with expected peer/client refusal. A missing Docker service can cause the NATS test to return early. Core NATS transport evidence leaves durable broker recovery open. | [Feature build and suites](daemon-operations.md#optional-transports-and-enrichment) · [Packaged tests](deployment-qualification.md) |
| T12 | Correlations, cardinality, compatible scans, regex, Unicode and prefilter safety | **Historical.** The finite corpus and 45 scalar-reference engine profiles passed. **Executed.** The Docker keyword/field-state guard was explicitly run. The matrix and catalogue planner qualify declared window, schema and output profiles. Exact cardinality and HLL have separate contracts; a small-set match gives no general HLL error bound. Unsupported regex and prefilter domains remain explicit, and the full engine matrix and original workload were outside this closure run. | [Execution matrix](../tests/sigma-execution/README.md) · [Corpus prefilter](../scripts/clickhouse-corpus/README.md#prefilter-limits) · [Rule support](rule-support.md) · [Distinct policy](optimizations.md#distinct-cardinality-policy) · [Compatible scans](runner-consumer.md#automatically-plan-correlation-scans) |
| T13 | Prepare-once scheduling, late inputs, restart, state and occurrence completeness | **Executed.** Across 42 comparisons, the pinned Normalizr/daemon/Antalya fixtures retained six periodic gaps and one expired late occurrence in literal mode. Frozen-source recovery evaluated the complete fixture inventory in default mode. The actual LO adapter qualified persistent scheduling state, cold recovery, explicit same-source reread, quiescent handover with rule-derived history, and exact retained contributor manifests. **Expected refusals.** Changed source or custody, expired dispatch, unverifiable legacy state and excess proof size. Arbitrary arrival-order parity, general incremental SQL state, external retention and distributed ownership remain unqualified. | [Literal and recovery modes](../tests/pipeline-comparison/README.md#explicit-execution-profile-and-window-boundaries) · [Occurrence receipts](completeness.md#fixture-proof-limits) · [LO commands](#host-and-source-commands) · [Known issues](known-issues.md) |
| T14 | Durable downstream publication and retries, including Detectr | **Historical.** Destination fault tests ran on real PostgreSQL and Elasticsearch, including lost write acknowledgements. **Executed.** The governed V1 fixture qualified both services with compiler-specific approvals, immutable readback and exactly one original SELECT across reopen. The RustFS/Promise fixture checked conditional writes, task resolution and five-second process exit, with expected refusals for conflicting or missing artifacts. In the Iceberg witness, Detectr generated the publication plan. After restart, Pipelinr reproduced the same held-snapshot SQL work and refused a snapshot change for that occurrence. PyIceberg and Antalya independently read the exact held and latest rows. Production custody, distributed operation and destination latency remain unqualified. | [Destination contract](continuous-host.md#select-a-destination) · [Governed lifecycle](../tests/registry-lifecycle/README.md) · [S3 campaign](../experimental/promise-recovery/README.md#run) · [Iceberg command](#host-and-source-commands) |
| T15 | Warm/cold optimization acceptance and NULL equality boundary | **Historical.** Scoped numeric, text-index and complete-evidence measurements retain their individual storage and output profiles. **Executed.** The representative fixture checked explicit state semantics and the raw native JSON common absent/null result. Qualified typed scalar references can compare null/null under the declared presence semantics. Plain `prepare_scan` without a data contract keeps legacy SQL NULL comparison. Current warm/cold performance acceptance remains open. | [Optimization scope](optimizations.md#what-the-measurements-establish) · [Field-reference semantics](clickhouse.md#modifier-mapping) · [Performance acceptance](#performance-acceptance) |

## Extended requirements

| Requirement | Result and remaining scope | Reproduce |
|---|---|---|
| ATT&CK Detection Strategies | **Historical.** Local import validated 26,699 objects with zero rejects or unresolved references. The prepared catalogue run compared 706 exact technique associations and alerts and 2,585 detailed objects. The daemon attaches compact references; explicitly declared Analytic mappings carry their own provenance. Live reference refresh and a paired enabled-route cost decision remain unqualified. | [Prepared catalogue and alert context](attack-detection-strategies.md) |
| Governed site exceptions | **Executed.** Normalizr derives the site from an admitted route; native and SQL consumers retain distinct occurrences, compiler-specific V1 observation/enforcement approvals and original publication identities through failed refresh, lease expiry, linked replay and revocation. A failed refresh grants no new authority. **Expected refusals.** Unapproved context, spoofed site, invalid/stale generation, expired admission and changed immutable source. Continuous refresh remains an installation responsibility. | [Registry and Git provenance](../sigma-registry.md) · [Governed execution](runner-consumer.md#governed-site-exceptions) · [V1 service fixture](../tests/registry-lifecycle/README.md#run-locally) |
| Scenar → Debinarizr → Normalizr → Detectr | **Executed.** Fresh finite generation and EVTX export produced 1,148 Windows records: 410 were evaluated, 738 were explicitly unsupported, none were rejected, and the 18 expected matching occurrences were preserved. A local Scenar live snapshot delivered two windows with 12 evaluated records, 21 unsupported records and two expected matches through an explicit XML-to-EVTX bridge. **Historical.** The separate finite Pipelinr replay exercised modeled Tasks ownership and cold reopening. A current-source Tasks rebuild, deployed live workflow, interruption recovery and throughput remain unqualified. | [Fresh chain and limits](#fresh-scenar-chain) · [Historical Tasks replay](#historical-scenar-replay) · [Execution boundaries](execution-contract.md#bucket-to-bucket-stage-boundaries) |
| Logs that cannot be normalized | **Executed.** A mixed envelope/NDJSON object preserved two accepted records around one unsupported and one rejected candidate. The explicit original-JSON route independently returned the expected one and zero native matches on a format refused by the Windows adapter; retained replay preserved the checkpoint and sole delivery obligation. **Expected refusals.** Malformed JSON and a different envelope shape prevented the entire object's normalization, including valid neighbors, while preserving verifiable raw bytes. Original-JSON evaluation also refused an incompatible field type without advancing its checkpoint. Automatic fallback, raw-text detection and deployed continuation remain unqualified. | [Normalization and original-JSON boundaries](known-issues.md#normalizr-input-001-decode-failures-withhold-valid-neighboring-records) · [Completeness accounting](completeness.md) |
| Promise shutdown and cleanup errors | **Executed.** Original and corrected Promise executables each passed the bounded RustFS effect/replay campaign and five-second exit gate. Detailed workflow and GNAP close results were exercised separately. **Expected provider witness.** SlateDB 0.18.1 logged a fenced writer cleanup and returned public close success. Arbitrary provider latency and errors omitted by the provider API remain open boundaries. | [Known issues and reproductions](known-issues.md) |
| Performance nonregression | **Unqualified.** HTTP and SQL remain open after normal host admission refused before any samples. Functional harness and SQL controls passed. SQL has a separate paired decision protocol with before/before controls, repeated sessions and interference checks; admitted measurements remain required. | [Performance acceptance](#performance-acceptance) |
| Cleanup and evidence retention | The fixture owns its disposable state and services. Preserve input/lock/executable hashes, result receipts, refusals and replay material under ignored `local/` before removing only owned resources. An interrupted run can require explicit cleanup using its retained service inventory. | [Deployment cleanup](deployment-qualification.md) · [SQL service cleanup](../tests/performance/README.md#run) · [Failure and incomplete receipts](../experimental/promise-recovery/README.md#structured-failures-and-incomplete-runs) |

## Host and source commands

The following handover selector runs in Pipelinr with the sibling Antalya
fixture and an existing private scratch root. Select `elasticsearch` for its
other destination. Use `live_lo_admission_completion_recovery_and_delivery`
with PostgreSQL for the original recovery campaign. The live selectors are
default-ignored. Historical migration and refusal selectors also require
authentic old preparations or completions in the same retained service context.
A pre-upgrade stage missing contribution evidence is a refusal control.
[Installation and recovery contract](continuous-host.md#lo-tasks-sql-adapter)

```sh
python3 crates/pipelinr-continuous-lo/scripts/qualify.py \
  --destination postgresql --scratch-root "$QUALIFICATION_SCRATCH" -- \
  cargo test --locked --manifest-path crates/pipelinr-continuous-lo/Cargo.toml \
  --test live -- live_source_handover_correlation_history --ignored --exact --nocapture
```

For governed destination readback, run `python3 tests/registry-lifecycle/run.py`
once per `--destination postgresql` and `--destination elasticsearch`, with
distinct `--evidence` paths. Use actual Store V1, Normalizr, native and SQL
inputs from the selected context. Both destination runs used PostgreSQL 17.12
for governance and Antalya 26.6.8.20004 for the source. Each destination
returned two original alerts and four additional successor alerts under its
own approvals for the same compiler pair. The S3 fixture uses explicit standalone
Promise and RSigma executables and leaves authentication disabled for that campaign.
[Governed run](../tests/registry-lifecycle/README.md#run-locally) · [Recovery run](../experimental/promise-recovery/README.md#run)

In Pipelinr, run `python3 tests/iceberg_recovery.py --pipelinr PATH --publication-plan PATH --antalya-image IMAGE`
with `PIPELINR_TEST_ROOT` set to an owned scratch directory. Use Pipelinr's
default CLI and Detectr's `publication-plan` binary built with feature
`publication`. The integrated check used PyIceberg 0.10.0 and Antalya
26.8.34.20001, image
`altinityinfra/clickhouse-server@sha256:0989fbcd21552463cff9ef8d7a44bd2213a2c8e1879816f856a744a14b28e77a`.
Both readers verified all original IDs, profiles and nanosecond timestamps in
the held nine-row snapshot after 18 rows became visible in the latest snapshot.
Pipelinr regenerated the original SQL-work document and refused a changed
snapshot for the same occurrence. Keep the corresponding catalogue, engine and
source proof with the result.
[Iceberg read binding](iceberg-read-pin.md)

## Fresh Scenar chain

The finite CLI check uses Scenar `00e84d0a5ed1aca3e0861c6c61df5804341cb403`,
EvidenceForge `8a1d25daf0ce4757fb918a14f38582120c27be09` and a fresh Debinarizr
build from `47c6b34e8af5f88c0ee6e008d06eaa956a867fe6`. It reuses the verified
Normalizr and Detectr executables identified in the reproduction context above.
The independent oracle reads original public XML before EVTX encoding and decoding;
its predicate is Sysmon event 10 targeting `lsass.exe`, not an attack classification.
Every accepted occurrence is projected and evaluated, including nonmatches.
Original nanosecond timestamps are retained; native matching explicitly floors
them to seconds and accounts for rounding in projection receipts.

The bounded live check uses an archived local Scenar snapshot, not published main.
It consumes completed immutable windows while the producer runs. Windows XML is
explicitly encoded to EVTX before Debinarizr; direct XML input to Normalizr is
refused. Live generation uses EvidenceForge
`152fd17ea1f58ac0251422095d5a159ce2e6b7fb`, whose
[quality evaluator fix](https://github.com/f1b0-gh/EvidenceForge/tree/fix/windows-4688-quality-user)
handles an absent Windows 4688 target account without relaxing acceptance thresholds.
The consumer's manifest deduplication is in memory; it establishes no crash-recovery
or durable publication guarantee. Unsupported records are counted, not evaluated.

These are retained local experiments, not a maintained end-to-end command in this
repository. Reproduction requires their pinned inputs, executable archives, scripts
and receipts. They do not qualify the deployed Pipelinr/Tasks chain or performance.
The separate input-failure check uses the same Normalizr executable and verifies
both successful publications and raw retention after the expected decode refusals.

## Historical Scenar replay

From a Pipelinr checkout on Linux, set `SCENAR_EVIDENCE` to the directory
holding the retained `task-workflow` executable and `public-evtx.tar.gz`.
The executable's source revision is unknown. Rebuilding this Tasks fixture from
current sources remains unqualified; the fresh CLI chain above is a separate check.
Verify the public bundle separately with
its Scenar manifest and supply only public observations to the test.

```sh
(
  set -eu
  scenar_evidence=$(realpath "${SCENAR_EVIDENCE:?Set SCENAR_EVIDENCE}")
  (
    cd "$scenar_evidence"
    sha256sum --check <<'SHA256'
1cef734da26960be4e898cd3032ec7ed392a6c2b5de727f2508bb993796686a4  task-workflow
c9dd269337de2dbc3e978df18ac130f3513e58b53c2b55948b8840c24b3a73af  public-evtx.tar.gz
SHA256
  )
  replay_dir=$(mktemp -d)
  tar -xzf "$scenar_evidence/public-evtx.tar.gz" -C "$replay_dir"
  printf 'Replay directory %s\n' "$replay_dir"
  TMPDIR="$replay_dir" PIPELINR_SCENAR_PAIR="$replay_dir/public-evtx" \
    PIPELINR_SCENAR_OUTPUT="$replay_dir/results" "$scenar_evidence/task-workflow" \
    --ignored --exact scenar::frozen_scenar_pair_preserves_native_predicate_through_tasks --nocapture
)
```

## Performance acceptance

The current normal HTTP attempt refused its host before launch, with zero
warmups and zero measured samples. The normal gate requires monitored CPUs at
most 20% busy and CPU pressure at most 10%. Both HTTP and SQL timing acceptance
remain open. The HTTP harness compares the historical release at `d77c0bf0` and
the current patched CLI at `a5d1025d` for this qualification, with
`daemon,stix-enrich`, exact alert oracles, and separate CPU and completed-output
wall decisions. Run the driver and then its analyzer. The prior unpaired
Strategies cost observation carries no before/current decision.
[HTTP commands](../tests/http-performance/README.md#run-and-analyze) · [5% decision](../tests/http-performance/README.md#admission-and-decisions)

The maintained SQL README describes the generic paired numeric interface.
Its `--no-direct-count` flag selects wrapped counts. For this qualification's
exact replay, set `SQL_REPLAY` to the retained `reproduce.sh` in the performance
evidence and run it from the reviewed RSigma checkout. Use `paired-sql` for the
numeric comparison or `scalar-sql` for the paired wrapped/scalar-count
comparison. Give each invocation a distinct new output path. Each mode runs
its own three-second host probe before starting SQL services. The modes use the
same logical inputs across their arms and check exact control IDs and sample
counts.

```sh
bash "$SQL_REPLAY" "$PWD" "$PAIRED_SQL_OUTPUT" paired-sql
bash "$SQL_REPLAY" "$PWD" "$SCALAR_SQL_OUTPUT" scalar-sql
```

The nine finite eight-row controls and 33 HTTP/SQL harness contract tests passed
as functional checks. The [SQL nonregression command](../tests/performance/README.md#sql-nonregression-decision)
checks paired confidence intervals, before/before controls and raw host/service
interference counters against a 5% margin. Qualification still requires an admitted
host and adequate samples. Direct converter query statistics omit full-runner work, MV
ingestion and durable lifecycle clocks. Full-runner, source acquisition, recovery and destination
publication require their own measurements. Historical 4M/50M shared-host wall
times and finite functional passes provide no production sizing result.
[Generic paired SQL interface](../tests/performance/README.md#paired-numeric-measurements) · [Full-runner fixture](../experimental/sql-performance/README.md#runner-correlations-with-complete-evidence)
