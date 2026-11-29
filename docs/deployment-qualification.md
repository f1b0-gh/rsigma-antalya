# Local deployment and synthetic historical qualification

The local deployment harness packages a retained Linux RSigma binary and its
resolved runtime libraries into a scratch image. It retains SHA-256 digests of
those inputs and the resulting image identity. This is reproducible packaging
from retained inputs; retain source revision, upstream lock/patch, compiler and
Cargo feature provenance separately when building the binary. It does not claim
a production rollout or qualify Kubernetes volumes or cluster supervision.

Build the integrations from the reconstructed pin as described in
[daemon operations](daemon-operations.md), then run:

```sh
python3 tests/deployment/image.py --binary /absolute/path/rsigma \
  --output local/deployment-image --tag rsigma-qualification:local
python3 tests/deployment/run.py --image rsigma-qualification:local \
  --output local/deployment-run
```

The packager accepts a trusted dynamically linked Linux binary; `ldd` is not used
on untrusted downloads. The container runs with the invoking user's UID/GID,
read-only root filesystem, no Linux capabilities, bounded CPU/memory and a
writable task-owned state bind mount. The scratch image defaults to UID 65532.
The example configuration bounds the queue and permits an 8 MiB HTTP request;
the daemon's separate 1 MiB line limit still applies. The harness requires Linux,
Docker, OpenSSL and Python 3.11 or later. It uses loopback listeners with host
networking, temporary test certificates and the NATS 2.10.14 image by default;
`--nats-image` can select a retained digest. Keep image digests with evidence.

The local container checks exercise:

- HTTPS with a verified certificate and mandatory client certificate; untrusted
  server and absent client credentials are expected refusals.
- Health, readiness, status and Prometheus endpoints.
- HTTP and OTLP/HTTP JSON enqueueing, followed separately by correlation-state
  evaluation and an observed SQLite checkpoint containing both occurrences.
- Hard container termination and restart against the same persisted database,
  then refusal of the previous state after changing source generation.
- NATS input subscription and evaluation of a separately identified occurrence.

HTTP success reports enqueueing. Neither that response, evaluated state nor a
correlation checkpoint proves external alert persistence. Core NATS here is a
transport check; it is not a JetStream recovery or exactly-once claim. The
[SQLite crash profile](../experimental/promise-recovery/README.md#run) separately
checks loss before checkpoint and duplicate HTTP replay. Keep state database and
journals together, preserve source identity, and use retained input and the host's
delivery/checkpoint protocol for recovery. PostgreSQL/Elasticsearch publication is
qualified at the host delivery boundary, separately from this daemon fixture.

Containers are removed on success and ordinary failure; reports and state remain
in the requested new `local/` directory. An external kill of the harness can
require removing only its `rsigma-deploy-*` containers. The built image is retained
for review; remove its exact tag after qualification when no longer needed.

## Synthetic recreation of historical scenarios

The historical inputs are deliberately regenerated. Their manifests say
**synthetic recreation** and retain deterministic construction, exact identities,
rule/input hashes and independent expected results. They are not recovered
original logs, original SigmaHQ rules, or a production normalization pipeline.

```sh
python3 tests/historical/run.py --binary /absolute/path/rsigma \
  --output local/historical-functional
python3 -m unittest discover -s tests/historical -v
```

This runs the actual evaluator and generated Antalya SQL against 101 sudoers
records on typed, native JSON and hybrid storage. Every model must retain all
101 records, the same 21 matching event identities, 17 explicit null files and
one empty outcome. Negative classes include excluded process names, wrong
syscalls, unrelated files and nulls. A mixed-case positive checks Sigma case
semantics. Native JSON paths are projected explicitly into logical dotted names;
no missing/null distinctions are silently repaired.

The web fixture has 42 synthetic attack requests, three legitimate controls and
6,000 background requests. Its 24 synthetic indicator rules produce exactly 77
attack detections, zero legitimate detections and 12 background detections. An
explicit burst correlation fires for two distinct source-IP groups in each of
finite evaluation and the HTTP daemon, under a one-hour suppression policy. Each
mode must independently retain both exact correlation identities and threshold
counts; repeated modes are not added together to count distinct correlations.
Expected event/rule multiplicities and original payloads are checked. The historical text's inconsistent description
of “42 requests” plus three legitimate controls is represented as separate
populations. A separate [pinned SigmaHQ Webserver qualification](../tests/sigmahq-web/README.md)
checks 85 explicitly identified reference rules and one supplemental rule at
commit `ddf1d4f87fd283513ac1dbf7e178c8a4064047df`. It compares native and
Antalya findings to 109 independently labeled request occurrences, including
repeated payloads and negative controls. Its report includes the upstream
legacy aggregation refusal and an incompatible SQL storage profile. The
identities used in the historical 85-rule run and production bucket or
normalization latency remain unverified.

Generate amplified inputs without loading the population into memory:

```sh
# The 300 supplied SQL predicates, with 303 witness/control templates.
python3 tests/historical/corpus.py --rows 4000000 --output local/corpus-4m
python3 tests/historical/qualify_corpus.py --dataset local/corpus-4m \
  --output local/corpus-4m-execution --timeout-seconds 1800

# Independently ingest through each MV alternative in 100,000-row requests.
python3 tests/historical/qualify_corpus.py --dataset local/corpus-4m \
  --mode mv-bundle --output local/corpus-4m-mv-bundle --timeout-seconds 1800
python3 tests/historical/qualify_corpus.py --dataset local/corpus-4m \
  --mode mv-individual --output local/corpus-4m-mv-individual --timeout-seconds 1800

# Separate sudoers/model scaling input; requires sufficient free disk.
python3 tests/historical/generate.py --rows 50000000 --output local/sudo-50m

# Avoid the giant NDJSON intermediate by amplifying the 101 events inside Antalya.
python3 tests/historical/scale_models.py --binary /absolute/path/rsigma \
  --rows 50000000 --output local/storage-50m
```

The 300-rule generator constructs a witness for every rule and evaluates each
finite template with an independent Python predicate interpreter. It records
all expected rule identities by template and exact amplified counts. This keeps
overlapping matches, nulls and empty strings visible. The qualification executes
the complete bundle, the 263-rule streaming query and the 37-rule scheduled query
against real Antalya. It verifies the stored input identities, template values,
tenant and timestamps, including inputs with no expected detection. For each
returned occurrence it checks the exact rule array and original identity/context.
An exact bitmap and the independent expected cardinality reject missing or
duplicated identities; all 300 per-rule counts are checked in the same queries.
The default `query` mode audits query outputs. `mv-bundle` and `mv-individual`
install one bundled MV or 263 individual MVs before ingestion and apply the
streaming occurrence checks to stored alerts through the `FINAL` read view.
They also check the installed view count and every stored alert's rule version.
The full and scheduled reference queries still run in each mode. These checks
do not establish downstream delivery; the separate
[corpus engine tests](../scripts/clickhouse-corpus/README.md#tests) exercise replay
on finite inputs.

Each mode uses a fresh database, two CPUs, 1,536 MiB container memory, a 1 GiB
query memory limit and strict 32,768-row insert blocks. `--insert-block-rows`
sets the block limit. Larger blocks can exhaust memory while the bundled MV
constructs its per-rule arrays; the 100,000-row profile exceeded the 1 GiB cap.
Separately, `--insert-batch-rows` bounds each insertion request to 100,000 input
rows by default; `0` retains the original single-request profile. The qualifier
copies the source into byte-preserving parts and checks their combined SHA-256
and row count against the input manifest before executing SQL. Reports retain
each part's hash, row count and byte size. This changes request boundaries, not
the input population, predicates or occurrence checks.
At most 1,000 requests are admitted per run to bound the file inventory and SQL
script; smaller batches that would exceed this count are refused before copying.

The additional input copies count against the 8 GiB default disk budget. The
qualifier checks free space while preparing parts, then polls database storage
once per second while preserving a 4 GiB free-space reserve. Sampling can miss
transient overshoot. It removes its container, database and owned input parts on
exit; if container cleanup fails, it retains the parts and reports their path.
`--max-disk-bytes` and `--timeout-seconds` set the bounds; the default timeout is
300 seconds. Preparation checks the deadline every 1,024 rows and deducts its
elapsed time from the execution allowance; these checks cannot interrupt a
blocked filesystem operation.
Reports retain the executed SQL, input and occurrence checks and resource limits.
Process durations include batch preparation, startup, ingestion and verification
and are not admitted performance measurements. Compare strategies with the same
request profile; a successful batched run does not qualify single-request latency.

The Docker controls are skipped by default. With an existing owned scratch
directory, explicitly run all three modes and five query corruptions that preserve
rule counts: duplicate IDs, a missing negative input, out-of-range IDs, swapped
rule attribution and a null tenant. Two further controls corrupt the stored MV
rule version or swap stored event attribution. Each corruption must be refused.
The positive controls split the input across two requests in each mode.
A 303,000-row bundled-MV case also exercises multiple insertion blocks within
the same memory envelope.

```sh
RSIGMA_CORPUS_DOCKER_TESTS=1 \
RSIGMA_TEST_ROOT="${QUALIFICATION_SCRATCH:?Set an owned scratch directory}" \
python3 -m unittest discover -s tests/historical -p test_corpus_occurrences.py -v
```

Generators refuse insufficient free disk before writing. Their estimates are
conservative preflight bounds, not reservations against other processes. A failed
or interrupted generation has no completed manifest and is not admissible input.
All generated evidence belongs under ignored `local/`.

The in-engine amplification first measures a one-million-row probe on all three
models, then projects twice its observed physical storage to the requested size.
It admits the larger run only within the configured disk budget and available
space. During execution it polls owned storage and free space once per second and stops
if the disk budget or 1 GiB free-space reserve is crossed. This is sampled
protection, not a filesystem quota; transient overshoot is possible. A timeout
and container limits of two CPUs and 1,536 MiB memory also apply. `--max-rows` cannot exceed
50 million. It retains generated SQL, exact per-model row/match/null/empty counts,
physical compressed bytes and pruning plans; owned data and containers are removed
after the report is retained. The large run checks aggregates, while the 101-row
run audits matching occurrence identities. The repeated vocabulary, selected ECS
fields, physical keys and synthetic suffixes remain a finite storage experiment.
The hybrid hot set is `host.name`, `event.category`, `linux.file`,
`linux.syscall.name`, `process.name` and `process.command_line`; its identity,
timestamp and outcome are read from JSON. The typed fixture covers nine selected
fields as strings, except nullable `linux.file`; it is not the original wider
ECS numeric/date schema. Timestamp storage and compression conclusions must be
limited to this declared representation.

## Category-scoped corpus

A separate retained experiment reconstructs the original benchmark's 40 topics
and eight event categories with typed UUID, timestamp, numeric and string fields.
Each category has 500,000 of the four million rows. Lowercase shadow fields serve
the supplied ASCII predicates. This fixture uses 302 non-null witness/control
templates; the dense all-alert generator above uses 303 templates and has different
expected counts. Comma-separated values remain strings, not Sigma arrays.

The 1M pilot and 4M query run verify every input identity and field, shadow value,
per-occurrence rule array, tenant, timestamp and per-rule count. The category guard
inside the full bundle and the category-filtered query produce the same 6,955,290
matches. The 263-rule streaming alternatives agree on 822,830 matches; the 37-rule
scheduled query produces 6,132,460. Removing the category restriction deliberately
produces 3.5M out-of-scope occurrences and fails the oracle.

The category-filtered queries report 541,298 logical rows read, against 4,000,302
for the full guarded scan; both include the 302-row reference table. These counters
are not physical disk reads or latency measurements.

The bundled MV and the 263 individual MVs each retain all 822,830 streaming
alerts on 442,060 distinct source occurrences with exact rule versions and
attribution at 4M. Both alternatives also pass the 1M pilot. These runs use forty
100,000-row requests at 4M, strict 32,768-row blocks,
two CPUs, 1,536 MiB process memory and a 1 GiB query cap.

At the accepted 1M scale, all 35 full-result requests pass the per-occurrence
oracle: seven repetitions of each of the five query routes. The two full
300-rule routes each return 1,738,855 matches; the streaming routes return
205,760 and scheduled work contributes 1,533,095. Both MV alternatives retain
the same 205,760 alerts on 110,510 source occurrences, using ten 100,000-row
requests. These are diagnostic checks on a busy host; they do not qualify
strategy timings, ingestion rates or nonregression.

This is a local qualification, not another mode of the maintained generator.
Reproduction requires the retained `profile.py`, `mv_probe.py`, source manifest,
compressed inputs and executed SQL. Matched strategy timings, ingestion rates,
downstream delivery and production sizing remain outside this result.

## Representative numeric and nested storage

Build the matrix emitter and data CLI from the reconstructed checkout. Supply the
matching upstream CLI used for rule conversion. Use a new output directory on a
filesystem that permits executing private copies of the three binaries. Input
receipts bind distinct roles to the bytes read from these copies and from the
snapshotted rules, pipeline and oracle. The test matrix accepts these trusted
case files through its optional `--fixtures DIRECTORY` argument.

```sh
CARGO_BUILD_JOBS=1 cargo build --locked --manifest-path tests/sigma-execution/Cargo.toml
CARGO_BUILD_JOBS=1 cargo build --locked --manifest-path rsigma-data/Cargo.toml --bin rsigma-data
python3 tests/historical/representative_models.py \
  --binary /absolute/path/rsigma \
  --data-binary rsigma-data/target/debug/rsigma-data \
  --matrix-binary tests/sigma-execution/target/debug/rsigma-execution-matrix \
  --output local/representative-storage --rows 50000000 --timeout 3600
```

Seven canonical events and a separate literal oracle cover signed
epoch microseconds, tied identities, consecutive integers beyond binary64 integer
precision, two exact Float64 values, numeric-looking text, booleans and ordered
arrays with repeated nested objects and arguments. All three MergeTree layouts
order by the physical UTC DateTime64(6) clock and String occurrence ID. The ID
is carried in its own column. [Canonical events](../tests/historical/representative/events.ndjson) · [Expected records and matches](../tests/historical/representative/expected.json)

Typed storage uses UInt32 process IDs, nullable
UInt32 parent IDs, nullable Int32 audit user IDs, low-cardinality enums, nullable
file names, native scalar arrays and an array of named tuples.

The native JSON body retains the event fields and signed integer clock. The
hybrid keeps process ID, process name, command line, file, category and outcome
in physical columns and the remaining payload in native JSON. Both JSON
carriers hint the numeric code array as `Array(Int64)` and the steps as
`Array(JSON)`. An untyped empty array has insufficient information to infer
either element type. The nullable parent, audit user, file, tags and code array
each carry a UInt8 state column for absence, explicit null or presence. This
also preserves the distinction when a JSON hint supplies an empty default.
The loader checks source key membership before ingestion. It refuses duplicate
and dotted keys, extra or malformed object members, mismatched scalar/array
types, integers outside the declared range, clocks outside the signed integer
interval [−1,000,000, 1,000,000] µs,
and scores outside the two exact decimal values `-1.5` and `0.125`.

Before amplification the harness reconstructs each event, compares exact
physical values, JSON path/element types and Float64 bits, then checks Sigma
match identities and signed microsecond correlation contributions. Flat views
expose `process.command_line.text` and `process.name.text` as aliases.
The matrix generates presence tests for the optional file and code array using
their state columns, including a selection for an explicitly null file. The data CLI checks those rules against each observed view
schema. Direct native JSON scalar predicates are tested separately, including
the raw backend's common result for absent and explicit-null fields.
An object-array scope is an expected conversion refusal on these routes.

With `--rows 7` the run ends after the finite checks. Larger runs repeat
templates with unique IDs inside the engine. For requests above one million,
the actual million-row probe determines the largest population fitting twice
the measured active disk bytes, the owned disk budget and current free space
above a 4 GiB reserve. Before inserting into each representative table, the
harness stops background merges for that table to bound concurrent memory use.
It checks the active part count, zero active merges and level-zero parts after
each insert, and verifies that all those parts survive through the final size
measurement. Sizes and plans refer to this explicitly unmerged layout.
The harness samples storage during each owned run and
removes its container, anonymous volumes and database directory. Each template
must retain its complete projected values, state codes and every canonical
ordinal exactly once. Generated integer and array count queries must agree
with the literal match classes. The reports retain actual plans, query read
counters, active part counts, compressed bytes and on-disk sizes. These figures
describe the seven repeated payloads under the common sort key. Read bytes
are engine counters, and wall time on a shared host is diagnostic.

## Performance admission and clocks

These runs are functional qualifications. Their process wall clocks include
startup and, for the amplified SQL profile, insertion and three queries; they
cannot establish a regression bound or isolate matching cost. They exclude host
scheduling, triage and durable PostgreSQL/Elasticsearch delivery. Measure those
boundaries separately rather than subtracting unrelated process times.

The [HTTP performance harness](../tests/http-performance/README.md) enforces
quiet-host admission, complete sample telemetry and independent output identity
checks. A busy-host or diagnostic campaign cannot qualify, even if ratios look
favorable. Retain all contaminated samples. The
[SQL performance harness](../tests/performance/README.md) retains its own finite
workload, storage and engine contracts. None of these synthetic inputs establishes
production sizing, the original four-million-event performance figures, or
50-million-row pruning/storage behavior without executing those specific checks.
