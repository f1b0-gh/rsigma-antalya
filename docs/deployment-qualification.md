# Local deployment and synthetic historical qualification

On Linux, the packager runs `ldd` on a trusted dynamic RSigma binary and copies
it and its resolved shared libraries into a scratch image. It records input
SHA-256 digests, binary features and the image ID. Retain source revision, patch,
compiler and build-feature provenance alongside the manifest. Build the binary
with the required integrations. [Daemon build](daemon-operations.md#optional-transports-and-enrichment)

```sh
python3 tests/deployment/image.py --binary /absolute/path/rsigma \
  --output local/deployment-image --tag rsigma-qualification:local
python3 tests/deployment/run.py --image rsigma-qualification:local \
  --output local/deployment-run
```

The harness needs Docker, OpenSSL and Python 3.11+. It runs the container under
the caller's UID/GID with a read-only root, no capabilities, bounded CPU/memory,
host networking, loopback listeners and an owned writable state mount. The
scratch image defaults to UID 65532. `--nats-image` overrides `nats:2.10.14`.
Choose new output paths. The report, SQLite state and image survive cleanup.
After an external harness kill inspect its `rsigma-deploy-*` containers.

The checks cover server/client certificate refusal, mTLS, health, readiness,
metrics, HTTP and OTLP enqueue, two evaluated occurrences in a SQLite checkpoint,
hard restart with preserved state, changed-source refusal and a separate Core
NATS occurrence. Checkpoint readback establishes saved evaluation state.
Downstream delivery and broker replay require their own checks. [Crash profile](../experimental/promise-recovery/README.md#run) · [Alert delivery](continuous-host.md)

## Synthetic recreation of historical scenarios

The generators retain deterministic inputs, exact identities, rule hashes and
independent expected results under a new output directory in `local/`.

```sh
python3 tests/historical/run.py --binary /absolute/path/rsigma \
  --output local/historical-functional
python3 -m unittest discover -s tests/historical -v
```

The sudoers case checks 101 events across typed, native JSON and hybrid storage.
Each layout must yield 21 matching identities, 17 null files and one empty outcome. The web case checks
42 synthetic attacks, three legitimate controls and 6,000 background requests
against 24 indicator rules. It expects 77 attack matches, zero control matches,
12 background matches and two source-IP burst groups independently in finite
evaluation and the HTTP daemon. The pinned SigmaHQ Webserver fixture has its own
rules and labeled requests. [Webserver qualification](../tests/sigmahq-web/README.md)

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

The 300-rule corpus uses 303 templates. Its independent predicate interpreter
records all expected rules per template and amplified counts, including overlaps
and controls. The qualifier checks every stored input identity, tenant, timestamp
and template value, then every returned occurrence, rule array and per-rule count.
All modes execute full and scheduled reference queries. The query route also runs
the 263-rule streaming query. The two MV modes install one bundled or 263
individual views before ingestion and check stored streaming alerts, installed
view counts and rule versions via `FINAL`.

Each run uses two CPUs, 1,536 MiB container memory, a 1 GiB query limit and
32,768-row insert blocks (`--insert-block-rows`). `--insert-batch-rows` defaults
to 100,000 rows per request, with at most 1,000 requests. Set it to 0 for one
request. The qualifier checks byte-preserving copies against the source digest
and row count. The 8 GiB default disk budget includes these copies and keeps a
4 GiB free-space reserve. `--max-disk-bytes` and `--timeout-seconds` control
the bounds (300 seconds by default). Disk checks sample once per second and can
miss transient peaks. Failed container cleanup retains input parts for recovery.
[MV limits](known-issues.md#corpus-mv-001-materialized-ingestion-memory-limits)

Docker corruption controls are opt-in. Use a private existing scratch directory.
They exercise count-preserving identity, attribution, tenant and rule-version
mutations and require each corrupt run to fail.

```sh
RSIGMA_CORPUS_DOCKER_TESTS=1 \
RSIGMA_TEST_ROOT="${QUALIFICATION_SCRATCH:?Set an owned scratch directory}" \
python3 -m unittest discover -s tests/historical -p test_corpus_occurrences.py -v
```

The independent sudoers storage scaler avoids the NDJSON intermediate by
amplifying inside Antalya. It runs a one-million-row probe before larger
populations, projects twice the measured storage, preserves 1 GiB free and caps
the request at 50 million. The finite 101-row run checks occurrence IDs. The
scaled run checks aggregate counts, sizes and pruning plans for its nine-field
string/nullable-string representation.

## Category-scoped corpus

The separate category reconstruction uses 40 topics in eight categories, 302
non-null templates and typed UUID/timestamp/numeric/string fields. Its oracle
checks category guards, shadow values, exact per-occurrence rule arrays and MV
rule versions. Its input distribution and expected counts differ from the
303-template dense corpus. Reproduction requires the retained profile, MV probe,
source manifest, input and executed SQL. The maintained corpus generator exposes
the dense profile. [Qualification inventory](test-completeness.md)

## Representative numeric and nested storage

Build the matrix emitter and data CLI after reconstructing upstream. Use a new
directory on a filesystem that permits execution of private copies of all three
binaries. The harness binds those copies, rules, pipeline and oracle in its
input receipts.

```sh
CARGO_BUILD_JOBS=1 cargo build --locked --manifest-path tests/sigma-execution/Cargo.toml
CARGO_BUILD_JOBS=1 cargo build --locked --manifest-path rsigma-data/Cargo.toml --bin rsigma-data
python3 tests/historical/representative_models.py \
  --binary /absolute/path/rsigma \
  --data-binary rsigma-data/target/debug/rsigma-data \
  --matrix-binary tests/sigma-execution/target/debug/rsigma-execution-matrix \
  --output local/representative-storage --rows 50000000 --timeout 3600
```

Seven events cover signed epoch microseconds, tied clocks, integers beyond
binary64 precision, exact Float64 values, numeric-looking text, booleans and
ordered arrays of repeated objects. All layouts sort by physical UTC
DateTime64(6) and String occurrence ID. Typed storage uses native scalars,
arrays and named tuples. Native JSON and hybrid layouts hint integer-code and
object-step arrays. UInt8 state columns preserve absence, explicit null and
presence for nullable fields. The loader rejects duplicate/dotted keys, malformed
members, out-of-range clocks/integers and unqualified score values.
[Inputs](../tests/historical/representative/events.ndjson) · [Oracle](../tests/historical/representative/expected.json)

Use `--rows 7` for finite reconstruction, physical types, float bits, rule match
IDs, presence checks and signed-microsecond contributions. Object-array scope
has an expected conversion refusal on these routes. Larger populations repeat
templates with unique IDs. Above one million, a measured probe limits the admitted
population so twice the projected disk use fits the budget while preserving
a 4 GiB free reserve. Merges stop before inserts. The harness verifies level-zero parts and
retains compressed/on-disk bytes, plans and engine read counters for that
unmerged layout.

## Performance admission and clocks

Process wall times include preparation, startup, ingestion and verification.
They exclude host scheduling, triage and confirmed destination delivery. Use
the independent harness with its workload and host-admission criteria for
performance comparisons. [HTTP harness](../tests/http-performance/README.md) ·
[SQL harness](../tests/performance/README.md)
