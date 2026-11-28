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
  --output local/corpus-4m-execution

# Separate sudoers/model scaling input; requires sufficient free disk.
python3 tests/historical/generate.py --rows 50000000 --output local/sudo-50m

# Avoid the giant NDJSON intermediate by amplifying the 101 events inside Antalya.
python3 tests/historical/scale_models.py --binary /absolute/path/rsigma \
  --rows 50000000 --output local/storage-50m
```

The 300-rule generator constructs a witness for every rule and evaluates each
finite template with an independent Python predicate interpreter. It records
all expected rule identities by template and exact amplified counts. This keeps
overlapping matches, nulls and empty strings visible. The aggregate qualification
executes the complete bundle, the 263-rule streaming query and the 37-rule
scheduled query against real Antalya, requiring exact per-rule counts. At scale,
this checks aggregates; it does not audit every emitted occurrence. The existing
[corpus engine tests](../scripts/clickhouse-corpus/README.md#tests) separately
exercise exact finite identities, both materialized-view alternatives and replay.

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
