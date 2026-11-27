# HTTP daemon qualification

This Linux/Python 3.11+ standard-library harness compares two retained release
binaries with exact event/alert checks. It does not build RSigma, modify services,
reserve CPUs exclusively or change unrelated workloads. HTTP performance is a
separate boundary from the SQL query benchmarks in `../performance`.

The default routes use 16 rules with 500-event requests, 300 rules with
2,000-event requests, and 16 rules with 4,000-event requests. The last route crosses
1 MiB per body and exercises complete line-size preflight while remaining below
the original 2 MiB request limit. Each sample sends 500,000 events with 10% hits
and 256-byte padding. These are finite synthetic workloads, not universal Sigma
or production throughput claims.

## Run and analyze

Build both binaries with identical release options and `daemon,stix-enrich`.
Keep a build-provenance JSON containing `baseline_binary_sha256`,
`final_binary_sha256`, `features: ["daemon", "stix-enrich"]` and the corresponding
source/patch identities, toolchain and build profile. The harness checks actual
binary digests against this retained input. The metadata is an audit trail, not
an independently attested build or a cryptographic signature.

```sh
python3 tests/http-performance/run.py \
  --baseline /absolute/path/baseline-rsigma \
  --candidate /absolute/path/candidate-rsigma \
  --provenance /absolute/path/build-provenance.json \
  --output local/http-qualification/run-001

# Run only after the driver exits; analysis must not overlap measurement.
python3 tests/http-performance/analyze.py \
  --report local/http-qualification/run-001/report.json \
  --manifest local/http-qualification/run-001/manifest.json \
  --output local/http-qualification/run-001/analysis.json
```

The output directory and analysis file must be new. A campaign retains the
manifest, exact harness sources, original build provenance, every sample and
warmup, daemon logs, and complete NDJSON alerts. All execution evidence belongs
under ignored `local/`. No temporary repository is created. Owned children are
stopped on failure/interruption; cleanup attempts continue even if another
cleanup fails, preserving the original failure and cleanup causes.

`run.py` exits 0 only when the complete output audit passes. This does **not** mean
performance is qualified. Exit 2 with `environment_refused` means the initial
host check failed and no daemon was launched. Execution/oracle failures produce
an unsuccessful exit and a retained failure report. `analyze.py` exits 0 only for
a qualified campaign, 2 for a complete but unqualified campaign; malformed or
incomplete evidence raises an error rather than producing a favorable analysis.

## Protocol and clocks

Payloads are encoded once and reused byte-for-byte across variants. Rule and
original-event identities, complete payloads, duplicate multiplicity and missing
matches are checked by a bounded streaming audit after graceful shutdown. Reused
event IDs across repetitions are deliberate; the oracle requires exactly the
expected multiplicity. Warmups are included in that audit.

The driver uses two Tokio and two Rayon workers on two distinct physical cores;
the client uses a third. Defaults are logical CPUs `0,2` and client `4`. Select
other cores with `--engine-cpus` and `--client-cpu`; overlapping SMT siblings are
refused. Sibling CPUs are monitored too. Affinity limits placement but does not
exclude other processes from those cores.

Two sessions reverse daemon startup and control/comparison order. Each session
has four A/A blocks (the baseline in both slots) and eight A/B blocks. Each block
runs ABBA or BAAB, alternating by session and block; its two observations per
variant form one statistical unit. Each daemon has two full warmups. All output
and telemetry observations remain in the report; there is no outlier removal.

Measured clocks are:

- Wall time from the first HTTP send through processed-event count and expected
  file-sink newline count. This includes client transport and file output, not
  `fsync`, SIEM delivery, or complete per-alert durable latency.
- Daemon process CPU from `/proc/<pid>/stat`, separately from client CPU.
- HTTP request acceptance p95, reported separately from completed-output time.

Startup, payload generation, final exact content audit and analysis are outside
the event-processing clock. Peak RSS, page faults, thread context switches,
physical CPU activity, pressure and affinities remain inspectable. The harness
does not infer scheduler wait time from context switches. It records whether
kernel scheduler statistics are enabled, without changing host configuration.

`--transport close` is the default: each request opens a connection, preserving
the earlier benchmark's connection-per-request shape. `--transport keepalive` explicitly tests
persistent connections and records actual connection openings. These are distinct
workloads; do not mix their samples or attribute transport changes to engine code.
Ingestion POSTs are never automatically retried after uncertain acceptance.

## Admission and decisions

Before starting daemons, a three-second probe requires every selected physical
CPU (including siblings) to be at most 20% busy and system CPU-pressure time at
most 10%. It does not wait repeatedly for a favorable window. During each sample:

- External CPU activity, after subtracting measured daemon and client CPU, must
  consume at most 5% of one wall-clock second per second. The allowance is **not**
  multiplied by the number of CPUs; concentrated interference cannot be diluted.
- Each unassigned SMT sibling must individually remain at most 5% busy.
- Aggregate I/O-wait and steal must each remain below 1% of elapsed wall time.
- Every captured daemon/client thread must have the expected affinity and stable
  thread inventory. Missing or inconsistent CPU counters are refused. Small
  negative residuals are allowed only within the explicit `/proc` clock-tick
  rounding envelope; this is not a scheduler-delay measurement.
- Telemetry snapshot overhead must be at most the larger of 20 ms or 1% of wall
  time. Both daemon CPU and completed-output wall samples must last at least one
  second; short samples are retained but cannot qualify.

The analyzer recomputes quality from raw snapshots, checks binary/workload/code
identities against the manifest, and requires complete unique runs, measured
samples and warmups. A contaminated sample invalidates the whole qualification;
it is not silently omitted. These conservative checks detect important local
interference, but do not prove exclusive machine access or constant CPU frequency.

The statistical bound remains 5%, an engineering acceptance criterion rather
than a production SLO. A/A geometric ratios must be within 2% of one and both 95%
intervals within `[0.95,1.05]`. For A/B, both upper 95% bounds and every session
point estimate must be at most 1.05, for CPU and completed-output wall time on
every selected profile. Analysis resamples whole ABBA/BAAB blocks and separately
sessions with blocks; the intervals are finite noise estimates. Acceptance p95
is reported but does not replace either required clock.

Use `--diagnostic` to investigate a busy host. It permits measurement after a
failed preflight, but **can never qualify**, even with favorable ratios. Smaller
`--events`, `--sessions`, `--control-blocks` and `--comparison-blocks` are useful
for smoke tests; below-default qualification dimensions are marked insufficient.
A diagnostic run is not a substitute for a complete admitted campaign.

## Verification

```sh
python3 -m unittest discover -s tests/http-performance -v
```

Tests cover output corruption, missing/duplicate identities, report substitution,
missing telemetry, noise and short-sample refusals, an actual 10% regression,
HTTP connection reuse and recovery, Linux counters, worker affinity and cleanup
failures. Run a finite diagnostic with actual retained binaries to qualify the
driver integration; unit tests alone do not establish daemon behavior or speed.
