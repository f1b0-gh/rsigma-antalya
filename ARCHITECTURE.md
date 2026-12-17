# Architecture

A Sigma rule describes which events matter. A deployment binds that rule to
a tenant, data contract, evaluation schedule and output policy. The runner
executes a finite read of the sources that the host has retained for that
deployment. A query can finish successfully and still leave a gap in coverage
if an event arrived outside the selected interval.

## Components and dependencies

| Component | Responsibility | Depends on |
| --- | --- | --- |
| [Patched RSigma](docs/upstream.md) | Parse Sigma, evaluate reference cases and compile ClickHouse SQL. The CLI can print SQL without a database. | [Pinned base and ordered patches](upstream.lock.json) |
| [rsigma-data](rsigma-data/src/lib.rs) | Map logical fields to physical columns and qualify rules and filters against a declared schema. | Patched parser, evaluator and converter |
| [Runner](rsigma-antalya-runner/src/lib.rs) | Plan source-bound reads, enforce limits and return verified results with evidence. | RSigma, rsigma-data and the [bundled Antalya client](docs/runner-dependencies.md) |
| [LO adapter](rsigma-antalya-lo/src/lib.rs) | Bind a prepared query, hot copy or Iceberg retention change to a retained Promise task and check dispatch permits. | Runner, Promise and GNAP |
| [Host](docs/continuous-host.md) | Authorize work, retain sources and receipts, recover interrupted attempts, publish findings and advance progress. | Runner and the host's chosen task and storage services |

The public runner and LO adapter have independent Cargo workspaces. The
runner has no dependency on LO, Detect or a publication database. A
[generated rule package](docs/registry-package.md) carries rules and their
provenance. It has a separate lifecycle from the executable that reads it.

## From rule to finding

1. **Qualify the input.** For a rule matching PowerShell, map `CommandLine`
   to the actual field and verify its type. Bind a stable event identity,
   tenant and event clock. Reject incompatible mappings before execution.
   [Data contracts](docs/data-contracts.md)
2. **Freeze the read.** Select the interval, any required history, sealed
   MergeTree tables and retained Iceberg snapshots. The same event can appear
   on both tiers. The runner reconciles overlap by identity before matching
   and refuses conflicting copies. [Source bindings](docs/iceberg-read-pin.md)
3. **Compile and authorize.** The backend emits SQL. The runner may share a
   physical scan between compatible rules. It binds the approved request to
   its source, parameters, settings and identity. Distinct counts are exact
   unless the caller explicitly requests estimates. [SQL semantics](docs/clickhouse.md)
4. **Execute under a budget.** Admit an attempt, prepare it and retain the
   recovery receipt before dispatch. The runner stages bounded Arrow batches.
   It requires terminal proof for the original query before exposing results.
   A lost in-flight owner can permanently quarantine a slot.
   [Monitoring attempts](docs/runner.md#monitoring-attempts)
5. **Publish and checkpoint.** Drain verified results, including the zero-hit
   case. Bind findings to the rule revision, source and evidence. The host
   confirms delivery before advancing its cursor. After an uncertain response,
   reconcile the original receipt before deciding whether work can resume.
   [Consumer contract](docs/runner-consumer.md)

## Coverage and recovery

A periodic query observes only its selected window. The host must track
uncovered intervals, retain enough history for replay and correct late data
against a frozen source. A successful query does not prove that every event
was evaluated. The [coverage fixtures](docs/completeness.md) distinguish
these outcomes, and the [execution contract](docs/execution-contract.md)
describes the recovery steps.

## Source and verification

[Preparation](docs/upstream.md) reconstructs the upstream checkout under
`local/`. The patch series includes evaluator, runtime and CLI changes as
well as the ClickHouse backend. Review changes in the reconstructed source,
then export and verify the whole series with its lock. [Core CI](.github/workflows/core.yml)
checks the public build and offline tests. [Live qualification](docs/test-completeness.md)
exercises service-dependent behavior separately.
