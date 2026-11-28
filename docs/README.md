# Documentation

Start with the [project README](../README.md) for installation and the measured
comparison. The references below describe the maintained implementation.

| Task | Reference |
|---|---|
| Check whether a rule can execute | [Rule support and limits](rule-support.md) |
| Configure SQL conversion | [ClickHouse backend](clickhouse.md) |
| Preserve event states, types and field mappings | [Data contracts](../rsigma-data/README.md) |
| Integrate query preparation and results | [Runner consumer contract](runner-consumer.md), [runner setup](../rsigma-antalya-runner/README.md) |
| Manage rules and operational exceptions | [Registry responsibilities](../sigma-registry.md), [package format](registry-package.md) |
| Validate rule changes | [Rule quality gates](rule-quality.md) |
| Add ATT&CK Detection Strategy context | [Prepared enrichment](attack-detection-strategies.md) |
| Schedule work and deliver alerts | [Continuous host](continuous-host.md) |
| Define replay and acknowledgement guarantees | [Execution contract](execution-contract.md), [occurrence completeness](completeness.md) |
| Operate the event daemon | [Daemon operations](daemon-operations.md) |
| Reproduce deployment and synthetic checks | [Deployment qualification](deployment-qualification.md) |
| Check qualification scope and remaining gaps | [Test completeness](test-completeness.md) |
| Bind a retained Iceberg snapshot | [Iceberg read bindings](iceberg-read-pin.md) |
| Understand measured performance | [Benchmarks](performance.md), [SQL optimizations](optimizations.md), [Iceberg choices](../iceberg-optim.md) |
| Maintain the pinned upstream patch | [Upstream workflow](upstream.md) |
| Check unresolved limits | [Known issues](known-issues.md), [Antalya engine questions](../antalya-question.md) |

Qualification harnesses describe their inputs, expected refusals and execution
requirements in their own READMEs: [Sigma execution](../tests/sigma-execution/README.md),
[SQL performance](../tests/performance/README.md),
[HTTP performance](../tests/http-performance/README.md),
[pipeline comparison](../tests/pipeline-comparison/README.md),
[SQL corpus](../scripts/clickhouse-corpus/README.md),
[recovery](../experimental/promise-recovery/README.md) and
[SQL experiments](../experimental/sql-performance/README.md).

A supported conversion, a finite fixture result and a deployed delivery guarantee
are separate claims. Keep plans, raw reports and run history under ignored `local/`.
