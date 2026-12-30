# Documentation

See the [project README](../README.md) for installation and performance, and the [architecture guide](../ARCHITECTURE.md) for component boundaries and data flow.

| Task | Guides |
|---|---|
| Compile Sigma rules | [Supported rules](rule-support.md), [ClickHouse backend](clickhouse.md), [event data and field mappings](data-contracts.md) |
| Prepare and govern rules | [Package format](registry-package.md), [registry and exceptions](sigma-registry.md), [quality checks](rule-quality.md), [ATT&CK enrichment](attack-detection-strategies.md) |
| Run and deliver findings | [Runner setup](runner.md), [consumer interface](runner-consumer.md), [Iceberg snapshots](iceberg-read-pin.md), [scheduling and delivery](continuous-host.md) |
| Operate a deployment | [Daemon operations](daemon-operations.md), [execution guarantees](execution-contract.md), [occurrence completeness](completeness.md), [deployment qualification](deployment-qualification.md) |
| Assess performance and limits | [Measurements](performance.md), [SQL optimizations](optimizations.md), [Iceberg read paths](iceberg-optim.md), [known issues](known-issues.md), [reader observations](antalya-reader.md) |
| Test or change the integration | [Test coverage](test-completeness.md), [qualification guides](qualification/), [runner fixtures](fixtures.md), [upstream patch workflow](upstream.md) |
