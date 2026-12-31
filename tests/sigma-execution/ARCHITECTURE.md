# rsigma-execution-matrix

A converted rule can execute successfully while selecting the wrong events. The matrix runs fixtures in shards and compares SQL results with a reference evaluation.

## State and failures

The harness owns fixtures and subprocesses. Preserve the failing rule, input and shard on a mismatch. A subprocess failure leaves that comparison incomplete.

[Entry point](src/main.rs)
