# rsigma-antalya-lo

Detection jobs need a durable handoff between Promise and the Antalya runner. This adapter accepts tasks, prepares the batch and requests GNAP dispatch.

## State and failures

Promise retains task identity. The adapter tracks snapshots and retention separately from dispatch. A rejected request cannot establish batch completion.

[Entry point](src/lib.rs)
