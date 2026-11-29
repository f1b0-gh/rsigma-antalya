# Retained ECSpect positional tuples

Six `ecspect.parquet.v1` publications cover fixed slots, an optional homogeneous
tail, unused physical slots, empty tuples, tuples nested in lists, nulls,
Unicode and Int64 maximum. The canonical contract selects exact tuple lengths.
The appended row repeats event 2 under a different producer. [Contract](contract.json) ·
[SDK, validator and file hashes](provenance.json)

Regenerate with `python3 generate.py --output NEW_DIRECTORY` using the recorded
SDK and PyArrow. To check the wide-descriptor refusal on Linux, from the runner
directory use `cargo test --test ecspect_tuples --no-run`, then
`python3 scripts/check_projection_budget.py --test-binary /path/to/test-binary`.
The child process has a 256 MiB address-space limit.
