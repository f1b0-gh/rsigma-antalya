# Retained SDK typed-tree fixture

The Python SDK's `ecspect.parquet.v1` tree fixtures include absent/null values,
empty containers, heterogeneous elements, escaped keys, UInt64 maximum and
negative zero. `unpooled/` stores one tree directly. `pooled/` shares a fragment
pool across three locations, including scalar/list wrappers. The appended row
keeps the same logical event under another producer. [SDK and file hashes](provenance.json)

Controls include accepted sparse/reordered node IDs and rejected mutations,
including reused, out-of-range or unused fragments, wrong pointers and conflicting
sidecars. SDK-valid depth-64 trees decode at their logical depth, but exceed
the canonical whole-document depth limit.

Regenerate from the repository root with the recorded SDK and a new output path.

```sh
PYTHONPATH=/path/to/original/sdk/python/python /path/to/venv/bin/python \
  rsigma-antalya-runner/tests/fixtures/ecspect-trees/generate.py \
  --output /tmp/new-tree-fixture
```
