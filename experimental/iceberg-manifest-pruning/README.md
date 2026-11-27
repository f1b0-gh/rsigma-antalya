# Conservative manifest time-summary prototype

`TimeSummary.h` is an experimental C++20 predicate, **not integrated into Antalya**.
It can reject a data manifest only when a qualified time partition's inclusive
bounds cannot overlap the required half-open microsecond interval. Identity,
hour and day transforms use signed floor division, including pre-epoch dates.
Missing bounds, nullable partitions, unsupported transforms, delete manifests,
invalid intervals and unqualified spec/field bindings retain the manifest.

The caller must establish `matching_spec_and_field` from the pinned snapshot's
partition spec and schema, and derive a necessary time condition from the actual
query. A caller-supplied boolean alone is not a schema or authorization check.
This helper does not support arbitrary predicates, partition evolution or delete
application by itself. It is never used to select production source files.

```sh
mkdir -p local/manifest-test
c++ -std=c++20 -Wall -Wextra -Werror -fsanitize=undefined \
  -fno-sanitize-recover=all \
  experimental/iceberg-manifest-pruning/test_time_summary.cpp \
  -o local/manifest-test/test
local/manifest-test/test
```

Tests compare source-time interval overlap against the partition calculation,
including signed endpoints and conservative refusal controls. The Python
`run_iceberg_p0.py` laboratory independently checks the same rule against actual
Avro summaries and full file metrics, while querying the unchanged engine for
complete output equivalence. Neither test establishes an engine speedup.

## Reader integration boundary

The pinned Antalya source is `bc7f520bc366fac69d3ff7323fecc35197a9b2c6`.
Its manifest-list cache does not retain partition summaries. Integration requires:

1. Preserve bounded summaries and partition-spec IDs in `ManifestFileCacheKey`
   when `StatelessMetadataFileGetter::getManifestList` decodes Avro.
2. Bind the partition spec and source field ID to the requested snapshot/schema,
   with unknown/evolved/unhandled bindings retaining the manifest.
3. Derive a conservative necessary time range from the filter DAG. OR branches,
   NULL conditions and unsupported functions must not accidentally strengthen it.
4. Apply the predicate in `IcebergIterator` before `getManifestFile`, separately
   from file-metric pruning, without skipping required delete processing.
5. Add retained/pruned/unknown manifest counters and qualify the integrated build
   against missing/truncated bounds, evolution, deletes, old/new snapshots and
   authority changes. Measure metadata requests and complete results.

No integrated reader build or manifest-read reduction is claimed here. The
prototype stays experimental until that qualification exists.
