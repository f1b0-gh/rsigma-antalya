# Conservative manifest time-summary prototype

> **Historical procedure.** These commands use the [qualification sources at
> `7ff0200b`](https://github.com/f1b0-gh/rsigma-antalya/tree/7ff0200b83593edd6926971161668bc70a2296e8/experimental/iceberg-manifest-pruning). Run them in a separate
> checkout of that revision using its dependency and setup instructions.
> The current distribution omits this harness.

The standalone C++20 predicate checks whether an Iceberg data manifest's
inclusive partition bounds exclude a required half-open microsecond interval.
It supports identity, hour and day transforms with signed floor division,
including pre-epoch timestamps. The caller must bind the source field and
partition spec to the pinned snapshot and derive a necessary time condition
from the query. [Predicate](https://github.com/f1b0-gh/rsigma-antalya/blob/7ff0200b83593edd6926971161668bc70a2296e8/experimental/iceberg-manifest-pruning/TimeSummary.h)

Missing or reversed bounds, nullable partitions, unsupported transforms,
invalid intervals, unqualified bindings and delete manifests all retain the
manifest. The boundary test compares partition exclusions with actual time
overlap, including signed endpoints. Run from the repository root.

```sh
mkdir -p local/manifest-test
c++ -std=c++20 -Wall -Wextra -Werror -fsanitize=undefined \
  -fno-sanitize-recover=all \
  experimental/iceberg-manifest-pruning/test_time_summary.cpp \
  -o local/manifest-test/test
local/manifest-test/test
```

## Reader integration boundary

The predicate runs independently of Antalya. The pinned reader opened all four
manifests in the diagnostic even though two had summaries outside the requested
window. The Python fixture checks those candidate exclusions against full file
metrics. No manifest read was avoided in the measured engine. [Manifest diagnostics](sql-performance.md#producer-layout-and-metadata-qualification) · [Pinned reader behavior](../antalya-reader.md#manifest-list-partition-summaries)
