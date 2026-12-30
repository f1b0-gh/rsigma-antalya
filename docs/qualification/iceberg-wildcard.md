# Iceberg wildcard sidecar qualification

> **Historical procedure.** These commands use the [qualification sources at
> `7ff0200b`](https://github.com/f1b0-gh/rsigma-antalya/tree/7ff0200b83593edd6926971161668bc70a2296e8/experimental/iceberg-wildcard). Run them in a separate
> checkout of that revision using its dependency and setup instructions.
> The current distribution omits this harness.

This standalone Rust binary builds a libwildcard 0.2.3 Puffin file and serves candidate file guards through the runner's maintained wildcard module. Its Cargo lock resolves public crates. The caller keeps the complete Sigma row predicate on the same pinned snapshot for every query.

```sh
cargo build --locked --manifest-path experimental/iceberg-wildcard/Cargo.toml
iceberg-wildcard build snapshot.json host.puffin host.coverage.json
iceberg-wildcard serve snapshot.json host.puffin host.coverage.json
```

Use the built binary's path in place of `iceberg-wildcard` when it is outside `PATH`. Supply a trusted manifest derived from the snapshot and its schema.

```json
{
  "table_uuid": "1ad1d221-c078-44fa-b8e9-482515a1ecb2",
  "snapshot_id": 101,
  "sequence_number": 4,
  "field_id": 2,
  "field": "host",
  "files": [
    {
      "local": "/data/immutable/part-01.parquet",
      "lake_path": "warehouse/events/data/part-01.parquet"
    }
  ]
}
```

The producer depends on the caller to map each local copy to the exact immutable Iceberg object and its Antalya virtual `_path` on this snapshot. Use trusted local copies that stay immutable for both reads. The binary takes one top-level string field per invocation. It selects the physical Parquet leaf by exact name and Iceberg field ID, and decodes that leaf in batches across every row group. Each non-null value must contain only ASCII bytes. A file containing a Unicode value, an unrecognized type, or a missing or renamed field stays outside the index. A partial manifest is valid. Every uncovered path remains eligible for the exact scan.

libwildcard indexes the accepted files with its bounded Parquet reader and ASCII lowercase view. Its per-value limit is 8192 bytes and its index builder accepts up to 128 files. A value exceeding that byte limit keeps its file eligible for recheck. Read and indexing errors stop the build before either output is published. The offline producer accepts trusted, well-formed regular files up to 256 MiB with at most 1 MiB of footer metadata, 4096 row groups and 64 leaves. Each accepted group has at most one million rows and its selected chunk declares at most 64 MiB compressed and uncompressed. Files outside these budgets stay outside coverage. The preflight reader relies on valid Parquet metadata for these decode bounds.

The producer writes the Puffin file and then a separate JSON attestation containing the `ascii-only-v1` contract, table UUID, snapshot ID, sequence number, field ID, physical name and SHA-256 digest of the Puffin bytes. Keep the attestation and binding in a trusted location. The digest detects a mix-up or corruption of the sidecar. Each output is replaced by rename. A reader that sees the two files from different builds falls back whenever their digests differ. Authenticating the producer and protecting its attestation are responsibilities of the host.

The server accepts the expected table and field binding independently from its coverage file. Its manifest may omit `files`. It loads and verifies the evidence once at startup. A missing, unusable or mismatched binding yields complete scans throughout that process. Restart it with the expected binding when changing snapshots or fields.

Send one JSON object per line on standard input. Use a necessary positive literal supplied by Sigma predicate analysis. For example, `{"field":"host","literal":"example"}` requests a candidate guard for an `example` substring. Requests over 16 KiB fall back to a complete scan. The server flushes one response per line, with `{"guard":null}` for a complete scan or a string containing a file exclusion to conjoin with the exact predicate. Only the indexed files proved impossible for the literal can be excluded.
