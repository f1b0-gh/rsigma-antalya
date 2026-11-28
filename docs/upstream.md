# Upstream checkout and patch workflow

`upstream.lock.json` pins the upstream repository, base revision, reconstructed
tree and patch hashes. The maintained patch is
`patches/rsigma/0001-clickhouse-antalya.patch`; upstream sources stay in ignored
`local/`.

## Prepare

```sh
python3 scripts/upstream.py prepare
```

The command verifies patch hashes, reconstructs the pinned tree and checks its
identity before exposing `local/upstream/rsigma`. An existing checkout must be
clean and match the pin; it is never reset or deleted. Use `--destination` for a
new owned checkout and `--source` for a local Git source containing the exact base
revision. Both still enforce the lock.

## Edit and export

Use Jujutsu in the reconstructed checkout. Export a reviewed candidate into a
new output directory, supplying the full upstream base commit ID:

```sh
python3 scripts/upstream.py export \
  --checkout local/upstream/rsigma \
  --revision "$upstream_revision" \
  --output local/upstream-export
```

Export snapshots the Jujutsu working copy, refuses unresolved conflicts and
unsnapshotted files, writes the binary patch and lock, then reconstructs that
export to verify the candidate tree. It does not adopt the export into the root
repository. Review and adopt the patch and lock together, run the checks required
by the changed behavior, and publish the ordinary repository update.

An export's successful reconstruction proves source identity, not runtime
correctness. Preserve dependency boundaries and keep plans, logs and build outputs
under ignored `local/`.
