# Maintain the upstream patch

`upstream.lock.json` records the upstream URL, base commit, patched tree and patch hashes. Prepare a verified checkout with:

```sh
python3 scripts/upstream.py prepare
```

The default destination is `local/upstream/rsigma`. Use `--source PATH` to fetch from a local Git checkout or `--destination PATH` to use another directory. Preparation checks any existing checkout against the lock.

Make your changes in the prepared Jujutsu workspace. Export to a new directory using the full base revision from the lock:

```sh
base=$(python3 -c 'import json; print(json.load(open("upstream.lock.json"))["revision"])')
python3 scripts/upstream.py export --checkout local/upstream/rsigma \
  --revision "$base" --output local/upstream-export
```

Export verifies that the patch reconstructs the edited tree. Review and adopt the exported patch and lock together, then run the tests for the changed behavior.
