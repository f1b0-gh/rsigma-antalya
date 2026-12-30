# Maintain the upstream patch series

`upstream.lock.json` records the upstream URL, base commit, patched tree and ordered SHA-256 digests. Prepare a verified checkout with the following command.

```sh
python3 scripts/upstream.py prepare
```

The default destination is `local/upstream/rsigma`. Use `--source PATH` to fetch from a local Git checkout or `--destination PATH` to use another directory. Preparation checks any existing checkout against the lock.

On a fresh checkout, preparation creates a local `rsigma-antalya` branch with
one commit per topic. Use `jj log -R local/upstream/rsigma -r "::@"` to see the
series and `jj show` inside that workspace to review a commit as a source diff.
Preparation verifies the final tree against the lock. Intermediate commits group related paths
for review and can depend on later patches. Local commit IDs can differ.

Make changes in the prepared Jujutsu workspace. Export to a new directory using
the full base revision from the lock.

```sh
base=$(python3 -c 'import json; print(json.load(open("upstream.lock.json"))["revision"])')
python3 scripts/upstream.py export --checkout local/upstream/rsigma \
  --revision "$base" --output local/upstream-export
```

The exporter groups paths by the first matching prefix in `TOPICS` in
[`scripts/upstream.py`](../scripts/upstream.py). Unmatched paths go into
`0001-workspace`. Review new paths there and assign them a more specific topic
when appropriate. Export replays the series from the upstream revision and checks
the reconstructed tree before writing the candidate. Verify the changed behavior,
then adopt the complete `patches/rsigma/` directory and `upstream.lock.json`
together. Remove obsolete patches when a topic becomes empty.

## Upstream license

The [Apache 2.0 license](../LICENSE) covers this repository's contributions.
The patch series includes material from [RSigma](https://github.com/timescale/rsigma)
under the following MIT license. The pinned checkout retains the original
`LICENSE`. [Bundled sources](runner-dependencies.md) and registry dependencies
retain their own licenses and notices.

```text
MIT License

Copyright (c) 2026

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
SOFTWARE.
```
