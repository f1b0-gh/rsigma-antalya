# Local rule registry demonstration

`demo.py` exercises a local Jujutsu/Git rule repository, Lookout PostgreSQL
exception approvals, immutable package construction, complete SQL preparation,
desired-versus-acknowledged activation records, revocation and rebuilding an
older rule commit with current exceptions. `--sql` executes the resulting queries
on the pinned Antalya engine using disposable `clickhouse local` containers.
The demonstration creates synthetic data only; it does not start an authenticated
Lookout service or qualify HTTP, fleet activation, alert delivery or throughput.

Build Lookout's `lookout-store` `registry-admin` example and RSigma's
`rsigma-antalya-runner` `registry_prepare` example first. Follow each repository's
build-output policy. Supply a dedicated owned PostgreSQL container whose name
starts with `lookout-registry-`, reachable on loopback, with an empty database
named `lookout_registry_demo`. The configured database user must be allowed to
apply migrations and provision fixture actors/teams. Never point the fixture at
a product database. The caller owns removal of the PostgreSQL fixture.

```sh
export LOOKOUT_DATABASE_URL=postgresql://USER:PASSWORD@127.0.0.1:PORT/lookout_registry_demo
python3 tests/registry/demo.py \
  --lookout-admin /path/to/registry-admin \
  --runner-prepare /path/to/registry_prepare \
  --pg-container lookout-registry-MYRUN \
  --tmp-root /tmp/lookout/MYRUN \
  --report local/registry-demo.json \
  --sql
```

The temporary root must already be an owned, non-symlink directory. The script
creates a unique tenant/actor/team and an automatically removed temporary Git
repository. SQL containers have unique names and are removed in a `finally`
block, including subprocess timeouts. The PostgreSQL fixture retains attributed
records for inspection until its owner removes the container/database.

With SQL enabled, the oracle checks four matches for each detection and one
correlation without the exception. Excluding the administrator predicate from
one detection leaves two matches there, four for the unrelated detection and
zero for the dependent correlation. The missing/null user still matches; the
foreign tenant does not. Revocation must produce the specific stale-generation
refusal when acknowledging the prior package. Rebuilding restores the original
state compatibility identity, while the excluded collection has a different one.

`registry_prepare` emits queries for actual converter outputs. A correlation's
`generate: true` also emits its referenced detections in this fixture; helper
rules without standalone output remain retained dependencies.

Run builder and demonstration-contract tests without services:

```sh
python3 -m unittest discover -s tests/registry -p 'test_*.py'
```
