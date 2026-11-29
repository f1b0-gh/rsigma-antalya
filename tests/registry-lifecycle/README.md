# Governed registry lifecycle qualification

The local campaign normalizes the same three synthetic Zeek records under two
host-selected routes with Normalizr's Polars engine and audit mode. It verifies
the raw and normalized artifacts, projects every accepted row using Detectr, and
loads the same occurrence IDs, event times, transports and trusted sites into
a sealed Antalya MergeTree selection. All raw records contain the payload alias
`site.id=paris`. Both Lyon matches must retain the Lyon route attribution.
Identical UDP records at ordinals 0 and 1 must yield distinct occurrences. Ordinal 2 is a TCP control.

Lookout Store V1 in PostgreSQL retains the proposal, qualification, review
decision and deployment snapshot. The fixture provisions two principals and
runs the approval command with the reviewer's authority. It compiles each
candidate against the rule/event oracle before recording the package digest.
The host verifies the desired bytes and admits the package before acknowledging
the generation. SQL preparation installs a source-bound interval before the
first SELECT. Presenting SQL-approved bytes to the native consumer must leave
the previous acknowledgement intact.

The fixture makes private copies of all four executables and binds each
approval to its actual compiler digest and field-access context. Ordinary
observation returns all four UDP occurrences, the Paris candidate selects two,
and enforcement retains the two Lyon occurrences. Full rule/event pairs and
multiplicity are checked against those outcomes.

## Run locally

Place RSigma, Pipelinr, Lookout, Normalizr, Detectr and antalya-rs as siblings
and prepare the pinned RSigma upstream. The native test graph also follows
Detectr’s Enrichr and JSON parser path dependencies. Preserve those source
inputs when reproducing an executable digest.

The command builds the Normalizr CLI, Lookout Store's `registry-admin` example,
RSigma's standalone native fixture and Pipelinr's SQL live test sequentially with one Cargo job and debug
information disabled. By default each build uses a fresh owned target directory. The fixture keeps
the executable for the campaign. Supply Python 3.11+, local Git,
Docker and the digest-pinned container images named in the Antalya and Pipelinr
fixture scripts. From RSigma, choose `postgresql` or `elasticsearch` and a new
JSON evidence path in an existing directory.

```sh
python3 tests/registry-lifecycle/run.py --destination elasticsearch --evidence local/lifecycle-es.json
```

For repeated runs, `--normalizr PATH --store PATH --native PATH --live PATH`
can select prebuilt executables. To reuse an owned Cargo target when building
the native and SQL fixtures, supply `--runtime-target PATH`. `--scratch-root PATH` selects a private directory under
trusted ancestors on a filesystem that permits executing the private tool copies.
With the defaults, temporary service and build roots are
cleaned at command exit.

Both destinations use the same PostgreSQL governance steps. Only the selected
destination receives alerts. The disposable Elasticsearch node has a 1,200 MiB
memory limit and two CPUs. Its disk watermarks require 8, 6 and 4 GiB of free space.
The fixture verifies effective settings, available bytes and shard health before
issuing registry leases. Three independent worker processes use the same
persisted work, deployment, source, LO receipt and spool. The first stops after
staging rows, before confirming the original task. The second confirms it and
loses the selected adapter's first committed-write reply through a wire proxy.
The third verifies the original immutable payload at the destination, reconciles
the spool and commits the interval. The server query log must show precisely one
original SELECT start and finish over all three phases.

The report includes exact package text, approval/generation, source and compiler
identities, projection receipts, task/query IDs, completion digests, payloads and
destination readback. Both routes must retain the canonical `conn.json` source
name and the SHA-256 captured before normalization in their raw and normalized
receipts. The rule digest identifies the committed `udp.yml` blob used for
admission. Every SQL alert links its detection event identity to the complete
five-field source row read back from Antalya. The immutable detection
payload carries occurrence, rule and registry identity. Raw and full normalized
records remain available as separate evidence. Refusal probes cover unapproved and invalid
replacements, stale context, removed exclusions, stale generation and expiry. The last
acknowledged lease ends at its original deadline after an invalid refresh. The
expired host can rediscover an installed preparation. It refuses a fresh
preparation, dispatch and renewal with zero query starts. A newly authorized
package retains the original source and links a separate forward read to the
expired interval in the same controller. After the original two alerts commit,
the revoked generation takes over at the cursor and its historical correction
publishes four occurrences under the new effective rule. Destination readback
compares all six immutable identities and payloads.
The fixture signs disposable LO authority locally and removes its private
services and credentials on exit. Deployment of a continuous refresh service
remains an installation responsibility.
