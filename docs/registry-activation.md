# Analyst proposals and leased local activation

`scripts/registry_activation.py` connects the trusted Lookout registry console to
`registry_prepare` and a local host's atomic activation manifest. It runs in the
control plane. The detector does not query Git or PostgreSQL for each event.

Lookout migration 5 adds immutable analyst proposal provenance and compiler test
attestations. A proposal links an existing investigation and evidence record to
an exception revision. The store checks the tenant's team, the current actor's
registry membership, the investigation revision and the registry generation in
one transaction. It records the disposition, proposal, activity and new
investigation revision together. Only `false_positive` and `benign_positive`
dispositions are accepted by this exception workflow.

Compiler testing and human approval are separate operations. Testing compiles a
candidate package against the configured immutable Git commit and trusted runner
configuration. Its temporary snapshot includes the candidate solely for testing;
it is never activated or offered to Lookout as an approved package. The retained
attestation binds the exact exception body, candidate package, compiler binary
and runner configuration. This is a compiler validation test, not evidence of
historical detection quality or successful production SQL execution.

Approval of an analyst-linked proposal requires its retained test and an active
`registry_human_approver` binding provisioned by the deployment administrator. The
existing registry manager and membership checks still apply. Testing and refresh
never approve a proposal. A separately authenticated human invokes approval under
their configured identity. The bridge cannot establish that an identity is human;
that binding and identity admission belong to the administrator and authenticating
adapter. The lower-level administrative `propose` API remains available for
existing administrative workflows; use `analyst-propose` for this governed path.

## Trusted host configuration

The example consoles use OS-protected credentials and actor configuration. They
do not implement LO/GNAP admission. Do not expose these consoles, their environment
or the activation directory as an unauthenticated API. Fixture actor provisioning
is only local test setup.

Create a configuration JSON file with absolute paths:

```json
{
  "lookout_admin": "/opt/lookout/registry-admin",
  "runner_prepare": "/opt/detectr/registry_prepare",
  "runner_config": "/etc/detectr/runner.json",
  "repo": "/srv/rules",
  "commit": "0123456789abcdef0123456789abcdef01234567",
  "paths": ["rules/detection.yml"],
  "scope": {"tenant": "example", "environment": "production", "pipeline": "syslog"},
  "state_dir": "/var/lib/detectr/registry",
  "lease_seconds": 300,
  "refresh_margin_seconds": 60
}
```

The state directory must be owned by the host user, writable only by its owner,
and have no symlink components. Existing retained files must be owner-controlled
regular files; symlinks are refused.
Use the established registry schema migration and registry deployment bindings.
The runner configuration format is documented in [registry-runner.md](registry-runner.md).

An analyst proposal JSON contains `investigation_id`, `expected_case_revision`,
`evidence_id`, `disposition`, `reason` and an `exception` in the existing registry
exception revision format. Each mutation supplies the current registry generation
and a stable request key. Retry the same command with the same key and inputs to
recover its recorded receipt; changing the input with that key conflicts.

```sh
python3 scripts/registry_activation.py --config /etc/detectr/activation.json propose request-1 0 proposal.json
python3 scripts/registry_activation.py --config /etc/detectr/activation.json test request-2 1 proposal.json
# Separate human invocation, under the admitted human approver's configured actor:
python3 scripts/registry_activation.py --config /etc/detectr/activation.json approve request-3 2 proposal.json
python3 scripts/registry_activation.py --config /etc/detectr/activation.json refresh --watch --poll-seconds 10
```

Use actual returned generations; the numbers above illustrate an uncontended
initial registry. Testing advances the registry generation. Compilation alone
cannot prove a test attestation came from a legitimate tester: only trusted host
adapters may call `test-proposal`. The store verifies its exact candidate digest
and authority, and retains the attestation without interpreting it as approval.

## Refresh and acknowledgement

Each refresh cycle checks registry status. When required, it obtains a current
approved snapshot, rebuilds the configured commit, compiles the exact package and
records its desired generation with compare-and-swap. It writes and fsyncs the
immutable package, then atomically publishes `state_dir/active.json`. It acknowledges
that exact package and desired generation only after this local activation switch.
A different desired Git commit requires an explicit host configuration update.
Refresh cannot silently overwrite another commit rollout.

The manifest contains `version`, `scope`, `package_id`, `package_path`,
`desired_generation`, `registry_generation`, `valid_from`, `valid_until`,
`state_compatibility_id` and `runner_config_sha256`. Times are epoch seconds. Its
lease is the compiler's effective lease, including exception validity boundaries.
The immutable package's exact bytes must hash to `package_id`. Filesystem ownership
is the trust boundary; the manifest is not a transferable authorization token.

A file-backed host must read and validate this manifest at bounded batch admission,
check its configured scope, hash and lease, and compile the referenced package with
its own trusted configuration. `read_active` checks owner-controlled paths and files, the local hash and lease.
Existing prepared executions must still observe their admission deadline. No Git
or PostgreSQL call is needed in event processing. The Python bridge does not run a
remote worker or mint SQL execution authority. A host with a different activation
mechanism must perform its real switch before acknowledging; successful preparation
alone is insufficient.

Refresh happens before expiry. If Lookout or compilation is unavailable, an
unchanged package remains usable only within its existing lease. Expiry is an
exclusive upper bound: admission at `valid_until` is refused. Once the bridge
observes a changed registry or desired generation, it removes the previous manifest
before rebuilding. A revocation while the control plane is unreachable therefore
has the existing bounded lease latency, not an immediate remote guarantee.

A lost or refused acknowledgement removes the manifest and stops new admission.
The next cycle recovers retained desired bytes, prepares and activates them again,
and retries the acknowledgement against current generations. The acknowledgement
remains a historical receipt after expiry. A local advisory file lock serializes
refresh processes. Local immutable artifacts are bounded to the active package;
Lookout retains the audit history. A reader that loaded the preceding manifest
just before refresh may find its old artifact removed; it must fail closed and
reload the manifest on its next admission attempt. The activation manifest is durable and
safe to reload after restart.

## Validation

```sh
python3 -m unittest discover -s tests/registry -p test_activation.py -v
python3 tests/registry/activation_demo.py --help
```

The integration demonstration requires a dedicated loopback PostgreSQL database
named `lookout_registry_activation`, an owned temporary directory below
`/tmp/lookout`, and the two built trusted consoles. It exercises real PostgreSQL
transactions and compiler preparation with synthetic evidence and identities. It
checks approval gates, before-expiry refresh, retained-package recovery, revocation
rollback and exact-expiry refusal. It does not qualify deployed human authentication,
remote activation, original historical data or production throughput.
