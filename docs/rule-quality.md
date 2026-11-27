# Rule quality gates

`scripts/rule_quality.py` runs four independent gates using an explicitly supplied
RSigma binary built from this repository's reviewed pin:

| Gate | Failure condition |
|---|---|
| `lint` | Warning or error in rule metadata or structure |
| `validate` | Parse warning/error or evaluator compilation error |
| `test` | Failing embedded exemplar or a rule without exemplars |
| `coverage` | A requested ATT&CK technique has no tagged rule |

Rules and the target list must be nonempty. Targets use one ID per line, such as
`T1059.001`; blank lines and `#` comments are allowed. This is coverage of rule
tags against an explicit target list, not evidence that every attack variant is
detected. Add both matching and nonmatching events to `custom_attributes` under
`rsigma.exemplars`; see the [executable fixture](../tests/rule-quality/fixtures/rules/powershell.yml).
The upstream exemplar command requires examples but does not require both classes
for every rule.

## Local use

```sh
python3 scripts/upstream.py prepare
cargo build --locked --manifest-path local/upstream/rsigma/Cargo.toml -p rsigma
python3 scripts/rule_quality.py \
  --rsigma local/upstream/rsigma/target/debug/rsigma \
  --rules tests/rule-quality/fixtures/rules \
  --targets tests/rule-quality/fixtures/targets.txt \
  --output local/rule-quality
```

Adjust the binary path when using `CARGO_TARGET_DIR`. `--output` must be new;
the driver refuses to overwrite earlier evidence. Every gate retains stdout,
stderr, its exit status and elapsed time. `summary.json` and `junit.xml` summarize
the gates; `navigator.json` is the coverage visualization. The driver returns
0 only when all gates pass, 1 for failed gates and 2 for invalid driver inputs.
Each gate has a 300-second deadline, adjustable with `--timeout`.

`--pipeline /path/to/pipeline.yml` is repeatable and applies to validation and
exemplar evaluation. Ambient `RSIGMA_*` variables are removed for child commands;
lint and coverage use an explicit empty configuration so a local configuration
cannot silently disable checks or add remote coverage sources. No remote schema,
baseline or Atomic Red Team catalogue is downloaded by the driver.

## GitLab integration

The [job template](../ci/gitlab-rule-quality.yml) is opt-in. Copy the driver and
template into the rule repository, or keep the rules in this checkout. Configure
a runner with Python 3.10+ and the pinned binary, or choose your own reviewed
container image providing them. No published project image is assumed.

```yaml
include:
  - local: ci/gitlab-rule-quality.yml

sigma-quality:
  extends: .rsigma-rule-quality
  variables:
    RSIGMA_BIN: /opt/rsigma/bin/rsigma
    RSIGMA_RULES: rules
    RSIGMA_TARGETS: attack-targets.txt
```

The template uses GitLab's default `test` stage. Adapt the stage if your pipeline
uses a different list. The default report path includes `CI_JOB_ID` to keep job
attempts separate, including on persistent shell workspaces. Artifacts are
retained with `when: always` and JUnit is exposed as a test
report, following the [GitLab artifact contract](https://docs.gitlab.com/ci/yaml/#artifactswhen).
A killed or timed-out job may not upload artifacts. Local execution does not
establish that a GitLab instance has run the job.

## Verify the gates

```sh
RSIGMA_BIN=/absolute/path/to/rsigma \
  python3 -m unittest discover -s tests/rule-quality -v
```

The suite invokes the real binary, exercises matching and nonmatching events,
then verifies rejection of an undefined selector, a wrong expected result,
missing exemplars, an uncovered target, empty inputs and an existing report
directory. Missing `RSIGMA_BIN` is an error, not a skipped qualification.
