# Repository guidance

- Keep the pinned upstream checkout under ignored `local/`. Use
  `python3 scripts/upstream.py export --checkout PATH --revision SHA --output DIR`
  to export changes to a new directory. Review and adopt the patch and lock file together.
- For ClickHouse/Antalya SQL design, review or performance work, use the shared
  ClickHouse skill and its relevant references.
- Preserve crate portability and dependency boundaries. The runner is maintained
  integration code; a future Detect binding remains separate and experimental.
- Use Jujutsu for version control. Publish only when explicitly requested;
  ordinary code publication does not authorize creating a release.
- Write maintained documentation in English and describe current behavior.
  Keep plans, history and execution evidence in ignored `local/`.
- Run checks appropriate to the changed behavior. Report executed tests,
  expected refusals, ignored tests and unavailable services separately.
- Do not use panicking `unwrap` or `expect`, including in our tests and examples.
  Propagate typed errors and retain their causes; avoid `Box<dyn Error>`,
  `anyhow` and string-only error results in maintained code. Upstream code that
  our patch does not change remains outside this policy.

## Shared skills

Use [skills-dev](https://github.com/f1b0-gh/skills-dev) for relevant work:
`skills/rust-discipline/SKILL.md` for Rust policy, `skills/rust-skills/` for
selected Rust references, and `skills/clickhouse-sql/SKILL.md` for ClickHouse.
Read these in the shared repository or an installed copy; project contracts,
dependency constraints and validation commands take precedence over examples.
Keep maintained instructions and documentation in English.
