# Repository guidance

- For Rust implementation or review, read [rust-skills](skills/rust-skills/SKILL.md)
  and the rule files relevant to the change. This portable reference is copied
  from `../lo`; [COPY.json](skills/rust-skills/COPY.json) records its exact scope
  and file hashes. Repository contracts take precedence over generic examples.
- Keep the pinned upstream checkout under ignored `local/`. Export upstream
  changes into the tracked patch and lock file using the
  [upstream workflow](docs/upstream.md).
- For ClickHouse/Antalya SQL design, review or performance work, read
  [clickhouse-sql](skills/clickhouse-sql/SKILL.md) and the relevant references.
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
