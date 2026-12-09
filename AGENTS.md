# Repository guidance

- Keep the pinned upstream checkout under ignored `local/`. Export changes using the [upstream workflow](docs/upstream.md) and adopt the patch and lock together.
- Preserve crate portability and dependency boundaries. Maintain the runner here and keep any future Detect binding separate and experimental.
- Use Jujutsu for version control. Publish ordinary code updates or releases only when requested.
- Keep maintained documentation in English under `docs/`. The root README introduces the project. Keep drafts, open questions, plans and raw execution evidence under ignored `local/`.
- Run checks appropriate to each change. Report executed tests, expected refusals, ignored tests and unavailable services separately.
- Propagate typed Rust errors and retain their causes. Avoid panicking `unwrap` or `expect`, `Box<dyn Error>`, `anyhow` and string-only errors in maintained code, tests and examples. Untouched upstream code follows upstream policy.

## Shared skills

Use the shared [Rust discipline](https://github.com/f1b0-gh/skills-dev/tree/main/skills/rust-discipline), [Rust references](https://github.com/f1b0-gh/skills-dev/tree/main/skills/rust-skills) and [ClickHouse SQL](https://github.com/f1b0-gh/skills-dev/tree/main/skills/clickhouse-sql) guides. Read them from `~/codex/skills-dev` or an installed copy. Project contracts, dependency constraints and validation commands take precedence.

Before completing code changes, scan the changed source and tests with the pinned Antislop tool and policy in `~/codex/lo` (`scripts/check-antislop.py` and `config/antislop.json`). Review findings in context and report any unavailable or unfinished scan.


## Review user documentation

For source installations, verify the upstream lock, patch and build steps. Identify the measured commit and corpus when citing hosted results. Treat a generated Sigma rule package and the runner software as separate artifacts. Keep planning notes in contributor workspaces, outside the user site, guides and release archives. Retain the procedures and evidence that explain current behavior.
