# Agent Instructions for rewindly-core

Start with [README.md](README.md) for the project overview.
Before making changes, read the sections of [the architecture guide](docs/architecture.md)
that cover the affected components.

## Where to make changes

- Follow requests from `src/api/` into `src/session.rs`. Keep cleanup and
  the metadata returned at test end atomic across all session connections.
- For MySQL and PostgreSQL, check `src/proxy.rs`, `src/engine/` and
  `src/sql_parser.rs`. Cover prepared and direct writes, commit and rollback
  when changing write tracking.
- SQLite uses file snapshots. Read `docs/sqlite.md` before editing
  `src/sqlite.rs`. Exercise restore failures and retries.
- Keep framework fixture discovery and row restoration in adapters. Document
  changes to the wire contract alongside the implementation.

## Coding style

- Keep related lines together. Use a single blank line between logical
  groups where it improves readability.
- Prefer the Composed Method pattern. Keep each function or method at one
  level of abstraction so the caller reads as a sequence of steps. Extract
  details into clearly named helpers when doing so makes the flow easier to follow.
- Use alphabetical order by default in code and documentation unless
  dependencies require a specific order.

## Verification

Before writing a regression test, read [Ownership](docs/testing.md#ownership)
to identify which layer owns the behavior. For failures found in an application,
apply the [Promotion rule](docs/testing.md#promotion-rule) to choose where to
reproduce the failure. Start with the smallest reproduction in that layer.

Run these checks from the crate root.

- Run `cargo fmt --all -- --check`, `cargo clippy --locked -- -D warnings`
  and `cargo test --locked --lib`.
- Keep each Rust function's cyclomatic complexity at or below 15. Run
  `cccc src tests examples build.rs --lang rust --max-cyclomatic 15 --format simple --violations`.
- Run `cargo build --locked` before daemon integration tests. SQLite runs
  with `cargo test --locked --test sqlite_integration`.
- For SQL integration tests, use disposable databases and the matching
  connection settings in `.github/workflows/ci.yml`. Enable
  `REWINDLY_TEST_MYSQL=1` or `REWINDLY_TEST_POSTGRES=1` and run
  `cargo test --locked --test mysql_integration -- --test-threads=1`
  or the equivalent with `postgres_integration`. Check that the selected
  backend actually ran before reporting coverage.
