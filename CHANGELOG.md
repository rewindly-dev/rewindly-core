# Changelog

## 0.1.1 (Unreleased)

### Added

- Check the database engine before reusing a daemon. [`GET /healthz`](docs/http-api.md#health-check)
  now returns `mysql`, `postgres`, or `sqlite` in the `rewindly-db-type` response header.

## 0.1.0

The first release of `rewindlyd` lets test runners prepare a database once
and clean it between tests through an [HTTP API](docs/http-api.md).
Use a dedicated test database for each concurrent worker.

### Added

#### Distribution

- Build [Linux binaries](docs/testing.md#linux-release-builds) for x86_64
  and ARM64 with dynamically linked glibc and statically linked zlib.
- Provide a native macOS binary for Apple Silicon (`rewindlyd-darwin-aarch64`).

#### HTTP API

- Inspect session state, active connections and touched tables. Use the
  session token when deleting a proxy session to avoid deleting a replacement
  that reused the port.
- Check daemon readiness at `GET /healthz`. The MySQL and PostgreSQL
  responses advertise support for changing table policies at setup.

#### MySQL and PostgreSQL

- Track direct and prepared writes across connections in a session.
  Applications retain their normal commit and rollback behavior.
- Detect INSERT, UPDATE, DELETE and TRUNCATE targets, including supported
  upserts, writes following a CTE and multiple statements in one query.
- Configure cleanup per table with `except_tables`. Set `cached: true` to
  capture seed keys at setup and remove new keys at test end, or
  `cached: false` to skip cleanup for that table.
- Return `restore_tables` and `restore_all_dependents` at test end so
  adapters can restore changed fixtures and their dependents.
- Set a PostgreSQL `search_path` for cleanup queries.
- Use `passthrough` to measure proxy overhead with tracking and cleanup off.

#### Parallel testing

- Give each worker its own session, or share a bounded pool of prepared
  MySQL or PostgreSQL databases across processes.
- [Lease a worker](docs/http-api.md#shared-worker-pools) for one test.
  Renew the lease during long tests and release it after restoring fixtures.
  The pool quarantines expired or discarded workers.

#### SQLite

- Capture the file-backed `main` database at setup with the SQLite Backup
  API. Restore schema, data and sequence values at test end. Both DELETE
  and WAL journal modes are covered by tests.
- Keep the baseline after a failed restore so callers can fix the cause
  and retry with connections closed.

### Known limitations

- By default, MySQL and PostgreSQL cleanup deletes **all rows** in each
  tracked table. A rollback can leave a table on the cleanup list. Primary-key
  caching alone cannot recover updated or deleted seed rows. Adapters must
  [save and restore the original rows](docs/architecture.md#cached-tables).
- Only writes through the proxy during a test are tracked. Some multi-table
  statements and writable CTEs can escape detection. Finish background work
  before ending the test, and complete cleanup before starting the next one.
- PostgreSQL cleanup can fall back to `ALTER TABLE ... DISABLE TRIGGER ALL`
  for foreign-key cycles or violations. Disabling internal constraint triggers
  requires superuser privileges even for the table owner.
- Renew leases before the 60-second idle timeout. Discard a worker if setup,
  cleanup or restoration fails. Rebuild quarantined databases before reuse.
- [SQLite snapshots](docs/sqlite.md#supported-scope) require a separate file
  per worker. Close all application connections before setup and restore.
  In-memory databases, attached databases and TEMP objects are outside the
  snapshot scope.
