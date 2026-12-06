# Rewindly documentation

Start with the [quick start](../README.md#quick-start) to run the daemon and choose a client library.

## Integrate Rewindly

- [HTTP API](http-api.md) — Manage proxy sessions, shared worker pools and test cleanup for MySQL and PostgreSQL.
- [SQLite snapshots](sqlite.md) — Register a database file and coordinate connection hooks with snapshot capture and restore.

## Develop and test Rewindly

- [Architecture](architecture.md) — Understand how the daemon tracks writes, isolates parallel tests, and divides responsibilities with client adapters.
- [Testing strategy](testing.md) — Choose where to add a regression test and review shared integration scenarios.
- [SQL benchmarks](sql-benchmarks.md) — Choose a workload and interpret paired results.
  - [MySQL](mysql-benchmark.md) — Run locally and compare two daemon binaries.
  - [PostgreSQL](postgres-benchmark.md) — Run locally and compare two daemon binaries.
