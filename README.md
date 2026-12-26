# Rewindly — Clean-state testing for every runtime

Rewindly keeps test databases clean between tests for **any language or runtime**.

- **MySQL & PostgreSQL** — runs as a database proxy that tracks table modifications and cleans them up automatically.
- **SQLite** — uses a [file snapshot backend](docs/sqlite.md) (without a TCP proxy) with the same setup/test/end lifecycle.

Inspired by [database_rewinder](https://github.com/amatsuda/database_rewinder), but language-agnostic.

See the [documentation](docs/README.md) for architecture, SQLite integration, testing, and benchmarks.

## How it works

```
                      HTTP API (:13000)
                           │
                           ▼
[test process]  ───▶  Rewindly Proxy  ───▶  [Database]
                           │
                     tracks writes

MySQL:      proxy :13306  ───▶  MySQL :3306
PostgreSQL: proxy :15432  ───▶  PostgreSQL :5432
```

1. **Create session** — `POST /sessions` creates a proxy on a specified port
2. **Prepare the database** — Connect through the proxy, load fixtures and call `POST /sessions/{port}/setup` once
3. **Start test** — `POST /sessions/{port}/test` begins tracking
4. **Run test** — Rewindly tracks INSERT/UPDATE/DELETE/TRUNCATE through the proxy
5. **End test** — `POST /sessions/{port}/test/end` cleans modified tables and returns restoration metadata
6. **Repeat** — Next test starts with a clean state

## Quick start

### 1) Run the daemon

On macOS, release binaries are available only for Apple Silicon.
Install `rewindlyd-darwin-aarch64` as `rewindlyd` on your `PATH`.

[Linux release binaries](docs/testing.md#linux-release-builds) for x86_64 and
ARM64 use the system glibc and include zlib. The published v0.1.0 binaries
require glibc 2.34 or later. The current release workflow targets glibc 2.17.

```shell
# MySQL
rewindlyd --db-type mysql

# PostgreSQL
rewindlyd --db-type postgres

# SQLite (file snapshot backend; see docs/sqlite.md)
rewindlyd --db-type sqlite
```

### 2) Create a session (proxy)

```shell
# MySQL
curl -X POST http://127.0.0.1:13000/sessions \
  -H "Content-Type: application/json" \
  -d '{"port": 13306, "upstream": "127.0.0.1:3306", "database": "myapp_test", "user": "root", "password": "root"}'

# PostgreSQL
curl -X POST http://127.0.0.1:13000/sessions \
  -H "Content-Type: application/json" \
  -d '{"port": 15432, "upstream": "127.0.0.1:5432", "database": "myapp_test", "user": "postgres", "password": "postgres"}'
```

This spawns a proxy that forwards to the upstream database. For SQLite, register an existing database file path instead (no proxy port is bound); see [docs/sqlite.md](docs/sqlite.md).

### 3) Connect your app to the proxy

```
MySQL:      mysql://localhost:13306/myapp_test  (instead of :3306)
PostgreSQL: postgresql://localhost:15432/myapp_test  (instead of :5432)
```

### 4) Use a client library

Client libraries handle daemon management, session lifecycle, and test hooks:

| Language | Package |
|----------|---------|
| Go | [rewindly-go](https://github.com/rewindly-dev/rewindly-go) |
| JavaScript / TypeScript | [@rewindly/client](https://github.com/rewindly-dev/rewindly-js) |
| Ruby | [rewindly-ruby](https://github.com/rewindly-dev/rewindly-ruby) |
| Ruby on Rails | [rewindly-rails](https://github.com/rewindly-dev/rewindly-ruby/tree/main/rails) |

## HTTP API

See the [HTTP API reference](docs/http-api.md) for session lifecycle,
shared worker pools and health checks. For file-backed databases, see
[SQLite snapshots](docs/sqlite.md).

## Tracked operations

The following SQL patterns are tracked (MySQL and PostgreSQL):

- `INSERT INTO table_name ...`
- `UPDATE table_name SET ...`
- `DELETE FROM table_name ...`
- `TRUNCATE table_name ...`
- `WITH ... INSERT/UPDATE/DELETE ...` (CTEs)
- Multiple write statements in one query message
- MySQL `INSERT ... SET` and SQL `PREPARE ... FROM 'literal SQL'` followed by `EXECUTE` in the same or a later query message
- PostgreSQL `COPY table FROM STDIN`, `MERGE`, multi-table `TRUNCATE` and SQL `PREPARE ... AS` followed by `EXECUTE`

**Not tracked:** SQL constructs that the parser cannot resolve to concrete target
tables, including MySQL `PREPARE ... FROM @variable`, some multi-table
statements and writable CTEs (such as PostgreSQL's
`WITH ... AS (DELETE ...) INSERT ...`). If parsing fails, writes in that
query message can escape cleanup even when `test/end` succeeds.

## Parallel testing

For runners with fixed workers, give each worker a session and a database.
For a shared limit across processes, use [worker pools](docs/http-api.md#shared-worker-pools).

```
worker1  ───▶  Rewindly(:13306)  ───▶  test_db_1
worker2  ───▶  Rewindly(:13307)  ───▶  test_db_2
worker3  ───▶  Rewindly(:13308)  ───▶  test_db_3
```

Create a separate session for each worker with different ports and databases.
Each session accepts the worker's normal database connection pool; prepared
statement and transaction state remain isolated per connection while touched
tables are aggregated for the worker's test lifecycle.

## Supported databases

- **MySQL** — text protocol (COM_QUERY) and binary protocol (COM_STMT_PREPARE/EXECUTE)
- **PostgreSQL** — simple query protocol and extended query protocol (Parse/Bind/Execute)
- **SQLite** — file snapshot backend using the SQLite Backup API (no TCP proxy; see [docs/sqlite.md](docs/sqlite.md))

## CLI options

```shell
rewindlyd --db-type <mysql|postgres|sqlite> [OPTIONS]
```

| Option | Default | Description |
|--------|---------|-------------|
| `--db-type` | (required) | Database type: `mysql`, `postgres`, or `sqlite` |
| `--http-addr` | `127.0.0.1:13000` | HTTP API address |
| `--log-level` | `info` | Log level (trace, debug, info, warn, error) |

## Limitations

- **MySQL TLS** — Tracking clears `CLIENT_SSL` in the greeting. With `PREFERRED`,
  the client attempts a plaintext connection. Use tracking only on a trusted
  test network. Passthrough preserves TLS negotiation and disables tracking.
- **MySQL authentication** — With `caching_sha2_password`, an uncached login
  over plaintext needs the server's RSA public key. Supply a trusted key to
  the client or, in an isolated test environment, allow key retrieval with
  `mysql --get-server-public-key`. Without the key, the first login can fail
  with error 2061 even when cached logins succeed. RSA protects the password
  exchange only. Queries and results still travel in plaintext.
- **Simple SQL patterns** — See "Tracked operations" above for what is and isn't detected
- **Cached tables require a usable primary key (MySQL/PostgreSQL)** — Setup returns HTTP 400 with the affected table names if a key is missing. MySQL also accepts a unique key marked `PRI` by the server.
- **Ordinary cleanup deletes all rows (MySQL/PostgreSQL)** — Seeded tables must opt into cached cleanup; restoring updated or deleted baseline rows additionally requires an integration-level full-row snapshot (SQLite restores the entire database file from its baseline snapshot)
- **Writes are only tracked during tests (MySQL/PostgreSQL)** — Writes after `POST /test/end` (e.g., from background jobs) will not be cleaned up
- **Must end each test before starting the next** — Skipping `POST /test/end` causes the next `POST /test` to fail; always clean up in your teardown
- **PostgreSQL cleanup may require superuser privileges** — For foreign-key cycles or violations, cleanup can fall back to `ALTER TABLE ... DISABLE TRIGGER ALL` on affected tables. [Disabling internal constraint triggers](https://www.postgresql.org/docs/current/sql-altertable.html) requires superuser privileges even for the table owner.

## Development

```shell
# Build
cargo build --release

# Run unit tests
cargo test

# Run MySQL integration tests
docker compose up -d --wait mysql97  # or mysql84 (both use port 3306)
REWINDLY_TEST_MYSQL=1 cargo test --test mysql_integration -- --test-threads=1

# Run PostgreSQL integration tests
docker compose up -d postgres
REWINDLY_TEST_POSTGRES=1 cargo test --test postgres_integration -- --test-threads=1

docker compose down

# Run SQLite integration tests (no external database server required)
cargo test --test sqlite_integration

# Run the daemon
./target/release/rewindlyd --db-type mysql --log-level debug
./target/release/rewindlyd --db-type postgres --log-level debug
./target/release/rewindlyd --db-type sqlite --log-level debug
```

## Status

Pre-release. APIs and behavior may change before v1.0.

## License

MIT
