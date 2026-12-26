# HTTP API

The daemon listens on `http://127.0.0.1:13000` by default. Send JSON bodies
with `Content-Type: application/json`. The engine is selected at startup.

- [Proxy sessions](#proxy-sessions) give a worker a persistent proxy port.
- [Shared worker pools](#shared-worker-pools) let several processes borrow
  prepared databases one test at a time.
- [SQLite snapshots](sqlite.md) use the session paths with a numeric file
  identifier and different connection, setup and restoration rules. SQLite
  has no pool endpoints.
- [Health check](#health-check) reports daemon availability.

## Proxy sessions

For MySQL and PostgreSQL, create a session, connect through the proxy,
load fixtures and call setup once. Start and end each test in turn, then
delete the session after the last test.

### POST /sessions — Create a session

Creates a new proxy session.

```json
{
  "port": 13306,
  "upstream": "127.0.0.1:3306",
  "database": "myapp_test",
  "user": "root",
  "password": "root",
  "search_path": "core,public"
}
```

| Field | Required | Description |
|-------|----------|-------------|
| `port` | Yes | Proxy port to listen on |
| `upstream` | No | Upstream database address (default: `127.0.0.1:3306` for MySQL, `127.0.0.1:5432` for PostgreSQL) |
| `database` | No | Database name |
| `user` | No | Database user |
| `password` | No | Database password |
| `search_path` | No | PostgreSQL only: schema search path for cleanup queries (e.g., `"core,public"`) |
| `except_tables` | No | Map table names to `{"cached":true}` to preserve seed keys or `{"cached":false}` to skip cleanup. |
| `passthrough` | No | Set to `true` for diagnostic runs without SQL tracking. Defaults to `false`. |

Returns `201 Created` with `{"port": 13306, "state": "pending"}` and a
`Rewindly-Session-Token` header. Save the token for deletion. A port
conflict returns `409`.

### GET /sessions/{port} — Get session status

Returns current session state, connection count, test name, and touched tables.

Response: `200 OK`

```json
{
  "port": 13306,
  "state": "testing",
  "connected_connections": 2,
  "test": "test_name",
  "tables": ["`users`"],
  "restore_tables": [],
  "restore_all_dependents": false
}
```

Note: Table names in `tables` are returned in quoted form ready for SQL (e.g., `"schema"."table"` for PostgreSQL, `` `db`.`table` `` for MySQL). This reflects the exact identifier that will be used in cleanup queries.

### DELETE /sessions/{port} — Delete session

Stops the proxy, removes the session and attempts cleanup of dirty tables.
Send the original `Rewindly-Session-Token` header to make retries safe.
With that header a missing or replaced session returns `412`. Omitting the
header deletes the current session by port.

Response: `204 No Content`

### POST /sessions/{port}/setup — Complete setup before the first test

Capture primary-key baselines for cached tables after loading seeds or fixtures.

An empty `POST /sessions/{port}/setup` body retains the session's existing
`except_tables` configuration. Passing optional JSON such as
`{"except_tables":{"accounts":{"cached":true}}}` adds or replaces entries by
normalized table name, updating the configuration and baseline atomically on
success. MySQL and PostgreSQL advertise this capability with
`rewindly-setup-except-tables: 1` on `GET /healthz` and successful setup
responses (SQLite uses snapshots and omits this header).

MySQL and PostgreSQL return HTTP `400` and list the affected tables if
any `cached: true` table lacks a usable primary key, even if it is empty.
The session keeps its previous configuration and baseline. Correct the
schema or table names and retry setup. Use `cached: false` only for
tables that should be excluded from cleanup.

MySQL and PostgreSQL return HTTP `409` if a test is active, if touched tables
still await cleanup (including after a disconnect or failed cleanup), or if a
test start, another setup, or session replacement races with baseline capture.
Finish the active test and complete cleanup—or inspect the current session—before
retrying setup.

Response: `204 No Content`

### POST /sessions/{port}/test — Start a test

Begin tracking table modifications. Missing setup or a missing live proxy
connection returns `412`. An active test or pending cleanup returns `409`.

```json
{
  "name": "test_create_user"
}
```

Response: `201 Created` with `{"name": "test_create_user"}`

### POST /sessions/{port}/test/end — End a test and clean up

`DELETE /sessions/{port}/test` is an alias for this endpoint.

Ends the test, cleans tracked tables, and returns restoration metadata captured
before tracking state is cleared. Integrations use this response to restore
baseline rows without a separate status request.

Response: `200 OK` with
`{"restore_tables":["profiles"],"restore_all_dependents":false}`

## Shared worker pools

Use a pool when multiple processes need to share a limited number of prepared
test databases. Each lease covers one test. For sizing and ownership, see
[shared session leases](architecture.md#optional-shared-session-leases).

### POST /pools/{name}/acquire

Send the same JSON configuration from every participating process. The first
request creates the pool. Use a unique name and database prefix per test run.

```json
{
  "engine": "mysql",
  "size": 2,
  "upstream": "127.0.0.1:3306",
  "database": "app_test",
  "user": "rewindly",
  "password": "rewindly"
}
```

All fields shown are required. The engine must match the daemon (`mysql` or
`postgres`). The size is 1–65535. Optional fields are `version` (a string
identifying compatible fixtures and schema), `search_path` and `except_tables`
(for example, `{"posts":{"cached":true}}`).

A successful request returns `200 OK` with an assignment like this one.

```json
{"id":0,"database":"app_test_0","port":51002,"token":"3b75aa34-bc43-4cb3-9196-122440e0071c","setup":true}
```

If `setup` is true, provision the assigned database if needed, load schema and
fixtures, then call `setup`. Otherwise reuse the existing baseline. For every
lease, connect to the assigned database through `127.0.0.1:{port}` before
calling `start`. Use the returned slot `id` in HTTP paths, even when it is zero.

A configuration mismatch returns `400`. If all workers are busy the daemon
waits up to one second, then returns `409` for retry. If all workers are
quarantined it returns `503`.

### POST /pools/{name}/{id}/{action}

Send `Rewindly-Lease: <token>` on each action. Only `start` needs a JSON body.
A successful action returns `204 No Content` except for `end`.

| Action | When to call |
|---|---|
| `setup` | Capture the initial baseline when acquisition returned `setup: true`. |
| `start` | Begin tracking with `{"name":"test_create_user"}` and a live proxy connection. |
| `end` | Stop application writes and run cleanup. Returns `200 OK` with the same restoration metadata as `POST /sessions/{port}/test/end`. |
| `release` | After successful restoration, close application connections and return the worker. |
| `renew` | Keep the lease alive during client work. Renew well within the 60-second idle timeout. |
| `discard` | Quarantine the worker if setup, cleanup or restoration fails. |

Successful nonterminal actions restart the timeout on completion. Expiration
quarantines the worker. A missing, stale or expired token returns `412`.
Starting without a connection also returns `412`. An invalid action for the
current phase returns `409`.

### POST /pools/{name}/destroy

After all clients exit, send the same JSON as for acquisition. The daemon
returns `409` while leases are active and `204` after freeing the pool or if
the pool is already absent. The caller owns database removal and must rebuild
quarantined databases before using them again.

## Health check

`GET /healthz` returns `200 OK` with the body `ok` and a
`rewindly-db-type` header containing `mysql`, `postgres`, or `sqlite`.
Check this value before reusing a daemon.

MySQL and PostgreSQL also return `rewindly-setup-except-tables: 1` to advertise setup overrides.
