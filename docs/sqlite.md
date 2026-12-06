# SQLite snapshots

SQLite support preserves the application's real transactions, including commits
and writes from separate connections. At test end, Rewindly restores the whole
database to the baseline captured after schema, seed, and fixture loading.

## Start and create

```sh
rewindlyd --db-type sqlite --http-addr 127.0.0.1:13000
```

Initialize a disposable SQLite test file using your usual driver before creating
the session, then register its **absolute path on the daemon's filesystem**:

```sh
curl -X POST http://127.0.0.1:13000/sessions \
  -H 'Content-Type: application/json' \
  -d '{"port":16300,"database":"/absolute/path/to/test.sqlite3"}'
```

The response is `201 {"port":16300,"state":"connected"}`. Here `port` is a
numeric session identifier, not a listening socket. Applications continue to
connect directly to the SQLite file with their normal drivers. Do not send
`upstream`, credentials, `search_path`, `except_tables`, or `passthrough: true`.

## Lifecycle

1. Load schema, seeds, and fixtures, then stop database activity and close all
   application connections. Call `POST /sessions/16300/setup` (204). Reconnect
   application connections after success. Setup captures a private temporary
   baseline using SQLite's Backup API, including committed data in WAL.
2. Call `POST /sessions/16300/test` with `{"name":"example"}` (200).
3. Run the test, including setup/teardown callbacks, with normal transactions.
4. Wait for background work to finish and stop all database users, including
   other processes. Close every application connection and finalize statements.
   Call `POST /sessions/16300/test/end` (200).
5. On success, reconnect. The database now contains the baseline, including
   restored updated or deleted rows, schema, and AUTOINCREMENT sequence values.
6. After the suite, close application connections and call
   `DELETE /sessions/16300` (204). An active test is restored before deletion.

### Response differences

Ending a test returns `{"restore_tables":[],"restore_all_dependents":false}` because
the core has already restored the entire baseline. `GET /sessions/16300` uses
the usual status shape, but `connected_connections` is always 0 and table lists
are empty: the daemon does not observe SQLite driver connections or SQL.

### Error handling and retries

- Setup can only succeed once per session and cannot replace a baseline during a
  test.
- Lock conflicts return an error promptly rather than waiting indefinitely.
- If ending a test or deleting a session fails, the test remains active and the
  baseline is retained. Keep application connections closed, fix the error, and
  retry—do not start another test or recreate the baseline.

## Supported scope

- One existing file-backed `main` database per session; DELETE and WAL journal
  modes are tested. Restore uses the Backup API, not filesystem replacement or
  copying a live `.db` file without its WAL.
- Each parallel worker must initialize its own file and use a distinct session
  identifier. Sharing a database between tests is unsupported. The same daemon
  rejects duplicate paths, symlink aliases, and (on Unix) hard-link aliases.
- The database must remain at the registered path. Replacing or deleting its file
  invalidates the session. The original application file is never deleted by
  session cleanup.
- `:memory:`, SQLite URI filenames, ATTACHed databases, TEMP objects, and
  connection-local state are outside the initial contract. Reconnect hooks must
  restore application PRAGMAs and other connection configuration.
- Whole-database restoration includes all tables; there is no table exclusion
  or PK-cache mode.
- Baselines use temporary disk space approximately proportional to database
  size, and each restore copies the full database. The daemon keeps the
  disposable baseline connection open after setup, using `synchronous=OFF` on
  that temporary database only; restoring the application database uses SQLite's
  normal durability settings.
- Use a daemon on the same filesystem as the application. Different daemons do
  not coordinate ownership of the same file.

## Client support

The Ruby and Go clients support SQLite with mandatory disconnect/reconnect
hooks that encapsulate the connection lifecycle above without depending on a
particular SQLite driver or ORM.

## Verification

```sh
cargo test --test sqlite_integration
```

These tests require no external database server. They cover real commits and
rollbacks, savepoints, multiple connections, mutable baseline rows, foreign-key
cascades, schema and sequence restoration, WAL snapshots, worker separation,
lifecycle errors, file aliases/replacement, and retries after lock conflicts.
