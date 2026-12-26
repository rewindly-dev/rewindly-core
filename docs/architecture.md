# Rewindly architecture

Rewindly provides database-backed test isolation without wrapping application
code in a synthetic transaction. For MySQL and PostgreSQL, it observes SQL on the real database protocol,
records tables modified during a test, and removes test-created data when the
test ends. Language and framework integrations may additionally restore
pre-existing rows that a test updated or deleted. SQLite uses full-database
snapshots with the same HTTP lifecycle, as described below.

This document defines the boundary between the language-neutral daemon and
language and framework integrations. Concrete integration APIs belong in their
own package documentation rather than in this architecture.

## Goals

- Preserve the application's normal commit, rollback, connection-pool, and
  multi-connection behavior during tests.
- Track writes independently of a particular ORM or query builder.
- Support MySQL and PostgreSQL protocol clients, including prepared statements.
- Isolate process-parallel test workers with independent sessions and databases.
- Clean conservatively: extra cleanup work is preferable to leaked test state.
- Keep fixture loading, row serialization, and test-framework hooks outside the
  daemon.

## Non-goals

- Rewindly is not an in-memory database or a transaction emulator.
- It does not make concurrent tests safe when they share one database and one
  session lifecycle.
- It does not infer an ORM's fixtures, factories, callbacks, or model graph.
- It does not promise cleanup for writes that occur outside the active test
  boundary.
- Passthrough mode is diagnostic only; it forwards bytes without isolation.

## Components

The diagram below shows the MySQL and PostgreSQL proxy path (SQLite uses a direct file snapshot backend without a proxy):

```mermaid
flowchart LR
    T["Test framework"] --> A["Language/framework adapter"]
    A -->|"HTTP lifecycle"| C["Control plane"]
    D["Database client / ORM"] -->|"MySQL or PostgreSQL protocol"| P["Session proxy"]
    P -->|"same database protocol"| U["Upstream test database"]
    P --> S["Session state"]
    C --> S
    C --> E["Database executor"]
    E --> U
    A -->|"optional baseline restore SQL"| P
```

### Control plane

The [HTTP API](http-api.md) manages the session lifecycle through Axum.

- `POST /sessions` creates a session and binds its proxy port.
- `POST /sessions/{port}/setup` captures primary-key baselines for cached
  tables after seeds or fixtures have been loaded.
- `POST /sessions/{port}/test` starts one test boundary.
- `POST /sessions/{port}/test/end` ends the boundary, cleans tracked rows, and
  atomically returns restoration metadata.
- `GET /sessions/{port}` exposes status for diagnostics and connection setup.
- `DELETE /sessions/{port}` stops the proxy and releases executor resources.
- `POST /pools/{name}/acquire` leases a private session for one test across
  cooperating processes. See [shared session leases](#optional-shared-session-leases).

The daemon process selects one database engine at startup. Every session in
that daemon therefore uses the same protocol family, but sessions may use
different databases, credentials, upstream addresses, search paths, and proxy
ports.

### Session proxy

An ordinary session owns a TCP listener for its lifetime. A pooled session
owns a listener only while leased. All connections accepted by one listener
share one test lifecycle, so a test can use a normal application connection
pool with multiple simultaneous database connections.

For ordinary sessions created through `POST /sessions`, up to 32 listeners
per daemon each run with their connections on a dedicated single-thread
Tokio runtime. This keeps socket processing local to one thread. Additional
ordinary sessions use the shared runtime immediately. Both paths support SQL
tracking and passthrough. Leased listeners always use the shared runtime and
consume no dedicated runtime slots. The control plane and cleanup queries
also use the shared runtime. Cancellation stops the listener and drains its
connection tasks.

The proxy has two asynchronous directions:

1. Client to upstream: decode protocol frames, update prepared-statement state,
   derive SQL intent, record modified tables, and forward the original bytes.
2. Upstream to client: decode enough server intent to confirm or reject
   prepared-statement state. MySQL tracking clears `CLIENT_SSL` in the initial
   greeting because the proxy needs plaintext. Other response bytes pass through.
   PostgreSQL tracks pending Parse requests by Sync boundary. An error rolls
   back unconfirmed registrations through that boundary, preserving later groups.
   CopyDone and CopyFail cancel the count of Sync messages sent during COPY IN
   because the server ignores them. The following Sync closes the group.

PostgreSQL wire Parse and SQL `PREPARE` share statement names on a connection.
SQL `EXECUTE` can run a statement prepared by the driver. Pending Parse and
Close requests retain the prior plan until the server confirms the change.

SQL-level `PREPARE`, `DEALLOCATE` and `DISCARD ALL` take effect
in the tracker on CommandComplete. The proxy matches each response to its
position in the query or Sync group and resolves `EXECUTE` using the
confirmed statement at that position. Errors discard only unfinished
commands in that group. A wire Parse of SQL-level `PREPARE` records the
plan until portal execution.

Frames that have already arrived together may be coalesced into one socket
write. Batching never waits for a future frame and therefore does not add an
application-visible flush delay.

### Protocol engine

`WireProtocol` contains database-wire concerns:

- handshake behavior;
- client and server frame boundaries;
- direct-query and prepared-statement intent;
- connection-local statement and portal state;
- identifier quoting and normalization.

`QueryExecutor` contains database SQL concerns used by setup and cleanup:

- primary-key metadata and baseline reads;
- ordinary cleanup;
- cached-primary-key cleanup;
- connection reuse and release;
- database-specific trigger and foreign-key fallback behavior.

Adding a wire-protocol database engine requires both interfaces. Language adapters do not
implement wire parsing or cleanup SQL.

For multi-table PostgreSQL cleanups, `QueryExecutor` queries current foreign-key
dependencies on the cleanup connection for each batch and deletes children
before parents with triggers enabled. The dependency-lookup statement is
prepared and reused per physical connection while keeping results fresh.

### SQLite snapshot backend

`rewindlyd --db-type sqlite` uses a separate router and snapshot backend rather
than implementing `WireProtocol` or `QueryExecutor`. SQLite drivers access the
database file directly; no proxy listener or SQL tracking is involved.

- Create registers an existing absolute file path. The numeric `port` field is
  retained as the session identifier only. A file cannot belong to two sessions
  in the same daemon; workers need independent files.
- Setup uses SQLite's Backup API to capture `main` into a private temporary
  database. Setup is allowed once per session, outside a test.
- Start requires that baseline and marks the session Testing, without requiring
  a proxy connection or opening a synthetic transaction.
- End restores the entire baseline through the Backup API. It restores committed
  changes, baseline rows, schema, and sequence values together; adapter-level
  row restoration is unnecessary. Restoration metadata is empty.
- A failed restore retains the active test and baseline, preventing a subsequent
  start until cleanup succeeds. Delete restores an active test before removing
  the session, and likewise preserves the session on failure.

The adapter must stop database users and close all application connections
before setup, end, and delete, and reconnect after a successful setup or end. The
daemon cannot observe application connection counts or close those connections.
SQLite operations run on blocking threads, with lifecycle operations serialized
per session. Baselines are deleted on session removal or normal state drop.

Initial support is file-backed `main` only, on the daemon's filesystem. It does
not cover `:memory:`, SQLite URIs, attached files, TEMP objects, or connection-local
PRAGMAs. Table exceptions and passthrough are rejected because restoration covers
the entire database. See [SQLite usage and contract](sqlite.md).

## Test lifecycle

The sequence below illustrates the MySQL and PostgreSQL proxy lifecycle (for the SQLite snapshot lifecycle, see [docs/sqlite.md](sqlite.md)):

```mermaid
sequenceDiagram
    participant F as Test framework
    participant A as Adapter
    participant C as Control plane
    participant P as Proxy
    participant DB as Test database

    A->>C: Create session
    A->>DB: Load seeds / initial fixtures through proxy
    A->>C: Setup completed
    C->>DB: Cache PK baselines for cached tables
    F->>A: Begin test
    A->>C: Start test(name)
    F->>DB: Application queries through normal driver/pool
    P->>P: Record modified and destructive tables
    F->>A: Teardown callbacks complete
    A->>C: End test
    C->>DB: Delete test-created rows
    C-->>A: restore_tables + restore_all_dependents
    A->>DB: Optional full-row baseline restoration
```

Setup must happen after initial data is present and before the first test.
Test-framework setup and teardown callbacks that may write to the database must
be inside the start/end boundary.

## Tracking model

Tracking is table-oriented and conservative.

### Modified tables

INSERT, UPDATE, DELETE, TRUNCATE, supported UPSERT forms, CTE writes, and each
write in a multi-statement query mark their target tables. Direct SQL and
prepared executions converge on the same table tracking.

The daemon does not need to reinterpret transaction semantics. A write observed
inside a transaction is recorded even if that transaction later rolls back.
Cleanup of a rolled-back write is normally a no-op; a committed write is still
removed. This preserves the application's real transaction behavior while
keeping cleanup fail-safe.

### Ordinary tables

For an ordinary tracked table, cleanup deletes all rows at test end. This path
is appropriate only for tables whose pre-test contents do not need to be
preserved. Tables containing seeds or fixtures must use cached cleanup and, if
their baseline rows can be updated or deleted, an adapter-level row snapshot.

### Cached tables

`except_tables[table].cached = true` asks the daemon to remember the table's
primary-key set during setup. Setup resolves the alternate qualified or
unqualified spelling against the MySQL database or PostgreSQL search path.
Cleanup and restoration metadata use the configured spelling. Keep the
application and cleanup search paths aligned throughout a session.
MySQL selects columns marked `PRI` in `information_schema.columns`. Without
an explicit primary key, this includes the non-null unique key MySQL marks
as primary. MySQL reads prefix lengths from `information_schema.statistics` to build
the temporary index. It retains the full key for comparison, including
binary values that contain invalid UTF-8. A unique prefix index alone
(such as `UNIQUE(id(50))` on a `TEXT` column) does not qualify.

Before publishing a new baseline, setup checks that every cached table
has a key. A missing key rejects the entire setup with HTTP `400`.
An empty table with a usable key has a valid empty baseline.

End-of-test cleanup removes primary keys that were not in that baseline. This preserves seed or fixture rows while deleting rows
created by the test.

Primary-key caching alone cannot reconstruct the old column values of a row
that was updated, or reinsert a baseline row that was deleted. For those cases
the end response reports:

```json
{
  "restore_tables": ["profiles"],
  "restore_all_dependents": false
}
```

An integration that promises mutable baseline restoration must snapshot the
full rows during setup and restore the indicated tables after cleanup.

### Dependency scope

The daemon marks `restore_all_dependents` for operations such as
`TRUNCATE ... CASCADE` where a target table may modify dependent tables without
separate client SQL. Otherwise adapters may use only mutating foreign-key
actions and directly observed child statements. Adapters should fail closed on
unknown metadata by restoring the broader dependency set.

## Adapter boundary

The minimum language client is deliberately small:

1. start and stop a daemon, or connect to an externally managed daemon;
2. create one session per isolated worker database;
3. direct the application's database driver to the proxy;
4. call setup after initial data loading;
5. bracket each test with start and end;
6. close the session after the worker finishes.

This is enough for tests that only create rows in otherwise disposable tables.

A framework adapter may additionally implement:

- hooks at the framework's exact setup/teardown boundary;
- fixture preload and worker-local fixture caches;
- full-row baseline snapshots;
- database-typed UPSERT generation;
- foreign-key graph inspection and restore ordering;
- process-worker IDs and daemon ownership around forks;
- application connection-pool reconnection through the proxy.

### Integration layering

Integrations should remain layered so that framework concerns cannot leak into
the daemon:

1. A language client implements the control-plane protocol and database-driver
   connection configuration.
2. A test-framework adapter places lifecycle calls at the framework's actual
   setup and teardown boundaries.
3. An optional data adapter snapshots and restores typed baseline rows for a
   fixture, seed, or persistence abstraction.

The first layer is sufficient for SQL tracking and cleanup of disposable data.
The second is needed for automatic test lifecycle integration. The third is
needed only when mutable pre-test rows must survive UPDATE or DELETE. Core does
not depend on any language runtime, test framework, ORM, or fixture system.

## Parallelism and ownership

- One daemon can host many sessions of the same database type.
- One session can accept many client connections from one application pool.
- One session represents one active test lifecycle at a time.
- Process workers must use different databases and proxy ports.
- Concurrent tests sharing a database are outside the isolation model.
- A parent process should own a daemon across worker forks; workers should own
  only their sessions. The parent stops the daemon after all workers exit.

These rules avoid serializing normal database work while preventing two test
lifecycles from clearing each other's state.

### Optional shared session leases

A runner such as `go test` can run several package binaries at once, each
with parallel tests. Ordinary sessions work well when the runner assigns
one database to each long-lived process, as Rails does. They provide no
cross-process handoff, so independently provisioned workers can multiply
the number of databases and repeat expensive seed loading across packages.

A **suite** is one test run across all participating processes. Its **owner**
(for example, a parent runner) chooses a unique **pool name** and database
prefix, shares them with those processes and tears down the pool after they
exit. A **borrower** is the client running one test. It leases one slot from
the shared daemon. Choose the pool size for the number of simultaneous DB
tests the server can sustain across the suite. For Go, start with `-parallel`
as a shared limit and reduce it if database capacity is lower.

Each MySQL or PostgreSQL slot keeps its own database `<prefix>_<id>`, session
and primary-key baseline. One test per lease gives cleanup and fixture
restoration a single owner. On return, the daemon drains the old listener
and its connections before handing out a fresh listener and token. This
prevents an earlier borrower's connections from writing into the next test.
Always use the new assignment, even if the OS reuses a port number.

The daemon reserves the prefix per upstream within its pool registry.
Clients must avoid aliases, overlap with other daemons and use of these
databases by ordinary sessions. See the [HTTP API](http-api.md#shared-worker-pools)
for request and response examples.

The borrower calls `acquire` before each test. When all slots are busy the
daemon waits up to one second for a release before asking the client to
retry. This bounds request time while avoiding rapid resubmission of
credentials and table configuration. The first borrower provisions and
seeds the assigned database and calls `setup`. Later borrowers skip setup
but still need a live connection to the assigned proxy before `start`.

The daemon checks the lease token and deadline under the slot lock. Expiry
and renewal wait for that lock during baseline capture and cleanup. Successful
`setup`, `start`, `end` and `renew` restart the 60-second idle timeout on
completion. Borrowers should renew during long client-side work.

After `end`, the borrower uses the returned metadata to restore fixtures,
closes application connections and calls `release`. If restoration fails,
the borrower calls `discard` to keep partially restored data out of the
pool. Discard and expiration stop the proxy and quarantine the slot until
pool destruction. The suite owner calls `destroy` after all borrowers exit,
then removes the databases it created.

The trusted local control plane coordinates cooperative tests. Clients
must use the assigned database, stop background work before end, and
never cache a proxy address across leases.

## Failure behavior

- A new test is rejected until the previous dirty state has been cleaned.
- Cleanup metadata is captured before tracked state is cleared.
- Session state is cleared only after cleanup succeeds.
- Session deletion performs best-effort cleanup and releases cached executor
  connections.
- Missing or dropped dynamic tables are skipped only in the documented cleanup
  fallback path; unrelated cleanup failures remain errors.
- On PostgreSQL, cyclic or remaining foreign-key violations during multi-table
  cleanup fall back to scoped trigger disabling on retry.
- When foreign-key actions or cascade scope are unknown, adapters should restore
  conservatively.

## Passthrough

`passthrough: true` retains the TCP proxy but bypasses SQL parsing, tracking,
setup enforcement, and cleanup. It exists to separate transport overhead from
tracking overhead during diagnostics. It is not a test-isolation mode and
should not be enabled in correctness runs.

## Trust and deployment model

Rewindly is intended for isolated test environments. The daemon receives
database credentials through its localhost control plane and opens proxy ports
on localhost. Do not expose the control plane or proxy listeners to untrusted
networks. Use dedicated test databases; never point cleanup sessions at
production data.

## Extension checklist

When adding a database, client language, ORM, or test framework, verify:

- direct and prepared INSERT/UPDATE/DELETE/TRUNCATE tracking;
- multi-statement writes;
- commit and rollback behavior;
- multiple driver connections in one test;
- setup and teardown writes inside the tracking boundary;
- integer, UUID/text, composite, and absent primary keys;
- mutable baseline UPDATE/DELETE restoration if promised;
- cascade, cycle, trigger, and dropped-table behavior;
- independent process workers and daemon shutdown ordering;
- no control-plane call per test beyond start and atomic end;
- exact database state after the suite.
