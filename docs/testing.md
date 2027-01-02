# Testing strategy

Rewindly uses several test layers. A failure discovered in an application
acceptance suite must be reduced into the lowest layer that owns the behavior.
The application suite remains a final compatibility and performance check; it
must not be the only place where a Rewindly correctness contract is verified.

## Ownership

### Core

Core owns behavior that is independent of a language runtime or framework:

- MySQL and PostgreSQL protocol framing;
- direct and prepared write detection;
- commit and rollback observation;
- multiple connections sharing one session lifecycle;
- session state and atomic end metadata;
- ordinary and cached-primary-key cleanup;
- primary-key types and search-path resolution;
- foreign-key, trigger, cascade, and dropped-table behavior;
- SQLite file snapshots, full-database restoration, and cleanup retry semantics.

These contracts belong in Rust unit or database integration tests.

The Stateright test in [model.rs](../src/api/leases/tests/model.rs) checks
one slot across two borrowers. Run it with
`cargo test --locked --lib check_lease_handoff -- --nocapture` to see the
state counts. It compares the real reservation, lease request and expiry
code with the expected ownership rules at slot lock boundaries. It starts
each lease in the restoration phase and uses a mock proxy task. Keep the
socket and lifecycle tests for connection draining and work inside the lock.

The [session model](../src/session/tests/model.rs) checks two connected,
configured sessions at manager call boundaries. It compares start, write,
end, retry and cleanup success with independent state transitions, including
retention of dirty tables and restore flags while cleanup is pending. Run
`cargo test --locked --lib check_session_isolation -- --nocapture`. It models
one dirty table per session and attempts a write to a different table while
cleanup is pending. Real DB tests cover wire behavior and SQL effects.

CI checks cyclomatic complexity for Rust functions in `src`, `tests`,
`examples`, and `build.rs`. To run the same check locally:

```sh
cccc src tests examples build.rs --lang rust --max-cyclomatic 15 --format simple --violations
```

### Language client

A language client owns the control-plane representation and driver-facing
configuration for that language:

- request methods, paths, payloads, and response decoding;
- daemon process lifecycle;
- persistent HTTP connection behavior;
- database-driver connection strings or options;
- forwarding atomic end metadata to an optional restoration callback;
- SQLite disconnect/reconnect hooks around snapshot and restoration operations.

Language client integration tests should use an ordinary driver pool and must
not require a framework or ORM.

### Framework and data adapters

Framework adapters own behavior that cannot be expressed by core:

- exact setup and teardown hook placement;
- fixture or seed discovery and preload behavior;
- typed full-row baseline snapshots;
- baseline UPDATE and DELETE restoration;
- framework-specific worker and connection-pool integration;
- ORM metadata, quoting, serialization, and dependency ordering.

Each adapter should have a small self-contained acceptance schema. The schema
must exercise the shared restoration scenarios below without importing an
application's models or fixtures.

### Application acceptance

An application suite verifies realistic query diversity, long-suite leakage,
large dependency graphs, process scaling, and performance. Application tests
are not copied into Rewindly. When they expose a product defect, retain only a
minimal reproduction in the owning layer.

## Shared restoration scenarios

Run the applicable scenarios against real drivers and a disposable database
for each supported engine. SQL client CI targets MySQL 8.4 and 9.7 LTS,
MySQL 26.10 Innovation and PostgreSQL 15 through 19. Pair engines to cover
each version on the reference runtime. Update the matrix at GA and EOL,
replacing superseded Innovation releases. Core also exercises MySQL 8.0 and
PostgreSQL 14 for compatibility.

Use an independent connection directly to the upstream database to check
committed values before test end and the baseline after cleanup and adapter
restoration. Keep this observer outside any long-lived transaction. For
SQLite, close observers before restoration and reopen the file afterward.
Full-row restoration applies to adapters that provide it and to SQLite.

1. A row inserted and committed during a test is absent afterward.
2. Give a rolled-back insert its own test boundary. Verify the insert on
   the writer before rollback, no new row before or after cleanup, and no
   request for fixture restoration. Core tracks attempted writes
   conservatively, so an empty DELETE can still run. Skipping that SQL
   requires proof that no connection committed a write to the table.
3. A baseline row updated during a test has its original values afterward.
4. A baseline row deleted during a test exists with its original values
   afterward.
5. Writes from multiple connections in one test share the same lifecycle.
   Give each SQL writer a distinct table. Check both tables directly before
   and after cleanup so tracking one connection cannot mask a missed write.
6. Dependent rows are restored in a valid order, with a safe cycle fallback.
7. Setup and teardown callbacks that write to the database are inside the test
   boundary.
8. Two process workers use independent databases, sessions, and proxy ports.
   End one worker while the other is still testing and verify that the
   second worker retains its own committed data until its cleanup.
9. The database state after the suite matches its captured baseline.
10. After a committed write, raise an exception or panic in the test body.
    Verify that the failure propagates and the normal teardown restores the
    baseline before the next test.

Core verifies observation, cleanup, and the restoration metadata for these
scenarios. A data adapter verifies the full-row restoration step. This split
keeps ORM and fixture knowledge out of the daemon while preventing an
application suite from becoming the sole correctness oracle.

For SQLite, the core snapshot backend owns full-row and schema restoration as
well. The `test-sqlite` CI job runs `cargo test --locked --test sqlite_integration`
with real temporary SQLite files and no external database service. Ruby's
optional SQLite integration suite exercises the same daemon through the sqlite3
driver and lifecycle hooks.

## Coverage

The CI `test` job combines library tests, daemon process tests and the three database
suites in one LCOV report for Octocov. It uses MySQL 9.7 and PostgreSQL 18.
The separate database matrices check compatibility across versions.

To reproduce the report, use **disposable** databases. The tests drop and
recreate tables. Follow the `test` job in `.github/workflows/ci.yml` for
service ports, databases and user grants. Both SQL suites require their
enable flags set to `1`. Cargo marks database-dependent tests as ignored
when disabled. CI checks the flags and runs the database matrices with
`--include-ignored`. Run the suites serially because tests reuse database
objects and proxy ports. The PostgreSQL admin URL also enables a two-slot
pool test that creates and drops two disposable databases and checks a
handoff to another process. The PostgreSQL matrix runs the connection-scoped
FK statement test separately with `REWINDLY_TEST_POSTGRES_URL`.

```sh
cargo build --locked
REWINDLY_TEST_MYSQL=1 REWINDLY_TEST_POSTGRES=1 \
REWINDLY_TEST_POSTGRES_ADMIN_URL=postgresql://postgres:postgres@127.0.0.1:5432/rewindly_test \
  cargo llvm-cov --locked --lib --bin rewindlyd --test daemon \
    --test sqlite_integration --test mysql_integration --test postgres_integration \
    --lcov --output-path lcov.info -- --test-threads=1
```

## Promotion rule

Classify every application-discovered failure before adding a regression test:

| Failure source | Regression test location |
|---|---|
| SQL parsing, wire state, cleanup SQL | core |
| HTTP or driver representation | language client |
| Test hooks, fixtures, ORM serialization | framework/data adapter |
| Application business behavior | application |
| Throughput or scaling only | benchmark/acceptance artifact |

The regression should use synthetic table and column names unless the original
identifier shape itself caused the defect.

## Linux release builds

The Linux release workflow runs on native Ubuntu 24.04 runners for x86_64
and ARM64. It uses Zig to target glibc 2.17 and bundles zlib statically.
The version suffix on the target is significant even on a native runner.
A normal `cargo build` can link against newer symbols on the build host.

To reproduce the release checks, use a Linux GNU Rust host toolchain, Python
with venv, GNU binutils and Docker. Run from the crate root.

```sh
python3 -m venv target/zigbuild
. target/zigbuild/bin/activate
python -m pip install --only-binary=:all: --require-hashes -r .github/scripts/linux-build-requirements.txt
target="$(rustc -vV | sed -n 's/^host: //p')"
LIBZ_SYS_STATIC=1 cargo zigbuild --locked --release --target "$target.2.17" --bin rewindlyd
binary="target/$target/release/rewindlyd"
bash .github/scripts/check-linux-linkage.sh "$binary"
bash .github/scripts/test-glibc-2.17.sh "$binary"
"$binary" --version
```

Before upload, the linkage check requires `libc.so.6`, rejects dynamic
`libz.so` dependencies and checks the highest required glibc symbol version.
The runtime check uses a digest-pinned CentOS 7 container with no external
network access. It verifies the installed glibc version, starts the SQLite
daemon, checks `/healthz` on loopback and waits for a clean shutdown.

To check name resolution, run the binary in a minimal container with the
normal device files and resolver configuration. Set the session upstream
to a database service name, configure a seeded table with `cached: true`
and call setup. Check the baseline row count in the daemon log. Repeat
with a separate alias defined only in `/etc/hosts`. A health check alone
does not exercise the database resolver.

## Client release updates

After [Release](../.github/workflows/release.yml) succeeds, the
[update-bindings workflow](../.github/workflows/update-bindings.yml) runs
on `main`. It skips drafts and prereleases, hashes all three published
binaries once and opens pull requests updating `rewindly-core.json` in
the Go, JavaScript and Ruby repositories. Review the hashes and client CI
before merging.

The `rewindly-release` GitHub App authenticates via OIDC using the
`REWINDLY_RELEASE_CLIENT_ID` Actions variable. Its `update-bindings`
policy trusts `.github/workflows/update-bindings.yml` on `main` in
`rewindly-dev/rewindly-core` for `workflow_run` and `workflow_dispatch`.
Each PR job requests Contents and Pull requests write access for one client.

If you promote an existing prerelease to a stable release, run
`update-bindings` manually. The promotion does not trigger the
`published` event again, so the skipped client updates do not run
automatically. Use the published stable tag (`vX.Y.Z`) in place of
`v0.1.1`. You can also use this command to retry without rebuilding.

```sh
gh workflow run update-bindings.yml --ref main -f tag=v0.1.1
```

If a client update fails, re-run the failed job. It can resume after branch
or commit creation. It skips a version already pinned or superseded on
`main` and respects existing pull requests, including closed ones.

## Benchmarks

The [MySQL](mysql-benchmark.md) and [PostgreSQL](postgres-benchmark.md)
drivers run the [same synthetic tests](sql-benchmarks.md) through the public
HTTP and SQL interfaces. No application checkout or fixture dump is required.
