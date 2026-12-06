# PostgreSQL benchmark

Use the [shared SQL workloads](sql-benchmarks.md) to measure test duration,
cleanup, and SELECT latency against a disposable PostgreSQL instance.

## Run locally

From the `core` directory, start a disposable server in a separate terminal:

```sh
docker run --rm --name rewindly-postgres-bench \
  -p 127.0.0.1:35432:5432 \
  -e POSTGRES_PASSWORD=rewindly_bench postgres:17
```

After PostgreSQL is ready, build the release binaries and start the daemon in another
terminal:

```sh
cargo build --locked --release --bin rewindlyd --example postgres_bench
env -u REWINDLY_BENCH target/release/rewindlyd --db-type postgres \
  --http-addr 127.0.0.1:13000 --log-level warn
```

Run a smoke check, then a larger run:

```sh
export REWINDLY_BENCH_POSTGRES_URL='postgresql://postgres:rewindly_bench@127.0.0.1:35432/postgres'
target/release/examples/postgres_bench --rounds 1 --iterations 2 --warmup 1 \
  --tables 2 --rows 32 > /tmp/rewindly-postgres-smoke.json
target/release/examples/postgres_bench > /tmp/rewindly-postgres-bench.json
```

Use a single TCP host and a user with permission to create databases.
The URL names the administrative database (default `postgres`). The driver
uses plaintext connections and accepts no URL query parameters. Run it on a
trusted local instance. It creates a separate database per trial and attempts
to drop it even on workload errors. An interruption can leave a database behind.
Stop the disposable container and daemons when finished.

## Compare two binaries

Build the two daemon versions with the same toolchain and release settings.
Record their revisions or binary hashes, the PostgreSQL image digest, and the host
configuration alongside the results. Start the baseline and candidate in
separate terminals with the same settings, on ports 13000 and 13001. Use the
same benchmark driver for both:

```sh
target/release/examples/postgres_bench \
  --control-plane http://127.0.0.1:13000 \
  --candidate-control-plane http://127.0.0.1:13001 \
  --rounds 6 --iterations 100 --warmup 10 \
  > /tmp/rewindly-postgres-ab.json
```

See [how to interpret paired results](sql-benchmarks.md#compare-daemon-revisions)
before drawing conclusions. The JSON records the server version in `postgres_version`.
