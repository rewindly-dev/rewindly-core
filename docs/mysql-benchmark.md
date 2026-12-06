# MySQL benchmark

Use the [shared SQL workloads](sql-benchmarks.md) to measure test duration,
cleanup, and SELECT latency against a disposable MySQL instance.

## Run locally

From the `core` directory, start a disposable server in a separate terminal:

```sh
docker run --rm --name rewindly-mysql-bench \
  -p 127.0.0.1:33306:3306 -e MYSQL_ROOT_HOST=% \
  -e MYSQL_ROOT_PASSWORD=rewindly_bench mysql:8.4
```

After MySQL is ready, build the release binaries and start the daemon in another
terminal:

```sh
cargo build --locked --release --bin rewindlyd --example mysql_bench
env -u REWINDLY_BENCH target/release/rewindlyd --db-type mysql \
  --http-addr 127.0.0.1:13000 --log-level warn
```

Run a smoke check, then a larger run:

```sh
export REWINDLY_BENCH_MYSQL_URL='mysql://root:rewindly_bench@127.0.0.1:33306'
target/release/examples/mysql_bench --rounds 1 --iterations 2 --warmup 1 \
  --tables 2 --rows 32 > /tmp/rewindly-mysql-smoke.json
target/release/examples/mysql_bench > /tmp/rewindly-mysql-bench.json
```

The driver expects a TCP MySQL URL. Its user needs to create and drop benchmark
schemas. Each generated schema is dropped after its run, including on workload
errors. A forced process exit can leave a schema behind. Stop the disposable
MySQL container and the daemons when finished.

## Compare two binaries

Build the two daemon versions with the same toolchain and release settings.
Record their revisions or binary hashes, the MySQL image digest, and the host
configuration alongside the results. Start the baseline and candidate in
separate terminals with the same settings, on ports 13000 and 13001. Use the
same benchmark driver for both:

```sh
target/release/examples/mysql_bench \
  --control-plane http://127.0.0.1:13000 \
  --candidate-control-plane http://127.0.0.1:13001 \
  --rounds 6 --iterations 100 --warmup 10 \
  > /tmp/rewindly-mysql-ab.json
```

See [how to interpret paired results](sql-benchmarks.md#compare-daemon-revisions)
before drawing conclusions. The JSON records the server version in `mysql_version`.
