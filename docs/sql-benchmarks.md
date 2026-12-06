# SQL benchmarks

Run the [MySQL driver](mysql-benchmark.md) or [PostgreSQL driver](postgres-benchmark.md)
to compare two revisions of `rewindlyd` on the same engine. Both use the same
Rust harness, generated data, and public HTTP and wire interfaces.

## Choose a measurement

Start with **`order_transaction` / `test_total`** for changes that affect
write tracking or cleanup. One test starts tracking, begins a transaction,
inserts an order and two line items linked by a foreign key, updates the
order to paid, commits, and reads the items back with a join. The timer
stops after the complete test-end response. This captures the cost of
moving work between SQL processing and cleanup.

| Question | Case | Operation |
| --- | --- | --- |
| Does a test with one indexed lookup get slower? | `read_only_test` | `test_total` |
| Does cleanup scale with the number of modified tables? | `ordinary_cleanup` | `test_end` |
| How much does preserving seeded rows cost? | `cached_cleanup` | `setup`, `test_end` |
| How do both cleanup paths interact? | `mixed_cleanup` | `test_total`, `test_end` |
| How much latency does forwarding or tracking add? | `direct_select`, `passthrough_select`, `tracking_select` | `select` |

Each lifecycle case records one setup request per trial. Each measured
iteration records the interval from test-start request through test-end
response (`test_total`) and the final HTTP request alone (`test_end`).
The latter is included in the former. SELECT timings include decoding all
rows. Tracking SELECT runs inside one active test. Direct SELECT bypasses
the daemon and helps detect changes in database or host load.

The three cleanup cases insert one row per affected table. Vary `--tables`
(default 4 per class) with `--rows` fixed to study table count. Mixed cleanup
touches twice as many tables. Vary `--rows` (default 256 per cached table)
to change baseline size and SELECT result size. The order case always uses
two related tables. Use `--order-only` to keep the same schema and skip
unrelated timings. This shortens the interval between paired trials.
Use `--select-only` to isolate the three SELECT paths.

Each trial gets a fresh database. Outside the timed intervals the driver
checks query results, restore metadata and the full sorted contents of
affected tables, including during warmup. A failed check aborts the run
without a JSON report. Setup excludes schema creation and seeding.

## Compare daemon revisions

1. Run two instances of the **same binary** first (A/A) to estimate local
   variation. Then change only the candidate binary (A/B). Keep driver,
   database image, host, and workload fixed. Use release builds. For a
   focused comparison, add `--order-only` to the comparison command and
   start with `--rounds 8 --iterations 30 --warmup 5`. Run the full set
   separately to check for regressions elsewhere.
2. The driver alternates AB/BA across rounds and rotates SELECT order.
   Compare paired rounds. For example, use this command with either
   driver's comparison output to see candidate latency divided by baseline
   latency. Values below 1 indicate a faster candidate.

   ```sh
   jq '.summary_by_round
       | map(select(.case == "order_transaction" and .operation == "test_total"))
       | group_by(.round)[]
       | map({key: .variant, value: .p50_us}) | from_entries
       | .candidate / .baseline' /tmp/rewindly-postgres-ab.json
   ```

3. Check whether the direction repeats across rounds and exceeds A/A
   variation. If direct SELECT also shifts or the result depends on which
   binary runs first, repeat under quieter conditions. Inspect p95 and raw
   samples for stalls. Treat each pair of rounds with opposite execution
   orders as a check for drift. Repeated iterations on one connection share
   database state and caches, so counting them as independent trials can
   exaggerate confidence. Setup has one observation per case per trial, so
   compare it across rounds. Short smoke runs only check correctness.

JSON format 2 adds `test_total` and the order case. The read-only test now
executes a lookup. Use the same driver version for both binaries. Durations
are microseconds and per-round p50/p95 use nearest ranks.

These tests use one persistent proxy connection per case. Driver protocols,
database settings and commit costs differ across engines. Measure each engine
independently. ORM work, adapter fixture restoration, concurrent workers and
application suite time require separate acceptance measurements.

For diagnostics, rerun separately with `REWINDLY_BENCH=1` and
`--log-level info`. Session deletion logs internal counters and timers.
Keep instrumentation off for timing runs.
