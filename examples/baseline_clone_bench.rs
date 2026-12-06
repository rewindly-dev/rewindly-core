//! Isolate the baseline snapshot cost in prepare_cleanup, without a database.
//! Run with: cargo run --release --example baseline_clone_bench
use rewindlyd::pk_cache::{PkCache, PkColumnInfo, PkValue, SqlValue, TableBaseline};
use std::hint::black_box;
use std::time::Instant;

fn main() {
    println!("tables,rows_per_table,key_type,round,copies,iterations,us_per_snapshot");
    for (tables, rows) in [(20, 10), (100, 100), (100, 1000)] {
        for text_keys in [false, true] {
            let cache = baseline_cache(tables, rows, text_keys);
            let iterations = if rows >= 1000 { 100 } else { 1000 };
            // ABBA order reduces drift. Both cases retain the SessionInfo copy.
            for (round, copies) in [2, 1, 1, 2].into_iter().enumerate() {
                let start = Instant::now();
                for _ in 0..iterations {
                    let snapshot = black_box(&cache).clone();
                    if copies == 2 {
                        let context = black_box(&snapshot).clone();
                        black_box(&context);
                    } else {
                        let context = snapshot;
                        black_box(&context);
                    }
                }
                println!(
                    "{tables},{rows},{},{round},{copies},{iterations},{:.3}",
                    if text_keys { "text" } else { "integer" },
                    start.elapsed().as_secs_f64() * 1e6 / iterations as f64
                );
            }
        }
    }
}

fn baseline_cache(tables: usize, rows: i64, text_keys: bool) -> PkCache {
    (0..tables)
        .map(|table| {
            let keys = (0..rows)
                .map(|row| {
                    PkValue::Single(if text_keys {
                        SqlValue::Text(format!("baseline-key-{row:020}"))
                    } else {
                        SqlValue::Integer(row)
                    })
                })
                .collect();
            let columns = vec![PkColumnInfo {
                name: "id".into(),
                data_type: if text_keys { "text" } else { "bigint" }.into(),
                column_type: None,
            }];
            (format!("table_{table}"), TableBaseline::new(columns, keys))
        })
        .collect()
}
