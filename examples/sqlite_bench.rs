//! cargo run --release --example sqlite_bench
//! Compare retained snapshot sources. Always restore, including after reads.
use rusqlite::{
    backup::{Backup, StepResult},
    Connection,
};
use std::path::Path;
use std::time::Instant;

fn copy(source: &Connection, dest: &mut Connection) -> rusqlite::Result<()> {
    assert!(matches!(
        Backup::new(source, dest)?.step(-1)?,
        StepResult::Done
    ));
    Ok(())
}

fn main() -> anyhow::Result<()> {
    for mode in ["DELETE", "WAL"] {
        for rows in [128, 4096] {
            let dir = tempfile::tempdir()?;
            let path = dir.path().join("test.db");
            let (file, memory) =
                prepare_snapshots(&path, &dir.path().join("baseline.db"), mode, rows)?;
            for write in [false, true] {
                let mut samples = [Vec::new(), Vec::new()];
                for round in 0..12 {
                    for index in [round % 2, 1 - round % 2] {
                        exercise_database(&path, write)?;
                        let start = Instant::now();
                        copy([&file, &memory][index], &mut Connection::open(&path)?)?;
                        if round > 0 {
                            samples[index].push(start.elapsed().as_secs_f64() * 1000.);
                        }
                        verify_restore(&path, mode, rows)?;
                    }
                }
                let [disk, ram] = samples.map(|mut t| {
                    t.sort_by(f64::total_cmp);
                    t[t.len() / 2]
                });
                println!("{mode} payload_kib={rows} write={write} median_ms file={disk:.3} memory={ram:.3}");
            }
        }
    }
    Ok(())
}

fn prepare_snapshots(
    path: &Path,
    baseline_path: &Path,
    mode: &str,
    rows: i32,
) -> rusqlite::Result<(Connection, Connection)> {
    let db = Connection::open(path)?;
    db.execute_batch(&format!(
        "PRAGMA journal_mode={mode};
                CREATE TABLE items(id INTEGER PRIMARY KEY, data BLOB);
                WITH RECURSIVE seq(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM seq WHERE i<{rows})
                INSERT INTO items SELECT i, zeroblob(1024) FROM seq;"
    ))?;
    drop(db);
    let mut file = Connection::open(baseline_path)?;
    file.pragma_update(None, "synchronous", "OFF")?;
    let mut memory = Connection::open_in_memory()?;
    let db = Connection::open(path)?;
    copy(&db, &mut file)?;
    copy(&db, &mut memory)?;
    drop(db);
    Ok((file, memory))
}

fn exercise_database(path: &Path, write: bool) -> rusqlite::Result<()> {
    let db = Connection::open(path)?;
    if write {
        db.execute("DELETE FROM items WHERE id=1", [])?;
    } else {
        db.query_row("SELECT data FROM items WHERE id=1", [], |_| Ok(()))?;
    }
    Ok(())
}

fn verify_restore(path: &Path, mode: &str, rows: i32) -> rusqlite::Result<()> {
    let db = Connection::open(path)?;
    let count: i32 = db.query_row(
        "SELECT count(*) FROM items WHERE data=zeroblob(1024)",
        [],
        |r| r.get(0),
    )?;
    assert_eq!(count, rows);
    let journal: String = db.query_row("PRAGMA journal_mode", [], |r| r.get(0))?;
    assert!(journal.eq_ignore_ascii_case(mode));
    Ok(())
}
