//! Benchmarking utilities for performance analysis
//!
//! Enable with REWINDLY_BENCH=1 environment variable.
//! Statistics are logged at INFO level when sessions are deleted.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

/// Check if benchmarking is enabled
pub fn is_enabled() -> bool {
    static ENABLED: OnceLock<bool> = OnceLock::new();

    *ENABLED.get_or_init(|| {
        let enabled = std::env::var("REWINDLY_BENCH").is_ok();
        if enabled {
            // Print directly to stderr, bypassing log level filtering
            eprintln!("[rewindly-bench] Benchmarking enabled (REWINDLY_BENCH=1)");
        }
        enabled
    })
}

/// Operation statistics: (count, total_micros)
type OpStats = HashMap<String, (u64, u64)>;

/// Global benchmark statistics
pub struct BenchStats {
    /// Operation name -> (count, total_micros)
    operations: Mutex<OpStats>,
    /// Session start time for per-session stats
    session_start: Mutex<HashMap<u16, Instant>>,
    /// Per-session operation counts
    session_ops: Mutex<HashMap<u16, OpStats>>,
}

impl BenchStats {
    fn new() -> Self {
        Self {
            operations: Mutex::new(HashMap::new()),
            session_start: Mutex::new(HashMap::new()),
            session_ops: Mutex::new(HashMap::new()),
        }
    }

    /// Record an operation duration
    pub fn record(&self, operation: &str, duration: Duration) {
        if !is_enabled() {
            return;
        }
        let micros = duration.as_micros() as u64;
        let mut ops = self.operations.lock().unwrap();
        let entry = ops.entry(operation.to_string()).or_insert((0, 0));
        entry.0 += 1;
        entry.1 += micros;
    }

    /// Record operation for a specific session
    pub fn record_for_session(&self, port: u16, operation: &str, duration: Duration) {
        if !is_enabled() {
            return;
        }
        let micros = duration.as_micros() as u64;

        // Global stats
        {
            let mut ops = self.operations.lock().unwrap();
            let entry = ops.entry(operation.to_string()).or_insert((0, 0));
            entry.0 += 1;
            entry.1 += micros;
        }

        // Per-session stats
        {
            let mut session_ops = self.session_ops.lock().unwrap();
            let session = session_ops.entry(port).or_default();
            let entry = session.entry(operation.to_string()).or_insert((0, 0));
            entry.0 += 1;
            entry.1 += micros;
        }
    }

    /// Mark session start
    pub fn session_started(&self, port: u16) {
        if !is_enabled() {
            return;
        }
        let mut starts = self.session_start.lock().unwrap();
        starts.insert(port, Instant::now());
    }

    /// Log and clear session stats
    pub fn session_ended(&self, port: u16) {
        if !is_enabled() {
            return;
        }

        let session_duration = {
            let mut starts = self.session_start.lock().unwrap();
            starts.remove(&port).map(|start| start.elapsed())
        };

        let session_ops = {
            let mut ops = self.session_ops.lock().unwrap();
            ops.remove(&port)
        };

        if let (Some(duration), Some(ops)) = (session_duration, session_ops) {
            let mut summary = format!(
                "[rewindly-bench] Session {} stats (total: {:.2}ms):\n",
                port,
                duration.as_secs_f64() * 1000.0
            );

            let mut sorted_ops: Vec<_> = ops.into_iter().collect();
            sorted_ops.sort_by_key(|item| std::cmp::Reverse(item.1 .1));

            for (op, (count, total_micros)) in sorted_ops {
                let avg_micros = total_micros.checked_div(count).unwrap_or(0);
                summary.push_str(&format!(
                    "  {}: {} calls, {:.2}ms total, {:.2}ms avg\n",
                    op,
                    count,
                    total_micros as f64 / 1000.0,
                    avg_micros as f64 / 1000.0
                ));
            }

            // Print directly to stderr, bypassing log level filtering
            // Since REWINDLY_BENCH is opt-in, users expect to see the output
            eprint!("{}", summary);
        }
    }

    /// Log global statistics summary
    pub fn log_summary(&self) {
        if !is_enabled() {
            return;
        }

        let ops = self.operations.lock().unwrap();
        if ops.is_empty() {
            return;
        }

        let mut summary = String::from("[rewindly-bench] === Benchmark Summary ===\n");

        let mut sorted_ops: Vec<_> = ops.iter().collect();
        sorted_ops.sort_by_key(|item| std::cmp::Reverse(item.1 .1));

        for (op, (count, total_micros)) in sorted_ops {
            let avg_micros = if *count > 0 { total_micros / count } else { 0 };
            summary.push_str(&format!(
                "  {}: {} calls, {:.2}ms total, {:.2}ms avg\n",
                op,
                count,
                *total_micros as f64 / 1000.0,
                avg_micros as f64 / 1000.0
            ));
        }

        // Print directly to stderr, bypassing log level filtering
        eprint!("{}", summary);
    }
}

/// Global stats instance
static STATS: OnceLock<BenchStats> = OnceLock::new();

/// Get the global stats instance
pub fn stats() -> &'static BenchStats {
    STATS.get_or_init(BenchStats::new)
}

/// RAII guard for timing an operation
pub struct BenchGuard {
    operation: Option<String>,
    port: Option<u16>,
    start: Option<Instant>,
}

impl BenchGuard {
    /// Create a new timing guard
    pub fn new(operation: impl Into<String>) -> Self {
        if !is_enabled() {
            return Self::disabled();
        }

        Self {
            operation: Some(operation.into()),
            port: None,
            start: Some(Instant::now()),
        }
    }

    /// Create a new timing guard for a specific session
    pub fn for_session(port: u16, operation: impl Into<String>) -> Self {
        if !is_enabled() {
            return Self::disabled();
        }

        Self {
            operation: Some(operation.into()),
            port: Some(port),
            start: Some(Instant::now()),
        }
    }

    /// Create a timing guard when the caller already has a string session key.
    /// Numeric keys are included in per-port statistics.
    pub fn for_key(key: &str, operation: impl Into<String>) -> Self {
        if !is_enabled() {
            return Self::disabled();
        }

        let port = key.parse::<u16>().ok();
        Self {
            operation: Some(operation.into()),
            port,
            start: Some(Instant::now()),
        }
    }

    fn disabled() -> Self {
        Self {
            operation: None,
            port: None,
            start: None,
        }
    }
}

impl Drop for BenchGuard {
    fn drop(&mut self) {
        let (Some(operation), Some(start)) = (&self.operation, self.start) else {
            return;
        };
        let duration = start.elapsed();
        if let Some(port) = self.port {
            stats().record_for_session(port, operation, duration);
        } else {
            stats().record(operation, duration);
        }
    }
}

/// Convenience macro for timing a block
#[macro_export]
macro_rules! bench {
    ($op:expr) => {
        let _guard = $crate::bench::BenchGuard::new($op);
    };
    ($port:expr, $op:expr) => {
        let _guard = $crate::bench::BenchGuard::for_session($port, $op);
    };
}

/// Atomic counter for simple metrics
pub struct Counter(AtomicU64);

impl Default for Counter {
    fn default() -> Self {
        Self::new()
    }
}

impl Counter {
    pub const fn new() -> Self {
        Self(AtomicU64::new(0))
    }

    pub fn inc(&self) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }

    #[allow(dead_code)]
    pub fn get(&self) -> u64 {
        self.0.load(Ordering::Relaxed)
    }
}

// Global counters for key operations
pub static MESSAGES_PROXIED: Counter = Counter::new();
pub static SQL_PARSED: Counter = Counter::new();
pub static TABLES_CLEANED: Counter = Counter::new();

#[cfg(test)]
mod tests {
    use super::*;

    struct PanicOnConversion;

    impl From<PanicOnConversion> for String {
        fn from(_: PanicOnConversion) -> Self {
            panic!("disabled benchmark guard converted its operation name");
        }
    }

    #[test]
    fn disabled_guard_does_not_allocate_operation_name() {
        if !is_enabled() {
            let _guard = BenchGuard::new(PanicOnConversion);
        }
    }
}
