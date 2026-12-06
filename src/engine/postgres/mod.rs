mod dialect;
mod executor;
mod protocol;
mod state;

pub use dialect::PostgresDialect;
pub use executor::PostgresExecutor;
pub use protocol::PostgresProtocol;
pub use state::PostgresConnectionState;

use std::sync::Arc;

use super::{QueryExecutor, SqlDialect, WireProtocol};

pub struct PostgresEngine {
    pub protocol: Arc<dyn WireProtocol>,
    pub executor: Arc<dyn QueryExecutor>,
    pub dialect: Arc<dyn SqlDialect>,
}

impl PostgresEngine {
    pub fn new() -> Self {
        Self {
            protocol: Arc::new(PostgresProtocol),
            executor: Arc::new(PostgresExecutor::default()),
            dialect: Arc::new(PostgresDialect),
        }
    }
}

impl Default for PostgresEngine {
    fn default() -> Self {
        Self::new()
    }
}
