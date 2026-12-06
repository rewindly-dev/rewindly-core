mod dialect;
mod executor;
mod protocol;
mod state;

pub use dialect::MySqlDialect;
pub use executor::MySqlExecutor;
pub use protocol::MySqlProtocol;
pub use state::MySqlConnectionState;

use std::sync::Arc;

use super::{QueryExecutor, SqlDialect, WireProtocol};

pub struct MySqlEngine {
    pub protocol: Arc<dyn WireProtocol>,
    pub executor: Arc<dyn QueryExecutor>,
    pub dialect: Arc<dyn SqlDialect>,
}

impl MySqlEngine {
    pub fn new() -> Self {
        Self {
            protocol: Arc::new(MySqlProtocol),
            executor: Arc::new(MySqlExecutor::default()),
            dialect: Arc::new(MySqlDialect),
        }
    }
}

impl Default for MySqlEngine {
    fn default() -> Self {
        Self::new()
    }
}
