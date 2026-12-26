use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

/// SQL value that can be a primary key
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum SqlValue {
    Bytes(Vec<u8>),
    Integer(i64),
    UnsignedInteger(u64),
    Text(String),
    Uuid(String),
}

/// Single or composite primary key value
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum PkValue {
    /// Single-column primary key
    Single(SqlValue),
    /// Multi-column primary key (composite)
    Composite(Vec<SqlValue>),
}

/// Primary key column information
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct PkColumnInfo {
    /// Column name
    pub name: String,
    /// Data type (e.g., "bigint", "uuid", "varchar")
    pub data_type: String,
    /// PostgreSQL formatted type or MySQL full column type (e.g., "varchar(36)", "bigint unsigned")
    pub column_type: Option<String>,
}

#[derive(Debug, Clone)]
pub(crate) struct MySqlCleanupBatches {
    pub table: String,
    pub modern_delete: bool,
    pub max_query_bytes: usize,
    pub queries: Arc<[String]>,
    pub delete: String,
    pub drop_sql: String,
    pub installed_on: Arc<std::sync::atomic::AtomicU64>,
}

/// Baseline data for a single table (cached at setup time)
#[derive(Debug, Clone)]
pub struct TableBaseline {
    /// Primary key column information (in order)
    pub pk_columns: Vec<PkColumnInfo>,
    /// Baseline PK values (rows that existed at setup time)
    pub baseline_pks: HashSet<PkValue>,
    pub(crate) postgres_delete: Option<(String, Arc<str>)>,
    pub(crate) mysql_key_prefixes: HashMap<String, u64>,
    pub(crate) mysql_cleanup_batches: Option<MySqlCleanupBatches>,
}

/// PK cache: table name -> baseline
pub type PkCache = HashMap<String, TableBaseline>;

/// Configuration for a table in except_tables
#[derive(Debug, Clone, Default, Deserialize, Serialize, PartialEq, Eq)]
pub struct ExceptTableConfig {
    /// If true, use PK caching (preserve seed, delete test data)
    /// If false (default), completely exclude from cleanup
    #[serde(default)]
    pub cached: bool,
}

impl TableBaseline {
    /// Create a new baseline with the given PK columns and values
    pub fn new(pk_columns: Vec<PkColumnInfo>, baseline_pks: HashSet<PkValue>) -> Self {
        Self {
            pk_columns,
            baseline_pks,
            postgres_delete: None,
            mysql_key_prefixes: HashMap::new(),
            mysql_cleanup_batches: None,
        }
    }

    /// Check if this baseline has any PK values
    pub fn is_empty(&self) -> bool {
        self.baseline_pks.is_empty()
    }

    /// Check if a PK value is in the baseline (seed data)
    pub fn contains(&self, pk: &PkValue) -> bool {
        self.baseline_pks.contains(pk)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_table_baseline() {
        let pk_columns = vec![PkColumnInfo {
            name: "id".to_string(),
            data_type: "bigint".to_string(),
            column_type: None,
        }];

        let mut baseline_pks = HashSet::new();
        baseline_pks.insert(PkValue::Single(SqlValue::Integer(1)));
        baseline_pks.insert(PkValue::Single(SqlValue::Integer(2)));

        let baseline = TableBaseline::new(pk_columns, baseline_pks);

        assert!(!baseline.is_empty());
        assert!(baseline.contains(&PkValue::Single(SqlValue::Integer(1))));
        assert!(baseline.contains(&PkValue::Single(SqlValue::Integer(2))));
        assert!(!baseline.contains(&PkValue::Single(SqlValue::Integer(3))));
    }

    #[test]
    fn test_except_table_config_default() {
        let config = ExceptTableConfig::default();
        assert!(!config.cached);
    }

    #[test]
    fn test_except_table_config_deserialize() {
        let json = r#"{"cached": true}"#;
        let config: ExceptTableConfig = serde_json::from_str(json).unwrap();
        assert!(config.cached);

        let json = r#"{}"#;
        let config: ExceptTableConfig = serde_json::from_str(json).unwrap();
        assert!(!config.cached);
    }
}
