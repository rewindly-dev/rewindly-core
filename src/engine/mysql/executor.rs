use std::collections::HashSet;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use anyhow::Context;
use async_trait::async_trait;
use dashmap::{mapref::entry::Entry, DashMap};
use mysql_async::prelude::*;
use mysql_async::{Conn, Opts, Pool, Row};
use tracing::{debug, info, warn};

use crate::bench::{self, TABLES_CLEANED};
use crate::engine::{QueryExecutor, SqlDialect};
use crate::pk_cache::{
    MySqlCleanupBatches, PkCache, PkColumnInfo, PkValue, SqlValue, TableBaseline,
};

use super::dialect::MySqlDialect;

#[derive(Default)]
pub struct MySqlExecutor {
    pools: DashMap<String, Pool>,
}

/// Batch size for INSERT INTO temporary tables
const BATCH_SIZE: usize = 1000;
/// Fit even the minimum max_allowed_packet, including the COM_QUERY byte.
const MAX_BATCH_BYTES: usize = 1023;
// A reset clears the session variable together with all temporary tables.
// Server connection IDs alone can be reused after a restart.
static NEXT_CONNECTION_TOKEN: AtomicU64 = AtomicU64::new(1);
#[cfg(test)]
const DROP_BASELINE: &str = "DROP TEMPORARY TABLE IF EXISTS _rewindly_baseline";
const SELECT_PACKET_LIMIT: &str = "SELECT @@session.max_allowed_packet";
#[cfg(test)]
const INSERT_BASELINE: &str = "INSERT INTO _rewindly_baseline";

/// MySQL major version (5, 8, etc.)
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MySqlVersion {
    pub major: u8,
}

impl MySqlVersion {
    /// Parse MySQL version from VERSION() result
    /// e.g., "5.7.44" -> 5, "8.0.35-0ubuntu0.22.04.1" -> 8
    pub fn parse(version_str: &str) -> Self {
        let major = version_str
            .split('.')
            .next()
            .and_then(|s| s.parse().ok())
            .unwrap_or(8);
        Self { major }
    }

    /// Check if this is MySQL 8.0 or later
    pub fn is_8_or_later(&self) -> bool {
        self.major >= 8
    }
}

impl MySqlExecutor {
    async fn connection(&self, url: &str) -> anyhow::Result<Conn> {
        let start = Instant::now();
        let pool = if let Some(pool) = self.pools.get(url) {
            pool.value().clone()
        } else {
            let opts = Opts::from_url(url)?;
            match self.pools.entry(url.to_owned()) {
                Entry::Occupied(entry) => entry.get().clone(),
                Entry::Vacant(entry) => entry.insert(Pool::new(opts)).value().clone(),
            }
        };
        let mut connection = pool.get_conn().await?;
        connection.reset_connection(true);
        bench::stats().record("db.connect", start.elapsed());
        Ok(connection)
    }

    /// The driver normally knows the version from the physical connection's handshake.
    async fn detect_version(conn: &mut Conn) -> anyhow::Result<MySqlVersion> {
        let (major, _, _) = conn.server_version();
        if let Ok(major @ 1..=u8::MAX) = u8::try_from(major) {
            return Ok(MySqlVersion { major });
        }

        let version_str: Option<String> = conn.query_first("SELECT VERSION()").await?;
        Ok(version_str
            .as_deref()
            .map_or(MySqlVersion { major: 8 }, MySqlVersion::parse))
    }

    async fn max_query_bytes(conn: &mut Conn, query: &str) -> anyhow::Result<usize> {
        let server_limit: usize = conn
            .query_first(query)
            .await?
            .context("MySQL did not return max_allowed_packet")?;
        let driver_limit = conn.opts().max_allowed_packet().unwrap_or(server_limit);
        // One byte of the packet payload is the COM_QUERY command.
        Ok(server_limit.min(driver_limit).saturating_sub(1))
    }

    /// Parse a normalized table name like `` `table` `` or `` `schema`.`table` `` into (schema, table)
    fn parse_table_name(table: &str) -> (Option<&str>, &str) {
        // Split by "`.`" (end of quoted part + dot + start of next)
        let parts: Vec<&str> = table.split("`.`").collect();
        if parts.len() == 2 {
            let schema = parts[0].trim_start_matches('`');
            let table_name = parts[1].trim_end_matches('`');
            (Some(schema), table_name)
        } else {
            let table_name = table.trim_matches('`');
            (None, table_name)
        }
    }

    /// Get MySQL column type for temporary table based on COLUMN_TYPE
    fn get_mysql_temp_col_type(column_type: &str, data_type: &str) -> String {
        // Use COLUMN_TYPE for accurate type (e.g., "bigint unsigned", "varchar(36)")
        let ct_lower = column_type.to_lowercase();
        let dt_lower = data_type.to_lowercase();

        // Integer types
        if ct_lower.starts_with("bigint") {
            return if ct_lower.contains("unsigned") {
                "BIGINT UNSIGNED".to_string()
            } else {
                "BIGINT".to_string()
            };
        }
        if ct_lower.starts_with("int")
            || ct_lower.starts_with("smallint")
            || ct_lower.starts_with("mediumint")
        {
            return if ct_lower.contains("unsigned") {
                "INT UNSIGNED".to_string()
            } else {
                "INT".to_string()
            };
        }

        // UUID-like (char(36) or varchar(36))
        if (ct_lower.starts_with("char(36)") || ct_lower.starts_with("varchar(36)"))
            && dt_lower != "text"
        {
            return "CHAR(36)".to_string();
        }

        for (prefix, sql_type) in [("varchar(", "VARCHAR"), ("char(", "CHAR")] {
            if let Some(length) = ct_lower.strip_prefix(prefix) {
                // Cap the index width and preserve the fallback for malformed lengths.
                let length = length
                    .strip_suffix(')')
                    .and_then(|length| length.parse::<usize>().ok())
                    .unwrap_or(255)
                    .min(255);
                return format!("{sql_type}({length})");
            }
        }

        // Fallback to TEXT for unknown types (warning will be logged)
        warn!(
            "Unknown column type '{}' (data_type: '{}'), using TEXT",
            column_type, data_type
        );
        "TEXT".to_string()
    }

    /// Convert a MySQL Row value to SqlValue based on data type and column type
    fn row_to_sql_value(
        row: &Row,
        index: usize,
        data_type: &str,
        column_type: Option<&str>,
    ) -> anyhow::Result<SqlValue> {
        let dt_lower = data_type.to_lowercase();
        let is_unsigned = column_type
            .map(|ct| ct.to_lowercase().contains("unsigned"))
            .unwrap_or(false);

        // Integer types
        if dt_lower == "bigint"
            || dt_lower == "int"
            || dt_lower == "smallint"
            || dt_lower == "mediumint"
            || dt_lower == "tinyint"
        {
            if is_unsigned {
                // Unsigned - use u64 to avoid overflow
                if let Some(v) = row.get::<u64, _>(index) {
                    return Ok(SqlValue::UnsignedInteger(v));
                }
            } else {
                // Signed - use i64
                if let Some(v) = row.get::<i64, _>(index) {
                    return Ok(SqlValue::Integer(v));
                }
            }
        }

        // String types (including UUID stored as char/varchar)
        if let Some(v) = row.get::<String, _>(index) {
            // Check if it looks like UUID
            if v.len() == 36 && v.chars().filter(|c| *c == '-').count() == 4 {
                return Ok(SqlValue::Uuid(v));
            }
            return Ok(SqlValue::Text(v));
        }

        // Fallback
        let v: String = row.get(index).unwrap_or_default();
        Ok(SqlValue::Text(v))
    }

    /// Convert SqlValue to MySQL literal for INSERT
    fn sql_value_to_mysql_literal(value: &SqlValue) -> String {
        match value {
            SqlValue::Integer(i) => i.to_string(),
            SqlValue::UnsignedInteger(u) => u.to_string(),
            SqlValue::Text(s) => {
                // Escape single quotes and backslashes
                let escaped = s.replace('\\', "\\\\").replace('\'', "\\'");
                format!("'{}'", escaped)
            }
            SqlValue::Uuid(u) => format!("'{}'", u),
        }
    }
}

#[async_trait]
impl QueryExecutor for MySqlExecutor {
    async fn cleanup_tables(
        &self,
        connection_url: &str,
        tables: &[String],
        search_path: Option<&str>,
    ) -> anyhow::Result<()> {
        self.cleanup_tables_and_pk_cache(connection_url, tables, &[], &PkCache::new(), search_path)
            .await
    }

    async fn cleanup_with_pk_cache(
        &self,
        connection_url: &str,
        tables: &[String],
        pk_cache: &PkCache,
        search_path: Option<&str>,
    ) -> anyhow::Result<()> {
        self.cleanup_tables_and_pk_cache(connection_url, &[], tables, pk_cache, search_path)
            .await
    }

    async fn cleanup_tables_and_pk_cache(
        &self,
        connection_url: &str,
        tables: &[String],
        pk_tables: &[String],
        pk_cache: &PkCache,
        _search_path: Option<&str>,
    ) -> anyhow::Result<()> {
        if tables.is_empty() && pk_tables.is_empty() {
            return Ok(());
        }

        let dialect = MySqlDialect;
        let mut conn = self.connection(connection_url).await?;
        // Small ordinary cleanups fit even the minimum server packet size.
        // Keep SETs in the same request and retain the suffix on a missing table.
        if pk_tables.is_empty() {
            if let Some(query) = Self::ordinary_cleanup_batch(tables, &dialect) {
                Self::execute_ordinary_batch(&mut conn, tables, query, &dialect).await?;
                conn.reset_connection(false);
                return Ok(());
            }
        }
        let (max_query_bytes, connection_token) = if pk_tables.is_empty() {
            let limit = Self::max_query_bytes(
                &mut conn,
                "SELECT @@session.max_allowed_packet;SET FOREIGN_KEY_CHECKS = 0",
            )
            .await?;
            (limit, 0)
        } else {
            let token = NEXT_CONNECTION_TOKEN.fetch_add(1, Ordering::Relaxed);
            let query = format!(
                "SELECT @@session.max_allowed_packet, @rewindly_connection;\
                 SET @rewindly_connection = COALESCE(@rewindly_connection, {token}), FOREIGN_KEY_CHECKS = 0"
            );
            let (limit, previous): (usize, Option<u64>) = conn
                .query_first(query)
                .await?
                .context("MySQL did not return session settings")?;
            let limit = limit.min(conn.opts().max_allowed_packet().unwrap_or(limit));
            (limit.saturating_sub(1), previous.unwrap_or(token))
        };

        let result: anyhow::Result<()> = async {
            Self::cleanup_ordinary_tables(&mut conn, tables, &dialect, max_query_bytes).await?;
            if !pk_tables.is_empty() {
                let version = Self::detect_version(&mut conn).await?;
                Self::cleanup_cached_tables(
                    &mut conn,
                    pk_tables,
                    pk_cache,
                    &dialect,
                    version,
                    max_query_bytes,
                    connection_token,
                )
                .await?;
            }
            Ok(())
        }
        .await;

        // The return-to-pool reset also clears session variables and temporary
        // tables if cleanup is cancelled or restoring FK checks fails.
        let restored = if let Some(query) = dialect.enable_fk_checks() {
            conn.query_drop(query).await
        } else {
            Ok(())
        };
        result.and(restored.map_err(Into::into))?;
        conn.reset_connection(false);
        Ok(())
    }

    async fn list_tables(
        &self,
        connection_url: &str,
        _search_path: Option<&str>,
    ) -> anyhow::Result<Vec<String>> {
        let dialect = MySqlDialect;
        let mut conn = self.connection(connection_url).await?;

        let rows: Vec<Row> = conn
            .query(
                "SELECT table_name
                 FROM information_schema.tables
                 WHERE table_schema = DATABASE()
                   AND table_type = 'BASE TABLE'
                 ORDER BY table_name",
            )
            .await?;

        let tables: Vec<String> = rows
            .iter()
            .map(|row| {
                let table_name: String = row.get(0).unwrap_or_default();
                dialect.quote_single_identifier(&table_name)
            })
            .collect();

        conn.reset_connection(false);
        info!("Found {} tables", tables.len());
        Ok(tables)
    }

    async fn get_pk_columns(
        &self,
        connection_url: &str,
        table: &str,
        _search_path: Option<&str>,
    ) -> anyhow::Result<Vec<PkColumnInfo>> {
        let mut conn = self.connection(connection_url).await?;
        let columns = Self::read_pk_columns(&mut conn, table).await?;
        conn.reset_connection(false);
        Ok(columns)
    }

    async fn cache_table_baseline(
        &self,
        connection_url: &str,
        table: &str,
        pk_columns: &[PkColumnInfo],
        _search_path: Option<&str>,
    ) -> anyhow::Result<TableBaseline> {
        if pk_columns.is_empty() {
            return Ok(TableBaseline::new(vec![], HashSet::new()));
        }
        let mut conn = self.connection(connection_url).await?;
        let max_query_bytes = Self::max_query_bytes(&mut conn, SELECT_PACKET_LIMIT).await?;
        let baseline =
            Self::read_table_baseline(&mut conn, table, pk_columns, max_query_bytes).await?;
        conn.reset_connection(false);
        Ok(baseline)
    }

    async fn cache_tables_baseline(
        &self,
        connection_url: &str,
        tables: &[String],
        _search_path: Option<&str>,
    ) -> anyhow::Result<PkCache> {
        let mut cache = PkCache::new();
        if tables.is_empty() {
            return Ok(cache);
        }

        let mut conn = self.connection(connection_url).await?;
        let max_query_bytes = Self::max_query_bytes(&mut conn, SELECT_PACKET_LIMIT).await?;
        for table in tables {
            let pk_columns = Self::read_pk_columns(&mut conn, table).await?;
            if !pk_columns.is_empty() {
                let baseline =
                    Self::read_table_baseline(&mut conn, table, &pk_columns, max_query_bytes)
                        .await?;
                cache.insert(table.clone(), baseline);
            }
        }
        conn.reset_connection(false);
        Ok(cache)
    }

    async fn release_connection(&self, connection_url: &str, _search_path: Option<&str>) {
        // Dropping the last handle closes idle connections. Outstanding
        // checkouts can finish if another session shares this connection URL.
        self.pools.remove(connection_url);
    }
}

impl MySqlExecutor {
    async fn read_pk_columns(conn: &mut Conn, table: &str) -> anyhow::Result<Vec<PkColumnInfo>> {
        let (_, table_name) = Self::parse_table_name(table);

        let rows: Vec<Row> = conn
            .exec(
                "SELECT column_name, data_type, column_type
                 FROM information_schema.columns
                 WHERE table_schema = DATABASE()
                   AND table_name = ?
                   AND column_key = 'PRI'
                 ORDER BY ordinal_position",
                (table_name,),
            )
            .await?;

        let columns: Vec<PkColumnInfo> = rows
            .iter()
            .map(|row| PkColumnInfo {
                name: row.get(0).unwrap_or_default(),
                data_type: row.get(1).unwrap_or_default(),
                column_type: row.get(2),
            })
            .collect();

        if columns.is_empty() {
            warn!("Table {} has no primary key", table);
        } else {
            info!(
                "Table {} has {} PK column(s): {:?}",
                table,
                columns.len(),
                columns.iter().map(|c| &c.name).collect::<Vec<_>>()
            );
        }

        Ok(columns)
    }

    async fn read_table_baseline(
        conn: &mut Conn,
        table: &str,
        pk_columns: &[PkColumnInfo],
        max_query_bytes: usize,
    ) -> anyhow::Result<TableBaseline> {
        if pk_columns.is_empty() {
            return Ok(TableBaseline::new(vec![], HashSet::new()));
        }

        let dialect = MySqlDialect;
        // Build SELECT query for PK columns
        let pk_column_names: Vec<String> = pk_columns
            .iter()
            .map(|c| dialect.quote_single_identifier(&c.name))
            .collect();
        let select_query = format!("SELECT {} FROM {}", pk_column_names.join(", "), table);

        let rows: Vec<Row> = conn.query(&select_query).await?;

        let mut baseline_pks = HashSet::with_capacity(rows.len());

        for row in &rows {
            let pk_value = if pk_columns.len() == 1 {
                let sql_value = Self::row_to_sql_value(
                    row,
                    0,
                    &pk_columns[0].data_type,
                    pk_columns[0].column_type.as_deref(),
                )?;
                PkValue::Single(sql_value)
            } else {
                let values: Vec<SqlValue> = pk_columns
                    .iter()
                    .enumerate()
                    .map(|(i, col)| {
                        Self::row_to_sql_value(row, i, &col.data_type, col.column_type.as_deref())
                    })
                    .collect::<anyhow::Result<Vec<_>>>()?;
                PkValue::Composite(values)
            };
            baseline_pks.insert(pk_value);
        }

        info!(
            "Cached {} baseline PKs for table {}",
            baseline_pks.len(),
            table
        );

        let mut baseline = TableBaseline::new(pk_columns.to_vec(), baseline_pks);
        if !baseline.is_empty() {
            let version = Self::detect_version(conn).await?;
            baseline.mysql_cleanup_batches = Some(Self::cached_cleanup_queries(
                table,
                &baseline,
                &dialect,
                version,
                max_query_bytes,
            )?);
        }
        Ok(baseline)
    }

    fn ordinary_cleanup_batch(tables: &[String], dialect: &MySqlDialect) -> Option<String> {
        let mut query = String::from("SET FOREIGN_KEY_CHECKS = 0;");
        for table in tables {
            query.push_str(&dialect.delete_from_table(table));
            query.push(';');
            if query.len() > MAX_BATCH_BYTES {
                return None;
            }
        }
        query.push_str("SET FOREIGN_KEY_CHECKS = 1");
        (query.len() <= MAX_BATCH_BYTES).then_some(query)
    }

    async fn execute_ordinary_batch(
        conn: &mut Conn,
        tables: &[String],
        query: String,
        dialect: &MySqlDialect,
    ) -> anyhow::Result<()> {
        let outcome = Self::delete_batch(conn, tables, query, true).await?;
        if let Some((failed, error)) = outcome {
            let mut errors = Vec::new();
            Self::record_ordinary_delete_error(&tables[failed], error.into(), &mut errors);
            let rest = Self::cleanup_ordinary_tables(
                conn,
                &tables[failed + 1..],
                dialect,
                MAX_BATCH_BYTES,
            )
            .await;
            conn.query_drop("SET FOREIGN_KEY_CHECKS = 1").await?;
            rest?;
            anyhow::ensure!(
                errors.is_empty(),
                "Failed to cleanup tables: {}",
                errors.join(", ")
            );
        }
        Ok(())
    }

    async fn delete_batch(
        conn: &mut Conn,
        tables: &[String],
        query: String,
        includes_fk_checks: bool,
    ) -> anyhow::Result<Option<(usize, mysql_async::ServerError)>> {
        let mut result = match conn.query_iter(query).await {
            Ok(result) => result,
            Err(mysql_async::Error::Server(error)) if !includes_fk_checks => {
                return Ok(Some((0, error)))
            }
            Err(error) => return Err(error.into()),
        };

        if includes_fk_checks {
            result.next().await?;
        }
        // Each advance consumes the current DELETE result. The driver
        // defers any error from the next statement to the following advance.
        for (index, table) in tables.iter().enumerate() {
            match result.next().await {
                Ok(None) => {}
                Ok(Some(_)) => anyhow::bail!("Expected a MySQL DELETE result"),
                Err(mysql_async::Error::Server(error)) => return Ok(Some((index, error))),
                Err(error) => return Err(error.into()),
            }
            TABLES_CLEANED.inc();
            debug!("Deleted from {}", table);
        }
        result.drop_result().await?;
        Ok(None)
    }

    fn record_ordinary_delete_error(
        table: &str,
        error: mysql_async::Error,
        errors: &mut Vec<String>,
    ) {
        let message = error.to_string();
        if message.contains("doesn't exist") || message.contains("does not exist") {
            debug!("Skipping cleanup for {table}: table no longer exists");
        } else {
            errors.push(format!("{table}: {error}"));
        }
    }

    async fn cleanup_ordinary_tables(
        conn: &mut Conn,
        tables: &[String],
        dialect: &MySqlDialect,
        max_query_bytes: usize,
    ) -> anyhow::Result<()> {
        let mut errors = Vec::new();
        let mut remaining = tables;
        while remaining.len() > 1 {
            let mut query = String::new();
            let mut count = 0;
            for table in remaining {
                let sql = dialect.delete_from_table(table);
                if query.len() + sql.len() + 1 > max_query_bytes {
                    break;
                }
                query.push_str(&sql);
                query.push(';');
                count += 1;
            }
            if count < 2 {
                break;
            }

            let started = Instant::now();
            let outcome = Self::delete_batch(conn, &remaining[..count], query, false).await?;
            bench::stats().record("db.delete_batch", started.elapsed());
            remaining = match outcome {
                None => &remaining[count..],
                Some((failed, error)) => {
                    // The server stops at the first error. Earlier statements
                    // may have committed, so run only the unexecuted suffix.
                    Self::record_ordinary_delete_error(
                        &remaining[failed],
                        error.into(),
                        &mut errors,
                    );
                    &remaining[failed + 1..]
                }
            };
        }

        for table in remaining {
            let table_start = Instant::now();

            let query = dialect.delete_from_table(table);
            if let Err(error) = conn.query_drop(query).await {
                Self::record_ordinary_delete_error(table, error, &mut errors);
            } else {
                TABLES_CLEANED.inc();
                debug!("Deleted from {}", table);
            }
            bench::stats().record("db.delete_table", table_start.elapsed());
        }

        if errors.is_empty() {
            Ok(())
        } else {
            Err(anyhow::anyhow!(
                "Failed to cleanup tables: {}",
                errors.join(", ")
            ))
        }
    }

    fn cached_delete_batch(
        tables: &[String],
        pk_cache: &PkCache,
        max_query_bytes: usize,
        connection_token: u64,
    ) -> Option<(usize, String)> {
        if tables.len() < 2 {
            return None;
        }
        let mut query = String::new();
        let mut count = 0;
        for table in tables {
            let Some(plan) = pk_cache
                .get(table)
                .and_then(|b| b.mysql_cleanup_batches.as_ref())
            else {
                break;
            };
            if plan.table != *table
                || plan.installed_on.load(Ordering::Relaxed) != connection_token
                || query.len() + plan.delete.len() + 1 > max_query_bytes
            {
                break;
            }
            query.push_str(&plan.delete);
            query.push(';');
            count += 1;
        }
        (count >= 2).then_some((count, query))
    }

    async fn cleanup_cached_tables(
        conn: &mut Conn,
        tables: &[String],
        pk_cache: &PkCache,
        dialect: &MySqlDialect,
        mysql_version: MySqlVersion,
        max_query_bytes: usize,
        connection_token: u64,
    ) -> anyhow::Result<()> {
        let mut errors: Vec<String> = Vec::new();
        let mut remaining = tables;
        // Reused baselines need just a DELETE. Batch consecutive warm tables
        // without replaying statements that succeeded before a server error.
        while let Some((count, query)) =
            Self::cached_delete_batch(remaining, pk_cache, max_query_bytes, connection_token)
        {
            let start = Instant::now();
            let result = Self::delete_batch(conn, &remaining[..count], query, false).await?;
            bench::stats().record("db.mysql_cached_cleanup_request", start.elapsed());
            if let Some((failed, error)) = result {
                Self::record_ordinary_delete_error(&remaining[failed], error.into(), &mut errors);
                remaining = &remaining[failed + 1..];
            } else {
                remaining = &remaining[count..];
            }
        }
        for table in remaining {
            let baseline = match pk_cache.get(table) {
                Some(b) => b,
                None => {
                    warn!("No PK cache for table {}, skipping", table);
                    continue;
                }
            };

            if baseline.pk_columns.is_empty() {
                warn!(
                    "Table {} has no primary key, skipping PK-based cleanup",
                    table
                );
                continue;
            }

            // If baseline is empty, do a full DELETE
            if baseline.is_empty() {
                let delete_query = dialect.delete_from_table(table);
                if let Err(e) = conn.query_drop(&delete_query).await {
                    let err_str = e.to_string();
                    if err_str.contains("doesn't exist") || err_str.contains("does not exist") {
                        debug!(
                            "Skipping cleanup for {}: table no longer exists (possibly dropped during test)",
                            table
                        );
                        continue;
                    }
                    errors.push(format!("{}: {}", table, e));
                } else {
                    debug!("Deleted all from {} (empty baseline)", table);
                }
                continue;
            }

            // Use temporary table + NOT EXISTS for deletion
            if let Err(e) = Self::delete_with_temp_table(
                conn,
                table,
                baseline,
                dialect,
                mysql_version,
                max_query_bytes,
                connection_token,
            )
            .await
            {
                let err_str = e.to_string();
                if err_str.contains("doesn't exist") || err_str.contains("does not exist") {
                    debug!(
                        "Skipping cleanup for {}: table no longer exists (possibly dropped during test)",
                        table
                    );
                    continue;
                }
                errors.push(format!("{}: {}", table, e));
            }
        }

        if errors.is_empty() {
            Ok(())
        } else {
            Err(anyhow::anyhow!(
                "Failed to cleanup tables with PK cache: {}",
                errors.join(", ")
            ))
        }
    }

    /// Delete rows using a temporary table + NOT EXISTS
    async fn delete_with_temp_table(
        conn: &mut Conn,
        table: &str,
        baseline: &TableBaseline,
        dialect: &MySqlDialect,
        mysql_version: MySqlVersion,
        max_query_bytes: usize,
        connection_token: u64,
    ) -> anyhow::Result<()> {
        let cached = baseline.mysql_cleanup_batches.as_ref().filter(|cached| {
            cached.table == table
                && cached.modern_delete == mysql_version.is_8_or_later()
                && cached.max_query_bytes == max_query_bytes
        });
        let transient;
        let plan = if let Some(cached) = cached {
            cached
        } else {
            transient = Self::cached_cleanup_queries(
                table,
                baseline,
                dialect,
                mysql_version,
                max_query_bytes,
            )?;
            &transient
        };

        Self::execute_cleanup_plan(conn, plan, connection_token).await?;

        if cached.is_some() {
            plan.installed_on.store(connection_token, Ordering::Relaxed);
        } else {
            conn.query_drop(&plan.drop_sql).await?;
        }

        debug!(
            "Cleaned {table} (baseline: {} PKs)",
            baseline.baseline_pks.len()
        );
        Ok(())
    }

    async fn execute_cleanup_plan(
        conn: &mut Conn,
        plan: &MySqlCleanupBatches,
        connection_token: u64,
    ) -> anyhow::Result<()> {
        let installed = plan.installed_on.load(Ordering::Relaxed) == connection_token;
        let queries = if installed {
            std::slice::from_ref(&plan.delete)
        } else {
            &plan.queries
        };

        for query in queries {
            let start = Instant::now();
            let result = conn.query_drop(query).await;
            bench::stats().record("db.mysql_cached_cleanup_request", start.elapsed());

            if let Err(error) = result {
                plan.installed_on.store(0, Ordering::Relaxed);
                conn.query_drop(&plan.drop_sql).await?;
                return Err(error.into());
            }
        }

        Ok(())
    }

    fn cached_cleanup_queries(
        table: &str,
        baseline: &TableBaseline,
        dialect: &MySqlDialect,
        mysql_version: MySqlVersion,
        max_query_bytes: usize,
    ) -> anyhow::Result<MySqlCleanupBatches> {
        // Each setup gets its own namespace, even when sessions share a pool.
        let name = format!("_rewindly_baseline_{}", uuid::Uuid::new_v4().simple());
        let drop_sql = format!("DROP TEMPORARY TABLE IF EXISTS {name}");
        let insert_prefix = format!("INSERT INTO {name} VALUES ");
        let mut queries = Vec::new();
        Self::append_cleanup_query(&mut queries, drop_sql.clone(), max_query_bytes)?;
        // Build column definitions for temporary table
        let temp_col_defs: Vec<String> = baseline
            .pk_columns
            .iter()
            .enumerate()
            .map(|(i, col)| {
                let col_type = Self::get_mysql_temp_col_type(
                    col.column_type.as_deref().unwrap_or(""),
                    &col.data_type,
                );
                format!("pk{} {}", i, col_type)
            })
            .collect();

        // Build PRIMARY KEY clause
        let pk_cols: Vec<String> = (0..baseline.pk_columns.len())
            .map(|i| format!("pk{}", i))
            .collect();

        // Create temporary table
        let create_temp = format!(
            "CREATE TEMPORARY TABLE {name} ({}, PRIMARY KEY ({}))",
            temp_col_defs.join(", "),
            pk_cols.join(", ")
        );
        Self::append_cleanup_query(&mut queries, create_temp, max_query_bytes)?;

        // Insert baseline PKs in batches
        let mut insert = insert_prefix.clone();
        let mut row_count = 0;
        for pk in &baseline.baseline_pks {
            let values = match pk {
                PkValue::Single(value) => Self::sql_value_to_mysql_literal(value),
                PkValue::Composite(values) => values
                    .iter()
                    .map(Self::sql_value_to_mysql_literal)
                    .collect::<Vec<_>>()
                    .join(","),
            };
            let row_bytes = values.len() + 2;
            anyhow::ensure!(
                insert_prefix.len() + row_bytes <= max_query_bytes,
                "MySQL baseline PK for {table} exceeds max_allowed_packet"
            );
            if row_count == BATCH_SIZE
                || (row_count > 0 && insert.len() + 1 + row_bytes > max_query_bytes)
            {
                Self::append_cleanup_query(&mut queries, insert, max_query_bytes)?;
                insert = insert_prefix.clone();
                row_count = 0;
            }
            if row_count > 0 {
                insert.push(',');
            }
            insert.push('(');
            insert.push_str(&values);
            insert.push(')');
            row_count += 1;
        }
        if row_count > 0 {
            Self::append_cleanup_query(&mut queries, insert, max_query_bytes)?;
        }

        // Build WHERE conditions for NOT EXISTS
        let where_conditions: Vec<String> = baseline
            .pk_columns
            .iter()
            .enumerate()
            .map(|(i, col)| {
                let quoted = dialect.quote_single_identifier(&col.name);
                format!("b.pk{} = t.{}", i, quoted)
            })
            .collect();

        // Delete using NOT EXISTS (version-specific syntax)
        let delete_query = if mysql_version.is_8_or_later() {
            // MySQL 8.0+: Standard syntax
            format!(
                "DELETE FROM {} t WHERE NOT EXISTS (
                    SELECT 1 FROM {name} b WHERE {}
                )",
                table,
                where_conditions.join(" AND ")
            )
        } else {
            // MySQL 5.7: Requires explicit alias syntax
            format!(
                "DELETE t FROM {} AS t WHERE NOT EXISTS (
                    SELECT 1 FROM {name} b WHERE {}
                )",
                table,
                where_conditions.join(" AND ")
            )
        };

        Self::append_cleanup_query(&mut queries, delete_query.clone(), max_query_bytes)?;
        Ok(MySqlCleanupBatches {
            table: table.to_owned(),
            modern_delete: mysql_version.is_8_or_later(),
            max_query_bytes,
            queries: queries.into(),
            delete: delete_query,
            drop_sql,
            installed_on: Default::default(),
        })
    }

    fn append_cleanup_query(
        queries: &mut Vec<String>,
        sql: String,
        max_query_bytes: usize,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            sql.len() <= max_query_bytes,
            "MySQL baseline cleanup statement exceeds max_allowed_packet"
        );
        if let Some(last) = queries.last_mut() {
            if last.len() + 1 + sql.len() <= max_query_bytes {
                last.push(';');
                last.push_str(&sql);
                return Ok(());
            }
        }
        queries.push(sql);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cached_cleanup_batches_respect_the_packet_limit() {
        let column = PkColumnInfo {
            name: "id".into(),
            data_type: "bigint".into(),
            column_type: Some("bigint".into()),
        };
        let queries = |rows, max_query_bytes| {
            let baseline = TableBaseline::new(
                vec![column.clone()],
                (1..=rows)
                    .map(|id| PkValue::Single(SqlValue::Integer(id)))
                    .collect(),
            );
            MySqlExecutor::cached_cleanup_queries(
                "`items`",
                &baseline,
                &MySqlDialect,
                MySqlVersion { major: 8 },
                max_query_bytes,
            )
            .unwrap()
            .queries
        };

        let small = queries(64, MAX_BATCH_BYTES);
        assert_eq!(small.len(), 1);
        assert!(small[0].starts_with(DROP_BASELINE));
        assert!(small[0].contains(";INSERT INTO _rewindly_baseline"));
        assert!(small[0].contains(";DELETE FROM `items`"));
        assert_eq!(small[0].matches(DROP_BASELINE).count(), 1);

        let large_with_room = queries(16_384, 256 * 1024);
        assert_eq!(large_with_room.len(), 1);
        assert_eq!(large_with_room[0].matches(INSERT_BASELINE).count(), 17);

        let large_with_small_packets = queries(1024, MAX_BATCH_BYTES);
        assert!(large_with_small_packets.len() > 1);
        assert!(large_with_small_packets
            .iter()
            .all(|query| query.len() <= MAX_BATCH_BYTES));
        assert_eq!(
            large_with_small_packets
                .iter()
                .map(|query| query.matches("),(").count() + query.matches(INSERT_BASELINE).count())
                .sum::<usize>(),
            1024
        );
        assert!(large_with_small_packets
            .last()
            .unwrap()
            .contains("DELETE FROM `items`"));
    }

    fn single_connection_url() -> String {
        let host = std::env::var("REWINDLY_TEST_MYSQL_HOST").unwrap_or_else(|_| "127.0.0.1".into());
        let port = std::env::var("REWINDLY_TEST_MYSQL_PORT").unwrap_or_else(|_| "3306".into());
        let user = std::env::var("REWINDLY_TEST_MYSQL_USER").unwrap_or_else(|_| "rewindly".into());
        let password =
            std::env::var("REWINDLY_TEST_MYSQL_PASSWORD").unwrap_or_else(|_| "rewindly".into());
        format!(
            "mysql://{user}:{password}@{host}:{port}/rewindly_test?pool_min=1&pool_max=1&reset_connection=false"
        )
    }

    #[tokio::test]
    async fn failed_cleanup_restores_foreign_key_checks_on_reused_connection() -> anyhow::Result<()>
    {
        if std::env::var_os("REWINDLY_TEST_MYSQL").is_none() {
            return Ok(());
        }
        let url = single_connection_url();
        let executor = MySqlExecutor::default();
        let mut conn = executor.connection(&url).await?;
        let id = conn.id();
        conn.query_drop("CREATE OR REPLACE VIEW fk_error_view AS SELECT 1 AS id")
            .await?;
        drop(conn);

        let error = executor
            .cleanup_tables(&url, &["fk_error_view".into()], None)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("fk_error_view"), "{error}");
        let mut reused = executor.connection(&url).await?;
        assert_eq!(reused.id(), id);
        let enabled: Option<u8> = reused
            .query_first("SELECT @@session.foreign_key_checks")
            .await?;
        assert_eq!(enabled, Some(1));
        reused.query_drop("DROP VIEW fk_error_view").await?;
        Ok(())
    }

    #[tokio::test]
    async fn cached_cleanup_reinstalls_baseline_after_disconnect() -> anyhow::Result<()> {
        if std::env::var_os("REWINDLY_TEST_MYSQL").is_none() {
            return Ok(());
        }
        let url = single_connection_url();
        let executor = MySqlExecutor::default();
        let mut direct = Conn::new(Opts::from_url(&url)?).await?;
        direct
            .query_drop(
                "DROP TABLE IF EXISTS reconnect_items;
                 CREATE TABLE reconnect_items (id INT PRIMARY KEY);
                 INSERT INTO reconnect_items VALUES (1)",
            )
            .await?;
        let tables = ["reconnect_items".to_owned()];
        let baseline = executor.cache_tables_baseline(&url, &tables, None).await?;
        let mut pooled = executor.connection(&url).await?;
        let original_id = pooled.id();
        pooled
            .query_drop("INSERT INTO reconnect_items VALUES (2)")
            .await?;
        drop(pooled);
        executor
            .cleanup_with_pk_cache(&url, &tables, &baseline, None)
            .await?;
        let ids: Vec<u32> = direct.query("SELECT id FROM reconnect_items").await?;
        assert_eq!(ids, [1]);

        direct
            .query_drop(format!("KILL CONNECTION {original_id}"))
            .await?;
        direct
            .query_drop("INSERT INTO reconnect_items VALUES (3)")
            .await?;
        executor
            .cleanup_with_pk_cache(&url, &tables, &baseline, None)
            .await?;
        assert_ne!(executor.connection(&url).await?.id(), original_id);
        let ids: Vec<u32> = direct.query("SELECT id FROM reconnect_items").await?;
        assert_eq!(ids, [1]);
        direct.query_drop("DROP TABLE reconnect_items").await?;
        Ok(())
    }

    #[tokio::test]
    async fn reuses_and_resets_physical_connection_until_release() -> anyhow::Result<()> {
        if std::env::var_os("REWINDLY_TEST_MYSQL").is_none() {
            return Ok(());
        }
        let url = single_connection_url();
        let executor = MySqlExecutor::default();
        let mut first = executor.connection(&url).await?;
        let original_id = first.id();
        first.query_drop("SET @rewindly_pool_test = 42").await?;
        drop(first);

        let mut reused =
            tokio::time::timeout(std::time::Duration::from_secs(5), executor.connection(&url))
                .await??;
        assert_eq!(reused.id(), original_id);
        let variable: Option<u8> = reused
            .query_first("SELECT COALESCE(@rewindly_pool_test, 0)")
            .await?;
        assert_eq!(variable, Some(0));
        let pool = executor.pools.get(&url).unwrap().metrics();
        let reset_count = || {
            pool.resetting_connection
                .load(std::sync::atomic::Ordering::Relaxed)
        };
        let resets_after_dirty_checkout = reset_count();
        reused
            .query_drop("CREATE TABLE rewindly_reset_test (id INT PRIMARY KEY)")
            .await?;
        reused.reset_connection(false);
        drop(reused);

        executor.list_tables(&url, None).await?;
        executor
            .cleanup_tables(&url, &["rewindly_reset_test".into()], None)
            .await?;
        let mut clean = executor.connection(&url).await?;
        assert_eq!(clean.id(), original_id);
        assert_eq!(reset_count(), resets_after_dirty_checkout);
        clean
            .query_drop("INSERT INTO rewindly_reset_test VALUES (1)")
            .await?;
        clean.reset_connection(false);
        drop(clean);

        let tables = ["rewindly_reset_test".to_string()];
        let baseline = executor.cache_tables_baseline(&url, &tables, None).await?;
        let plan = baseline[&tables[0]].mysql_cleanup_batches.as_ref().unwrap();
        let mut tokens = Vec::new();
        for reset in [false, false, true] {
            let mut conn = executor.connection(&url).await?;
            conn.query_drop("INSERT INTO rewindly_reset_test VALUES (2)")
                .await?;
            conn.reset_connection(reset);
            drop(conn);
            executor
                .cleanup_with_pk_cache(&url, &tables, &baseline, None)
                .await?;
            tokens.push(plan.installed_on.load(Ordering::Relaxed));
        }
        assert_eq!(tokens[0], tokens[1]);
        assert_ne!(tokens[1], tokens[2]);
        let mut clean = executor.connection(&url).await?;
        let ids: Vec<u32> = clean.query("SELECT id FROM rewindly_reset_test").await?;
        assert_eq!(ids, [1]);
        clean.query_drop("DROP TABLE rewindly_reset_test").await?;
        drop(clean);

        executor.release_connection(&url, None).await;
        assert_ne!(executor.connection(&url).await?.id(), original_id);
        Ok(())
    }

    #[test]
    fn mysql_version_parsing_and_capabilities() {
        assert_eq!(MySqlVersion::parse("5.7.44"), MySqlVersion { major: 5 });
        assert!(!MySqlVersion::parse("5.7.44").is_8_or_later());
        assert!(MySqlVersion::parse("8.0.35-0ubuntu").is_8_or_later());
        assert!(MySqlVersion::parse("invalid").is_8_or_later());
        assert!(MySqlVersion::parse("").is_8_or_later());
    }

    #[test]
    fn parse_qualified_and_unqualified_table_names() {
        assert_eq!(
            MySqlExecutor::parse_table_name("`app`.`users`"),
            (Some("app"), "users")
        );
        assert_eq!(MySqlExecutor::parse_table_name("`users`"), (None, "users"));
        assert_eq!(MySqlExecutor::parse_table_name("users"), (None, "users"));
    }

    #[test]
    fn maps_integer_column_types_for_temporary_tables() {
        let cases = [
            ("bigint", "bigint", "BIGINT"),
            ("bigint unsigned", "bigint", "BIGINT UNSIGNED"),
            ("int", "int", "INT"),
            ("int unsigned", "int", "INT UNSIGNED"),
            ("smallint", "smallint", "INT"),
            ("smallint unsigned", "smallint", "INT UNSIGNED"),
            ("mediumint", "mediumint", "INT"),
            ("mediumint unsigned", "mediumint", "INT UNSIGNED"),
        ];

        for (column_type, data_type, expected) in cases {
            assert_eq!(
                MySqlExecutor::get_mysql_temp_col_type(column_type, data_type),
                expected
            );
        }
    }

    #[test]
    fn maps_string_column_types_and_fallbacks_for_temporary_tables() {
        let cases = [
            ("char(36)", "char", "CHAR(36)"),
            ("varchar(36)", "varchar", "CHAR(36)"),
            ("varchar(36)", "text", "VARCHAR(36)"),
            ("varchar(64)", "varchar", "VARCHAR(64)"),
            ("varchar(1024)", "varchar", "VARCHAR(255)"),
            ("varchar(invalid)", "varchar", "VARCHAR(255)"),
            ("varchar(12", "varchar", "VARCHAR(255)"),
            ("char(12)", "char", "CHAR(12)"),
            ("char(1024)", "char", "CHAR(255)"),
            ("char(invalid)", "char", "CHAR(255)"),
            ("char(12", "char", "CHAR(255)"),
            ("json", "json", "TEXT"),
        ];

        for (column_type, data_type, expected) in cases {
            assert_eq!(
                MySqlExecutor::get_mysql_temp_col_type(column_type, data_type),
                expected
            );
        }
    }

    #[test]
    fn converts_sql_values_to_escaped_mysql_literals() {
        assert_eq!(
            MySqlExecutor::sql_value_to_mysql_literal(&SqlValue::Integer(-42)),
            "-42"
        );
        assert_eq!(
            MySqlExecutor::sql_value_to_mysql_literal(&SqlValue::UnsignedInteger(42)),
            "42"
        );
        assert_eq!(
            MySqlExecutor::sql_value_to_mysql_literal(&SqlValue::Text("path\\to'file".to_string())),
            "'path\\\\to\\'file'"
        );
        assert_eq!(
            MySqlExecutor::sql_value_to_mysql_literal(&SqlValue::Uuid(
                "123e4567-e89b-12d3-a456-426614174000".to_string()
            )),
            "'123e4567-e89b-12d3-a456-426614174000'"
        );
    }
}
