use std::borrow::Cow;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;
use std::time::Instant;

use async_trait::async_trait;
use tokio::sync::{Mutex, OnceCell};
use tokio_postgres::{Client, NoTls, Statement};
use tracing::{debug, info, warn};

use crate::bench::{self, TABLES_CLEANED};
use crate::engine::{QueryExecutor, SqlDialect};
use crate::pk_cache::{PkCache, PkColumnInfo, PkValue, SqlValue, TableBaseline};

use super::dialect::PostgresDialect;

#[derive(Default)]
pub struct PostgresExecutor {
    clients: Mutex<HashMap<String, Arc<PostgresConnection>>>,
}

// Statements belong to a physical connection and must be discarded with it.
struct PostgresConnection {
    client: Client,
    fk_order_statement: OnceCell<Statement>,
    baseline_statements: Mutex<HashMap<String, (Arc<str>, Statement)>>,
}

impl std::ops::Deref for PostgresConnection {
    type Target = Client;

    fn deref(&self) -> &Self::Target {
        &self.client
    }
}

const FK_ORDER_SQL: &str = "WITH targets AS (
                SELECT to_regclass(name) AS oid, (position - 1)::int AS index
                FROM unnest($1::text[]) WITH ORDINALITY AS names(name, position)
             )
             SELECT child.index, parent.index
             FROM targets child
             JOIN pg_catalog.pg_constraint fk ON fk.conrelid = child.oid AND fk.contype = 'f'
             JOIN targets parent ON parent.oid = fk.confrelid";

fn connection_failed(error: &tokio_postgres::Error) -> bool {
    use tokio_postgres::error::SqlState;
    error.is_closed()
        || std::error::Error::source(error).is_some_and(|cause| cause.is::<std::io::Error>())
        || error.code().is_some_and(|code| {
            code.code().starts_with("08")
                || matches!(*code, SqlState::ADMIN_SHUTDOWN | SqlState::CRASH_SHUTDOWN)
        })
}

/// Check if a tokio_postgres error indicates a missing table
fn is_table_not_found(e: &tokio_postgres::Error) -> bool {
    // Check the database error for "does not exist" message
    if let Some(db_err) = e.as_db_error() {
        // PostgreSQL error code 42P01 is "undefined_table"
        if db_err.code() == &tokio_postgres::error::SqlState::UNDEFINED_TABLE {
            return true;
        }
        // Also check the message as fallback
        if db_err.message().contains("does not exist") {
            return true;
        }
    }
    // Fallback: check the string representation
    e.to_string().contains("does not exist")
}

fn is_foreign_key_violation(e: &tokio_postgres::Error) -> bool {
    e.as_db_error().is_some_and(|error| {
        error.code() == &tokio_postgres::error::SqlState::FOREIGN_KEY_VIOLATION
    })
}

// Keep the filtered targets for the separate cleanup fallback, even if the
// second batch fails. A new connection starts with the original table lists.
struct CleanupTargets<'a> {
    ordinary: Cow<'a, [String]>,
    cached: Cow<'a, [String]>,
}

impl CleanupTargets<'_> {
    async fn execute(
        &mut self,
        client: &PostgresConnection,
        cache: &PkCache,
    ) -> anyhow::Result<()> {
        match self.execute_batch(client, cache).await {
            Err(error) if is_table_not_found(&error) => {
                let ordinary =
                    PostgresExecutor::retain_existing_tables(client, &self.ordinary).await?;
                let cached = PostgresExecutor::retain_existing_tables(client, &self.cached).await?;
                self.ordinary = Cow::Owned(ordinary);
                self.cached = Cow::Owned(cached);

                self.execute_batch(client, cache).await?;
                Ok(())
            }
            result => result.map_err(Into::into),
        }
    }

    async fn execute_batch(
        &self,
        client: &PostgresConnection,
        cache: &PkCache,
    ) -> Result<(), tokio_postgres::Error> {
        PostgresExecutor::execute_combined_batch(
            client,
            &self.ordinary,
            &self.cached,
            cache,
            &PostgresDialect,
        )
        .await
    }
}

impl PostgresExecutor {
    fn cleanup_batch_sql(tables: &[String], dialect: &PostgresDialect) -> String {
        tables
            .iter()
            .flat_map(|table| {
                [
                    dialect.disable_triggers_for_table(table),
                    Some(dialect.delete_from_table(table)),
                    dialect.enable_triggers_for_table(table),
                ]
                .into_iter()
                .flatten()
            })
            .collect::<Vec<_>>()
            .join(";\n")
    }

    fn pk_cleanup_statements<'a>(
        tables: &[String],
        pk_cache: &'a PkCache,
        dialect: &PostgresDialect,
    ) -> Vec<Cow<'a, str>> {
        let mut statements = Vec::new();
        for table in tables {
            let Some(baseline) = pk_cache.get(table) else {
                continue;
            };
            if baseline.pk_columns.is_empty() {
                continue;
            }

            if let Some(query) = dialect.disable_triggers_for_table(table) {
                statements.push(Cow::Owned(query));
            }
            statements.push(Self::baseline_delete_statement(table, baseline, dialect));
            if let Some(query) = dialect.enable_triggers_for_table(table) {
                statements.push(Cow::Owned(query));
            }
        }
        statements
    }

    fn combined_cleanup_sql(
        tables: &[String],
        pk_tables: &[String],
        pk_cache: &PkCache,
        dialect: &PostgresDialect,
    ) -> String {
        let mut statements = Vec::new();
        let ordinary_sql = Self::cleanup_batch_sql(tables, dialect);
        if !ordinary_sql.is_empty() {
            statements.push(Cow::Owned(ordinary_sql));
        }
        statements.extend(Self::pk_cleanup_statements(pk_tables, pk_cache, dialect));
        statements.join(";\n")
    }

    fn combined_cleanup_sql_without_triggers(
        tables: &[String],
        pk_tables: &[String],
        pk_cache: &PkCache,
        dialect: &PostgresDialect,
        table_order: &[String],
    ) -> String {
        let mut statements = tables
            .iter()
            .map(|table| (table, Cow::Owned(dialect.delete_from_table(table))))
            .collect::<Vec<_>>();
        statements.extend(pk_tables.iter().filter_map(|table| {
            let baseline = pk_cache.get(table)?;
            if baseline.pk_columns.is_empty() {
                return None;
            }

            let sql = Self::baseline_delete_statement(table, baseline, dialect);
            Some((table, sql))
        }));
        let positions: HashMap<_, _> = table_order
            .iter()
            .enumerate()
            .map(|(index, table)| (table, index))
            .collect();
        statements.sort_unstable_by_key(|(table, _)| positions.get(table).copied());
        statements
            .into_iter()
            .map(|(_, statement)| statement)
            .collect::<Vec<_>>()
            .join(";\n")
    }

    /// Keep unrelated tables deterministic and leave cycles to the existing
    /// constraint-enforced attempt and scoped-trigger fallback.
    fn dependency_order(tables: &[String], edges: &[(usize, usize)]) -> Vec<String> {
        let mut parents = vec![BTreeSet::new(); tables.len()];
        let mut incoming = vec![0; tables.len()];
        for &(child, parent) in edges {
            if child != parent && parents[child].insert(parent) {
                incoming[parent] += 1;
            }
        }
        let mut ready: BTreeSet<_> = incoming
            .iter()
            .enumerate()
            .filter_map(|(index, count)| (*count == 0).then_some(index))
            .collect();
        let mut indices = Vec::with_capacity(tables.len());
        let mut visited = vec![false; tables.len()];
        while let Some(index) = ready.pop_first() {
            visited[index] = true;
            indices.push(index);
            for &parent in &parents[index] {
                incoming[parent] -= 1;
                if incoming[parent] == 0 {
                    ready.insert(parent);
                }
            }
        }
        indices.extend((0..tables.len()).filter(|index| !visited[*index]));
        indices
            .into_iter()
            .map(|index| tables[index].clone())
            .collect()
    }

    async fn cleanup_table_order(
        client: &PostgresConnection,
        tables: &[String],
        pk_tables: &[String],
    ) -> Result<Vec<String>, tokio_postgres::Error> {
        let mut names: Vec<_> = tables.iter().chain(pk_tables).cloned().collect();
        names.sort_unstable();
        names.dedup();
        if names.len() < 2 {
            return Ok(names);
        }
        // Resolve the quoted identifiers on the cleanup connection itself so
        // search_path, schema aliases and DDL between tests remain authoritative.
        // No persistent schema cache or trigger changes are needed for ordering.
        // Cache only the prepared query, never its result. Each execution sees
        // current catalog rows, including FK changes between tests.
        let statement = client
            .fk_order_statement
            .get_or_try_init(|| client.prepare(FK_ORDER_SQL))
            .await?;
        let rows = client.query(statement, &[&names]).await?;
        let edges: Vec<_> = rows
            .iter()
            .map(|row| (row.get::<_, i32>(0) as usize, row.get::<_, i32>(1) as usize))
            .collect();
        Ok(Self::dependency_order(&names, &edges))
    }

    /// Connect to PostgreSQL and optionally set search_path
    fn connection_key(connection_url: &str, search_path: Option<&str>) -> String {
        format!("{}\0{}", connection_url, search_path.unwrap_or_default())
    }

    async fn replace_connection(
        &self,
        connection_url: &str,
        search_path: Option<&str>,
        failed: &Arc<PostgresConnection>,
    ) -> anyhow::Result<Arc<PostgresConnection>> {
        let key = Self::connection_key(connection_url, search_path);
        self.clients
            .lock()
            .await
            .retain(|cached_key, cached| cached_key != &key || !Arc::ptr_eq(cached, failed));

        self.connect_and_setup(connection_url, search_path).await
    }

    async fn connect_and_setup(
        &self,
        connection_url: &str,
        search_path: Option<&str>,
    ) -> anyhow::Result<Arc<PostgresConnection>> {
        let key = Self::connection_key(connection_url, search_path);
        {
            let mut clients = self.clients.lock().await;
            if let Some(client) = clients.get(&key) {
                if !client.is_closed() {
                    return Ok(Arc::clone(client));
                }
            }
            clients.remove(&key);
        }

        let start = Instant::now();
        let (client, connection) = tokio_postgres::connect(connection_url, NoTls).await?;

        // Spawn the connection handler
        tokio::spawn(async move {
            if let Err(e) = connection.await {
                tracing::error!("PostgreSQL connection error: {}", e);
            }
        });

        // Set search_path if provided
        if let Some(path) = search_path {
            client
                .execute("SELECT set_config('search_path', $1, false)", &[&path])
                .await?;
            info!("Set search_path to: {}", path);
        }

        bench::stats().record("db.connect", start.elapsed());
        let client = Arc::new(PostgresConnection {
            client,
            fk_order_statement: OnceCell::new(),
            baseline_statements: Mutex::new(HashMap::new()),
        });
        let mut clients = self.clients.lock().await;
        if let Some(existing) = clients.get(&key) {
            if !existing.is_closed() {
                return Ok(Arc::clone(existing));
            }
        }
        clients.insert(key, Arc::clone(&client));
        Ok(client)
    }

    /// Parse a normalized table name like `"schema"."table"` or `"table"` into (schema, table)
    fn parse_table_name(table: &str) -> (Option<&str>, &str) {
        // Split by "."" (end of quoted part + dot + start of next)
        let parts: Vec<&str> = table.split("\".\"").collect();
        if parts.len() == 2 {
            // "schema"."table" -> schema, table (remove leading " from first, trailing " from last)
            let schema = parts[0].trim_start_matches('"');
            let table_name = parts[1].trim_end_matches('"');
            (Some(schema), table_name)
        } else {
            // "table" -> None, table
            let table_name = table.trim_matches('"');
            (None, table_name)
        }
    }

    /// Return whether an undefined table was actually dropped.
    ///
    /// An unqualified table can also be undefined because the cleanup
    /// connection has the wrong search_path. In that case the table still
    /// exists in another schema and silently skipping it would leave test data
    /// behind while reporting a successful cleanup.
    async fn is_dropped_table(client: &Client, table: &str) -> Result<bool, tokio_postgres::Error> {
        let (schema, table_name) = Self::parse_table_name(table);

        // A schema-qualified name is independent of search_path. If PostgreSQL
        // reports it as undefined, the referenced table no longer exists.
        if schema.is_some() {
            return Ok(true);
        }

        let row = client
            .query_one(
                "SELECT EXISTS (
                    SELECT 1
                    FROM information_schema.tables
                    WHERE table_type = 'BASE TABLE'
                      AND table_name = $1
                )",
                &[&table_name],
            )
            .await?;
        let exists_in_another_schema: bool = row.get(0);

        Ok(!exists_in_another_schema)
    }

    async fn table_is_visible(client: &Client, table: &str) -> Result<bool, tokio_postgres::Error> {
        let row = client
            .query_one("SELECT to_regclass($1) IS NOT NULL", &[&table])
            .await?;
        Ok(row.get(0))
    }

    /// Remove tables that were deliberately dropped during the test while
    /// failing closed when an identically named table exists outside the
    /// configured search_path.
    async fn retain_existing_tables(
        client: &Client,
        tables: &[String],
    ) -> anyhow::Result<Vec<String>> {
        let mut existing = Vec::with_capacity(tables.len());
        for table in tables {
            if Self::table_is_visible(client, table).await? {
                existing.push(table.clone());
            } else if Self::is_dropped_table(client, table).await? {
                debug!("Skipping cleanup for dropped test table {}", table);
            } else {
                return Err(anyhow::anyhow!(
                    "{}: table exists outside the cleanup search_path; configure the session search_path",
                    table
                ));
            }
        }
        Ok(existing)
    }

    // Keep one plan per table and physical connection. A new setup produces a
    // different Arc even when the same URL is used by several sessions.
    async fn execute_baseline(
        client: &PostgresConnection,
        table: &str,
        sql: &Arc<str>,
    ) -> Result<(), tokio_postgres::Error> {
        let cached = client
            .baseline_statements
            .lock()
            .await
            .get(table)
            .filter(|(source, _)| Arc::ptr_eq(source, sql))
            .map(|(_, statement)| statement.clone());
        let statement = match cached {
            Some(statement) => statement,
            None => {
                let statement = client.prepare(sql).await?;
                client
                    .baseline_statements
                    .lock()
                    .await
                    .insert(table.to_owned(), (Arc::clone(sql), statement.clone()));
                statement
            }
        };
        client.execute(&statement, &[]).await.map(|_| ())
    }

    async fn execute_combined_batch(
        client: &PostgresConnection,
        tables: &[String],
        pk_tables: &[String],
        pk_cache: &PkCache,
        dialect: &PostgresDialect,
    ) -> Result<(), tokio_postgres::Error> {
        if tables.is_empty() && pk_tables.is_empty() {
            return Ok(());
        }

        let result = match (tables, pk_tables) {
            ([table], []) => {
                client
                    .batch_execute(&dialect.delete_from_table(table))
                    .await
            }
            ([], [table]) => {
                let Some(baseline) = pk_cache.get(table).filter(|b| !b.pk_columns.is_empty())
                else {
                    return Ok(());
                };
                if let Some((_, sql)) = baseline.postgres_delete.as_ref().filter(|(name, sql)| {
                    name == table && !baseline.is_empty() && sql.len() >= 4096
                }) {
                    Self::execute_baseline(client, table, sql).await
                } else {
                    let sql = Self::baseline_delete_statement(table, baseline, dialect);
                    client.batch_execute(&sql).await
                }
            }
            _ => {
                let order = Self::cleanup_table_order(client, tables, pk_tables).await?;
                let sql = Self::combined_cleanup_sql_without_triggers(
                    tables, pk_tables, pk_cache, dialect, &order,
                );
                client.batch_execute(&sql).await
            }
        };
        match result {
            Ok(()) => Ok(()),
            Err(error) if is_foreign_key_violation(&error) => {
                // This is the expected correctness fallback for schemas whose
                // FK ordering cannot be inferred safely. It is not a warning.
                debug!(
                    "Cleanup without disabled triggers violated a foreign key; retrying with scoped trigger disabling: {}",
                    error
                );
                let batch_sql = Self::combined_cleanup_sql(tables, pk_tables, pk_cache, dialect);
                client.batch_execute(&batch_sql).await
            }
            Err(error) => Err(error),
        }
    }

    /// Get PostgreSQL type cast for a data type
    fn get_pg_type_cast(data_type: &str) -> &'static str {
        match data_type.to_lowercase().as_str() {
            "bigint" | "int8" => "bigint[]",
            "integer" | "int" | "int4" => "integer[]",
            "smallint" | "int2" => "smallint[]",
            "uuid" => "uuid[]",
            "text" | "character varying" | "varchar" => "text[]",
            _ => "text[]", // fallback
        }
    }

    async fn baseline_table_columns(
        client: &Client,
        tables: &[String],
    ) -> anyhow::Result<Vec<(String, Vec<PkColumnInfo>)>> {
        let columns = Self::get_tables_pk_columns(client, tables).await?;
        let mut table_columns = Vec::with_capacity(tables.len());
        for (table, columns) in tables.iter().zip(columns) {
            if columns.is_empty() {
                warn!("Table {} has no primary key", table);
                continue;
            }
            info!(
                "Table {} has {} PK column(s): {:?}",
                table,
                columns.len(),
                columns
                    .iter()
                    .map(|column| &column.name)
                    .collect::<Vec<_>>()
            );
            table_columns.push((table.clone(), columns));
        }
        Ok(table_columns)
    }

    fn decode_baseline_row<'a>(
        row: &tokio_postgres::Row,
        table_columns: &'a [(String, Vec<PkColumnInfo>)],
    ) -> anyhow::Result<(&'a str, PkValue)> {
        let table_index: i32 = row.get(0);
        let values: Vec<String> = serde_json::from_str(row.get::<_, &str>(1))?;
        let (table, columns) = table_columns
            .get(table_index as usize)
            .ok_or_else(|| anyhow::anyhow!("Invalid baseline table index {table_index}"))?;
        if values.len() != columns.len() {
            return Err(anyhow::anyhow!(
                "Expected {} primary key values for {}, got {}",
                columns.len(),
                table,
                values.len()
            ));
        }
        let values = values
            .into_iter()
            .zip(columns)
            .map(|(value, column)| Self::text_to_sql_value(value, &column.data_type))
            .collect::<anyhow::Result<Vec<_>>>()?;
        let pk = if values.len() == 1 {
            PkValue::Single(values.into_iter().next().unwrap())
        } else {
            PkValue::Composite(values)
        };
        Ok((table, pk))
    }

    fn baseline_union_query(tables: &[(String, Vec<PkColumnInfo>)]) -> String {
        let dialect = PostgresDialect;
        tables
            .iter()
            .enumerate()
            .map(|(index, (table, columns))| {
                let values = columns
                    .iter()
                    .map(|column| {
                        format!(
                            "{}::text",
                            dialect.quote_single_identifier(&column.name)
                        )
                    })
                    .collect::<Vec<_>>()
                    .join(", ");
                format!(
                    "SELECT {index}::integer AS table_index, json_build_array({values})::text AS pk_values FROM {table}"
                )
            })
            .collect::<Vec<_>>()
            .join("\nUNION ALL\n")
    }

    fn text_to_sql_value(value: String, data_type: &str) -> anyhow::Result<SqlValue> {
        match data_type.to_lowercase().as_str() {
            "bigint" | "int8" | "integer" | "int" | "int4" | "smallint" | "int2" => {
                Ok(SqlValue::Integer(value.parse()?))
            }
            "uuid" => Ok(SqlValue::Uuid(uuid::Uuid::parse_str(&value)?.to_string())),
            _ => Ok(SqlValue::Text(value)),
        }
    }

    async fn get_tables_pk_columns(
        client: &Client,
        tables: &[String],
    ) -> anyhow::Result<Vec<Vec<PkColumnInfo>>> {
        if tables.is_empty() {
            return Ok(Vec::new());
        }

        // Resolve every configured table with PostgreSQL's own search_path
        // rules, then fetch all ordered primary-key columns in one catalog
        // query. information_schema.columns preserves the data-type names used
        // by the existing per-table implementation.
        let rows = client
            .query(
                "WITH requested AS (
                    SELECT name, ordinality, to_regclass(name) AS relation
                    FROM unnest($1::text[]) WITH ORDINALITY AS names(name, ordinality)
                )
                SELECT requested.ordinality - 1,
                       attribute.attname,
                       columns.data_type
                FROM requested
                JOIN pg_catalog.pg_class relation
                  ON relation.oid = requested.relation
                JOIN pg_catalog.pg_namespace namespace
                  ON namespace.oid = relation.relnamespace
                JOIN pg_catalog.pg_index index
                  ON index.indrelid = relation.oid
                 AND index.indisprimary
                JOIN LATERAL unnest(index.indkey) WITH ORDINALITY
                  AS key_columns(attnum, position) ON true
                JOIN pg_catalog.pg_attribute attribute
                  ON attribute.attrelid = relation.oid
                 AND attribute.attnum = key_columns.attnum
                JOIN information_schema.columns columns
                  ON columns.table_schema = namespace.nspname
                 AND columns.table_name = relation.relname
                 AND columns.column_name = attribute.attname
                ORDER BY requested.ordinality, key_columns.position",
                &[&tables],
            )
            .await?;

        let mut result = vec![Vec::new(); tables.len()];
        for row in rows {
            let index: i64 = row.get(0);
            let columns = result
                .get_mut(index as usize)
                .ok_or_else(|| anyhow::anyhow!("Invalid metadata table index {index}"))?;
            columns.push(PkColumnInfo {
                name: row.get(1),
                data_type: row.get(2),
                column_type: None,
            });
        }
        Ok(result)
    }
}

#[async_trait]
impl QueryExecutor for PostgresExecutor {
    async fn cleanup_tables(
        &self,
        connection_url: &str,
        tables: &[String],
        search_path: Option<&str>,
    ) -> anyhow::Result<()> {
        if tables.is_empty() {
            return Ok(());
        }

        let dialect = PostgresDialect;
        let client = self.connect_and_setup(connection_url, search_path).await?;

        // The normal path has three statements per table. Sending the whole
        // sequence as one PostgreSQL simple-query batch removes the network
        // round trip between each ALTER/DELETE while retaining statement
        // order. PostgreSQL executes all statements from one simple Query
        // message in a single implicit transaction, so an error rolls back
        // earlier trigger changes. Fall back to the diagnostic per-table path
        // below to preserve dropped-table and search_path handling.
        let batch_query = Self::cleanup_batch_sql(tables, &dialect);
        let batch_start = Instant::now();
        let first_result = client.batch_execute(&batch_query).await;
        let (batch_tables, batch_result) = match first_result {
            Err(error) if is_table_not_found(&error) => {
                let existing_tables = Self::retain_existing_tables(&client, tables).await?;
                if existing_tables.is_empty() {
                    return Ok(());
                }
                let retry_query = Self::cleanup_batch_sql(&existing_tables, &dialect);
                let retry_result = client.batch_execute(&retry_query).await;
                (existing_tables, retry_result)
            }
            result => (tables.to_vec(), result),
        };
        match batch_result {
            Ok(()) => {
                for table in &batch_tables {
                    TABLES_CLEANED.inc();
                    debug!("Deleted from {}", table);
                }
                bench::stats().record("db.delete_tables_batch", batch_start.elapsed());
                return Ok(());
            }
            Err(error) => {
                warn!(
                    "Batched cleanup failed, retrying tables individually: {}",
                    error
                );
            }
        }

        // Retry individual tables to collect the specific cleanup errors.
        let mut errors: Vec<String> = Vec::new();

        for table in tables {
            Self::cleanup_table(&client, table, &dialect, &mut errors).await;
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

    async fn list_tables(
        &self,
        connection_url: &str,
        search_path: Option<&str>,
    ) -> anyhow::Result<Vec<String>> {
        let dialect = PostgresDialect;
        let client = self.connect_and_setup(connection_url, search_path).await?;

        // Get schemas from current_schemas(true) which respects search_path
        let rows = client
            .query(
                "SELECT table_schema, table_name
                 FROM information_schema.tables
                 WHERE table_type = 'BASE TABLE'
                   AND table_schema = ANY(current_schemas(true))
                   AND table_schema NOT IN ('pg_catalog', 'information_schema')
                 ORDER BY table_schema, table_name",
                &[],
            )
            .await?;

        let tables: Vec<String> = rows
            .iter()
            .map(|row| {
                let schema: String = row.get(0);
                let table: String = row.get(1);
                // Normalize: quote both schema and table
                format!(
                    "{}.{}",
                    dialect.quote_single_identifier(&schema),
                    dialect.quote_single_identifier(&table)
                )
            })
            .collect();

        info!("Found {} tables", tables.len());
        Ok(tables)
    }

    async fn get_pk_columns(
        &self,
        connection_url: &str,
        table: &str,
        search_path: Option<&str>,
    ) -> anyhow::Result<Vec<PkColumnInfo>> {
        let client = self.connect_and_setup(connection_url, search_path).await?;

        let (schema, table_name) = Self::parse_table_name(table);

        let rows = if let Some(schema_name) = schema {
            client
                .query(
                    "SELECT kcu.column_name, c.data_type
                     FROM information_schema.table_constraints tc
                     JOIN information_schema.key_column_usage kcu
                       ON tc.constraint_name = kcu.constraint_name
                      AND tc.table_schema = kcu.table_schema
                     JOIN information_schema.columns c
                       ON c.table_schema = kcu.table_schema
                      AND c.table_name = kcu.table_name
                      AND c.column_name = kcu.column_name
                     WHERE tc.constraint_type = 'PRIMARY KEY'
                       AND tc.table_schema = $1
                       AND tc.table_name = $2
                     ORDER BY kcu.ordinal_position",
                    &[&schema_name, &table_name],
                )
                .await?
        } else {
            // No schema specified - resolve schema first using search_path order
            // This mimics PostgreSQL's unqualified table name resolution
            client
                .query(
                    "WITH resolved_schema AS (
                        SELECT s.schema_name
                        FROM unnest(current_schemas(true)) WITH ORDINALITY AS s(schema_name, ord)
                        JOIN information_schema.tables t
                          ON t.table_schema = s.schema_name
                         AND t.table_name = $1
                         AND t.table_type = 'BASE TABLE'
                        ORDER BY s.ord
                        LIMIT 1
                    )
                    SELECT kcu.column_name, c.data_type
                    FROM resolved_schema rs
                    JOIN information_schema.table_constraints tc
                      ON tc.table_schema = rs.schema_name
                     AND tc.table_name = $1
                     AND tc.constraint_type = 'PRIMARY KEY'
                    JOIN information_schema.key_column_usage kcu
                      ON tc.constraint_name = kcu.constraint_name
                     AND tc.table_schema = kcu.table_schema
                    JOIN information_schema.columns c
                      ON c.table_schema = kcu.table_schema
                     AND c.table_name = kcu.table_name
                     AND c.column_name = kcu.column_name
                    ORDER BY kcu.ordinal_position",
                    &[&table_name],
                )
                .await?
        };

        let columns: Vec<PkColumnInfo> = rows
            .iter()
            .map(|row| PkColumnInfo {
                name: row.get(0),
                data_type: row.get(1),
                column_type: None, // PostgreSQL doesn't need column_type like MySQL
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

    async fn cache_table_baseline(
        &self,
        connection_url: &str,
        table: &str,
        pk_columns: &[PkColumnInfo],
        search_path: Option<&str>,
    ) -> anyhow::Result<TableBaseline> {
        if pk_columns.is_empty() {
            // No PK - return empty baseline
            return Ok(TableBaseline::new(vec![], HashSet::new()));
        }

        let dialect = PostgresDialect;
        let client = self.connect_and_setup(connection_url, search_path).await?;

        // Build SELECT query for PK columns
        let pk_column_names: Vec<String> = pk_columns
            .iter()
            .map(|c| dialect.quote_single_identifier(&c.name))
            .collect();
        let select_query = format!("SELECT {} FROM {}", pk_column_names.join(", "), table);

        let rows = client.query(&select_query as &str, &[]).await?;

        let mut baseline_pks = HashSet::new();

        for row in rows {
            let pk_value = if pk_columns.len() == 1 {
                // Single PK
                let sql_value = Self::row_to_sql_value(&row, 0, &pk_columns[0].data_type)?;
                PkValue::Single(sql_value)
            } else {
                // Composite PK
                let values: Vec<SqlValue> = pk_columns
                    .iter()
                    .enumerate()
                    .map(|(i, col)| Self::row_to_sql_value(&row, i, &col.data_type))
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
        Self::cache_delete_statement(table, &mut baseline);
        Ok(baseline)
    }

    async fn cache_tables_baseline(
        &self,
        connection_url: &str,
        tables: &[String],
        search_path: Option<&str>,
    ) -> anyhow::Result<PkCache> {
        if tables.is_empty() {
            return Ok(PkCache::new());
        }

        let client = self.connect_and_setup(connection_url, search_path).await?;
        let table_columns = Self::baseline_table_columns(&client, tables).await?;
        if table_columns.is_empty() {
            return Ok(PkCache::new());
        }

        let query = Self::baseline_union_query(&table_columns);
        let rows = client.query(&query, &[]).await?;
        let mut cache = table_columns
            .iter()
            .map(|(table, columns)| {
                (
                    table.clone(),
                    TableBaseline::new(columns.clone(), HashSet::new()),
                )
            })
            .collect::<PkCache>();

        for row in rows {
            let (table, pk) = Self::decode_baseline_row(&row, &table_columns)?;
            cache
                .get_mut(table)
                .expect("baseline cache initialized for every table")
                .baseline_pks
                .insert(pk);
        }

        for (table, baseline) in &mut cache {
            Self::cache_delete_statement(table, baseline);
            info!(
                "Cached {} baseline PKs for table {}",
                baseline.baseline_pks.len(),
                table
            );
        }
        Ok(cache)
    }

    async fn cleanup_with_pk_cache(
        &self,
        connection_url: &str,
        tables: &[String],
        pk_cache: &PkCache,
        search_path: Option<&str>,
    ) -> anyhow::Result<()> {
        if tables.is_empty() {
            return Ok(());
        }

        let dialect = PostgresDialect;
        let client = self.connect_and_setup(connection_url, search_path).await?;

        let batch_statements = Self::pk_cleanup_statements(tables, pk_cache, &dialect);

        if !batch_statements.is_empty() {
            let batch_start = Instant::now();
            match client.batch_execute(&batch_statements.join(";\n")).await {
                Ok(()) => {
                    bench::stats().record("db.pk_cleanup_batch", batch_start.elapsed());
                    return Ok(());
                }
                Err(error) => {
                    warn!(
                        "Batched PK cleanup failed, retrying tables individually: {}",
                        error
                    );
                }
            }
        }

        let mut errors: Vec<String> = Vec::new();

        for table in tables {
            let baseline = match pk_cache.get(table) {
                Some(b) => b,
                None => {
                    warn!("No PK cache for table {}, skipping", table);
                    continue;
                }
            };

            // Skip tables without PK columns
            if baseline.pk_columns.is_empty() {
                warn!(
                    "Table {} has no primary key, skipping PK-based cleanup",
                    table
                );
                continue;
            }

            self.cleanup_pk_table(&client, table, baseline, &dialect, &mut errors)
                .await;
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

    async fn cleanup_tables_and_pk_cache(
        &self,
        connection_url: &str,
        tables: &[String],
        pk_tables: &[String],
        pk_cache: &PkCache,
        search_path: Option<&str>,
    ) -> anyhow::Result<()> {
        if tables.is_empty() && pk_tables.is_empty() {
            return Ok(());
        }

        let batch_start = Instant::now();
        let mut client = self.connect_and_setup(connection_url, search_path).await?;
        let mut retried_connection = false;

        loop {
            let mut targets = CleanupTargets {
                ordinary: Cow::Borrowed(tables),
                cached: Cow::Borrowed(pk_tables),
            };

            match targets.execute(&client, pk_cache).await {
                Ok(()) => {
                    for table in targets.ordinary.iter() {
                        TABLES_CLEANED.inc();
                        debug!("Deleted from {}", table);
                    }
                    bench::stats().record("db.cleanup_combined_batch", batch_start.elapsed());
                    return Ok(());
                }
                Err(error)
                    if client.is_closed()
                        || error
                            .downcast_ref::<tokio_postgres::Error>()
                            .is_some_and(connection_failed) =>
                {
                    if retried_connection {
                        return Err(error);
                    }

                    client = self
                        .replace_connection(connection_url, search_path, &client)
                        .await?;
                    retried_connection = true;
                }
                Err(error) if error.is::<tokio_postgres::Error>() => {
                    warn!(
                        "Combined cleanup batch failed, retrying cleanup classes separately: {}",
                        error
                    );
                    self.cleanup_tables(connection_url, &targets.ordinary, search_path)
                        .await?;
                    return self
                        .cleanup_with_pk_cache(
                            connection_url,
                            &targets.cached,
                            pk_cache,
                            search_path,
                        )
                        .await;
                }
                Err(error) => return Err(error),
            }
        }
    }

    async fn release_connection(&self, connection_url: &str, search_path: Option<&str>) {
        let key = Self::connection_key(connection_url, search_path);
        self.clients.lock().await.remove(&key);
    }
}

impl PostgresExecutor {
    async fn cleanup_table(
        client: &Client,
        table: &str,
        dialect: &PostgresDialect,
        errors: &mut Vec<String>,
    ) {
        let table_start = Instant::now();
        TABLES_CLEANED.inc();

        // Disable triggers for this table
        if let Some(disable_query) = dialect.disable_triggers_for_table(table) {
            if let Err(e) = client.execute(&disable_query as &str, &[]).await {
                // Table may have been dropped (e.g., temporary tables in tests)
                if is_table_not_found(&e) {
                    Self::record_missing_cleanup_table(client, table, errors).await;
                    return;
                }
                errors.push(format!("{}: failed to disable triggers: {}", table, e));
                return;
            }
        }

        // Delete rows
        let delete_query = dialect.delete_from_table(table);
        if let Err(e) = client.execute(&delete_query as &str, &[]).await {
            if is_table_not_found(&e) {
                Self::record_missing_cleanup_table(client, table, errors).await;
                return;
            }
            errors.push(format!("{}: {}", table, e));
        } else {
            debug!("Deleted from {}", table);
        }

        Self::reenable_cleanup_triggers(client, table, dialect, errors).await;

        bench::stats().record("db.delete_table", table_start.elapsed());
    }

    async fn cleanup_pk_table(
        &self,
        client: &Client,
        table: &str,
        baseline: &TableBaseline,
        dialect: &PostgresDialect,
        errors: &mut Vec<String>,
    ) {
        // Disable triggers
        if let Some(disable_query) = dialect.disable_triggers_for_table(table) {
            if let Err(e) = client.execute(&disable_query as &str, &[]).await {
                if is_table_not_found(&e) {
                    debug!(
                        "Skipping cleanup for {}: table no longer exists (possibly dropped during test)",
                        table
                    );
                    return;
                }
                errors.push(format!("{}: failed to disable triggers: {}", table, e));
                return;
            }
        }

        // If baseline is empty, do a full DELETE
        if baseline.is_empty() {
            let delete_query = dialect.delete_from_table(table);
            if let Err(e) = client.execute(&delete_query as &str, &[]).await {
                if is_table_not_found(&e) {
                    debug!(
                        "Skipping cleanup for {}: table no longer exists (possibly dropped during test)",
                        table
                    );
                    return;
                }
                errors.push(format!("{}: {}", table, e));
            } else {
                debug!("Deleted all from {} (empty baseline)", table);
            }
        } else {
            if let Err(e) = self
                .delete_with_pk_not_in(client, table, baseline, dialect)
                .await
            {
                // anyhow::Error - check string representation
                let err_str = e.to_string();
                if err_str.contains("does not exist") {
                    debug!(
                        "Skipping cleanup for {}: table no longer exists (possibly dropped during test)",
                        table
                    );
                    return;
                }
                errors.push(format!("{}: {}", table, e));
            }
        }

        Self::reenable_cleanup_triggers(client, table, dialect, errors).await;
    }

    async fn record_missing_cleanup_table(client: &Client, table: &str, errors: &mut Vec<String>) {
        match Self::is_dropped_table(client, table).await {
            Ok(true) => debug!(
                "Skipping cleanup for {}: table no longer exists (possibly dropped during test)",
                table
            ),
            Ok(false) => errors.push(format!(
                "{}: table exists outside the cleanup search_path; configure the session search_path",
                table
            )),
            Err(check_error) => errors.push(format!(
                "{}: failed to distinguish a dropped table from a search_path mismatch: {}",
                table, check_error
            )),
        }
    }

    async fn reenable_cleanup_triggers(
        client: &Client,
        table: &str,
        dialect: &PostgresDialect,
        errors: &mut Vec<String>,
    ) {
        if let Some(query) = dialect.enable_triggers_for_table(table) {
            if let Err(error) = client.execute(query.as_str(), &[]).await {
                if !is_table_not_found(&error) {
                    errors.push(format!("{}: failed to enable triggers: {}", table, error));
                }
            }
        }
    }

    /// Convert a row value to SqlValue based on data type
    fn row_to_sql_value(
        row: &tokio_postgres::Row,
        index: usize,
        data_type: &str,
    ) -> anyhow::Result<SqlValue> {
        match data_type.to_lowercase().as_str() {
            "bigint" | "int8" => {
                let v: i64 = row.get(index);
                Ok(SqlValue::Integer(v))
            }
            "integer" | "int" | "int4" => {
                let v: i32 = row.get(index);
                Ok(SqlValue::Integer(v as i64))
            }
            "smallint" | "int2" => {
                let v: i16 = row.get(index);
                Ok(SqlValue::Integer(v as i64))
            }
            "uuid" => {
                let v: uuid::Uuid = row.get(index);
                Ok(SqlValue::Uuid(v.to_string()))
            }
            "text" | "character varying" | "varchar" => {
                let v: String = row.get(index);
                Ok(SqlValue::Text(v))
            }
            _ => {
                // Try as text for unknown types
                let v: String = row.try_get(index).unwrap_or_default();
                Ok(SqlValue::Text(v))
            }
        }
    }

    /// Delete rows whose primary key is outside the baseline.
    async fn delete_with_pk_not_in(
        &self,
        client: &Client,
        table: &str,
        baseline: &TableBaseline,
        dialect: &PostgresDialect,
    ) -> anyhow::Result<()> {
        let delete_query = Self::baseline_delete_statement(table, baseline, dialect);
        let deleted = client.execute(delete_query.as_ref(), &[]).await?;
        debug!(
            "Deleted {} rows from {} (baseline: {} PKs)",
            deleted,
            table,
            baseline.baseline_pks.len()
        );
        Ok(())
    }

    fn cache_delete_statement(table: &str, baseline: &mut TableBaseline) {
        if !baseline.is_empty() {
            let sql = Self::pk_delete_sql(table, baseline, &PostgresDialect);
            baseline.postgres_delete = Some((table.to_owned(), sql.into()));
        }
    }

    fn baseline_delete_statement<'a>(
        table: &str,
        baseline: &'a TableBaseline,
        dialect: &PostgresDialect,
    ) -> Cow<'a, str> {
        if baseline.is_empty() {
            Cow::Owned(dialect.delete_from_table(table))
        } else if let Some((_, sql)) = baseline
            .postgres_delete
            .as_ref()
            .filter(|(name, _)| name == table)
        {
            Cow::Borrowed(sql)
        } else {
            Cow::Owned(Self::pk_delete_sql(table, baseline, dialect))
        }
    }

    fn pk_delete_sql(table: &str, baseline: &TableBaseline, dialect: &PostgresDialect) -> String {
        if baseline.pk_columns.len() == 1 {
            Self::single_pk_delete_sql(table, baseline, dialect)
        } else {
            Self::composite_pk_delete_sql(table, baseline, dialect)
        }
    }

    /// Delete rows whose single-column primary key is outside the baseline array
    fn single_pk_delete_sql(
        table: &str,
        baseline: &TableBaseline,
        dialect: &PostgresDialect,
    ) -> String {
        let pk_col = &baseline.pk_columns[0];
        let quoted_col = dialect.quote_single_identifier(&pk_col.name);
        let type_cast = Self::get_pg_type_cast(&pk_col.data_type);

        // Collect baseline values
        let values: Vec<String> = baseline
            .baseline_pks
            .iter()
            .map(|pk| match pk {
                PkValue::Single(v) => Self::sql_value_to_pg_literal(v),
                PkValue::Composite(_) => unreachable!(),
            })
            .collect();

        // Build ARRAY literal
        let array_literal = format!("ARRAY[{}]::{}", values.join(","), type_cast);

        format!(
            "DELETE FROM {} WHERE NOT ({} = ANY({}))",
            table, quoted_col, array_literal
        )
    }

    /// Delete using composite PK NOT EXISTS with UNNEST
    fn composite_pk_delete_sql(
        table: &str,
        baseline: &TableBaseline,
        dialect: &PostgresDialect,
    ) -> String {
        // Build arrays for each PK column
        let num_cols = baseline.pk_columns.len();
        let mut col_values: Vec<Vec<String>> = vec![vec![]; num_cols];

        for pk in &baseline.baseline_pks {
            match pk {
                PkValue::Composite(values) => {
                    for (i, v) in values.iter().enumerate() {
                        col_values[i].push(Self::sql_value_to_pg_literal(v));
                    }
                }
                PkValue::Single(_) => unreachable!(),
            }
        }

        // Build UNNEST clause
        let unnest_parts: Vec<String> = baseline
            .pk_columns
            .iter()
            .enumerate()
            .map(|(i, col)| {
                let type_cast = Self::get_pg_type_cast(&col.data_type);
                format!("ARRAY[{}]::{}", col_values[i].join(","), type_cast)
            })
            .collect();

        let unnest_clause = format!("unnest({})", unnest_parts.join(", "));

        // Build column aliases for baseline
        let baseline_cols: Vec<String> = baseline
            .pk_columns
            .iter()
            .enumerate()
            .map(|(i, _)| format!("pk{}", i))
            .collect();

        // Build WHERE conditions
        let where_conditions: Vec<String> = baseline
            .pk_columns
            .iter()
            .enumerate()
            .map(|(i, col)| {
                let quoted = dialect.quote_single_identifier(&col.name);
                format!("t.{} = baseline.pk{}", quoted, i)
            })
            .collect();

        format!(
            "DELETE FROM {} t WHERE NOT EXISTS (
                SELECT 1 FROM {} AS baseline({})
                WHERE {}
            )",
            table,
            unnest_clause,
            baseline_cols.join(", "),
            where_conditions.join(" AND ")
        )
    }

    /// Convert SqlValue to PostgreSQL literal for ARRAY construction
    fn sql_value_to_pg_literal(value: &SqlValue) -> String {
        match value {
            SqlValue::Integer(i) => i.to_string(),
            SqlValue::UnsignedInteger(u) => u.to_string(),
            SqlValue::Text(s) => {
                // Escape single quotes
                format!("'{}'", s.replace('\'', "''"))
            }
            SqlValue::Uuid(u) => format!("'{}'", u),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // REWINDLY_TEST_POSTGRES_URL=... cargo test --lib bench_fk_order -- --ignored --nocapture
    #[tokio::test]
    #[ignore = "measures PostgreSQL FK ordering and batch deletion on temporary tables"]
    async fn bench_fk_order() -> anyhow::Result<()> {
        let url = std::env::var("REWINDLY_TEST_POSTGRES_URL")?;
        let executor = PostgresExecutor::default();
        let connection = executor.connect_and_setup(&url, None).await?;
        for count in [2, 8, 32] {
            let names: Vec<_> = (0..count).map(|i| format!("rw_{count}_{i:02}")).collect();
            for (i, name) in names.iter().enumerate() {
                let fk = if i == 0 {
                    String::new()
                } else {
                    format!(", parent int REFERENCES {}", names[i - 1])
                };
                connection
                    .batch_execute(&format!("CREATE TEMP TABLE {name}(id int PRIMARY KEY{fk})"))
                    .await?;
            }
            let insert: String = names
                .iter()
                .map(|name| format!("INSERT INTO {name} VALUES (1);"))
                .collect();
            let delete: String = names
                .iter()
                .rev()
                .map(|name| format!("DELETE FROM {name};"))
                .collect();
            let mut ordering = Vec::new();
            let mut deletion = Vec::new();
            for round in 0..55 {
                connection.batch_execute(&insert).await?;
                let start = Instant::now();
                let order = PostgresExecutor::cleanup_table_order(&connection, &names, &[]).await?;
                let elapsed = start.elapsed();
                assert!(order.iter().eq(names.iter().rev()));
                let start = Instant::now();
                connection.batch_execute(&delete).await?;
                if round >= 4 {
                    ordering.push(elapsed);
                    deletion.push(start.elapsed());
                }
            }
            ordering.sort_unstable();
            deletion.sort_unstable();
            println!(
                "tables={count} median order={:?} delete={:?}",
                ordering[25], deletion[25]
            );
        }
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires a dedicated PostgreSQL database; set REWINDLY_TEST_POSTGRES_URL"]
    async fn fk_statement_is_lazy_reused_and_connection_scoped() {
        let url = std::env::var("REWINDLY_TEST_POSTGRES_URL")
            .expect("set REWINDLY_TEST_POSTGRES_URL to a dedicated test database");
        let executor = PostgresExecutor::default();
        let connection = executor.connect_and_setup(&url, None).await.unwrap();
        let tables = [
            "pg_catalog.pg_attribute".to_string(),
            "pg_catalog.pg_class".to_string(),
        ];
        PostgresExecutor::cleanup_table_order(&connection, &[], &[])
            .await
            .unwrap();
        PostgresExecutor::cleanup_table_order(&connection, &tables[..1], &[])
            .await
            .unwrap();
        assert!(connection.fk_order_statement.get().is_none());

        // Concurrent first use initializes one statement, and later calls reuse it.
        let (first, concurrent) = tokio::join!(
            PostgresExecutor::cleanup_table_order(&connection, &tables, &[]),
            PostgresExecutor::cleanup_table_order(&connection, &tables, &[]),
        );
        assert_eq!(first.unwrap(), concurrent.unwrap());
        PostgresExecutor::cleanup_table_order(&connection, &tables, &[])
            .await
            .unwrap();
        let count: i64 = connection
            .query_one(
                "SELECT count(*) FROM pg_prepared_statements WHERE statement = $1",
                &[&FK_ORDER_SQL],
            )
            .await
            .unwrap()
            .get(0);
        assert_eq!(count, 1);
        let reused = executor.connect_and_setup(&url, None).await.unwrap();
        assert!(Arc::ptr_eq(&connection, &reused));

        // A closed physical connection must not donate its Statement to its replacement.
        let _ = connection
            .simple_query("SELECT pg_terminate_backend(pg_backend_pid())")
            .await;
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while !connection.is_closed() {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        let replacement = executor.connect_and_setup(&url, None).await.unwrap();
        assert!(!Arc::ptr_eq(&connection, &replacement));
        assert!(replacement.fk_order_statement.get().is_none());
        PostgresExecutor::cleanup_table_order(&replacement, &tables, &[])
            .await
            .unwrap();
        assert!(replacement.fk_order_statement.get().is_some());

        executor.release_connection(&url, None).await;
        let fresh = executor.connect_and_setup(&url, None).await.unwrap();
        assert!(!Arc::ptr_eq(&replacement, &fresh));
        assert!(fresh.fk_order_statement.get().is_none());
        PostgresExecutor::cleanup_table_order(&fresh, &tables, &[])
            .await
            .unwrap();
        executor.release_connection(&url, None).await;
    }

    #[tokio::test]
    async fn empty_baseline_batch_does_not_connect() {
        let executor = PostgresExecutor::default();
        let cache = executor
            .cache_tables_baseline("not a connection URL", &[], None)
            .await
            .unwrap();

        assert!(cache.is_empty());
    }

    #[test]
    fn test_parse_table_name() {
        assert_eq!(
            PostgresExecutor::parse_table_name(r#""audit"."events""#),
            (Some("audit"), "events")
        );
        assert_eq!(
            PostgresExecutor::parse_table_name(r#""events""#),
            (None, "events")
        );
        assert_eq!(
            PostgresExecutor::parse_table_name("events"),
            (None, "events")
        );
    }

    #[test]
    fn builds_one_ordered_cleanup_batch_for_all_tables() {
        let dialect = PostgresDialect;
        let tables = vec!["\"accounts\"".to_string(), "\"profiles\"".to_string()];

        assert_eq!(
            PostgresExecutor::cleanup_batch_sql(&tables, &dialect),
            concat!(
                "ALTER TABLE \"accounts\" DISABLE TRIGGER ALL;\n",
                "DELETE FROM \"accounts\";\n",
                "ALTER TABLE \"accounts\" ENABLE TRIGGER ALL;\n",
                "ALTER TABLE \"profiles\" DISABLE TRIGGER ALL;\n",
                "DELETE FROM \"profiles\";\n",
                "ALTER TABLE \"profiles\" ENABLE TRIGGER ALL"
            )
        );
    }

    #[test]
    fn test_get_pg_type_cast() {
        for data_type in ["bigint", "int8", "BIGINT"] {
            assert_eq!(PostgresExecutor::get_pg_type_cast(data_type), "bigint[]");
        }
        for data_type in ["integer", "int", "int4"] {
            assert_eq!(PostgresExecutor::get_pg_type_cast(data_type), "integer[]");
        }
        for data_type in ["smallint", "int2"] {
            assert_eq!(PostgresExecutor::get_pg_type_cast(data_type), "smallint[]");
        }
        assert_eq!(PostgresExecutor::get_pg_type_cast("uuid"), "uuid[]");
        for data_type in ["text", "character varying", "varchar", "jsonb"] {
            assert_eq!(PostgresExecutor::get_pg_type_cast(data_type), "text[]");
        }
    }

    #[test]
    fn test_sql_value_to_pg_literal() {
        assert_eq!(
            PostgresExecutor::sql_value_to_pg_literal(&SqlValue::Integer(-42)),
            "-42"
        );
        assert_eq!(
            PostgresExecutor::sql_value_to_pg_literal(&SqlValue::UnsignedInteger(42)),
            "42"
        );
        assert_eq!(
            PostgresExecutor::sql_value_to_pg_literal(&SqlValue::Text("O'Reilly".into())),
            "'O''Reilly'"
        );
        assert_eq!(
            PostgresExecutor::sql_value_to_pg_literal(&SqlValue::Uuid(
                "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11".into()
            )),
            "'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'"
        );
    }

    #[test]
    fn builds_one_baseline_query_for_multiple_tables_and_composite_keys() {
        let tables = vec![
            (
                "\"accounts\"".to_string(),
                vec![PkColumnInfo {
                    name: "id".to_string(),
                    data_type: "bigint".to_string(),
                    column_type: None,
                }],
            ),
            (
                "\"audit\".\"events\"".to_string(),
                vec![
                    PkColumnInfo {
                        name: "tenant_id".to_string(),
                        data_type: "uuid".to_string(),
                        column_type: None,
                    },
                    PkColumnInfo {
                        name: "sequence".to_string(),
                        data_type: "integer".to_string(),
                        column_type: None,
                    },
                ],
            ),
        ];

        assert_eq!(
            PostgresExecutor::baseline_union_query(&tables),
            concat!(
                "SELECT 0::integer AS table_index, json_build_array(\"id\"::text)::text AS pk_values FROM \"accounts\"\n",
                "UNION ALL\n",
                "SELECT 1::integer AS table_index, json_build_array(\"tenant_id\"::text, \"sequence\"::text)::text AS pk_values FROM \"audit\".\"events\""
            )
        );
    }

    #[test]
    fn converts_text_baseline_values_using_primary_key_type() {
        assert_eq!(
            PostgresExecutor::text_to_sql_value("42".to_string(), "bigint").unwrap(),
            SqlValue::Integer(42)
        );
        assert_eq!(
            PostgresExecutor::text_to_sql_value(
                "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11".to_string(),
                "uuid"
            )
            .unwrap(),
            SqlValue::Uuid("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11".to_string())
        );
        assert_eq!(
            PostgresExecutor::text_to_sql_value("01".to_string(), "text").unwrap(),
            SqlValue::Text("01".to_string())
        );
    }

    #[test]
    fn builds_single_pk_cleanup_sql_for_batching() {
        let dialect = PostgresDialect;
        let mut baseline = TableBaseline::new(
            vec![PkColumnInfo {
                name: "id".to_string(),
                data_type: "bigint".to_string(),
                column_type: None,
            }],
            [PkValue::Single(SqlValue::Integer(1))]
                .into_iter()
                .collect(),
        );

        let table = r#""accounts""#;
        PostgresExecutor::cache_delete_statement(table, &mut baseline);
        let sql = PostgresExecutor::baseline_delete_statement(table, &baseline, &dialect);
        assert!(matches!(&sql, Cow::Borrowed(_)));
        assert_eq!(
            sql,
            r#"DELETE FROM "accounts" WHERE NOT ("id" = ANY(ARRAY[1]::bigint[]))"#
        );
    }

    #[test]
    fn combines_ordinary_and_pk_cleanup_into_one_sql_batch() {
        let dialect = PostgresDialect;
        let ordinary = vec!["\"events\"".to_string()];
        let cached = vec!["\"accounts\"".to_string()];
        let baseline = TableBaseline::new(
            vec![PkColumnInfo {
                name: "id".to_string(),
                data_type: "bigint".to_string(),
                column_type: None,
            }],
            [PkValue::Single(SqlValue::Integer(1))]
                .into_iter()
                .collect(),
        );
        let mut cache = PkCache::new();
        cache.insert("\"accounts\"".to_string(), baseline);

        assert_eq!(
            PostgresExecutor::combined_cleanup_sql(&ordinary, &cached, &cache, &dialect),
            concat!(
                "ALTER TABLE \"events\" DISABLE TRIGGER ALL;\n",
                "DELETE FROM \"events\";\n",
                "ALTER TABLE \"events\" ENABLE TRIGGER ALL;\n",
                "ALTER TABLE \"accounts\" DISABLE TRIGGER ALL;\n",
                "DELETE FROM \"accounts\" WHERE NOT (\"id\" = ANY(ARRAY[1]::bigint[]));\n",
                "ALTER TABLE \"accounts\" ENABLE TRIGGER ALL"
            )
        );
    }

    #[test]
    fn dependency_order_handles_chains_duplicate_edges_and_cycles() {
        let names = ["a", "b", "c", "d"].map(str::to_string);
        assert_eq!(
            PostgresExecutor::dependency_order(&names, &[(2, 1), (1, 0), (2, 1)]),
            ["c", "b", "a", "d"]
        );
        assert_eq!(
            PostgresExecutor::dependency_order(&names, &[(0, 1), (1, 0), (2, 2)]),
            ["c", "d", "a", "b"]
        );
        assert_eq!(PostgresExecutor::dependency_order(&names, &[]), names);
    }

    #[test]
    fn combines_cleanup_without_triggers_in_stable_table_order() {
        let dialect = PostgresDialect;
        let ordinary = vec!["\"events\"".to_string()];
        let cached = vec!["\"accounts\"".to_string()];
        let baseline = TableBaseline::new(
            vec![PkColumnInfo {
                name: "id".to_string(),
                data_type: "bigint".to_string(),
                column_type: None,
            }],
            [PkValue::Single(SqlValue::Integer(1))]
                .into_iter()
                .collect(),
        );
        let mut cache = PkCache::new();
        cache.insert("\"accounts\"".to_string(), baseline);

        assert_eq!(
            PostgresExecutor::combined_cleanup_sql_without_triggers(
                &ordinary,
                &cached,
                &cache,
                &dialect,
                &["\"accounts\"".to_string(), "\"events\"".to_string()],
            ),
            concat!(
                "DELETE FROM \"accounts\" WHERE NOT (\"id\" = ANY(ARRAY[1]::bigint[]));\n",
                "DELETE FROM \"events\""
            )
        );
    }
}
