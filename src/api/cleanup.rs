//! Cleanup helper functions for API handlers

use crate::engine::QueryExecutor;
use crate::pk_cache::PkCache;

use super::types::ApiError;

/// Clean ordinary and PK-cached tables through one executor call.
pub async fn cleanup_combined(
    executor: &dyn QueryExecutor,
    connection_url: &str,
    tables: &[String],
    pk_tables: &[String],
    pk_cache: Option<&PkCache>,
    search_path: Option<&str>,
) -> Result<(), ApiError> {
    if tables.is_empty() && pk_tables.is_empty() {
        return Ok(());
    }

    let empty_cache = PkCache::new();
    let cache = if pk_tables.is_empty() {
        &empty_cache
    } else {
        pk_cache.ok_or_else(|| {
            ApiError::internal(format!(
                "PK cache missing for tables {:?}. Check that each cached table has a usable primary key and setup succeeded.",
                pk_tables
            ))
        })?
    };

    let missing_tables: Vec<&String> = pk_tables
        .iter()
        .filter(|table| !cache.contains_key(*table))
        .collect();
    if !missing_tables.is_empty() {
        return Err(ApiError::internal(format!(
            "PK cache entries missing for tables {:?}. Tables may have no primary key.",
            missing_tables
        )));
    }

    executor
        .cleanup_tables_and_pk_cache(connection_url, tables, pk_tables, cache, search_path)
        .await
        .map_err(|error| ApiError::internal(format!("Cleanup failed: {}", error)))
}

/// Best-effort cleanup for session deletion (logs errors instead of failing)
pub async fn cleanup_best_effort(
    executor: &dyn QueryExecutor,
    connection_url: &str,
    tables: &[String],
    pk_tables: &[String],
    pk_cache: Option<&PkCache>,
    search_path: Option<&str>,
    session_key: &str,
) {
    let cached: Vec<String> = pk_tables
        .iter()
        .filter(|table| {
            let available = pk_cache.is_some_and(|cache| cache.contains_key(*table));
            if !available {
                tracing::warn!("Skipping DELETE cleanup for {table} in {session_key}: PK baseline is unavailable");
            }
            available
        })
        .cloned()
        .collect();

    if tables.is_empty() && cached.is_empty() {
        return;
    }

    let empty_cache = PkCache::new();
    if let Err(error) = executor
        .cleanup_tables_and_pk_cache(
            connection_url,
            tables,
            &cached,
            pk_cache.unwrap_or(&empty_cache),
            search_path,
        )
        .await
    {
        tracing::warn!(%error, "Cleanup during DELETE failed for {session_key}");
    }
}
