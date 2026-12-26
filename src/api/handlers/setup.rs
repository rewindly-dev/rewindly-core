//! Setup handler: cache PKs for seed data preservation

use axum::{body::Bytes, extract::Path, extract::State, http::StatusCode};
use serde::Deserialize;
use std::{collections::HashMap, sync::Arc};
use tracing::info;

use crate::api::{ApiError, AppState};
use crate::pk_cache::{ExceptTableConfig, PkCache};
use crate::session::SessionState;

pub(crate) const SETUP_HEADER: &str = "rewindly-setup-except-tables";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SetupRequest {
    #[serde(default)]
    except_tables: HashMap<String, ExceptTableConfig>,
}

/// POST /sessions/{port}/setup - Complete setup and cache PKs
pub async fn setup_session(
    State(state): State<Arc<AppState>>,
    Path(port): Path<u16>,
    body: Bytes,
) -> Result<impl axum::response::IntoResponse, ApiError> {
    let key = port.to_string();
    let overrides = if body.is_empty() {
        HashMap::new()
    } else {
        let request: SetupRequest = serde_json::from_slice(&body)
            .map_err(|error| ApiError::new(StatusCode::BAD_REQUEST, error.to_string()))?;
        super::session::normalize_except_tables(&state, Some(request.except_tables))
    };

    let (revision, url, search_path, mut exceptions) = state
        .sessions
        .read_session(&key, |session| {
            if session.state == SessionState::Testing || !session.touched_tables.is_empty() {
                return Err(ApiError::conflict(
                    "Cannot capture a baseline during a test or pending cleanup",
                ));
            }
            Ok((
                session.setup_revision(),
                state.connection_url(session),
                session.search_path.clone(),
                session.except_tables.clone(),
            ))
        })
        .ok_or_else(|| ApiError::not_found(format!("Session not found: {key}")))??;

    exceptions.extend(overrides);
    let names = exceptions.keys().cloned().collect::<Vec<_>>();
    let aliases = state
        .executor
        .table_aliases(&url, &names, search_path.as_deref())
        .await
        .map_err(|error| ApiError::internal(format!("Failed to resolve table names: {error}")))?;
    let tables = exceptions
        .iter()
        .filter(|(_, config)| config.cached)
        .map(|(name, _)| name.clone())
        .collect::<Vec<_>>();
    let cache = state
        .executor
        .cache_tables_baseline(&url, &tables, search_path.as_deref())
        .await
        .map_err(|error| ApiError::internal(format!("Failed to cache table baselines: {error}")))?;

    validate_cached_tables(&tables, &cache)?;
    state.sessions.commit_setup(
        &key,
        revision,
        exceptions,
        aliases.into_iter().collect(),
        cache,
    )?;
    info!("Setup completed for {}", key);
    Ok((StatusCode::NO_CONTENT, [(SETUP_HEADER, "1")]))
}

fn validate_cached_tables(tables: &[String], cache: &PkCache) -> Result<(), ApiError> {
    let mut missing: Vec<_> = tables
        .iter()
        .filter(|table| {
            cache
                .get(*table)
                .is_none_or(|baseline| baseline.pk_columns.is_empty())
        })
        .map(String::as_str)
        .collect();
    if missing.is_empty() {
        return Ok(());
    }
    missing.sort_unstable();
    Err(ApiError::new(
        StatusCode::BAD_REQUEST,
        format!(
            "Cached tables with no usable primary key: {}. Check the table names and primary keys before retrying setup.",
            missing.join(", ")
        ),
    ))
}
