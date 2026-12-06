//! Test lifecycle handlers: start_test, end_test

use axum::{extract::Path, extract::State, http::StatusCode, Json};
use std::sync::Arc;

use crate::bench::BenchGuard;
use crate::pk_cache::PkCache;

use crate::api::cleanup::cleanup_combined;
use crate::api::types::{ApiError, EndTestResponse, StartTestRequest, TestResource};
use crate::api::AppState;

/// POST /sessions/{port}/test - Start a test
pub async fn start_test(
    State(state): State<Arc<AppState>>,
    Path(port): Path<u16>,
    Json(request): Json<StartTestRequest>,
) -> Result<(StatusCode, Json<TestResource>), ApiError> {
    let session_key = port.to_string();
    start_test_by_key(state, &session_key, request).await
}

async fn start_test_by_key(
    state: Arc<AppState>,
    session_key: &str,
    request: StartTestRequest,
) -> Result<(StatusCode, Json<TestResource>), ApiError> {
    let _bench = BenchGuard::for_key(session_key, "api.start_test");
    let test_name = request.name;

    state.sessions.start_test(session_key, test_name.clone())?;

    Ok((StatusCode::CREATED, Json(TestResource { name: test_name })))
}

/// POST /sessions/{port}/test/end - End test, clean up, and return the
/// restoration metadata captured before the session state is cleared.
pub async fn end_test(
    State(state): State<Arc<AppState>>,
    Path(port): Path<u16>,
) -> Result<Json<EndTestResponse>, ApiError> {
    let session_key = port.to_string();
    end_test_by_key(state, &session_key).await.map(Json)
}

async fn end_test_by_key(
    state: Arc<AppState>,
    session_key: &str,
) -> Result<EndTestResponse, ApiError> {
    let _bench = BenchGuard::for_key(session_key, "api.end_test");

    let Some(cleanup_context) = ({
        let _bench = BenchGuard::for_key(session_key, "api.end_test.prepare");
        prepare_cleanup(&state, session_key)?
    }) else {
        return Ok(EndTestResponse {
            restore_tables: Vec::new(),
            restore_all_dependents: false,
        });
    };

    {
        let _bench = BenchGuard::for_key(session_key, "api.end_test.cleanup");
        perform_cleanup(&state, &cleanup_context, session_key).await?;
    }

    mark_cleanup_succeeded(&state, session_key);

    Ok(EndTestResponse {
        restore_tables: cleanup_context.restore_tables,
        restore_all_dependents: cleanup_context.restore_all_dependents,
    })
}

// Cleanup context and helpers

struct CleanupContext {
    tables_for_delete: Vec<String>,
    tables_for_pk_cleanup: Vec<String>,
    pk_cache: Option<Arc<PkCache>>,
    connection_url: String,
    search_path: Option<String>,
    restore_tables: Vec<String>,
    restore_all_dependents: bool,
}

fn prepare_cleanup(
    state: &AppState,
    session_key: &str,
) -> Result<Option<CleanupContext>, ApiError> {
    state
        .sessions
        .end_test_with(
            session_key,
            |session, tables_for_delete, tables_for_pk_cleanup| {
                if tables_for_delete.is_empty()
                    && tables_for_pk_cleanup.is_empty()
                    && session.restore_tables.is_empty()
                    && !session.restore_all_dependents
                {
                    return None;
                }
                let pk_cache = if tables_for_pk_cleanup.is_empty() {
                    None
                } else {
                    session.pk_cache.clone()
                };

                Some(CleanupContext {
                    tables_for_delete,
                    tables_for_pk_cleanup,
                    pk_cache,
                    connection_url: state.db_type.connection_url(
                        &session.user,
                        &session.password,
                        &session.upstream,
                        &session.database,
                    ),
                    search_path: session.search_path.clone(),
                    restore_tables: session.restore_tables.iter().cloned().collect(),
                    restore_all_dependents: session.restore_all_dependents,
                })
            },
        )
        .map_err(|error| match error {
            crate::session::SessionError::NotFound(_) => {
                ApiError::not_found(format!("Session not found: {session_key}"))
            }
            other => other.into(),
        })
}

async fn perform_cleanup(
    state: &AppState,
    ctx: &CleanupContext,
    session_key: &str,
) -> Result<(), ApiError> {
    let _bench = BenchGuard::for_key(session_key, "cleanup.combined");
    let _pk_bench = (!ctx.tables_for_pk_cleanup.is_empty())
        .then(|| BenchGuard::for_key(session_key, "cleanup.with_pk_baseline"));
    cleanup_combined(
        state.executor.as_ref(),
        &ctx.connection_url,
        &ctx.tables_for_delete,
        &ctx.tables_for_pk_cleanup,
        ctx.pk_cache.as_deref(),
        ctx.search_path.as_deref(),
    )
    .await?;

    Ok(())
}

fn mark_cleanup_succeeded(state: &AppState, session_key: &str) {
    state.sessions.cleanup_succeeded(session_key);
}
