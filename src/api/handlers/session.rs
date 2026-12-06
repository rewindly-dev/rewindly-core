//! Session management handlers: create, get, delete

use axum::{
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
    Json,
};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};
use uuid::Uuid;

use crate::bench::{self, BenchGuard};
use crate::pk_cache::ExceptTableConfig;
use crate::session::SessionState;

use crate::api::cleanup::cleanup_best_effort;
use crate::api::types::{
    ApiError, CreateSessionRequest, CreateSessionResponse, SessionStatusResponse,
};
use crate::api::AppState;

const SESSION_TOKEN_HEADER: &str = "rewindly-session-token";

/// POST /sessions - Create a new session and spawn proxy
pub async fn create_session(
    State(state): State<Arc<AppState>>,
    Json(request): Json<CreateSessionRequest>,
) -> Result<impl IntoResponse, ApiError> {
    let port = request.port;
    let session_key = port.to_string();
    let _bench = BenchGuard::for_key(&session_key, "api.create_session");
    bench::stats().session_started(port);

    let upstream = request
        .upstream
        .unwrap_or_else(|| state.db_type.default_upstream());
    let database = request.database.unwrap_or_default();
    let user = request.user.unwrap_or_default();
    let password = request.password.unwrap_or_default();
    let search_path = request.search_path;
    let except_tables = normalize_except_tables(&state, request.except_tables);

    // Create session params
    let params = crate::session::CreateSessionParams {
        port,
        upstream: upstream.clone(),
        database,
        user,
        password,
        search_path: search_path.clone(),
        except_tables,
        passthrough: request.passthrough,
    };

    // ATOMIC: Create session record FIRST to reserve the key
    // This prevents TOCTOU races where two requests both pass exists() check
    let session_token = state.sessions.create_session_with_token(params)?;

    // Try to bind listener - if this fails, rollback the session
    let listener = match bind_port(port).await {
        Ok(l) => l,
        Err(e) => {
            // Rollback: remove the session we just created
            state
                .sessions
                .remove_with_token(&session_key, session_token);
            return Err(e);
        }
    };

    let cancel_token = setup_cancel_token(&state, &session_key);
    spawn_proxy_task(&state, listener, upstream, port, cancel_token);

    Ok((
        StatusCode::CREATED,
        [(SESSION_TOKEN_HEADER, session_token.to_string())],
        Json(CreateSessionResponse {
            port,
            state: SessionState::Pending,
        }),
    ))
}

/// GET /sessions/{port} - Get session status
pub async fn get_session(
    State(state): State<Arc<AppState>>,
    Path(port): Path<u16>,
) -> Result<Json<SessionStatusResponse>, ApiError> {
    let session_key = port.to_string();
    let status = state
        .sessions
        .read_session(&session_key, |session| SessionStatusResponse {
            port: session.port,
            state: session.state,
            connected_connections: session.connected_connections,
            test: session.current_test.clone(),
            tables: session.touched_tables.iter().cloned().collect(),
            restore_tables: session.restore_tables.iter().cloned().collect(),
            restore_all_dependents: session.restore_all_dependents,
        })
        .ok_or_else(|| ApiError::not_found(format!("Session not found for port {}", port)))?;

    Ok(Json(status))
}

/// DELETE /sessions/{port} - Delete session and stop proxy
pub async fn delete_session(
    State(state): State<Arc<AppState>>,
    Path(port): Path<u16>,
    headers: HeaderMap,
) -> Result<StatusCode, ApiError> {
    let session_key = port.to_string();
    let _bench = BenchGuard::for_key(&session_key, "api.delete_session");
    let session_token = headers
        .get(SESSION_TOKEN_HEADER)
        .map(|value| Uuid::try_parse_ascii(value.as_bytes()))
        .transpose()
        .map_err(|_| ApiError::new(StatusCode::BAD_REQUEST, "Invalid session token"))?;
    let removed = remove_session(&state, &session_key, port, session_token)?;

    // Cancel the proxy task first
    if let Some(token) = removed.cancel_token {
        token.cancel();
    }

    // Best-effort cleanup
    cleanup_best_effort(
        state.executor.as_ref(),
        &removed.connection_url,
        &removed.tables,
        &removed.pk_tables,
        removed.pk_cache.as_deref(),
        removed.search_path.as_deref(),
        &session_key,
    )
    .await;
    state
        .executor
        .release_connection(&removed.connection_url, removed.search_path.as_deref())
        .await;

    bench::stats().session_ended(port);

    Ok(StatusCode::NO_CONTENT)
}

// Helper functions

pub(in crate::api) fn normalize_except_tables(
    state: &AppState,
    except_tables: Option<HashMap<String, ExceptTableConfig>>,
) -> HashMap<String, ExceptTableConfig> {
    let quote_style = state.protocol.quote_style();

    except_tables
        .unwrap_or_default()
        .into_iter()
        .map(|(raw_name, config)| {
            if quote_style.has_wrong_quotes(&raw_name) {
                warn!(
                    "except_tables key '{}' contains {} which is not the quote character for this database. \
                     Expected {} quotes. This entry may not match touched tables.",
                    raw_name,
                    quote_style.wrong_char(),
                    quote_style.char()
                );
            }
            let normalized = state.protocol.normalize_raw_table_name(&raw_name);
            (normalized, config)
        })
        .collect()
}

async fn bind_port(port: u16) -> Result<TcpListener, ApiError> {
    let listen_addr = format!("127.0.0.1:{}", port);
    TcpListener::bind(&listen_addr)
        .await
        .map_err(|e| ApiError::conflict(format!("Failed to bind port {}: {}", port, e)))
}

fn setup_cancel_token(state: &AppState, session_key: &str) -> CancellationToken {
    let cancel_token = CancellationToken::new();
    state
        .sessions
        .set_cancel_token(session_key, cancel_token.clone());
    cancel_token
}

fn spawn_proxy_task(
    state: &AppState,
    listener: TcpListener,
    upstream: String,
    port: u16,
    cancel_token: CancellationToken,
) {
    let sessions = Arc::clone(&state.sessions);
    let protocol = Arc::clone(&state.protocol);

    tokio::spawn(async move {
        let config = crate::proxy::ProxyConfig {
            listener,
            upstream_addr: upstream,
            sessions,
            protocol,
            port,
            cancel_token,
        };
        if let Err(e) = crate::proxy::run_proxy_task(config).await {
            tracing::error!("Proxy task error for port {}: {}", port, e);
        }
    });
}

struct RemovedSessionInfo {
    tables: Vec<String>,
    pk_tables: Vec<String>,
    pk_cache: Option<Arc<crate::pk_cache::PkCache>>,
    connection_url: String,
    cancel_token: Option<CancellationToken>,
    search_path: Option<String>,
}

fn remove_session(
    state: &AppState,
    session_key: &str,
    port: u16,
    session_token: Option<Uuid>,
) -> Result<RemovedSessionInfo, ApiError> {
    let session = match session_token {
        Some(token) => state
            .sessions
            .remove_with_token(session_key, token)
            .ok_or_else(|| {
                ApiError::precondition_failed(format!(
                    "Session token no longer matches port {}",
                    port
                ))
            })?,
        None => state
            .sessions
            .remove(session_key)
            .ok_or_else(|| ApiError::not_found(format!("Session not found for port {}", port)))?,
    };

    let (tables, pk_tables) = session.cleanup_tables();
    let connection_url = state.db_type.connection_url(
        &session.user,
        &session.password,
        &session.upstream,
        &session.database,
    );
    info!("Removed session for port {}", port);

    Ok(RemovedSessionInfo {
        tables,
        pk_tables,
        pk_cache: session.pk_cache,
        connection_url,
        cancel_token: session.cancel_token,
        search_path: session.search_path,
    })
}
