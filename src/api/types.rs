//! API request/response types and error handling

use axum::{
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

use crate::pk_cache::ExceptTableConfig;
use crate::session::{SessionError, SessionState};

// Request types

#[derive(Debug, Deserialize)]
pub struct CreateSessionRequest {
    pub port: u16,
    pub upstream: Option<String>,
    pub database: Option<String>,
    pub user: Option<String>,
    pub password: Option<String>,
    /// PostgreSQL search_path for cleanup queries (e.g., "core,public")
    pub search_path: Option<String>,
    /// Tables to exclude from cleanup or use PK caching
    pub except_tables: Option<HashMap<String, ExceptTableConfig>>,
    /// Bypass SQL tracking for diagnostic benchmarking.
    #[serde(default)]
    pub passthrough: bool,
}

#[derive(Debug, Deserialize)]
pub struct StartTestRequest {
    pub name: String,
}

// Response types

#[derive(Debug, Serialize)]
pub struct CreateSessionResponse {
    pub port: u16,
    pub state: SessionState,
}

#[derive(Debug, Serialize)]
pub struct TestResource {
    pub name: String,
}

#[derive(Debug, Serialize)]
pub struct EndTestResponse {
    /// Tables whose baseline rows may need restoration after cleanup.
    pub restore_tables: Vec<String>,
    /// Whether restoration must traverse every foreign-key dependency.
    pub restore_all_dependents: bool,
}

#[derive(Debug, Serialize)]
pub struct SessionStatusResponse {
    pub port: u16,
    pub state: SessionState,
    pub connected_connections: usize,
    pub test: Option<String>,
    pub tables: Vec<String>,
    /// Tables that may need baseline row restoration (UPDATE/DELETE/TRUNCATE/UPSERT).
    pub restore_tables: Vec<String>,
    /// Whether restore must traverse all foreign-key edges.
    pub restore_all_dependents: bool,
}

#[derive(Debug, Serialize)]
pub struct ErrorResponse {
    pub error: String,
}

impl ErrorResponse {
    pub fn new(error: impl Into<String>) -> Self {
        Self {
            error: error.into(),
        }
    }
}

// Error handling

/// API error type
pub struct ApiError {
    status: StatusCode,
    message: String,
}

impl ApiError {
    pub fn new(status: StatusCode, message: impl Into<String>) -> Self {
        Self {
            status,
            message: message.into(),
        }
    }

    pub fn not_found(message: impl Into<String>) -> Self {
        Self::new(StatusCode::NOT_FOUND, message)
    }

    pub fn conflict(message: impl Into<String>) -> Self {
        Self::new(StatusCode::CONFLICT, message)
    }

    #[allow(dead_code)]
    pub fn precondition_failed(message: impl Into<String>) -> Self {
        Self::new(StatusCode::PRECONDITION_FAILED, message)
    }

    pub fn internal(message: impl Into<String>) -> Self {
        Self::new(StatusCode::INTERNAL_SERVER_ERROR, message)
    }
}

impl From<SessionError> for ApiError {
    fn from(err: SessionError) -> Self {
        let status = match &err {
            SessionError::SetupConflict(_) | SessionError::AddrInUse(_) => StatusCode::CONFLICT,
            SessionError::NotFound(_) => StatusCode::NOT_FOUND,
            SessionError::NotConnected(_) => StatusCode::PRECONDITION_FAILED,
            SessionError::TestInProgress(_) => StatusCode::CONFLICT,
            SessionError::NoTestInProgress(_) => StatusCode::CONFLICT,
            SessionError::DirtyState(_) => StatusCode::CONFLICT,
            SessionError::SetupNotCompleted(_) => StatusCode::PRECONDITION_FAILED,
        };
        Self::new(status, err.to_string())
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (self.status, Json(ErrorResponse::new(self.message))).into_response()
    }
}

#[cfg(test)]
mod tests {
    use super::CreateSessionRequest;
    use serde_json::json;

    #[test]
    fn create_session_requires_boolean_passthrough() {
        let request: CreateSessionRequest = serde_json::from_value(json!({
            "port": 15432,
            "passthrough": true
        }))
        .unwrap();
        assert!(request.passthrough);

        let result = serde_json::from_value::<CreateSessionRequest>(json!({
            "port": 15432,
            "passthrough": "minimal"
        }));
        assert!(result.is_err());
    }
}
