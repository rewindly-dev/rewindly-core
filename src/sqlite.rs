//! File-backed SQLite isolation. No SQL proxy or synthetic transaction is used.
//!
//! The caller must quiesce all database users and close application connections
//! before setup, end and delete. Only the main database is snapshotted; connection
//! state, TEMP databases and ATTACHed files are outside this backend's contract.
use axum::{
    extract::{Path, State},
    http::StatusCode,
    routing::{get, post},
    Json, Router,
};
use rusqlite::{
    backup::{Backup, StepResult},
    Connection, OpenFlags,
};
use std::{
    collections::HashMap,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};
use tempfile::NamedTempFile;

use crate::api::{
    ApiError, CreateSessionRequest, CreateSessionResponse, EndTestResponse, SessionStatusResponse,
    StartTestRequest, TestResource,
};
use crate::session::SessionState;

type SharedSessions = Arc<Mutex<HashMap<u16, Arc<SessionEntry>>>>;

struct SessionEntry {
    database: Arc<SnapshotDatabase>,
    state: Mutex<SnapshotSession>,
}

struct SnapshotDatabase {
    path: PathBuf,
    identity: FileIdentity,
}

struct SnapshotSession {
    database: Arc<SnapshotDatabase>,
    baseline: Option<SnapshotBaseline>,
    test: Option<String>,
    closed: bool,
}

struct SnapshotBaseline {
    // Drop the connection before deleting its backing file.
    connection: Connection,
    _file: NamedTempFile,
}

#[derive(PartialEq, Eq)]
struct FileIdentity {
    #[cfg(unix)]
    device: u64,
    #[cfg(unix)]
    inode: u64,
    #[cfg(not(unix))]
    path: PathBuf,
}

fn identity(path: &std::path::Path) -> Result<FileIdentity, ApiError> {
    let metadata = std::fs::metadata(path).map_err(db_error)?;
    if !metadata.is_file() {
        return Err(bad_request(
            "database must be an existing regular SQLite file",
        ));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        Ok(FileIdentity {
            device: metadata.dev(),
            inode: metadata.ino(),
        })
    }
    #[cfg(not(unix))]
    {
        Ok(FileIdentity {
            path: path.to_path_buf(),
        })
    }
}

fn bad_request(message: &str) -> ApiError {
    ApiError::new(StatusCode::BAD_REQUEST, message)
}

fn db_error(error: impl std::fmt::Display) -> ApiError {
    ApiError::internal(format!("SQLite snapshot operation failed: {error}"))
}

fn open(path: &std::path::Path) -> Result<Connection, ApiError> {
    // Never recreate a missing database or interpret a path as a SQLite URI.
    let connection =
        Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_WRITE).map_err(db_error)?;
    connection
        .busy_timeout(Duration::from_millis(250))
        .map_err(db_error)?;
    Ok(connection)
}

fn copy(source: &Connection, target: &mut Connection) -> Result<(), ApiError> {
    let backup = Backup::new(source, target).map_err(db_error)?;
    // One step keeps a consistent source lock; do not retry indefinitely when an
    // application has forgotten to release its transaction or connection.
    match backup.step(-1).map_err(db_error)? {
        StepResult::Done => Ok(()),
        _ => Err(ApiError::conflict(
            "SQLite database is busy; stop database users and close all application connections, then retry",
        )),
    }
}

impl SnapshotSession {
    fn connection(&self) -> Result<Connection, ApiError> {
        if identity(&self.database.path)? != self.database.identity {
            return Err(ApiError::conflict(
                "SQLite database file was replaced; create a new session",
            ));
        }
        open(&self.database.path)
    }

    fn setup(&mut self) -> Result<(), ApiError> {
        if self.test.is_some() {
            return Err(ApiError::conflict(
                "Cannot capture a baseline during a test",
            ));
        }
        if self.baseline.is_some() {
            return Err(ApiError::conflict(
                "SQLite setup has already completed; create a new session to replace the baseline",
            ));
        }
        let source = self.connection()?;
        let baseline = NamedTempFile::new().map_err(db_error)?;
        let mut target = open(baseline.path())?;
        // This snapshot is disposable and cannot survive a daemon crash.
        // Keep the application's database connection at its normal durability.
        target
            .pragma_update(None, "synchronous", "OFF")
            .map_err(db_error)?;
        copy(&source, &mut target)?;
        self.baseline = Some(SnapshotBaseline {
            connection: target,
            _file: baseline,
        });
        Ok(())
    }

    fn restore(&mut self) -> Result<(), ApiError> {
        let baseline = self
            .baseline
            .as_ref()
            .ok_or_else(|| ApiError::precondition_failed("SQLite setup has not completed"))?;
        let mut target = self.connection()?;
        copy(&baseline.connection, &mut target)?;
        // Preserve Testing on failure, so a retry is possible and the next test
        // cannot accidentally start on an unclean database.
        self.test = None;
        Ok(())
    }
}

/// Uses the same HTTP lifecycle as the wire backends. `port` is only a session
/// identifier here: SQLite sessions never bind a TCP listener.
pub fn create_router() -> Router {
    let sessions: SharedSessions = Arc::new(Mutex::new(HashMap::new()));
    Router::new()
        .route("/sessions", post(create))
        .route("/sessions/{port}", get(status).delete(delete))
        .route("/sessions/{port}/setup", post(setup))
        .route("/sessions/{port}/test", post(start).delete(end))
        .route("/sessions/{port}/test/end", post(end))
        .route(
            "/healthz",
            get(|| async { ([(crate::api::DB_TYPE_HEADER, "sqlite")], "ok") }),
        )
        .with_state(sessions)
}

async fn blocking<T: Send + 'static>(
    operation: impl FnOnce() -> Result<T, ApiError> + Send + 'static,
) -> Result<T, ApiError> {
    tokio::task::spawn_blocking(operation)
        .await
        .map_err(db_error)?
}

fn session_entry(sessions: &SharedSessions, port: u16) -> Result<Arc<SessionEntry>, ApiError> {
    sessions
        .lock()
        .map_err(db_error)?
        .get(&port)
        .cloned()
        .ok_or_else(|| ApiError::not_found("SQLite session not found"))
}

fn check_open(session: &mut SnapshotSession) -> Result<&mut SnapshotSession, ApiError> {
    if session.closed {
        return Err(ApiError::not_found("SQLite session not found"));
    }
    Ok(session)
}

// Metadata operations normally require no I/O. Never wait on a snapshot
// operation from a Tokio worker, and never switch entries if a port is reused.
async fn with_metadata<T: Send + 'static>(
    sessions: SharedSessions,
    port: u16,
    operation: impl FnOnce(&mut SnapshotSession) -> Result<T, ApiError> + Send + 'static,
) -> Result<T, ApiError> {
    let entry = session_entry(&sessions, port)?;
    if let Ok(mut state) = entry.state.try_lock() {
        return operation(check_open(&mut state)?);
    }
    with_locked_entry(entry, operation).await
}

async fn with_session<T: Send + 'static>(
    sessions: SharedSessions,
    port: u16,
    operation: impl FnOnce(&mut SnapshotSession) -> Result<T, ApiError> + Send + 'static,
) -> Result<T, ApiError> {
    with_locked_entry(session_entry(&sessions, port)?, operation).await
}

async fn with_locked_entry<T: Send + 'static>(
    entry: Arc<SessionEntry>,
    operation: impl FnOnce(&mut SnapshotSession) -> Result<T, ApiError> + Send + 'static,
) -> Result<T, ApiError> {
    blocking(move || {
        let mut state = entry.state.lock().map_err(db_error)?;
        operation(check_open(&mut state)?)
    })
    .await
}

async fn create(
    State(sessions): State<SharedSessions>,
    Json(request): Json<CreateSessionRequest>,
) -> Result<(StatusCode, Json<CreateSessionResponse>), ApiError> {
    blocking(move || {
        validate_snapshot_options(&request)?;
        let database = validate_database(request.database.unwrap_or_default())?;
        register_database(&sessions, request.port, database)?;

        Ok((
            StatusCode::CREATED,
            Json(CreateSessionResponse {
                port: request.port,
                state: SessionState::Connected,
            }),
        ))
    })
    .await
}

fn validate_snapshot_options(request: &CreateSessionRequest) -> Result<(), ApiError> {
    if request.passthrough
        || request
            .except_tables
            .as_ref()
            .is_some_and(|t| !t.is_empty())
        || request.upstream.is_some()
        || request.search_path.is_some()
        || request.user.as_ref().is_some_and(|s| !s.is_empty())
        || request.password.as_ref().is_some_and(|s| !s.is_empty())
    {
        return Err(bad_request(
            "SQLite snapshots do not support upstream, credentials, search_path, except_tables or passthrough",
        ));
    }

    Ok(())
}

fn validate_database(filename: String) -> Result<SnapshotDatabase, ApiError> {
    let path = PathBuf::from(filename);
    if !path.is_absolute() {
        return Err(bad_request(
            "SQLite database must be an absolute path to an existing file; memory databases and URIs are unsupported",
        ));
    }

    let path = path
        .canonicalize()
        .map_err(|_| bad_request("SQLite database file does not exist"))?;
    let identity = identity(&path)?;

    // Opening and querying the schema validates the file without changing it.
    let connection = open(&path)?;
    connection
        .query_row("SELECT count(*) FROM sqlite_schema", [], |row| {
            row.get::<_, i64>(0)
        })
        .map_err(db_error)?;

    Ok(SnapshotDatabase { path, identity })
}

fn register_database(
    sessions: &SharedSessions,
    port: u16,
    database: SnapshotDatabase,
) -> Result<(), ApiError> {
    let mut registry = sessions.lock().map_err(db_error)?;
    if registry.contains_key(&port) {
        return Err(ApiError::conflict(
            "SQLite session identifier is already in use",
        ));
    }
    if registry.values().any(|entry| {
        entry.database.path == database.path || entry.database.identity == database.identity
    }) {
        return Err(ApiError::conflict(
            "SQLite database already belongs to a session; use a separate file per worker",
        ));
    }

    let database = Arc::new(database);
    let entry = SessionEntry {
        database: Arc::clone(&database),
        state: Mutex::new(SnapshotSession {
            database,
            baseline: None,
            test: None,
            closed: false,
        }),
    };
    registry.insert(port, Arc::new(entry));
    Ok(())
}

async fn setup(
    State(sessions): State<SharedSessions>,
    Path(port): Path<u16>,
) -> Result<StatusCode, ApiError> {
    with_session(sessions, port, |session| {
        session.setup()?;
        Ok(StatusCode::NO_CONTENT)
    })
    .await
}

async fn start(
    State(sessions): State<SharedSessions>,
    Path(port): Path<u16>,
    Json(request): Json<StartTestRequest>,
) -> Result<Json<TestResource>, ApiError> {
    with_metadata(sessions, port, move |session| {
        if session.baseline.is_none() {
            return Err(ApiError::precondition_failed(
                "SQLite setup has not completed",
            ));
        }
        if session.test.is_some() {
            return Err(ApiError::conflict(
                "A SQLite test is already in progress or requires a cleanup retry",
            ));
        }
        session.test = Some(request.name.clone());
        Ok(Json(TestResource { name: request.name }))
    })
    .await
}

async fn end(
    State(sessions): State<SharedSessions>,
    Path(port): Path<u16>,
) -> Result<Json<EndTestResponse>, ApiError> {
    with_session(sessions, port, |session| {
        if session.test.is_none() {
            return Err(ApiError::conflict("No SQLite test is in progress"));
        }
        session.restore()?;
        Ok(Json(EndTestResponse {
            restore_tables: vec![],
            restore_all_dependents: false,
        }))
    })
    .await
}

async fn status(
    State(sessions): State<SharedSessions>,
    Path(port): Path<u16>,
) -> Result<Json<SessionStatusResponse>, ApiError> {
    with_metadata(sessions, port, move |session| {
        Ok(Json(SessionStatusResponse {
            port,
            state: if session.test.is_some() {
                SessionState::Testing
            } else {
                SessionState::Connected
            },
            connected_connections: 0,
            test: session.test.clone(),
            tables: vec![],
            restore_tables: vec![],
            restore_all_dependents: false,
        }))
    })
    .await
}

async fn delete(
    State(sessions): State<SharedSessions>,
    Path(port): Path<u16>,
) -> Result<StatusCode, ApiError> {
    let registry = sessions.clone();
    with_session(sessions, port, move |session| {
        // Leave the entry reserved while restoring. Other sessions can access
        // the registry, and a failed restore leaves this session intact.
        if session.test.is_some() {
            session.restore()?;
        }
        let mut registry = registry.lock().map_err(db_error)?;
        session.closed = true;
        registry.remove(&port);
        drop(registry);
        session.baseline = None;
        Ok(StatusCode::NO_CONTENT)
    })
    .await
}

#[cfg(test)]
mod tests;
