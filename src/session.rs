use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::pk_cache::{ExceptTableConfig, PkCache};

/// Session state
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SessionState {
    /// Proxy started, waiting for DB connection
    Pending,
    /// DB connection established, ready for tests
    Connected,
    /// Test in progress
    Testing,
}

/// Parameters for creating a new session
#[derive(Debug)]
pub struct CreateSessionParams {
    pub port: u16,
    pub upstream: String,
    pub database: String,
    pub user: String,
    pub password: String,
    pub search_path: Option<String>,
    pub except_tables: HashMap<String, ExceptTableConfig>,
    /// Whether SQL tracking is bypassed for diagnostic benchmarking.
    pub passthrough: bool,
}

/// Session information
#[derive(Debug)]
pub struct Session {
    token: Uuid,
    revision: u64,
    pub port: u16,
    pub upstream: String,
    pub database: String,
    pub user: String,
    pub password: String,
    pub state: SessionState,
    pub(crate) testing: Arc<AtomicBool>,
    pub current_test: Option<String>,
    pub touched_tables: HashSet<String>,
    /// Touched tables that may have changed/deleted baseline rows.
    pub restore_tables: HashSet<String>,
    /// Whether fixture restore must traverse every FK edge.
    pub restore_all_dependents: bool,
    /// Number of client database connections currently attached to the proxy.
    pub connected_connections: usize,
    pub connected_at: Option<std::time::Instant>,
    /// Token to cancel the proxy task
    pub cancel_token: Option<CancellationToken>,
    /// PostgreSQL search_path for cleanup queries
    pub search_path: Option<String>,
    /// Tables to exclude from cleanup or use PK caching
    /// Key: normalized table name, Value: configuration
    pub except_tables: HashMap<String, ExceptTableConfig>,
    table_aliases: HashMap<String, String>,
    /// PK cache for tables with cached: true (built after setup)
    pub pk_cache: Option<Arc<PkCache>>,
    /// Whether setup has been completed (required before tests)
    pub setup_completed: bool,
    /// Whether SQL tracking is bypassed for diagnostic benchmarking.
    pub passthrough: bool,
}

impl Session {
    pub fn new(params: CreateSessionParams) -> Self {
        Self {
            token: Uuid::new_v4(),
            revision: 0,
            port: params.port,
            upstream: params.upstream,
            database: params.database,
            user: params.user,
            password: params.password,
            state: SessionState::Pending,
            testing: Arc::new(AtomicBool::new(false)),
            current_test: None,
            touched_tables: HashSet::new(),
            restore_tables: HashSet::new(),
            restore_all_dependents: false,
            connected_connections: 0,
            connected_at: None,
            cancel_token: None,
            search_path: params.search_path,
            except_tables: params.except_tables,
            table_aliases: HashMap::new(),
            pk_cache: None,
            setup_completed: false,
            passthrough: params.passthrough,
        }
    }

    pub(crate) fn setup_revision(&self) -> (Uuid, u64) {
        (self.token, self.revision)
    }

    pub(crate) fn cleanup_tables(&self) -> (Vec<String>, Vec<String>) {
        let mut ordinary = Vec::new();
        let mut cached = Vec::new();
        for table in &self.touched_tables {
            match self.except_tables.get(table) {
                Some(config) if config.cached => cached.push(table.clone()),
                Some(_) => {}
                None => ordinary.push(table.clone()),
            }
        }
        (ordinary, cached)
    }

    /// Get the session key (for use as identifier)
    pub fn key(&self) -> String {
        self.port.to_string()
    }
}

/// Session manager - shared state for all sessions
/// Uses DashMap for fine-grained locking (different sessions can be accessed concurrently)
#[derive(Debug, Default)]
pub struct SessionManager {
    sessions: DashMap<String, Session>,
}

// Own the count from accept through task destruction, even if the task
// is aborted before its first poll or the listener fails.
pub(crate) struct ConnectionGuard {
    sessions: SharedSessionManager,
    key: String,
    token: Uuid,
}

impl Drop for ConnectionGuard {
    fn drop(&mut self) {
        self.sessions.disconnect(&self.key, Some(self.token));
    }
}

impl SessionManager {
    pub fn new() -> Self {
        Self {
            sessions: DashMap::new(),
        }
    }

    /// Create a new session for the given port
    pub fn create_session(&self, params: CreateSessionParams) -> Result<(), SessionError> {
        self.create_session_with_token(params).map(|_| ())
    }

    pub(crate) fn create_session_with_token(
        &self,
        params: CreateSessionParams,
    ) -> Result<Uuid, SessionError> {
        let key = params.port.to_string();
        // Use entry API to atomically check and insert
        match self.sessions.entry(key.clone()) {
            dashmap::Entry::Occupied(_) => Err(SessionError::AddrInUse(key)),
            dashmap::Entry::Vacant(entry) => {
                let session = Session::new(params);
                let token = session.token;
                entry.insert(session);
                Ok(token)
            }
        }
    }

    /// Get session state by key (returns cloned state info for read-only access)
    pub fn get_state(&self, key: &str) -> Option<SessionState> {
        self.sessions.get(key).map(|s| s.state)
    }

    /// Check if SQL tracking is bypassed for this session.
    pub fn passthrough_enabled(&self, key: &str) -> bool {
        self.sessions
            .get(key)
            .map(|s| s.passthrough)
            .unwrap_or(false)
    }

    pub(crate) fn read_session<T>(&self, key: &str, read: impl FnOnce(&Session) -> T) -> Option<T> {
        self.sessions.get(key).map(|session| read(&session))
    }

    /// Get a session snapshot. The PK baseline is shared with active readers.
    pub fn get_session_info(&self, key: &str) -> Option<SessionInfo> {
        self.read_session(key, |s| SessionInfo {
            port: s.port,
            state: s.state,
            current_test: s.current_test.clone(),
            upstream: s.upstream.clone(),
            database: s.database.clone(),
            user: s.user.clone(),
            password: s.password.clone(),
            search_path: s.search_path.clone(),
            pk_cache: s.pk_cache.clone(),
            except_tables: s.except_tables.clone(),
            touched_tables: s.touched_tables.iter().cloned().collect(),
            restore_tables: s.restore_tables.iter().cloned().collect(),
            restore_all_dependents: s.restore_all_dependents,
            connected_connections: s.connected_connections,
        })
    }

    /// Remove session
    pub fn remove(&self, key: &str) -> Option<Session> {
        self.sessions.remove(key).map(|(_, s)| s)
    }

    pub(crate) fn remove_with_token(&self, key: &str, token: Uuid) -> Option<Session> {
        self.sessions
            .remove_if(key, |_, session| session.token == token)
            .map(|(_, session)| session)
    }

    pub(crate) fn track_connection(
        self: &Arc<Self>,
        key: &str,
    ) -> Result<ConnectionGuard, SessionError> {
        let token = self.connect(key)?;
        Ok(ConnectionGuard {
            sessions: self.clone(),
            key: key.to_owned(),
            token,
        })
    }

    /// Mark session as connected (called when DB connection established)
    pub fn on_connected(&self, key: &str) -> Result<(), SessionError> {
        self.connect(key).map(|_| ())
    }

    fn connect(&self, key: &str) -> Result<Uuid, SessionError> {
        let mut session = self
            .sessions
            .get_mut(key)
            .ok_or_else(|| SessionError::NotFound(key.to_string()))?;
        session.connected_connections += 1;
        if session.connected_connections == 1 {
            session.connected_at = Some(std::time::Instant::now());
        }
        if session.state == SessionState::Pending {
            session.state = SessionState::Connected;
        }
        Ok(session.token)
    }

    /// Mark session as disconnected (called when DB connection closed)
    /// Does nothing if session not found (may have been deleted during shutdown)
    pub fn on_disconnected(&self, key: &str) {
        self.disconnect(key, None);
    }

    fn disconnect(&self, key: &str, token: Option<Uuid>) {
        if let Some(mut session) = self.sessions.get_mut(key) {
            // A closing connection may outlive its session and port.
            if token.is_some_and(|token| token != session.token) {
                return;
            }
            session.connected_connections = session.connected_connections.saturating_sub(1);
            if session.connected_connections == 0 {
                session.connected_at = None;
                if session.state == SessionState::Connected {
                    session.state = SessionState::Pending;
                }
            }
            // A test remains Testing even if its last connection is released.
            // This lets read-only tests end normally and preserves dirty tables
            // for cleanup until the lifecycle hook calls end_test.
        }
        // Session not found is expected during shutdown - no logging needed
    }

    /// Start a test
    pub fn start_test(&self, key: &str, test_name: String) -> Result<(), SessionError> {
        let mut session = self
            .sessions
            .get_mut(key)
            .ok_or_else(|| SessionError::NotFound(key.to_string()))?;

        // Require setup to be completed before starting tests
        if !session.setup_completed {
            return Err(SessionError::SetupNotCompleted(key.to_string()));
        }

        // Reject if previous test's tables were not cleaned up
        if !session.touched_tables.is_empty() {
            return Err(SessionError::DirtyState(key.to_string()));
        }

        if session.connected_connections == 0 {
            return Err(SessionError::NotConnected(key.to_string()));
        }

        match session.state {
            SessionState::Pending => Err(SessionError::NotConnected(key.to_string())),
            SessionState::Testing => Err(SessionError::TestInProgress(key.to_string())),
            SessionState::Connected => {
                session.revision += 1;
                session.state = SessionState::Testing;
                session.current_test = Some(test_name);
                session.testing.store(true, Ordering::Release);
                Ok(())
            }
        }
    }

    /// End a test (cleanup will be performed separately)
    /// Also works from Pending state if there are dirty tables (e.g., after disconnect)
    /// Returns (tables_for_delete, tables_for_pk_cleanup)
    /// - tables_for_delete: tables to DELETE FROM (not in except_tables)
    /// - tables_for_pk_cleanup: tables to clean with PK cache (cached: true in except_tables)
    pub fn end_test(&self, key: &str) -> Result<(Vec<String>, Vec<String>), SessionError> {
        self.end_test_with(key, |_, tables, pk_tables| (tables, pk_tables))
    }

    /// Capture cleanup metadata under the same lock as the test state transition.
    pub(crate) fn end_test_with<T>(
        &self,
        key: &str,
        snapshot: impl FnOnce(&Session, Vec<String>, Vec<String>) -> T,
    ) -> Result<T, SessionError> {
        let mut session = self
            .sessions
            .get_mut(key)
            .ok_or_else(|| SessionError::NotFound(key.to_string()))?;

        // Require setup to be completed
        if !session.setup_completed {
            return Err(SessionError::SetupNotCompleted(key.to_string()));
        }

        if session.state != SessionState::Testing && session.touched_tables.is_empty() {
            return Err(SessionError::NoTestInProgress(key.to_string()));
        }

        let (tables_for_delete, tables_for_pk_cleanup) = session.cleanup_tables();

        if session.state == SessionState::Testing {
            session.testing.store(false, Ordering::Release);
            session.state = if session.connected_connections == 0 {
                SessionState::Pending
            } else {
                SessionState::Connected
            };
        }
        session.current_test = None;
        // Keep the tables and restore flags available until cleanup succeeds.
        Ok(snapshot(&session, tables_for_delete, tables_for_pk_cleanup))
    }

    /// Mark cleanup as successful
    pub fn cleanup_succeeded(&self, key: &str) {
        if let Some(mut session) = self.sessions.get_mut(key) {
            session.touched_tables.clear();
            session.restore_tables.clear();
            session.restore_all_dependents = false;
        }
    }

    /// Record a table modification and all cleanup/restoration metadata while
    /// holding the session shard lock once.
    ///
    /// Tables that are completely excluded (in except_tables with
    /// `cached: false`) are ignored.
    pub fn record_modification<'a>(
        &self,
        key: &str,
        table: impl Into<Cow<'a, str>>,
        requires_restore: bool,
        restore_all_dependents: bool,
    ) {
        if let Some(mut session) = self.sessions.get_mut(key) {
            if session.state == SessionState::Testing {
                let table = table.into();
                let table = match session.table_aliases.get(table.as_ref()) {
                    Some(name) => Cow::Owned(name.clone()),
                    None => table,
                };
                if let Some(config) = session.except_tables.get(table.as_ref()) {
                    if !config.cached {
                        return;
                    }
                }

                if requires_restore && !session.restore_tables.contains(table.as_ref()) {
                    session.restore_tables.insert(table.as_ref().to_owned());
                }
                if !session.touched_tables.contains(table.as_ref()) {
                    session.touched_tables.insert(table.into_owned());
                }
                session.restore_all_dependents |= restore_all_dependents;
            }
        }
    }

    #[cfg(test)]
    pub fn touch_table(&self, key: &str, table: String) {
        self.record_modification(key, table, false, false);
    }

    #[cfg(test)]
    pub fn mark_restore_table(&self, key: &str, table: String) {
        if let Some(mut session) = self.sessions.get_mut(key) {
            if session.state == SessionState::Testing {
                session.restore_tables.insert(table);
            }
        }
    }

    #[cfg(test)]
    pub fn mark_restore_all_dependents(&self, key: &str) {
        if let Some(mut session) = self.sessions.get_mut(key) {
            if session.state == SessionState::Testing {
                session.restore_all_dependents = true;
            }
        }
    }

    /// Set cancel token for a session
    pub fn set_cancel_token(&self, key: &str, token: CancellationToken) {
        if let Some(mut session) = self.sessions.get_mut(key) {
            session.cancel_token = Some(token);
        }
    }

    /// Take cancel token from a session (for cancellation)
    pub fn take_cancel_token(&self, key: &str) -> Option<CancellationToken> {
        self.sessions
            .get_mut(key)
            .and_then(|mut s| s.cancel_token.take())
    }

    // Never install a snapshot over another setup, a test that started during
    // DB I/O, or a new session that reused the same port.
    pub(crate) fn commit_setup(
        &self,
        key: &str,
        revision: (Uuid, u64),
        exceptions: HashMap<String, ExceptTableConfig>,
        aliases: HashMap<String, String>,
        cache: PkCache,
    ) -> Result<(), SessionError> {
        let mut session = self
            .sessions
            .get_mut(key)
            .ok_or_else(|| SessionError::NotFound(key.to_owned()))?;
        if session.setup_revision() != revision {
            return Err(SessionError::SetupConflict(key.to_owned()));
        }
        session.except_tables = exceptions;
        session.table_aliases = aliases;
        session.pk_cache = (!cache.is_empty()).then(|| Arc::new(cache));
        session.setup_completed = true;
        session.revision += 1;
        Ok(())
    }

    /// Set PK cache for a session
    pub fn set_pk_cache(&self, key: &str, cache: PkCache) {
        if let Some(mut session) = self.sessions.get_mut(key) {
            session.pk_cache = Some(Arc::new(cache));
        }
    }

    /// Mark setup as completed
    pub fn set_setup_completed(&self, key: &str) {
        if let Some(mut session) = self.sessions.get_mut(key) {
            session.setup_completed = true;
        }
    }
}

/// Session info for API responses (cloned data to avoid holding locks)
#[derive(Debug, Clone)]
pub struct SessionInfo {
    pub port: u16,
    pub state: SessionState,
    pub current_test: Option<String>,
    pub upstream: String,
    pub database: String,
    pub user: String,
    pub password: String,
    pub search_path: Option<String>,
    pub pk_cache: Option<Arc<PkCache>>,
    pub except_tables: HashMap<String, ExceptTableConfig>,
    pub touched_tables: Vec<String>,
    pub restore_tables: Vec<String>,
    pub restore_all_dependents: bool,
    pub connected_connections: usize,
}

#[derive(Debug, thiserror::Error)]
pub enum SessionError {
    #[error("Session {0} changed during setup")]
    SetupConflict(String),
    #[error("Address {0} is already in use")]
    AddrInUse(String),
    #[error("Session not found for {0}")]
    NotFound(String),
    #[error("No DB connection established for {0}")]
    NotConnected(String),
    #[error("Test already in progress for {0}")]
    TestInProgress(String),
    #[error("No test in progress for {0}")]
    NoTestInProgress(String),
    #[error("Previous test not cleaned up for {0}, call /end first")]
    DirtyState(String),
    #[error("Setup not completed for {0}, call /setup first")]
    SetupNotCompleted(String),
}

pub type SharedSessionManager = Arc<SessionManager>;

pub fn create_session_manager() -> SharedSessionManager {
    Arc::new(SessionManager::new())
}

#[cfg(test)]
mod tests {
    mod model;

    use super::*;

    fn create_test_session(manager: &SessionManager, port: u16) {
        let key = port.to_string();
        manager
            .create_session(CreateSessionParams {
                port,
                upstream: "127.0.0.1:3306".to_string(),
                database: "test_db".to_string(),
                user: "user".to_string(),
                password: "pass".to_string(),
                search_path: None,
                except_tables: HashMap::new(),
                passthrough: false,
            })
            .unwrap();
        // Most session tests exercise post-setup lifecycle behavior.
        manager.set_setup_completed(&key);
    }

    fn create_test_session_without_setup(manager: &SessionManager, port: u16) {
        manager
            .create_session(CreateSessionParams {
                port,
                upstream: "127.0.0.1:3306".to_string(),
                database: "test_db".to_string(),
                user: "user".to_string(),
                password: "pass".to_string(),
                search_path: None,
                except_tables: HashMap::new(),
                passthrough: false,
            })
            .unwrap();
    }

    #[test]
    fn test_session_state_transitions() {
        let manager = SessionManager::new();
        create_test_session(&manager, 5000);

        // Initial state is Pending
        assert_eq!(manager.get_state("5000"), Some(SessionState::Pending));

        // Pending -> Connected
        manager.on_connected("5000").unwrap();
        assert_eq!(manager.get_state("5000"), Some(SessionState::Connected));

        // Connected -> Testing
        manager.start_test("5000", "test1".to_string()).unwrap();
        assert_eq!(manager.get_state("5000"), Some(SessionState::Testing));
        assert_eq!(
            manager.get_session_info("5000").unwrap().current_test,
            Some("test1".to_string())
        );

        // Testing -> Connected (via end_test)
        manager.end_test("5000").unwrap();
        assert_eq!(manager.get_state("5000"), Some(SessionState::Connected));
        assert_eq!(manager.get_session_info("5000").unwrap().current_test, None);
    }

    #[test]
    fn test_start_test_requires_setup_completed() {
        let manager = SessionManager::new();
        create_test_session_without_setup(&manager, 5001);
        manager.on_connected("5001").unwrap();

        // Cannot start test without setup
        let err = manager.start_test("5001", "test".to_string()).unwrap_err();
        assert!(matches!(err, SessionError::SetupNotCompleted(_)));

        // After setup, can start test
        manager.set_setup_completed("5001");
        manager.start_test("5001", "test".to_string()).unwrap();
    }

    #[test]
    fn test_start_test_requires_connected_state() {
        let manager = SessionManager::new();
        create_test_session(&manager, 5002);

        // Cannot start test in Pending state
        let err = manager.start_test("5002", "test".to_string()).unwrap_err();
        assert!(matches!(err, SessionError::NotConnected(_)));

        // Connect and start test
        manager.on_connected("5002").unwrap();
        manager.start_test("5002", "test".to_string()).unwrap();

        // Cannot start another test while one is in progress
        let err = manager.start_test("5002", "test2".to_string()).unwrap_err();
        assert!(matches!(err, SessionError::TestInProgress(_)));
    }

    #[test]
    fn test_dirty_state_prevents_new_test() {
        let manager = SessionManager::new();
        create_test_session(&manager, 5003);
        manager.on_connected("5003").unwrap();

        // Start test and touch a table
        manager.start_test("5003", "test1".to_string()).unwrap();
        manager.touch_table("5003", "users".to_string());

        // End test but don't call cleanup_succeeded
        manager.end_test("5003").unwrap();

        // Cannot start new test - dirty state
        let err = manager.start_test("5003", "test2".to_string()).unwrap_err();
        assert!(matches!(err, SessionError::DirtyState(_)));

        // After cleanup_succeeded, can start new test
        manager.cleanup_succeeded("5003");
        manager.start_test("5003", "test2".to_string()).unwrap();
    }

    #[test]
    fn test_end_test_after_last_connection_closes_with_dirty_tables() {
        let manager = SessionManager::new();
        create_test_session(&manager, 5004);
        manager.on_connected("5004").unwrap();

        // Start test and touch a table
        manager.start_test("5004", "test1".to_string()).unwrap();
        manager.touch_table("5004", "users".to_string());

        // Disconnecting the last client must not erase the active test.
        manager.on_disconnected("5004");
        assert_eq!(manager.get_state("5004"), Some(SessionState::Testing));

        // Cleanup remains possible and transitions to Pending.
        let (tables_for_delete, _) = manager.end_test("5004").unwrap();
        assert_eq!(tables_for_delete, vec!["users".to_string()]);
        assert_eq!(manager.get_state("5004"), Some(SessionState::Pending));
    }

    #[test]
    fn old_connection_guard_cannot_disconnect_a_reused_port() {
        let sessions = create_session_manager();
        create_test_session(&sessions, 5015);
        let old = sessions.track_connection("5015").unwrap();
        sessions.remove("5015");
        create_test_session(&sessions, 5015);
        sessions.on_connected("5015").unwrap();
        drop(old);
        assert_eq!(
            sessions
                .get_session_info("5015")
                .unwrap()
                .connected_connections,
            1
        );
    }

    #[test]
    fn test_multiple_connections_share_one_session_lifecycle() {
        let manager = SessionManager::new();
        create_test_session(&manager, 5015);

        manager.on_connected("5015").unwrap();
        manager.on_connected("5015").unwrap();
        let info = manager.get_session_info("5015").unwrap();
        assert_eq!(info.connected_connections, 2);
        assert_eq!(info.state, SessionState::Connected);

        manager
            .start_test("5015", "concurrent".to_string())
            .unwrap();
        manager.touch_table("5015", "accounts".to_string());

        manager.on_disconnected("5015");
        let info = manager.get_session_info("5015").unwrap();
        assert_eq!(info.connected_connections, 1);
        assert_eq!(info.state, SessionState::Testing);

        manager.on_disconnected("5015");
        let info = manager.get_session_info("5015").unwrap();
        assert_eq!(info.connected_connections, 0);
        assert_eq!(info.state, SessionState::Testing);

        let (tables, _) = manager.end_test("5015").unwrap();
        assert_eq!(tables, vec!["accounts".to_string()]);
        assert_eq!(manager.get_state("5015"), Some(SessionState::Pending));
    }

    #[test]
    fn test_read_only_test_can_end_after_last_connection_closes() {
        let manager = SessionManager::new();
        create_test_session(&manager, 5016);
        manager.on_connected("5016").unwrap();
        manager.start_test("5016", "read only".to_string()).unwrap();
        manager.on_disconnected("5016");

        let (tables, pk_tables) = manager.end_test("5016").unwrap();
        assert!(tables.is_empty());
        assert!(pk_tables.is_empty());
        assert_eq!(manager.get_state("5016"), Some(SessionState::Pending));
    }

    #[test]
    fn test_end_test_from_pending_without_dirty_tables_fails() {
        let manager = SessionManager::new();
        create_test_session(&manager, 5005);

        // Cannot end test in Pending state without dirty tables
        let err = manager.end_test("5005").unwrap_err();
        assert!(matches!(err, SessionError::NoTestInProgress(_)));
    }

    #[test]
    fn test_touch_table_only_during_testing() {
        let manager = SessionManager::new();
        create_test_session(&manager, 5006);
        manager.on_connected("5006").unwrap();

        // Touch table in Connected state - should be ignored
        manager.touch_table("5006", "users".to_string());
        // We can't directly check touched_tables anymore, but we can verify via end_test

        // Touch table in Testing state - should be recorded
        manager.start_test("5006", "test".to_string()).unwrap();
        manager.touch_table("5006", "users".to_string());
        manager.touch_table("5006", "orders".to_string());

        // Verify by checking end_test returns the tables
        let (tables_for_delete, _) = manager.end_test("5006").unwrap();
        assert_eq!(tables_for_delete.len(), 2);
    }

    #[test]
    fn test_record_modification_updates_all_tracking_metadata() {
        let manager = SessionManager::new();
        create_test_session(&manager, 5017);
        manager.on_connected("5017").unwrap();
        manager.start_test("5017", "test".to_string()).unwrap();

        manager.record_modification("5017", "accounts".to_string(), true, true);

        let info = manager.get_session_info("5017").unwrap();
        assert_eq!(info.touched_tables, vec!["accounts".to_string()]);
        assert_eq!(info.restore_tables, vec!["accounts".to_string()]);
        assert!(info.restore_all_dependents);
    }

    #[test]
    fn test_record_modification_ignores_fully_excluded_table_metadata() {
        let manager = SessionManager::new();
        let mut except_tables = HashMap::new();
        except_tables.insert("audit_log".to_string(), ExceptTableConfig { cached: false });
        manager
            .create_session(CreateSessionParams {
                port: 5018,
                upstream: "127.0.0.1:3306".to_string(),
                database: "test_db".to_string(),
                user: "user".to_string(),
                password: "pass".to_string(),
                search_path: None,
                except_tables,
                passthrough: false,
            })
            .unwrap();
        manager.set_setup_completed("5018");
        manager.on_connected("5018").unwrap();
        manager.start_test("5018", "test".to_string()).unwrap();

        manager.record_modification("5018", "audit_log".to_string(), true, true);

        let info = manager.get_session_info("5018").unwrap();
        assert!(info.touched_tables.is_empty());
        assert!(info.restore_tables.is_empty());
        assert!(!info.restore_all_dependents);
    }

    #[test]
    fn test_except_tables_completely_excluded() {
        let manager = SessionManager::new();

        // Create session with except_tables (cached: false = completely excluded)
        let mut except_tables = HashMap::new();
        except_tables.insert("locales".to_string(), ExceptTableConfig { cached: false });
        except_tables.insert(
            "currencies".to_string(),
            ExceptTableConfig { cached: false },
        );

        manager
            .create_session(CreateSessionParams {
                port: 5007,
                upstream: "127.0.0.1:3306".to_string(),
                database: "test_db".to_string(),
                user: "user".to_string(),
                password: "pass".to_string(),
                search_path: None,
                except_tables,
                passthrough: false,
            })
            .unwrap();
        manager.set_setup_completed("5007");
        manager.on_connected("5007").unwrap();
        manager.start_test("5007", "test".to_string()).unwrap();

        // Touch multiple tables including completely excluded ones
        manager.touch_table("5007", "users".to_string());
        manager.touch_table("5007", "locales".to_string()); // Should be ignored
        manager.touch_table("5007", "orders".to_string());
        manager.touch_table("5007", "currencies".to_string()); // Should be ignored

        // end_test should return only tables for DELETE FROM (not in except_tables)
        let (tables_for_delete, tables_for_pk_cleanup) = manager.end_test("5007").unwrap();
        assert_eq!(tables_for_delete.len(), 2);
        assert!(tables_for_delete.contains(&"users".to_string()));
        assert!(tables_for_delete.contains(&"orders".to_string()));
        assert!(tables_for_pk_cleanup.is_empty());
    }

    #[test]
    fn test_except_tables_with_pk_caching() {
        let manager = SessionManager::new();

        // Create session with except_tables (cached: true = use PK caching)
        let mut except_tables = HashMap::new();
        except_tables.insert("locales".to_string(), ExceptTableConfig { cached: true });
        except_tables.insert(
            "schema_migrations".to_string(),
            ExceptTableConfig { cached: false },
        );

        manager
            .create_session(CreateSessionParams {
                port: 5008,
                upstream: "127.0.0.1:3306".to_string(),
                database: "test_db".to_string(),
                user: "user".to_string(),
                password: "pass".to_string(),
                search_path: None,
                except_tables,
                passthrough: false,
            })
            .unwrap();
        manager.set_setup_completed("5008");
        manager.on_connected("5008").unwrap();
        manager.start_test("5008", "test".to_string()).unwrap();

        // Touch tables
        manager.touch_table("5008", "users".to_string());
        manager.touch_table("5008", "locales".to_string()); // cached: true - should be tracked
        manager.touch_table("5008", "schema_migrations".to_string()); // cached: false - ignored

        // end_test should separate tables correctly
        let (tables_for_delete, tables_for_pk_cleanup) = manager.end_test("5008").unwrap();
        assert_eq!(tables_for_delete, vec!["users".to_string()]);
        assert_eq!(tables_for_pk_cleanup, vec!["locales".to_string()]);
    }

    #[test]
    fn test_addr_already_in_use() {
        let manager = SessionManager::new();
        create_test_session(&manager, 5009);

        // Cannot create another session on same port
        let err = manager
            .create_session(CreateSessionParams {
                port: 5009,
                upstream: "127.0.0.1:3306".to_string(),
                database: "test_db".to_string(),
                user: "user".to_string(),
                password: "pass".to_string(),
                search_path: None,
                except_tables: HashMap::new(),
                passthrough: false,
            })
            .unwrap_err();
        assert!(matches!(err, SessionError::AddrInUse(_)));
    }

    #[test]
    fn test_session_not_found() {
        let manager = SessionManager::new();

        assert!(manager.get_state("9999").is_none());

        let err = manager.on_connected("9999").unwrap_err();
        assert!(matches!(err, SessionError::NotFound(_)));

        let err = manager.start_test("9999", "test".to_string()).unwrap_err();
        assert!(matches!(err, SessionError::NotFound(_)));

        let err = manager.end_test("9999").unwrap_err();
        assert!(matches!(err, SessionError::NotFound(_)));
    }

    #[test]
    fn test_remove_session() {
        let manager = SessionManager::new();
        create_test_session(&manager, 5010);

        assert!(manager.get_state("5010").is_some());
        let removed = manager.remove("5010");
        assert!(removed.is_some());
        assert!(manager.get_state("5010").is_none());
    }

    #[test]
    fn test_set_pk_cache() {
        let manager = SessionManager::new();
        create_test_session(&manager, 5011);

        assert!(manager.get_session_info("5011").unwrap().pk_cache.is_none());

        let cache = HashMap::new();
        manager.set_pk_cache("5011", cache);

        let first = manager.get_session_info("5011").unwrap().pk_cache.unwrap();
        let second = manager.get_session_info("5011").unwrap().pk_cache.unwrap();
        assert!(Arc::ptr_eq(&first, &second));
    }

    #[test]
    fn test_end_test_requires_setup_completed() {
        let manager = SessionManager::new();
        create_test_session_without_setup(&manager, 5012);

        let err = manager.end_test("5012").unwrap_err();
        assert!(matches!(err, SessionError::SetupNotCompleted(_)));
    }

    #[test]
    fn test_end_test_recovers_from_connected_dirty_state() {
        let manager = SessionManager::new();
        create_test_session(&manager, 5013);
        manager.on_connected("5013").unwrap();
        manager.start_test("5013", "test".to_string()).unwrap();
        manager.touch_table("5013", "users".to_string());

        manager.on_disconnected("5013");
        manager.on_connected("5013").unwrap();

        let (tables_for_delete, tables_for_pk_cleanup) = manager.end_test("5013").unwrap();
        assert_eq!(tables_for_delete, vec!["users".to_string()]);
        assert!(tables_for_pk_cleanup.is_empty());
    }

    #[test]
    fn test_missing_session_mutations_are_noops() {
        let manager = SessionManager::new();
        let token = CancellationToken::new();

        manager.on_disconnected("missing");
        manager.cleanup_succeeded("missing");
        manager.touch_table("missing", "users".to_string());
        manager.mark_restore_table("missing", "users".to_string());
        manager.set_cancel_token("missing", token);
        manager.set_pk_cache("missing", HashMap::new());
        manager.set_setup_completed("missing");

        assert!(manager.take_cancel_token("missing").is_none());
        assert!(manager.get_session_info("missing").is_none());
    }

    #[test]
    fn test_restore_tables_are_tracked_and_cleared_with_cleanup() {
        let manager = SessionManager::new();
        create_test_session(&manager, 5014);
        manager.on_connected("5014").unwrap();
        manager.start_test("5014", "test".to_string()).unwrap();

        manager.touch_table("5014", "inserts".to_string());
        manager.touch_table("5014", "updates".to_string());
        manager.mark_restore_table("5014", "updates".to_string());
        manager.mark_restore_all_dependents("5014");

        let info = manager.get_session_info("5014").unwrap();
        assert_eq!(info.restore_tables, vec!["updates".to_string()]);
        assert!(info.restore_all_dependents);

        manager.cleanup_succeeded("5014");
        assert!(manager
            .get_session_info("5014")
            .unwrap()
            .restore_tables
            .is_empty());
        assert!(
            !manager
                .get_session_info("5014")
                .unwrap()
                .restore_all_dependents
        );
    }

    #[test]
    fn test_cancel_token_can_be_taken_once() {
        let manager = SessionManager::new();
        create_test_session(&manager, 5014);
        manager.set_cancel_token("5014", CancellationToken::new());

        assert!(manager.take_cancel_token("5014").is_some());
        assert!(manager.take_cancel_token("5014").is_none());
    }
}
