//! HTTP API for session management

mod cleanup;
mod handlers;
mod leases;
mod types;

pub use types::{
    ApiError, CreateSessionRequest, CreateSessionResponse, EndTestResponse, ErrorResponse,
    SessionStatusResponse, StartTestRequest, TestResource,
};

use axum::{extract::State, routing::get, routing::post, Router};
use std::sync::Arc;

use crate::engine::{DatabaseType, QueryExecutor, WireProtocol};
use crate::session::{Session, SharedSessionManager};

/// Application state shared with handlers
pub struct AppState {
    pub sessions: SharedSessionManager,
    pub protocol: Arc<dyn WireProtocol>,
    pub executor: Arc<dyn QueryExecutor>,
    pub db_type: DatabaseType,
}

impl AppState {
    fn connection_url(&self, session: &Session) -> String {
        self.db_type.connection_url(
            &session.user,
            &session.password,
            &session.upstream,
            &session.database,
        )
    }
}

/// Create the API router
pub fn create_router(state: Arc<AppState>) -> Router {
    Router::new()
        .merge(leases::routes())
        .route("/sessions", post(handlers::create_session))
        .route(
            "/sessions/{port}",
            get(handlers::get_session).delete(handlers::delete_session),
        )
        .route("/sessions/{port}/setup", post(handlers::setup_session))
        .route(
            "/sessions/{port}/test",
            post(handlers::start_test).delete(handlers::end_test),
        )
        .route("/sessions/{port}/test/end", post(handlers::end_test))
        // Health check
        .route("/healthz", get(health_check))
        .with_state(state)
}

pub(crate) const DB_TYPE_HEADER: &str = "rewindly-db-type";

async fn health_check(State(state): State<Arc<AppState>>) -> impl axum::response::IntoResponse {
    (
        [
            (DB_TYPE_HEADER, state.db_type.as_str()),
            (handlers::SETUP_HEADER, "1"),
        ],
        "ok",
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use axum::body::{to_bytes, Body};
    use axum::http::{Request, StatusCode};
    use std::collections::HashSet;
    use std::sync::atomic::{AtomicBool, Ordering};
    use tower::ServiceExt;

    use crate::engine::mysql::MySqlProtocol;
    use crate::pk_cache::{ExceptTableConfig, PkCache, PkColumnInfo, TableBaseline};
    use crate::session::SessionManager;
    use std::collections::HashMap;

    /// Mock executor that can be configured to fail
    struct MockExecutor {
        should_fail: AtomicBool,
        lease_delay: Option<std::time::Duration>,
        cleaned: std::sync::Mutex<Vec<(bool, Vec<String>)>>,
    }

    impl MockExecutor {
        fn new(should_fail: bool) -> Self {
            Self {
                should_fail: AtomicBool::new(should_fail),
                lease_delay: None,
                cleaned: Default::default(),
            }
        }
    }

    #[async_trait]
    impl QueryExecutor for MockExecutor {
        async fn cleanup_tables(
            &self,
            _connection_url: &str,
            tables: &[String],
            _search_path: Option<&str>,
        ) -> anyhow::Result<()> {
            self.cleaned.lock().unwrap().push((false, tables.to_vec()));
            if self.should_fail.load(Ordering::SeqCst) {
                Err(anyhow::anyhow!("Mock cleanup failure"))
            } else {
                Ok(())
            }
        }

        async fn list_tables(
            &self,
            _connection_url: &str,
            _search_path: Option<&str>,
        ) -> anyhow::Result<Vec<String>> {
            Ok(vec![])
        }

        async fn get_pk_columns(
            &self,
            _connection_url: &str,
            _table: &str,
            _search_path: Option<&str>,
        ) -> anyhow::Result<Vec<PkColumnInfo>> {
            if let Some(delay) = self.lease_delay {
                tokio::time::sleep(delay).await;
                return Ok(vec![PkColumnInfo {
                    name: "id".into(),
                    data_type: "int".into(),
                    column_type: None,
                }]);
            }
            Ok(vec![])
        }

        async fn cache_table_baseline(
            &self,
            _connection_url: &str,
            _table: &str,
            _pk_columns: &[PkColumnInfo],
            _search_path: Option<&str>,
        ) -> anyhow::Result<TableBaseline> {
            Ok(TableBaseline::new(vec![], HashSet::new()))
        }

        async fn cleanup_with_pk_cache(
            &self,
            _connection_url: &str,
            tables: &[String],
            _pk_cache: &PkCache,
            _search_path: Option<&str>,
        ) -> anyhow::Result<()> {
            if let Some(delay) = self.lease_delay {
                tokio::time::sleep(delay).await;
            }
            self.cleaned.lock().unwrap().push((true, tables.to_vec()));
            if self.should_fail.load(Ordering::SeqCst) {
                Err(anyhow::anyhow!("Mock PK cleanup failure"))
            } else {
                Ok(())
            }
        }
    }

    pub(super) fn lease_test_state(delay: std::time::Duration) -> Arc<AppState> {
        let mut executor = MockExecutor::new(false);
        executor.lease_delay = Some(delay);
        create_test_state(Arc::new(executor))
    }

    fn create_test_state(executor: Arc<dyn QueryExecutor>) -> Arc<AppState> {
        let sessions = Arc::new(SessionManager::new());
        let protocol: Arc<dyn WireProtocol> = Arc::new(MySqlProtocol);
        Arc::new(AppState {
            sessions,
            protocol,
            executor,
            db_type: DatabaseType::MySQL,
        })
    }

    fn create_session_params(port: u16) -> crate::session::CreateSessionParams {
        crate::session::CreateSessionParams {
            port,
            upstream: "127.0.0.1:3306".to_string(),
            database: "test_db".to_string(),
            user: String::new(),
            password: String::new(),
            search_path: None,
            except_tables: HashMap::<String, ExceptTableConfig>::new(),
            passthrough: false,
        }
    }

    #[tokio::test]
    async fn leases_are_exclusive_and_quarantine_failed_workers() {
        let app = create_router(create_test_state(Arc::new(MockExecutor::new(false))));
        let request = |path: &str, token: &str, size: u16| {
            app.clone().oneshot(
                Request::post(format!("/pools/demo/{path}"))
                    .header("content-type", "application/json")
                    .header("rewindly-lease", token)
                    .body(Body::from(serde_json::json!({
                        "size":size,"engine":"mysql","database":"test","upstream":"localhost:3306",
                        "user":"test","password":""
                    }).to_string()))
                    .unwrap(),
            )
        };

        let response = request("acquire", "", 1).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), 4096).await.unwrap();
        let lease: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(lease["database"], "test_0");
        assert_eq!(lease["setup"], true);
        let token = lease["token"].as_str().unwrap();

        for (path, key, size, status) in [
            ("acquire", "", 1, StatusCode::CONFLICT),
            ("acquire", "", 2, StatusCode::BAD_REQUEST),
            ("destroy", "", 2, StatusCode::BAD_REQUEST),
            ("destroy", "", 1, StatusCode::CONFLICT),
            ("0/renew", token, 1, StatusCode::NO_CONTENT),
            ("0/discard", "", 1, StatusCode::PRECONDITION_FAILED),
            ("0/release", token, 1, StatusCode::CONFLICT),
            ("0/discard", token, 1, StatusCode::NO_CONTENT),
            ("0/renew", token, 1, StatusCode::PRECONDITION_FAILED),
            ("acquire", "", 1, StatusCode::SERVICE_UNAVAILABLE),
            ("destroy", "", 1, StatusCode::NO_CONTENT),
            ("destroy", "", 1, StatusCode::NO_CONTENT),
        ] {
            let response =
                tokio::time::timeout(std::time::Duration::from_secs(5), request(path, key, size))
                    .await
                    .unwrap_or_else(|_| panic!("{path} timed out"))
                    .unwrap();
            assert_eq!(response.status(), status, "{path}");
        }
    }

    #[tokio::test]
    async fn health_reports_engine_and_setup_support() {
        let proxy = create_router(create_test_state(Arc::new(MockExecutor::new(false))));
        let mut postgres = create_test_state(Arc::new(MockExecutor::new(false)));
        Arc::get_mut(&mut postgres).unwrap().db_type = DatabaseType::PostgreSQL;
        for (router, engine) in [
            (proxy, "mysql"),
            (create_router(postgres), "postgres"),
            (crate::sqlite::create_router(), "sqlite"),
        ] {
            let response = router
                .oneshot(Request::get("/healthz").body(Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(
                response.headers().contains_key(handlers::SETUP_HEADER),
                engine != "sqlite"
            );
            assert_eq!(response.headers()[DB_TYPE_HEADER], engine);
            assert_eq!(to_bytes(response.into_body(), 2).await.unwrap(), "ok");
        }
    }

    #[tokio::test]
    async fn setup_merges_exceptions_and_rejects_stale_commits() {
        let state = create_test_state(Arc::new(MockExecutor::new(false)));
        let mut params = create_session_params(19990);
        params
            .except_tables
            .insert("seeds".into(), ExceptTableConfig { cached: false });
        state.sessions.create_session(params).unwrap();
        let app = create_router(state.clone());
        let setup = |body: &'static str| {
            app.clone().oneshot(
                Request::post("/sessions/19990/setup")
                    .body(Body::from(body))
                    .unwrap(),
            )
        };
        assert_eq!(setup("").await.unwrap().status(), StatusCode::NO_CONTENT);
        let revision = state
            .sessions
            .read_session("19990", |s| s.setup_revision())
            .unwrap();
        let response = setup(r#"{"except_tables":{"accounts":{"cached":true}}}"#)
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::NO_CONTENT);
        assert_eq!(response.headers()[handlers::SETUP_HEADER], "1");
        assert!(state
            .sessions
            .commit_setup(
                "19990",
                revision,
                HashMap::new(),
                HashMap::new(),
                PkCache::default()
            )
            .is_err());
        assert_eq!(
            setup(r#"{"except_tables":[]}"#).await.unwrap().status(),
            StatusCode::BAD_REQUEST
        );
        let info = state.sessions.get_session_info("19990").unwrap();
        assert!(info.except_tables[&state.protocol.normalize_raw_table_name("accounts")].cached);
        assert!(!info.except_tables["seeds"].cached);
    }

    #[tokio::test]
    async fn setup_rejects_active_test_and_pending_cleanup_until_retry_succeeds() {
        let executor = Arc::new(MockExecutor::new(true));
        let state = create_test_state(executor.clone());
        let sessions = &state.sessions;
        let key = "19989";
        sessions
            .create_session(create_session_params(19989))
            .unwrap();
        sessions.set_setup_completed(key);
        sessions.on_connected(key).unwrap();
        sessions.start_test(key, "example".into()).unwrap();
        let app = create_router(state.clone());
        let post = |path: &str, body: &'static str| {
            app.clone().oneshot(
                Request::post(format!("/sessions/{key}/{path}"))
                    .body(Body::from(body))
                    .unwrap(),
            )
        };

        // No writes yet: Testing alone must prevent a new baseline.
        assert_eq!(
            post("setup", "").await.unwrap().status(),
            StatusCode::CONFLICT
        );
        sessions.touch_table(key, "users".into());
        sessions.on_disconnected(key);
        assert_eq!(
            post("test/end", "").await.unwrap().status(),
            StatusCode::INTERNAL_SERVER_ERROR
        );

        // The test has ended, but its cleanup failed.
        let overrides = r#"{"except_tables":{"accounts":{"cached":true}}}"#;
        assert_eq!(
            post("setup", overrides).await.unwrap().status(),
            StatusCode::CONFLICT
        );
        let info = sessions.get_session_info(key).unwrap();
        assert_eq!(info.state, crate::session::SessionState::Pending);
        assert_eq!(info.touched_tables, ["users"]);
        assert!(info.except_tables.is_empty());

        executor.should_fail.store(false, Ordering::SeqCst);
        assert_eq!(post("test/end", "").await.unwrap().status(), StatusCode::OK);
        assert_eq!(
            post("setup", overrides).await.unwrap().status(),
            StatusCode::NO_CONTENT
        );
    }

    #[tokio::test]
    async fn test_end_test_cleanup_failure_returns_500() {
        let executor = Arc::new(MockExecutor::new(true));
        let state = create_test_state(executor);

        // Setup session with dirty tables
        state
            .sessions
            .create_session(create_session_params(19999))
            .unwrap();
        state.sessions.set_setup_completed("19999");
        state.sessions.on_connected("19999").unwrap();
        state
            .sessions
            .start_test("19999", "test1".to_string())
            .unwrap();
        state.sessions.touch_table("19999", "users".to_string());

        let app = create_router(state);
        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/sessions/19999/test/end")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
    }

    #[tokio::test]
    async fn test_legacy_delete_end_test_route_returns_not_found() {
        let state = create_test_state(Arc::new(MockExecutor::new(false)));
        let app = create_router(state);

        let response = app
            .oneshot(
                Request::builder()
                    .method("DELETE")
                    .uri("/sessions/19999/test")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }

    fn create_request(port: u16) -> Request<Body> {
        Request::post("/sessions")
            .header("content-type", "application/json")
            .body(Body::from(serde_json::json!({"port": port}).to_string()))
            .unwrap()
    }

    #[tokio::test]
    async fn failed_bind_rolls_back_session_reservation() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let state = create_test_state(Arc::new(MockExecutor::new(false)));
        let app = create_router(state.clone());
        let response = app.oneshot(create_request(port)).await.unwrap();
        assert_eq!(response.status(), StatusCode::CONFLICT);
        assert!(state.sessions.get_state(&port.to_string()).is_none());
    }

    #[tokio::test]
    async fn duplicate_create_preserves_original_session_token() {
        let app = create_router(create_test_state(Arc::new(MockExecutor::new(false))));
        // Let the OS assign a free listener port while using 0 as the session key.
        let created = app.clone().oneshot(create_request(0)).await.unwrap();
        assert_eq!(created.status(), StatusCode::CREATED);
        let token = &created.headers()["rewindly-session-token"];
        let duplicate = app.clone().oneshot(create_request(0)).await.unwrap();
        assert_eq!(duplicate.status(), StatusCode::CONFLICT);
        let delete = Request::delete("/sessions/0")
            .header("rewindly-session-token", token)
            .body(Body::empty())
            .unwrap();
        assert_eq!(
            app.oneshot(delete).await.unwrap().status(),
            StatusCode::NO_CONTENT
        );
    }

    #[tokio::test]
    async fn test_delete_session_token_protects_reused_port() {
        let state = create_test_state(Arc::new(MockExecutor::new(false)));
        let app = create_router(Arc::clone(&state));
        let create = || {
            state
                .sessions
                .create_session_with_token(create_session_params(19994))
                .unwrap()
        };
        let delete = |token: uuid::Uuid| {
            app.clone().oneshot(
                Request::delete("/sessions/19994")
                    .header("rewindly-session-token", token.to_string())
                    .body(Body::empty())
                    .unwrap(),
            )
        };

        let first_token = create();
        assert_eq!(
            delete(first_token).await.unwrap().status(),
            StatusCode::NO_CONTENT
        );
        assert_eq!(
            delete(first_token).await.unwrap().status(),
            StatusCode::PRECONDITION_FAILED
        );

        let second_token = create();
        assert_ne!(first_token, second_token);
        assert_eq!(
            delete(first_token).await.unwrap().status(),
            StatusCode::PRECONDITION_FAILED
        );
        assert_eq!(
            delete(second_token).await.unwrap().status(),
            StatusCode::NO_CONTENT
        );
    }

    #[tokio::test]
    async fn test_delete_session_cleanup_failure_returns_204() {
        let executor = Arc::new(MockExecutor::new(true));
        let state = create_test_state(executor);

        state
            .sessions
            .create_session(create_session_params(19998))
            .unwrap();
        state.sessions.set_setup_completed("19998");
        state.sessions.on_connected("19998").unwrap();
        state
            .sessions
            .start_test("19998", "test1".to_string())
            .unwrap();
        state.sessions.touch_table("19998", "users".to_string());

        let app = create_router(state);
        let response = app
            .oneshot(
                Request::builder()
                    .method("DELETE")
                    .uri("/sessions/19998")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::NO_CONTENT);
    }

    #[tokio::test]
    async fn test_disconnect_then_end_test_cleans_up() {
        let executor = Arc::new(MockExecutor::new(false));
        let sessions = Arc::new(SessionManager::new());
        let protocol: Arc<dyn WireProtocol> = Arc::new(MySqlProtocol);

        sessions
            .create_session(create_session_params(19997))
            .unwrap();
        sessions.set_setup_completed("19997");
        sessions.on_connected("19997").unwrap();
        sessions.start_test("19997", "test1".to_string()).unwrap();
        sessions.touch_table("19997", "users".to_string());
        sessions.on_disconnected("19997");

        let state = Arc::new(AppState {
            sessions: sessions.clone(),
            protocol,
            executor,
            db_type: DatabaseType::MySQL,
        });
        let app = create_router(state);

        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/sessions/19997/test/end")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);

        // Verify cleanup succeeded by checking we can start a new test
        sessions.on_connected("19997").unwrap();
        sessions.start_test("19997", "test2".to_string()).unwrap();
    }

    #[tokio::test]
    async fn test_end_test_returns_metadata_before_cleanup_clears_it() {
        let executor = Arc::new(MockExecutor::new(false));
        let state = create_test_state(executor);

        state
            .sessions
            .create_session(create_session_params(19995))
            .unwrap();
        state.sessions.set_setup_completed("19995");
        state.sessions.on_connected("19995").unwrap();
        state
            .sessions
            .start_test("19995", "test1".to_string())
            .unwrap();
        state
            .sessions
            .mark_restore_table("19995", "profiles".to_string());
        state.sessions.mark_restore_all_dependents("19995");

        let app = create_router(state.clone());
        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/sessions/19995/test/end")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json["restore_tables"], serde_json::json!(["profiles"]));
        assert_eq!(json["restore_all_dependents"], true);

        let info = state.sessions.get_session_info("19995").unwrap();
        assert!(info.restore_tables.is_empty());
        assert!(!info.restore_all_dependents);
    }

    #[tokio::test]
    async fn test_dirty_state_blocks_start_test() {
        let executor = Arc::new(MockExecutor::new(false));
        let state = create_test_state(executor);

        state
            .sessions
            .create_session(create_session_params(19996))
            .unwrap();
        state.sessions.set_setup_completed("19996");
        state.sessions.on_connected("19996").unwrap();
        state
            .sessions
            .start_test("19996", "test1".to_string())
            .unwrap();
        state.sessions.touch_table("19996", "users".to_string());
        let _ = state.sessions.end_test("19996");
        // Don't call cleanup_succeeded

        let app = create_router(state);
        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/sessions/19996/test")
                    .header("Content-Type", "application/json")
                    .body(Body::from(r#"{"name":"test2"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::CONFLICT);
    }

    #[tokio::test]
    async fn test_get_session_returns_empty_tables_initially() {
        let executor = Arc::new(MockExecutor::new(false));
        let state = create_test_state(executor);

        state
            .sessions
            .create_session(create_session_params(19995))
            .unwrap();
        state.sessions.set_setup_completed("19995");
        state.sessions.on_connected("19995").unwrap();
        state.sessions.on_connected("19995").unwrap();

        let app = create_router(state);
        let response = app
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/sessions/19995")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);

        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();

        assert_eq!(json["tables"], serde_json::json!([]));
        assert_eq!(json["connected_connections"], 2);
    }

    #[tokio::test]
    async fn test_delete_session_preserves_excluded_and_cached_baselines() {
        let executor = Arc::new(MockExecutor::new(false));
        let state = create_test_state(executor.clone());
        let mut params = create_session_params(19993);
        params.except_tables = [
            ("cached".to_owned(), ExceptTableConfig { cached: true }),
            ("missing".to_owned(), ExceptTableConfig { cached: true }),
            ("excluded".to_owned(), ExceptTableConfig { cached: false }),
        ]
        .into();
        state.sessions.create_session(params).unwrap();
        state.sessions.set_pk_cache(
            "19993",
            [(
                "cached".to_owned(),
                TableBaseline::new(vec![], HashSet::new()),
            )]
            .into(),
        );
        state.sessions.set_setup_completed("19993");
        state.sessions.on_connected("19993").unwrap();
        state
            .sessions
            .start_test("19993", "delete".to_owned())
            .unwrap();
        for table in ["ordinary", "cached", "missing", "excluded"] {
            state.sessions.touch_table("19993", table.to_owned());
        }

        let response = create_router(state)
            .oneshot(
                Request::builder()
                    .method("DELETE")
                    .uri("/sessions/19993")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::NO_CONTENT);
        assert_eq!(
            *executor.cleaned.lock().unwrap(),
            [
                (false, vec!["ordinary".to_owned()]),
                (true, vec!["cached".to_owned()]),
            ]
        );
    }

    #[tokio::test]
    async fn test_get_session_returns_touched_tables() {
        let executor = Arc::new(MockExecutor::new(false));
        let state = create_test_state(executor);

        state
            .sessions
            .create_session(create_session_params(19994))
            .unwrap();
        state.sessions.set_setup_completed("19994");
        state.sessions.on_connected("19994").unwrap();
        state
            .sessions
            .start_test("19994", "test1".to_string())
            .unwrap();

        // Touch some tables
        state.sessions.touch_table("19994", "users".to_string());
        state.sessions.touch_table("19994", "orders".to_string());
        state
            .sessions
            .mark_restore_table("19994", "orders".to_string());

        let app = create_router(state);
        let response = app
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/sessions/19994")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);

        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();

        let tables = json["tables"].as_array().unwrap();
        assert_eq!(tables.len(), 2, "Should have 2 touched tables");
        // Tables are from a HashSet so order is not guaranteed
        let table_names: HashSet<&str> = tables.iter().map(|v| v.as_str().unwrap()).collect();
        assert!(table_names.contains("users"));
        assert!(table_names.contains("orders"));

        assert_eq!(json["restore_tables"], serde_json::json!(["orders"]));
        assert_eq!(json["restore_all_dependents"], false);
    }
}
