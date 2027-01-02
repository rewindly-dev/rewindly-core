//! Integration tests for PostgreSQL support
//!
//! Run with:
//!   REWINDLY_TEST_POSTGRES=1 cargo test --test postgres_integration -- --test-threads=1
//!
//! Environment variables:
//!   REWINDLY_TEST_POSTGRES=1         - Enable PostgreSQL integration tests
//!   REWINDLY_TEST_POSTGRES_HOST      - Upstream PostgreSQL host (default: 127.0.0.1)
//!   REWINDLY_TEST_POSTGRES_PORT      - Upstream PostgreSQL port (default: 5432)
//!   REWINDLY_TEST_POSTGRES_USER      - PostgreSQL user (default: rewindly)
//!   REWINDLY_TEST_POSTGRES_PASSWORD  - PostgreSQL password (default: rewindly)
//!   REWINDLY_TEST_POSTGRES_ADMIN_URL - Superuser connection for the cyclic FK fallback test
//!
//! Note: HOST/PORT only affect the upstream database connection. Proxy connections
//! always use 127.0.0.1 with test-specific ports since the proxy runs locally.
//!
//! Requires PostgreSQL running (use `docker compose up -d postgres`)

use rewindlyd::engine::postgres::PostgresExecutor;
use rewindlyd::engine::QueryExecutor;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::sleep;
use tokio_postgres::NoTls;

fn require_database() {
    assert_eq!(
        std::env::var("REWINDLY_TEST_POSTGRES").as_deref(),
        Ok("1"),
        "set REWINDLY_TEST_POSTGRES=1 for a disposable database"
    );
}

fn postgres_host() -> String {
    std::env::var("REWINDLY_TEST_POSTGRES_HOST").unwrap_or_else(|_| "127.0.0.1".to_string())
}

fn postgres_port() -> u16 {
    std::env::var("REWINDLY_TEST_POSTGRES_PORT")
        .ok()
        .and_then(|p| p.parse().ok())
        .unwrap_or(5432)
}

fn postgres_user() -> String {
    std::env::var("REWINDLY_TEST_POSTGRES_USER").unwrap_or_else(|_| "rewindly".to_string())
}

fn postgres_password() -> String {
    std::env::var("REWINDLY_TEST_POSTGRES_PASSWORD").unwrap_or_else(|_| "rewindly".to_string())
}

async fn setup_test_table(client: &tokio_postgres::Client) -> Result<(), tokio_postgres::Error> {
    client
        .execute("DROP TABLE IF EXISTS test_users", &[])
        .await?;
    client
        .execute(
            "CREATE TABLE test_users (
                id SERIAL PRIMARY KEY,
                name VARCHAR(255) NOT NULL
            )",
            &[],
        )
        .await?;
    Ok(())
}

async fn count_rows(client: &tokio_postgres::Client) -> Result<i64, tokio_postgres::Error> {
    let row = client
        .query_one("SELECT COUNT(*) FROM test_users", &[])
        .await?;
    Ok(row.get(0))
}

async fn assert_writer_rows(client: &tokio_postgres::Client, expected: i64) {
    assert_eq!(count_rows(client).await.unwrap(), expected);
    let second = client
        .query_one("SELECT COUNT(*) FROM rewindly_second_writer", &[])
        .await
        .unwrap();
    assert_eq!(second.get::<_, i64>(0), expected);
}

struct TestServer {
    http_port: u16,
    _handle: tokio::task::JoinHandle<()>,
}

impl TestServer {
    async fn start(http_port: u16) -> Self {
        use rewindlyd::api::{create_router, AppState};
        use rewindlyd::engine::postgres::PostgresEngine;
        use rewindlyd::engine::DatabaseType;
        use rewindlyd::session::create_session_manager;

        let engine = PostgresEngine::new();
        let sessions = create_session_manager();

        let app_state = Arc::new(AppState {
            sessions,
            protocol: engine.protocol,
            executor: engine.executor,
            db_type: DatabaseType::PostgreSQL,
        });

        let router = create_router(app_state);
        let listener = tokio::net::TcpListener::bind(format!("127.0.0.1:{}", http_port))
            .await
            .unwrap();

        let handle = tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });

        sleep(Duration::from_millis(50)).await;

        Self {
            http_port,
            _handle: handle,
        }
    }

    async fn create_session(&self, proxy_port: u16, upstream_port: u16) -> Result<(), String> {
        let client = reqwest::Client::new();
        let res = client
            .post(format!("http://127.0.0.1:{}/sessions", self.http_port))
            .json(&serde_json::json!({
                "port": proxy_port,
                "upstream": format!("{}:{}", postgres_host(), upstream_port),
                "database": "rewindly_test",
                "user": postgres_user(),
                "password": postgres_password()
            }))
            .send()
            .await
            .map_err(|e| e.to_string())?;

        let status = res.status();
        if status.is_success() {
            sleep(Duration::from_millis(50)).await;
            Ok(())
        } else {
            let body = res.text().await.unwrap_or_default();
            Err(format!("Failed to create session: {} - {}", status, body))
        }
    }

    async fn setup_session(&self, proxy_port: u16) -> Result<(), String> {
        let client = reqwest::Client::new();
        let res = client
            .post(format!(
                "http://127.0.0.1:{}/sessions/{}/setup",
                self.http_port, proxy_port
            ))
            .send()
            .await
            .map_err(|e| e.to_string())?;

        if res.status().is_success() {
            Ok(())
        } else {
            let body = res.text().await.unwrap_or_default();
            Err(format!("Failed to setup session: {}", body))
        }
    }

    async fn start_test(&self, proxy_port: u16, test_name: &str) -> Result<(), String> {
        let client = reqwest::Client::new();
        let res = client
            .post(format!(
                "http://127.0.0.1:{}/sessions/{}/test",
                self.http_port, proxy_port
            ))
            .json(&serde_json::json!({"name": test_name}))
            .send()
            .await
            .map_err(|e| e.to_string())?;

        if res.status().is_success() {
            Ok(())
        } else {
            let body = res.text().await.unwrap_or_default();
            Err(format!("Failed to start test: {}", body))
        }
    }

    async fn end_test(&self, proxy_port: u16) -> Result<(), String> {
        self.end_test_response(proxy_port).await.map(|_| ())
    }

    async fn end_test_response(&self, proxy_port: u16) -> Result<serde_json::Value, String> {
        let client = reqwest::Client::new();
        let res = client
            .post(format!(
                "http://127.0.0.1:{}/sessions/{}/test/end",
                self.http_port, proxy_port
            ))
            .send()
            .await
            .map_err(|e| e.to_string())?;

        if res.status().is_success() {
            res.json().await.map_err(|error| error.to_string())
        } else {
            let body = res.text().await.unwrap_or_default();
            Err(format!("Failed to end test: {}", body))
        }
    }

    async fn get_session(&self, proxy_port: u16) -> Result<serde_json::Value, (u16, String)> {
        let client = reqwest::Client::new();
        let res = client
            .get(format!(
                "http://127.0.0.1:{}/sessions/{}",
                self.http_port, proxy_port
            ))
            .send()
            .await
            .map_err(|e| (0, e.to_string()))?;

        let status = res.status().as_u16();
        if res.status().is_success() {
            let json = res.json().await.map_err(|e| (status, e.to_string()))?;
            Ok(json)
        } else {
            let body = res.text().await.unwrap_or_default();
            Err((status, body))
        }
    }

    async fn delete_session(&self, proxy_port: u16) -> Result<(), (u16, String)> {
        let client = reqwest::Client::new();
        let res = client
            .delete(format!(
                "http://127.0.0.1:{}/sessions/{}",
                self.http_port, proxy_port
            ))
            .send()
            .await
            .map_err(|e| (0, e.to_string()))?;

        let status = res.status().as_u16();
        if res.status().is_success() {
            Ok(())
        } else {
            let body = res.text().await.unwrap_or_default();
            Err((status, body))
        }
    }

    /// Poll session state until it becomes Connected (max 5 seconds)
    async fn wait_for_connected(&self, proxy_port: u16) {
        for _ in 0..50 {
            if let Ok(session) = self.get_session(proxy_port).await {
                if session["state"] == "connected" {
                    return;
                }
            }
            sleep(Duration::from_millis(100)).await;
        }
        panic!("Timeout waiting for session {} to connect", proxy_port);
    }

    async fn start_test_raw(&self, proxy_port: u16, test_name: &str) -> (u16, String) {
        let client = reqwest::Client::new();
        let res = client
            .post(format!(
                "http://127.0.0.1:{}/sessions/{}/test",
                self.http_port, proxy_port
            ))
            .json(&serde_json::json!({"name": test_name}))
            .send()
            .await
            .unwrap();

        let status = res.status().as_u16();
        let body = res.text().await.unwrap_or_default();
        (status, body)
    }

    async fn create_session_raw(&self, proxy_port: u16, upstream_port: u16) -> (u16, String) {
        let client = reqwest::Client::new();
        let res = client
            .post(format!("http://127.0.0.1:{}/sessions", self.http_port))
            .json(&serde_json::json!({
                "port": proxy_port,
                "upstream": format!("{}:{}", postgres_host(), upstream_port),
                "database": "rewindly_test",
                "user": postgres_user(),
                "password": postgres_password()
            }))
            .send()
            .await
            .unwrap();

        let status = res.status().as_u16();
        let body = res.text().await.unwrap_or_default();
        (status, body)
    }

    async fn create_session_with_search_path(
        &self,
        proxy_port: u16,
        upstream_port: u16,
        search_path: &str,
    ) -> Result<(), String> {
        let client = reqwest::Client::new();
        let res = client
            .post(format!("http://127.0.0.1:{}/sessions", self.http_port))
            .json(&serde_json::json!({
                "port": proxy_port,
                "upstream": format!("{}:{}", postgres_host(), upstream_port),
                "database": "rewindly_test",
                "user": postgres_user(),
                "password": postgres_password(),
                "search_path": search_path
            }))
            .send()
            .await
            .map_err(|e| e.to_string())?;

        let status = res.status();
        if status.is_success() {
            sleep(Duration::from_millis(50)).await;
            Ok(())
        } else {
            let body = res.text().await.unwrap_or_default();
            Err(format!("Failed to create session: {} - {}", status, body))
        }
    }

    async fn create_session_with_except_tables(
        &self,
        proxy_port: u16,
        upstream_port: u16,
        except_tables: serde_json::Value,
    ) -> Result<(), String> {
        let client = reqwest::Client::new();
        let res = client
            .post(format!("http://127.0.0.1:{}/sessions", self.http_port))
            .json(&serde_json::json!({
                "port": proxy_port,
                "upstream": format!("{}:{}", postgres_host(), upstream_port),
                "database": "rewindly_test",
                "user": postgres_user(),
                "password": postgres_password(),
                "except_tables": except_tables
            }))
            .send()
            .await
            .map_err(|e| e.to_string())?;

        let status = res.status();
        if status.is_success() {
            sleep(Duration::from_millis(50)).await;
            Ok(())
        } else {
            let body = res.text().await.unwrap_or_default();
            Err(format!("Failed to create session: {} - {}", status, body))
        }
    }

    async fn create_session_with_search_path_and_except_tables(
        &self,
        proxy_port: u16,
        upstream_port: u16,
        search_path: &str,
        except_tables: serde_json::Value,
    ) -> Result<(), String> {
        let client = reqwest::Client::new();
        let res = client
            .post(format!("http://127.0.0.1:{}/sessions", self.http_port))
            .json(&serde_json::json!({
                "port": proxy_port,
                "upstream": format!("{}:{}", postgres_host(), upstream_port),
                "database": "rewindly_test",
                "user": postgres_user(),
                "password": postgres_password(),
                "search_path": search_path,
                "except_tables": except_tables
            }))
            .send()
            .await
            .map_err(|e| e.to_string())?;

        let status = res.status();
        if status.is_success() {
            sleep(Duration::from_millis(50)).await;
            Ok(())
        } else {
            let body = res.text().await.unwrap_or_default();
            Err(format!("Failed to create session: {} - {}", status, body))
        }
    }

    async fn create_session_passthrough(
        &self,
        proxy_port: u16,
        upstream_port: u16,
    ) -> Result<(), String> {
        let client = reqwest::Client::new();
        let res = client
            .post(format!("http://127.0.0.1:{}/sessions", self.http_port))
            .json(&serde_json::json!({
                "port": proxy_port,
                "upstream": format!("{}:{}", postgres_host(), upstream_port),
                "database": "rewindly_test",
                "user": postgres_user(),
                "password": postgres_password(),
                "passthrough": true
            }))
            .send()
            .await
            .map_err(|e| e.to_string())?;

        let status = res.status();
        if status.is_success() {
            sleep(Duration::from_millis(50)).await;
            Ok(())
        } else {
            let body = res.text().await.unwrap_or_default();
            Err(format!("Failed to create session: {} - {}", status, body))
        }
    }
}

async fn connect_to_postgres(
    host: &str,
    port: u16,
) -> Result<tokio_postgres::Client, tokio_postgres::Error> {
    let conn_str = format!(
        "host={} port={} user={} password={} dbname=rewindly_test",
        host,
        port,
        postgres_user(),
        postgres_password()
    );
    let (client, connection) = tokio_postgres::connect(&conn_str, NoTls).await?;

    // Spawn the connection handler
    tokio::spawn(async move {
        if let Err(e) = connection.await {
            eprintln!("connection error: {}", e);
        }
    });

    Ok(client)
}

fn response_restores_table(response: &serde_json::Value, table: &str) -> bool {
    response["restore_tables"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(serde_json::Value::as_str)
        .any(|identifier| identifier.trim_matches('"').ends_with(table))
}

#[cfg_attr(not(test_postgres), ignore = "set REWINDLY_TEST_POSTGRES=1")]
#[tokio::test]
async fn test_simple_query_cleanup() {
    require_database();

    let postgres_upstream_port = postgres_port();
    let http_port = 16000;
    let proxy_port = 16001;

    // Start server
    let server = TestServer::start(http_port).await;

    // Create session
    server
        .create_session(proxy_port, postgres_upstream_port)
        .await
        .unwrap();

    // Connect directly to PostgreSQL to set up test table
    let direct_client = connect_to_postgres(&postgres_host(), postgres_upstream_port)
        .await
        .unwrap();
    setup_test_table(&direct_client).await.unwrap();

    // Connect through proxy
    let proxy_client = connect_to_postgres("127.0.0.1", proxy_port).await.unwrap();

    // Wait for connection to be established
    server.wait_for_connected(proxy_port).await;

    // Setup session (required before starting tests)
    server.setup_session(proxy_port).await.unwrap();

    // Start test via HTTP
    server
        .start_test(proxy_port, "test_simple_query")
        .await
        .unwrap();

    // Insert using simple query protocol
    proxy_client
        .execute("INSERT INTO test_users (name) VALUES ('Alice')", &[])
        .await
        .unwrap();
    proxy_client
        .execute("INSERT INTO test_users (name) VALUES ('Bob')", &[])
        .await
        .unwrap();

    // Verify rows exist
    assert_eq!(count_rows(&proxy_client).await.unwrap(), 2);

    // End test (should cleanup) via HTTP
    server.end_test(proxy_port).await.unwrap();

    // Verify cleanup
    let count = count_rows(&proxy_client).await.unwrap();
    assert_eq!(count, 0, "Expected 0 rows after cleanup, got {}", count);
}

#[cfg_attr(not(test_postgres), ignore = "set REWINDLY_TEST_POSTGRES=1")]
#[tokio::test]
async fn test_extended_query_cleanup() {
    require_database();

    let postgres_upstream_port = postgres_port();
    let http_port = 16100;
    let proxy_port = 16101;

    // Start server
    let server = TestServer::start(http_port).await;

    // Create session
    server
        .create_session(proxy_port, postgres_upstream_port)
        .await
        .unwrap();

    // Connect directly to PostgreSQL to set up test table
    let direct_client = connect_to_postgres(&postgres_host(), postgres_upstream_port)
        .await
        .unwrap();
    setup_test_table(&direct_client).await.unwrap();

    // Connect through proxy
    let proxy_client = connect_to_postgres("127.0.0.1", proxy_port).await.unwrap();

    // Wait for connection to be established
    server.wait_for_connected(proxy_port).await;

    // Setup session (required before starting tests)
    server.setup_session(proxy_port).await.unwrap();

    // Start test via HTTP
    server
        .start_test(proxy_port, "test_extended_query")
        .await
        .unwrap();

    // Insert using extended query protocol (prepared statements)
    proxy_client
        .execute("INSERT INTO test_users (name) VALUES ($1)", &[&"Charlie"])
        .await
        .unwrap();
    proxy_client
        .execute("INSERT INTO test_users (name) VALUES ($1)", &[&"Diana"])
        .await
        .unwrap();

    // Verify rows exist
    assert_eq!(count_rows(&proxy_client).await.unwrap(), 2);

    // End test (should cleanup) via HTTP
    server.end_test(proxy_port).await.unwrap();

    // Verify cleanup
    let count = count_rows(&proxy_client).await.unwrap();
    assert_eq!(count, 0, "Expected 0 rows after cleanup, got {}", count);
}

#[cfg_attr(not(test_postgres), ignore = "set REWINDLY_TEST_POSTGRES=1")]
#[tokio::test]
async fn test_case_insensitive_table_names() {
    require_database();

    let postgres_upstream_port = postgres_port();
    let http_port = 16200;
    let proxy_port = 16201;

    // Start server
    let server = TestServer::start(http_port).await;

    // Create session
    server
        .create_session(proxy_port, postgres_upstream_port)
        .await
        .unwrap();

    // Connect directly to PostgreSQL to set up test table
    let direct_client = connect_to_postgres(&postgres_host(), postgres_upstream_port)
        .await
        .unwrap();

    // Create table with lowercase name (as PostgreSQL normalizes)
    direct_client
        .execute("DROP TABLE IF EXISTS test_users", &[])
        .await
        .unwrap();
    direct_client
        .execute(
            "CREATE TABLE test_users (id SERIAL PRIMARY KEY, name VARCHAR(255))",
            &[],
        )
        .await
        .unwrap();

    // Connect through proxy
    let proxy_client = connect_to_postgres("127.0.0.1", proxy_port).await.unwrap();

    // Wait for connection to be established
    server.wait_for_connected(proxy_port).await;

    // Setup session (required before starting tests)
    server.setup_session(proxy_port).await.unwrap();

    // Start test
    server
        .start_test(proxy_port, "test_case_insensitive")
        .await
        .unwrap();

    // Insert using mixed case table name (unquoted - should be normalized to lowercase)
    proxy_client
        .execute("INSERT INTO Test_Users (name) VALUES ('Alice')", &[])
        .await
        .unwrap();
    proxy_client
        .execute("INSERT INTO TEST_USERS (name) VALUES ('Bob')", &[])
        .await
        .unwrap();

    // Verify rows exist
    assert_eq!(count_rows(&proxy_client).await.unwrap(), 2);

    // End test - should cleanup despite mixed case in INSERT statements
    server.end_test(proxy_port).await.unwrap();

    // Verify cleanup worked
    let count = count_rows(&proxy_client).await.unwrap();
    assert_eq!(
        count, 0,
        "Expected 0 rows after cleanup (case-insensitive), got {}",
        count
    );
}

// =============================================================================
// Control plane tests (no PostgreSQL required)
// =============================================================================

#[tokio::test]
async fn test_session_not_found() {
    let http_port = 16300;
    let server = TestServer::start(http_port).await;

    // GET non-existent session
    let err = server.get_session(29999).await.unwrap_err();
    assert_eq!(err.0, 404);
    assert!(err.1.contains("not found"));

    // DELETE non-existent session
    let err = server.delete_session(29999).await.unwrap_err();
    assert_eq!(err.0, 404);

    // Start test on non-existent session
    let (status, body) = server.start_test_raw(29999, "test").await;
    assert_eq!(status, 404);
    assert!(body.contains("not found"));
}

#[tokio::test]
async fn test_port_conflict() {
    let http_port = 16310;
    let proxy_port = 16311;
    let server = TestServer::start(http_port).await;

    // Create first session
    let (status, _) = server.create_session_raw(proxy_port, 5432).await;
    assert_eq!(status, 201);

    // Try to create second session on same port - should fail
    let (status, body) = server.create_session_raw(proxy_port, 5432).await;
    assert_eq!(status, 409);
    assert!(body.contains("Failed to bind port") || body.contains("already in use"));
}

#[tokio::test]
async fn test_start_test_requires_setup() {
    let http_port = 16320;
    let proxy_port = 16321;
    let server = TestServer::start(http_port).await;

    // Create session (no upstream connection yet)
    server.create_session(proxy_port, 59999).await.unwrap(); // Invalid upstream port

    // Check state is pending
    let session = server.get_session(proxy_port).await.unwrap();
    assert_eq!(session["state"], "pending");

    // Try to start test without calling setup - should fail with 412 (precondition failed)
    let (status, body) = server.start_test_raw(proxy_port, "test").await;
    assert_eq!(status, 412);
    assert!(body.contains("Setup not completed"));
}

#[tokio::test]
async fn test_delete_session() {
    let http_port = 16330;
    let proxy_port = 16331;
    let server = TestServer::start(http_port).await;

    // Create session
    server.create_session(proxy_port, 5432).await.unwrap();

    // Verify it exists
    let session = server.get_session(proxy_port).await.unwrap();
    assert_eq!(session["port"], proxy_port);

    // Delete session
    server.delete_session(proxy_port).await.unwrap();

    // Verify it's gone
    let err = server.get_session(proxy_port).await.unwrap_err();
    assert_eq!(err.0, 404);
}

#[cfg_attr(not(test_postgres), ignore = "set REWINDLY_TEST_POSTGRES=1")]
#[tokio::test]
async fn test_mixed_prepare_types() {
    require_database();

    let postgres_upstream_port = postgres_port();
    let http_port = 16400;
    let proxy_port = 16401;

    // Start server
    let server = TestServer::start(http_port).await;

    // Create session
    server
        .create_session(proxy_port, postgres_upstream_port)
        .await
        .unwrap();

    // Connect directly to PostgreSQL to set up test table
    let direct_client = connect_to_postgres(&postgres_host(), postgres_upstream_port)
        .await
        .unwrap();
    setup_test_table(&direct_client).await.unwrap();

    // Connect through proxy
    let proxy_client = connect_to_postgres("127.0.0.1", proxy_port).await.unwrap();

    // Wait for connection to be established
    server.wait_for_connected(proxy_port).await;

    // Setup session (required before starting tests)
    server.setup_session(proxy_port).await.unwrap();

    // Start test via HTTP
    server
        .start_test(proxy_port, "test_mixed_prepare_types")
        .await
        .unwrap();

    // Prepare both SELECT (non-modifying) and INSERT (modifying) statements.
    // Note: These are sequential (not pipelined), so this tests that both
    // prepare types work correctly through the proxy, but does not test
    // true interleaving scenarios (covered by unit tests).
    let _stmt1 = proxy_client
        .prepare("SELECT * FROM test_users WHERE id = $1")
        .await
        .unwrap();
    let stmt2 = proxy_client
        .prepare("INSERT INTO test_users (name) VALUES ($1)")
        .await
        .unwrap();

    // Execute the INSERT statement
    proxy_client.execute(&stmt2, &[&"Alice"]).await.unwrap();

    // Verify row exists
    assert_eq!(count_rows(&proxy_client).await.unwrap(), 1);

    // End test (should cleanup)
    server.end_test(proxy_port).await.unwrap();

    // Verify cleanup
    let count = count_rows(&proxy_client).await.unwrap();
    assert_eq!(count, 0, "Expected 0 rows after cleanup, got {}", count);
}

#[cfg_attr(not(test_postgres), ignore = "set REWINDLY_TEST_POSTGRES=1")]
#[tokio::test]
async fn test_dirty_state_prevents_new_test() {
    require_database();

    let postgres_upstream_port = postgres_port();
    let http_port = 16340;
    let proxy_port = 16341;

    let server = TestServer::start(http_port).await;

    // Create session
    server
        .create_session(proxy_port, postgres_upstream_port)
        .await
        .unwrap();

    // Connect directly to PostgreSQL to set up test table
    let direct_client = connect_to_postgres(&postgres_host(), postgres_upstream_port)
        .await
        .unwrap();
    setup_test_table(&direct_client).await.unwrap();

    // Connect through proxy
    let proxy_client = connect_to_postgres("127.0.0.1", proxy_port).await.unwrap();

    // Wait for connection to be established
    server.wait_for_connected(proxy_port).await;

    // Setup session (required before starting tests)
    server.setup_session(proxy_port).await.unwrap();

    // Start first test
    server.start_test(proxy_port, "test1").await.unwrap();

    // Insert data (touches table)
    proxy_client
        .execute("INSERT INTO test_users (name) VALUES ('Alice')", &[])
        .await
        .unwrap();

    // Try to start another test WITHOUT ending the first one - should fail
    let (status, body) = server.start_test_raw(proxy_port, "test2").await;
    assert_eq!(status, 409, "Starting test during active test should fail");
    // Error could be "Test in progress" or "not cleaned up" depending on state
    assert!(
        body.contains("in progress") || body.contains("not cleaned up"),
        "Error should indicate test conflict, got: {}",
        body
    );

    // End test - this performs cleanup
    server.end_test(proxy_port).await.unwrap();

    // Starting another test should succeed because end_test cleans up
    server.start_test(proxy_port, "test2").await.unwrap();

    // Clean up
    server.end_test(proxy_port).await.unwrap();
}

// =============================================================================
// SSL/GSSENC negotiation tests (no PostgreSQL required - tests proxy handshake)
// =============================================================================

use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[tokio::test]
async fn test_ssl_negotiation() {
    let http_port = 16500;
    let proxy_port = 16501;
    let server = TestServer::start(http_port).await;

    // Create session with fake upstream (we just test handshake, not full connection)
    server.create_session(proxy_port, 59999).await.unwrap();

    // Connect to proxy
    let mut stream = tokio::net::TcpStream::connect(format!("127.0.0.1:{}", proxy_port))
        .await
        .unwrap();

    // Send SSL request: [length: 4 = 8][code: 4 = 80877103]
    // 80877103 = 0x04D2162F
    let ssl_request: [u8; 8] = [0x00, 0x00, 0x00, 0x08, 0x04, 0xD2, 0x16, 0x2F];
    stream.write_all(&ssl_request).await.unwrap();

    // Read response - should be single byte 'N' (no SSL)
    let mut response = [0u8; 1];
    stream.read_exact(&mut response).await.unwrap();
    assert_eq!(response[0], b'N', "Expected 'N' response to SSL request");
}

#[tokio::test]
async fn test_gssenc_negotiation() {
    let http_port = 16510;
    let proxy_port = 16511;
    let server = TestServer::start(http_port).await;

    // Create session with fake upstream
    server.create_session(proxy_port, 59999).await.unwrap();

    // Connect to proxy
    let mut stream = tokio::net::TcpStream::connect(format!("127.0.0.1:{}", proxy_port))
        .await
        .unwrap();

    // Send GSSENC request: [length: 4 = 8][code: 4 = 80877104]
    // 80877104 = 0x04D21630
    let gssenc_request: [u8; 8] = [0x00, 0x00, 0x00, 0x08, 0x04, 0xD2, 0x16, 0x30];
    stream.write_all(&gssenc_request).await.unwrap();

    // Read response - should be single byte 'N' (no GSSENC)
    let mut response = [0u8; 1];
    stream.read_exact(&mut response).await.unwrap();
    assert_eq!(response[0], b'N', "Expected 'N' response to GSSENC request");
}

#[cfg_attr(not(test_postgres), ignore = "set REWINDLY_TEST_POSTGRES=1")]
#[tokio::test]
async fn test_ssl_then_startup_flow() {
    require_database();

    let postgres_upstream_port = postgres_port();
    let http_port = 16520;
    let proxy_port = 16521;
    let server = TestServer::start(http_port).await;

    // Create session with real upstream
    server
        .create_session(proxy_port, postgres_upstream_port)
        .await
        .unwrap();

    // Connect to proxy and manually perform SSL negotiation + startup on SAME socket
    let mut stream = tokio::net::TcpStream::connect(format!("127.0.0.1:{}", proxy_port))
        .await
        .unwrap();

    // Step 1: Send SSLRequest manually
    let ssl_request: [u8; 8] = [0x00, 0x00, 0x00, 0x08, 0x04, 0xD2, 0x16, 0x2F];
    stream.write_all(&ssl_request).await.unwrap();

    // Step 2: Read 'N' response
    let mut response = [0u8; 1];
    stream.read_exact(&mut response).await.unwrap();
    assert_eq!(response[0], b'N', "Expected 'N' response to SSL request");

    // Step 3: Build and send StartupMessage on the SAME socket
    // Format: [length: 4][protocol version: 4 = 196608 (3.0)][params...]
    let user = postgres_user();
    let database = "rewindly_test";

    // Build parameter block: "user\0{user}\0database\0{database}\0\0"
    let mut params = Vec::new();
    params.extend_from_slice(b"user\0");
    params.extend_from_slice(user.as_bytes());
    params.push(0);
    params.extend_from_slice(b"database\0");
    params.extend_from_slice(database.as_bytes());
    params.push(0);
    params.push(0); // terminating null

    // Total length = 4 (length) + 4 (protocol version) + params.len()
    let total_len = (4 + 4 + params.len()) as u32;

    let mut startup_msg = Vec::new();
    startup_msg.extend_from_slice(&total_len.to_be_bytes());
    startup_msg.extend_from_slice(&196608u32.to_be_bytes()); // Protocol 3.0
    startup_msg.extend_from_slice(&params);

    stream.write_all(&startup_msg).await.unwrap();

    // Step 4: Read server response - should be authentication request (not an error)
    // AuthenticationXXX messages start with 'R' (0x52)
    let mut msg_type = [0u8; 1];
    stream.read_exact(&mut msg_type).await.unwrap();

    assert_eq!(
        msg_type[0], b'R',
        "Expected authentication message 'R', got '{}'",
        msg_type[0] as char
    );

    // Success! The SSLRequest → 'N' → StartupMessage flow works on the same socket.
    // The proxy correctly forwarded the startup message to upstream after SSL rejection.
}

// =============================================================================
// Schema-qualified table name tests
// =============================================================================

async fn setup_public_schema_table(
    client: &tokio_postgres::Client,
) -> Result<(), tokio_postgres::Error> {
    // Use public schema (always exists) to test schema-qualified names
    client
        .execute("DROP TABLE IF EXISTS public.schema_test_users", &[])
        .await?;
    client
        .execute(
            "CREATE TABLE public.schema_test_users (
                id SERIAL PRIMARY KEY,
                name VARCHAR(255) NOT NULL
            )",
            &[],
        )
        .await?;
    Ok(())
}

async fn count_public_schema_table_rows(
    client: &tokio_postgres::Client,
) -> Result<i64, tokio_postgres::Error> {
    let row = client
        .query_one("SELECT COUNT(*) FROM public.schema_test_users", &[])
        .await?;
    Ok(row.get(0))
}

#[cfg_attr(not(test_postgres), ignore = "set REWINDLY_TEST_POSTGRES=1")]
#[tokio::test]
async fn test_schema_qualified_table_cleanup() {
    require_database();

    let postgres_upstream_port = postgres_port();
    let http_port = 16600;
    let proxy_port = 16601;

    // Start server
    let server = TestServer::start(http_port).await;

    // Create session
    server
        .create_session(proxy_port, postgres_upstream_port)
        .await
        .unwrap();

    // Connect directly to PostgreSQL to set up table in public schema
    let direct_client = connect_to_postgres(&postgres_host(), postgres_upstream_port)
        .await
        .unwrap();
    setup_public_schema_table(&direct_client).await.unwrap();

    // Connect through proxy
    let proxy_client = connect_to_postgres("127.0.0.1", proxy_port).await.unwrap();

    // Wait for connection to be established
    server.wait_for_connected(proxy_port).await;

    // Setup session (required before starting tests)
    server.setup_session(proxy_port).await.unwrap();

    // Start test
    server
        .start_test(proxy_port, "test_schema_qualified")
        .await
        .unwrap();

    // Insert using schema-qualified table name (public.table_name)
    proxy_client
        .execute(
            "INSERT INTO public.schema_test_users (name) VALUES ('Alice')",
            &[],
        )
        .await
        .unwrap();
    proxy_client
        .execute(
            "INSERT INTO public.schema_test_users (name) VALUES ('Bob')",
            &[],
        )
        .await
        .unwrap();

    // Verify rows exist
    assert_eq!(
        count_public_schema_table_rows(&proxy_client).await.unwrap(),
        2
    );

    // Check that the touched tables include the schema-qualified name (quoted)
    let session = server.get_session(proxy_port).await.unwrap();
    let tables = session["tables"].as_array().unwrap();
    assert_eq!(tables.len(), 1, "Should have exactly one touched table");
    // Table name must be quoted per README contract: "public"."schema_test_users"
    let table_name = tables[0].as_str().unwrap();
    assert_eq!(
        table_name, "\"public\".\"schema_test_users\"",
        "Table name should be quoted schema.table format, got: {}",
        table_name
    );

    // End test (should cleanup schema-qualified table)
    server.end_test(proxy_port).await.unwrap();

    // Verify cleanup worked
    let count = count_public_schema_table_rows(&proxy_client).await.unwrap();
    assert_eq!(
        count, 0,
        "Expected 0 rows after cleanup of schema-qualified table, got {}",
        count
    );
}

#[cfg_attr(not(test_postgres), ignore = "set REWINDLY_TEST_POSTGRES=1")]
#[tokio::test]
async fn test_schema_with_mixed_case_table() {
    require_database();

    let postgres_upstream_port = postgres_port();
    let http_port = 16610;
    let proxy_port = 16611;

    // Start server
    let server = TestServer::start(http_port).await;

    // Create session
    server
        .create_session(proxy_port, postgres_upstream_port)
        .await
        .unwrap();

    // Connect directly to PostgreSQL to set up table with quoted mixed-case name
    let direct_client = connect_to_postgres(&postgres_host(), postgres_upstream_port)
        .await
        .unwrap();

    // Create table with quoted mixed-case name in public schema
    direct_client
        .execute(r#"DROP TABLE IF EXISTS public."MixedCaseTable""#, &[])
        .await
        .unwrap();
    direct_client
        .execute(
            r#"CREATE TABLE public."MixedCaseTable" (
                id SERIAL PRIMARY KEY,
                name VARCHAR(255) NOT NULL
            )"#,
            &[],
        )
        .await
        .unwrap();

    // Connect through proxy
    let proxy_client = connect_to_postgres("127.0.0.1", proxy_port).await.unwrap();

    // Wait for connection to be established
    server.wait_for_connected(proxy_port).await;

    // Setup session (required before starting tests)
    server.setup_session(proxy_port).await.unwrap();

    // Start test
    server
        .start_test(proxy_port, "test_mixed_case")
        .await
        .unwrap();

    // Insert using schema + quoted mixed-case table name
    proxy_client
        .execute(
            r#"INSERT INTO public."MixedCaseTable" (name) VALUES ('Alice')"#,
            &[],
        )
        .await
        .unwrap();

    // Verify row exists
    let row = proxy_client
        .query_one(r#"SELECT COUNT(*) FROM public."MixedCaseTable""#, &[])
        .await
        .unwrap();
    let count: i64 = row.get(0);
    assert_eq!(count, 1);

    // Check that the touched tables have correct quoted format
    // public (unquoted) -> lowercase, "MixedCaseTable" (quoted) -> preserved
    let session = server.get_session(proxy_port).await.unwrap();
    let tables = session["tables"].as_array().unwrap();
    assert_eq!(tables.len(), 1, "Should have exactly one touched table");
    let table_name = tables[0].as_str().unwrap();
    assert_eq!(
        table_name, "\"public\".\"MixedCaseTable\"",
        "Table name should preserve mixed-case for quoted part, got: {}",
        table_name
    );

    // End test (should cleanup)
    server.end_test(proxy_port).await.unwrap();

    // Verify cleanup worked
    let row = proxy_client
        .query_one(r#"SELECT COUNT(*) FROM public."MixedCaseTable""#, &[])
        .await
        .unwrap();
    let count: i64 = row.get(0);
    assert_eq!(
        count, 0,
        "Expected 0 rows after cleanup of mixed-case table, got {}",
        count
    );
}

/// Tests that search_path affects cleanup for unqualified table names.
/// This simulates the Rails scenario where schema_search_path is set in database.yml
/// and queries use unqualified table names.
#[cfg_attr(not(test_postgres), ignore = "set REWINDLY_TEST_POSTGRES=1")]
#[tokio::test]
async fn test_search_path_affects_cleanup() {
    require_database();

    let postgres_upstream_port = postgres_port();
    let http_port = 16620;
    let proxy_port = 16621;

    // Connect directly to PostgreSQL to set up the schema
    let direct_client = connect_to_postgres(&postgres_host(), postgres_upstream_port)
        .await
        .unwrap();

    // Try to create a test schema - skip if permission denied
    let schema_name = "search_path_test_schema";
    let table_name = "unqualified_test";

    // Clean up any existing schema/table first
    let _ = direct_client
        .execute(
            &format!("DROP TABLE IF EXISTS {}.{}", schema_name, table_name),
            &[],
        )
        .await;
    let _ = direct_client
        .execute(&format!("DROP SCHEMA IF EXISTS {}", schema_name), &[])
        .await;

    // Try to create schema
    if let Err(e) = direct_client
        .execute(&format!("CREATE SCHEMA {}", schema_name), &[])
        .await
    {
        eprintln!(
            "Skipping test_search_path_affects_cleanup: cannot create schema ({})",
            e
        );
        return;
    }

    // Create a table in the non-public schema
    direct_client
        .execute(
            &format!(
                "CREATE TABLE {}.{} (
                    id SERIAL PRIMARY KEY,
                    name VARCHAR(255) NOT NULL
                )",
                schema_name, table_name
            ),
            &[],
        )
        .await
        .unwrap();

    // Start server
    let server = TestServer::start(http_port).await;

    // Create session WITH search_path set to include our schema
    server
        .create_session_with_search_path(
            proxy_port,
            postgres_upstream_port,
            &format!("{},public", schema_name),
        )
        .await
        .unwrap();

    // Connect through proxy
    let proxy_client = connect_to_postgres("127.0.0.1", proxy_port).await.unwrap();

    // Wait for connection to be established
    server.wait_for_connected(proxy_port).await;

    // Complete setup before starting the test lifecycle.
    server.setup_session(proxy_port).await.unwrap();

    // Set search_path on the proxy connection (simulates Rails schema_search_path)
    // This is what Rails does when schema_search_path is set in database.yml
    proxy_client
        .execute(&format!("SET search_path TO {}, public", schema_name), &[])
        .await
        .unwrap();

    // Start test
    server
        .start_test(proxy_port, "test_search_path")
        .await
        .unwrap();

    // Insert using UNQUALIFIED table name - resolves to our schema due to search_path
    proxy_client
        .execute(
            &format!("INSERT INTO {} (name) VALUES ('Alice')", table_name),
            &[],
        )
        .await
        .unwrap();
    proxy_client
        .execute(
            &format!("INSERT INTO {} (name) VALUES ('Bob')", table_name),
            &[],
        )
        .await
        .unwrap();

    // Verify rows exist (using qualified name to be sure we're checking the right table)
    let row = direct_client
        .query_one(
            &format!("SELECT COUNT(*) FROM {}.{}", schema_name, table_name),
            &[],
        )
        .await
        .unwrap();
    let count: i64 = row.get(0);
    assert_eq!(count, 2, "Should have 2 rows before cleanup");

    // End test - cleanup should use search_path to resolve unqualified table name
    server.end_test(proxy_port).await.unwrap();

    // Verify cleanup worked
    let row = direct_client
        .query_one(
            &format!("SELECT COUNT(*) FROM {}.{}", schema_name, table_name),
            &[],
        )
        .await
        .unwrap();
    let count: i64 = row.get(0);
    assert_eq!(
        count, 0,
        "Expected 0 rows after cleanup with search_path, got {}",
        count
    );

    // Cleanup: drop the schema
    let _ = direct_client
        .execute(
            &format!("DROP TABLE IF EXISTS {}.{}", schema_name, table_name),
            &[],
        )
        .await;
    let _ = direct_client
        .execute(&format!("DROP SCHEMA IF EXISTS {}", schema_name), &[])
        .await;
}

/// Negative test: cleanup fails when session lacks search_path but connection uses non-public schema.
/// This demonstrates why the search_path parameter is necessary.
#[cfg_attr(not(test_postgres), ignore = "set REWINDLY_TEST_POSTGRES=1")]
#[tokio::test]
async fn test_cleanup_fails_without_search_path() {
    require_database();

    let postgres_upstream_port = postgres_port();
    let http_port = 16630;
    let proxy_port = 16631;

    let direct_client = connect_to_postgres(&postgres_host(), postgres_upstream_port)
        .await
        .unwrap();

    let schema_name = "no_search_path_schema";
    let table_name = "orphan_test";

    // Clean up any existing schema/table (including public.orphan_test to avoid false positives)
    let _ = direct_client
        .execute(&format!("DROP TABLE IF EXISTS public.{}", table_name), &[])
        .await;
    let _ = direct_client
        .execute(
            &format!("DROP TABLE IF EXISTS {}.{}", schema_name, table_name),
            &[],
        )
        .await;
    let _ = direct_client
        .execute(&format!("DROP SCHEMA IF EXISTS {}", schema_name), &[])
        .await;

    // Try to create schema
    if let Err(e) = direct_client
        .execute(&format!("CREATE SCHEMA {}", schema_name), &[])
        .await
    {
        eprintln!(
            "Skipping test_cleanup_fails_without_search_path: cannot create schema ({})",
            e
        );
        return;
    }

    direct_client
        .execute(
            &format!(
                "CREATE TABLE {}.{} (id SERIAL PRIMARY KEY, name VARCHAR(255))",
                schema_name, table_name
            ),
            &[],
        )
        .await
        .unwrap();

    let server = TestServer::start(http_port).await;

    // Create session WITHOUT search_path
    server
        .create_session(proxy_port, postgres_upstream_port)
        .await
        .unwrap();

    let proxy_client = connect_to_postgres("127.0.0.1", proxy_port).await.unwrap();
    server.wait_for_connected(proxy_port).await;

    // Complete setup before starting the test lifecycle.
    server.setup_session(proxy_port).await.unwrap();

    // Set search_path on connection (like Rails does)
    proxy_client
        .execute(&format!("SET search_path TO {}, public", schema_name), &[])
        .await
        .unwrap();

    server
        .start_test(proxy_port, "test_no_search_path")
        .await
        .unwrap();

    // Insert using unqualified name
    proxy_client
        .execute(
            &format!("INSERT INTO {} (name) VALUES ('test')", table_name),
            &[],
        )
        .await
        .unwrap();

    // End test - cleanup should FAIL because session has no search_path
    let result = server.end_test(proxy_port).await;
    assert!(
        result.is_err(),
        "Cleanup should fail without search_path on session"
    );

    // Data should still exist (cleanup failed)
    let row = direct_client
        .query_one(
            &format!("SELECT COUNT(*) FROM {}.{}", schema_name, table_name),
            &[],
        )
        .await
        .unwrap();
    let count: i64 = row.get(0);
    assert_eq!(count, 1, "Data should remain after failed cleanup");

    // Manual cleanup
    let _ = direct_client
        .execute(
            &format!("DROP TABLE IF EXISTS {}.{}", schema_name, table_name),
            &[],
        )
        .await;
    let _ = direct_client
        .execute(&format!("DROP SCHEMA IF EXISTS {}", schema_name), &[])
        .await;
}

/// Tests search_path with quoted schema names (uppercase/special characters).
#[cfg_attr(not(test_postgres), ignore = "set REWINDLY_TEST_POSTGRES=1")]
#[tokio::test]
async fn test_search_path_with_quoted_schema() {
    require_database();

    let postgres_upstream_port = postgres_port();
    let http_port = 16640;
    let proxy_port = 16641;

    let direct_client = connect_to_postgres(&postgres_host(), postgres_upstream_port)
        .await
        .unwrap();

    // Schema with uppercase (requires quoting in PostgreSQL)
    let schema_name = "MyTestSchema";
    let table_name = "quoted_test";

    // Clean up
    let _ = direct_client
        .execute(
            &format!(r#"DROP TABLE IF EXISTS "{}".{}"#, schema_name, table_name),
            &[],
        )
        .await;
    let _ = direct_client
        .execute(&format!(r#"DROP SCHEMA IF EXISTS "{}""#, schema_name), &[])
        .await;

    // Try to create schema with quoted name
    if let Err(e) = direct_client
        .execute(&format!(r#"CREATE SCHEMA "{}""#, schema_name), &[])
        .await
    {
        eprintln!(
            "Skipping test_search_path_with_quoted_schema: cannot create schema ({})",
            e
        );
        return;
    }

    direct_client
        .execute(
            &format!(
                r#"CREATE TABLE "{}".{} (id SERIAL PRIMARY KEY, name VARCHAR(255))"#,
                schema_name, table_name
            ),
            &[],
        )
        .await
        .unwrap();

    let server = TestServer::start(http_port).await;

    // Create session with quoted schema in search_path
    // PostgreSQL search_path needs double quotes for case-sensitive names
    server
        .create_session_with_search_path(
            proxy_port,
            postgres_upstream_port,
            &format!(r#""{}",public"#, schema_name),
        )
        .await
        .unwrap();

    let proxy_client = connect_to_postgres("127.0.0.1", proxy_port).await.unwrap();
    server.wait_for_connected(proxy_port).await;

    // Complete setup before starting the test lifecycle.
    server.setup_session(proxy_port).await.unwrap();

    // Set search_path on connection with quoted schema
    proxy_client
        .execute(
            &format!(r#"SET search_path TO "{}", public"#, schema_name),
            &[],
        )
        .await
        .unwrap();

    server
        .start_test(proxy_port, "test_quoted_schema")
        .await
        .unwrap();

    // Insert using unqualified name
    proxy_client
        .execute(
            &format!("INSERT INTO {} (name) VALUES ('Alice')", table_name),
            &[],
        )
        .await
        .unwrap();

    // Verify row exists
    let row = direct_client
        .query_one(
            &format!(r#"SELECT COUNT(*) FROM "{}".{}"#, schema_name, table_name),
            &[],
        )
        .await
        .unwrap();
    let count: i64 = row.get(0);
    assert_eq!(count, 1, "Should have 1 row before cleanup");

    // End test - cleanup should use quoted search_path
    server.end_test(proxy_port).await.unwrap();

    // Verify cleanup worked
    let row = direct_client
        .query_one(
            &format!(r#"SELECT COUNT(*) FROM "{}".{}"#, schema_name, table_name),
            &[],
        )
        .await
        .unwrap();
    let count: i64 = row.get(0);
    assert_eq!(
        count, 0,
        "Expected 0 rows after cleanup with quoted schema, got {}",
        count
    );

    // Cleanup
    let _ = direct_client
        .execute(
            &format!(r#"DROP TABLE IF EXISTS "{}".{}"#, schema_name, table_name),
            &[],
        )
        .await;
    let _ = direct_client
        .execute(&format!(r#"DROP SCHEMA IF EXISTS "{}""#, schema_name), &[])
        .await;
}

// =============================================================================
// PK Caching tests
// =============================================================================

async fn setup_pk_cache_test_table(
    client: &tokio_postgres::Client,
) -> Result<(), tokio_postgres::Error> {
    client
        .execute("DROP TABLE IF EXISTS pk_cache_test", &[])
        .await?;
    client
        .execute(
            "CREATE TABLE pk_cache_test (
                id SERIAL PRIMARY KEY,
                name VARCHAR(255) NOT NULL
            )",
            &[],
        )
        .await?;
    Ok(())
}

/// Tests that PK caching preserves seed data while deleting test data.
/// This is the core PK caching functionality.
#[cfg_attr(not(test_postgres), ignore = "set REWINDLY_TEST_POSTGRES=1")]
#[tokio::test]
async fn test_pk_cache_preserves_seed_data() {
    require_database();

    let postgres_upstream_port = postgres_port();
    let http_port = 16700;
    let proxy_port = 16701;

    // Connect directly to PostgreSQL to set up test table
    let direct_client = connect_to_postgres(&postgres_host(), postgres_upstream_port)
        .await
        .unwrap();
    setup_pk_cache_test_table(&direct_client).await.unwrap();

    // Insert seed data BEFORE session creation
    direct_client
        .execute("INSERT INTO pk_cache_test (name) VALUES ('seed1')", &[])
        .await
        .unwrap();
    direct_client
        .execute("INSERT INTO pk_cache_test (name) VALUES ('seed2')", &[])
        .await
        .unwrap();

    // Verify seed data exists
    let row = direct_client
        .query_one("SELECT COUNT(*) FROM pk_cache_test", &[])
        .await
        .unwrap();
    let seed_count: i64 = row.get(0);
    assert_eq!(seed_count, 2, "Should have 2 seed rows");

    // Start server
    let server = TestServer::start(http_port).await;

    // Rails discovers fixture tables after opening the proxy connection.
    server
        .create_session(proxy_port, postgres_upstream_port)
        .await
        .unwrap();
    let proxy_client = connect_to_postgres("127.0.0.1", proxy_port).await.unwrap();
    server.wait_for_connected(proxy_port).await;
    let response = reqwest::Client::new()
        .post(format!(
            "http://127.0.0.1:{http_port}/sessions/{proxy_port}/setup"
        ))
        .json(&serde_json::json!({"except_tables": {"pk_cache_test": {"cached": true}}}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    assert_eq!(response.headers()["rewindly-setup-except-tables"], "1");

    // Start test
    server
        .start_test(proxy_port, "test_pk_cache")
        .await
        .unwrap();

    // Insert test data
    proxy_client
        .execute("INSERT INTO pk_cache_test (name) VALUES ('test1')", &[])
        .await
        .unwrap();
    proxy_client
        .execute("INSERT INTO pk_cache_test (name) VALUES ('test2')", &[])
        .await
        .unwrap();
    proxy_client
        .execute("INSERT INTO pk_cache_test (name) VALUES ('test3')", &[])
        .await
        .unwrap();

    // Verify total rows (seed + test)
    let row = proxy_client
        .query_one("SELECT COUNT(*) FROM pk_cache_test", &[])
        .await
        .unwrap();
    let total_count: i64 = row.get(0);
    assert_eq!(total_count, 5, "Should have 5 rows (2 seed + 3 test)");

    // End test - should clean up only test data, preserving seed
    server.end_test(proxy_port).await.unwrap();

    // Verify only seed data remains
    let row = proxy_client
        .query_one("SELECT COUNT(*) FROM pk_cache_test", &[])
        .await
        .unwrap();
    let remaining_count: i64 = row.get(0);
    assert_eq!(
        remaining_count, 2,
        "Should have only 2 seed rows after cleanup, got {}",
        remaining_count
    );

    // Verify the exact seed rows remain (by name)
    let rows = proxy_client
        .query("SELECT name FROM pk_cache_test ORDER BY name", &[])
        .await
        .unwrap();
    let names: Vec<String> = rows.iter().map(|r| r.get(0)).collect();
    assert_eq!(
        names,
        vec!["seed1", "seed2"],
        "Seed data should be preserved"
    );
}

/// Tests that multiple test runs can use the same seed data.
#[cfg_attr(not(test_postgres), ignore = "set REWINDLY_TEST_POSTGRES=1")]
#[tokio::test]
async fn test_pk_cache_multiple_test_runs() {
    require_database();

    let postgres_upstream_port = postgres_port();
    let http_port = 16710;
    let proxy_port = 16711;

    // Set up table and seed data
    let direct_client = connect_to_postgres(&postgres_host(), postgres_upstream_port)
        .await
        .unwrap();
    setup_pk_cache_test_table(&direct_client).await.unwrap();

    direct_client
        .execute("INSERT INTO pk_cache_test (name) VALUES ('seed')", &[])
        .await
        .unwrap();

    // Start server
    let server = TestServer::start(http_port).await;

    // Create session with PK caching
    server
        .create_session_with_except_tables(
            proxy_port,
            postgres_upstream_port,
            serde_json::json!({
                "pk_cache_test": { "cached": true }
            }),
        )
        .await
        .unwrap();

    let proxy_client = connect_to_postgres("127.0.0.1", proxy_port).await.unwrap();
    server.wait_for_connected(proxy_port).await;
    server.setup_session(proxy_port).await.unwrap();

    // Run multiple test cycles
    for i in 1..=3 {
        // Start test
        server
            .start_test(proxy_port, &format!("test_run_{}", i))
            .await
            .unwrap();

        // Insert test data
        proxy_client
            .execute(
                &format!("INSERT INTO pk_cache_test (name) VALUES ('test_run_{}')", i),
                &[],
            )
            .await
            .unwrap();

        // Verify we have seed + test data
        let row = proxy_client
            .query_one("SELECT COUNT(*) FROM pk_cache_test", &[])
            .await
            .unwrap();
        let count: i64 = row.get(0);
        assert_eq!(count, 2, "Run {}: Should have 2 rows during test", i);

        // End test
        server.end_test(proxy_port).await.unwrap();

        // Verify only seed remains
        let row = proxy_client
            .query_one("SELECT COUNT(*) FROM pk_cache_test", &[])
            .await
            .unwrap();
        let count: i64 = row.get(0);
        assert_eq!(
            count, 1,
            "Run {}: Should have only 1 seed row after cleanup",
            i
        );
    }

    // Final verification: seed data is still there
    let row = proxy_client
        .query_one("SELECT name FROM pk_cache_test", &[])
        .await
        .unwrap();
    let name: String = row.get(0);
    assert_eq!(
        name, "seed",
        "Seed data should persist through all test runs"
    );
}

/// Tests UUID primary keys with PK caching.
#[cfg_attr(not(test_postgres), ignore = "set REWINDLY_TEST_POSTGRES=1")]
#[tokio::test]
async fn test_pk_cache_uuid_primary_key() {
    require_database();

    let postgres_upstream_port = postgres_port();
    let http_port = 16720;
    let proxy_port = 16721;

    let direct_client = connect_to_postgres(&postgres_host(), postgres_upstream_port)
        .await
        .unwrap();

    // Create table with UUID primary key (no default - explicit UUIDs for portability)
    direct_client
        .execute("DROP TABLE IF EXISTS uuid_pk_test", &[])
        .await
        .unwrap();
    direct_client
        .execute(
            "CREATE TABLE uuid_pk_test (
                id UUID PRIMARY KEY,
                name VARCHAR(255) NOT NULL
            )",
            &[],
        )
        .await
        .unwrap();

    // Insert seed data with explicit UUID
    direct_client
        .execute(
            "INSERT INTO uuid_pk_test (id, name) VALUES ('a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', 'seed_uuid')",
            &[],
        )
        .await
        .unwrap();

    let server = TestServer::start(http_port).await;

    server
        .create_session_with_except_tables(
            proxy_port,
            postgres_upstream_port,
            serde_json::json!({
                "uuid_pk_test": { "cached": true }
            }),
        )
        .await
        .unwrap();

    let proxy_client = connect_to_postgres("127.0.0.1", proxy_port).await.unwrap();
    server.wait_for_connected(proxy_port).await;
    server.setup_session(proxy_port).await.unwrap();

    server.start_test(proxy_port, "test_uuid_pk").await.unwrap();

    // Insert test data with explicit UUID
    proxy_client
        .execute(
            "INSERT INTO uuid_pk_test (id, name) VALUES ('b1ffbc99-9c0b-4ef8-bb6d-6bb9bd380b22', 'test_uuid')",
            &[],
        )
        .await
        .unwrap();

    // Verify both rows exist
    let row = proxy_client
        .query_one("SELECT COUNT(*) FROM uuid_pk_test", &[])
        .await
        .unwrap();
    let count: i64 = row.get(0);
    assert_eq!(count, 2, "Should have 2 rows");

    // End test
    server.end_test(proxy_port).await.unwrap();

    // Verify only seed remains
    let row = proxy_client
        .query_one("SELECT COUNT(*) FROM uuid_pk_test", &[])
        .await
        .unwrap();
    let count: i64 = row.get(0);
    assert_eq!(count, 1, "Should have only seed row after cleanup");

    let row = proxy_client
        .query_one("SELECT name FROM uuid_pk_test", &[])
        .await
        .unwrap();
    let name: String = row.get(0);
    assert_eq!(name, "seed_uuid", "Seed data should be preserved");
}

/// Tests PK caching with a composite primary key.
#[cfg_attr(not(test_postgres), ignore = "set REWINDLY_TEST_POSTGRES=1")]
#[tokio::test]
async fn test_pk_cache_composite_primary_key() {
    require_database();

    let postgres_upstream_port = postgres_port();
    let http_port = 16730;
    let proxy_port = 16731;
    let direct_client = connect_to_postgres(&postgres_host(), postgres_upstream_port)
        .await
        .unwrap();

    direct_client
        .execute("DROP TABLE IF EXISTS composite_pk_test", &[])
        .await
        .unwrap();
    direct_client
        .execute(
            "CREATE TABLE composite_pk_test (
                tenant_id INTEGER NOT NULL,
                id INTEGER NOT NULL,
                name VARCHAR(255) NOT NULL,
                PRIMARY KEY (tenant_id, id)
            )",
            &[],
        )
        .await
        .unwrap();
    direct_client
        .execute(
            "INSERT INTO composite_pk_test (tenant_id, id, name)
             VALUES (1, 1, 'seed_one'), (2, 1, 'seed_two')",
            &[],
        )
        .await
        .unwrap();

    let server = TestServer::start(http_port).await;
    server
        .create_session_with_except_tables(
            proxy_port,
            postgres_upstream_port,
            serde_json::json!({
                "composite_pk_test": { "cached": true }
            }),
        )
        .await
        .unwrap();

    let proxy_client = connect_to_postgres("127.0.0.1", proxy_port).await.unwrap();
    server.wait_for_connected(proxy_port).await;
    server.setup_session(proxy_port).await.unwrap();
    server
        .start_test(proxy_port, "test_composite_pk")
        .await
        .unwrap();

    proxy_client
        .execute(
            "INSERT INTO composite_pk_test (tenant_id, id, name)
             VALUES (1, 2, 'test_one'), (3, 1, 'test_two')",
            &[],
        )
        .await
        .unwrap();

    server.end_test(proxy_port).await.unwrap();

    let rows = proxy_client
        .query(
            "SELECT tenant_id, id, name FROM composite_pk_test ORDER BY tenant_id, id",
            &[],
        )
        .await
        .unwrap();
    let remaining: Vec<(i32, i32, String)> = rows
        .iter()
        .map(|row| (row.get(0), row.get(1), row.get(2)))
        .collect();
    assert_eq!(
        remaining,
        vec![
            (1, 1, "seed_one".to_string()),
            (2, 1, "seed_two".to_string())
        ]
    );
}

/// Exercises the multi-table baseline path independently of any application
/// schema. This covers search_path resolution, heterogeneous PK types,
/// composite keys, and retry after excluding a table without a primary key.
#[cfg_attr(not(test_postgres), ignore = "set REWINDLY_TEST_POSTGRES=1")]
#[tokio::test]
async fn test_bulk_pk_cache_handles_mixed_tables_and_search_path() {
    require_database();

    let postgres_upstream_port = postgres_port();
    let http_port = 16740;
    let proxy_port = 16741;
    let schema = "bulk_baseline_test";
    let direct_client = connect_to_postgres(&postgres_host(), postgres_upstream_port)
        .await
        .unwrap();

    direct_client
        .batch_execute(&format!(
            r#"
            DROP SCHEMA IF EXISTS "{schema}" CASCADE;
            CREATE SCHEMA "{schema}";
            CREATE TABLE "{schema}".integer_items (
                id BIGINT PRIMARY KEY,
                name TEXT NOT NULL
            );
            CREATE TABLE "{schema}".uuid_items (
                id UUID PRIMARY KEY,
                name TEXT NOT NULL
            );
            CREATE TABLE "{schema}".composite_items (
                tenant TEXT NOT NULL,
                sequence INTEGER NOT NULL,
                name TEXT NOT NULL,
                PRIMARY KEY (tenant, sequence)
            );
            CREATE TABLE "{schema}".without_pk (
                name TEXT NOT NULL
            );
            INSERT INTO "{schema}".integer_items VALUES (1, 'seed integer');
            INSERT INTO "{schema}".uuid_items
              VALUES ('a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', 'seed uuid');
            INSERT INTO "{schema}".composite_items VALUES ('seed', 1, 'seed composite');
            INSERT INTO "{schema}".without_pk VALUES ('untouched seed');
            "#
        ))
        .await
        .unwrap();

    let server = TestServer::start(http_port).await;
    server
        .create_session_with_search_path_and_except_tables(
            proxy_port,
            postgres_upstream_port,
            &format!(r#""{schema}", public"#),
            serde_json::json!({
                "integer_items": { "cached": true },
                "uuid_items": { "cached": true },
                "composite_items": { "cached": true },
                "without_pk": { "cached": true }
            }),
        )
        .await
        .unwrap();

    let proxy_client = connect_to_postgres("127.0.0.1", proxy_port).await.unwrap();
    server.wait_for_connected(proxy_port).await;
    proxy_client
        .batch_execute(&format!(r#"SET search_path TO "{schema}", public"#))
        .await
        .unwrap();
    let error = server.setup_session(proxy_port).await.unwrap_err();
    assert!(
        error.contains("without_pk") && error.contains("no usable primary key"),
        "{error}"
    );
    assert!(!error.contains("integer_items"));
    let response = reqwest::Client::new()
        .post(format!(
            "http://127.0.0.1:{http_port}/sessions/{proxy_port}/setup"
        ))
        .json(&serde_json::json!({"except_tables":{"without_pk":{"cached":false}}}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 204);

    // A rejected replacement must leave the successful setup intact.
    let rejected = reqwest::Client::new()
        .post(format!(
            "http://127.0.0.1:{http_port}/sessions/{proxy_port}/setup"
        ))
        .json(&serde_json::json!({"except_tables":{
            "integer_items":{"cached":false}, "without_pk":{"cached":true}
        }}))
        .send()
        .await
        .unwrap();
    assert_eq!(rejected.status(), 400);
    server
        .start_test(proxy_port, "mixed bulk baseline")
        .await
        .unwrap();

    proxy_client
        .batch_execute(
            "INSERT INTO integer_items VALUES (2, 'test integer');
             INSERT INTO uuid_items
               VALUES ('b0eebc99-9c0b-4ef8-bb6d-6bb9bd380a22', 'test uuid');
             INSERT INTO composite_items VALUES ('test', 2, 'test composite');",
        )
        .await
        .unwrap();
    server.end_test(proxy_port).await.unwrap();

    for table in [
        "integer_items",
        "uuid_items",
        "composite_items",
        "without_pk",
    ] {
        let row = direct_client
            .query_one(
                &format!(r#"SELECT COUNT(*) FROM "{schema}"."{table}""#),
                &[],
            )
            .await
            .unwrap();
        let count: i64 = row.get(0);
        assert_eq!(count, 1, "{table} should contain only its seed row");
    }

    direct_client
        .batch_execute(&format!(r#"DROP SCHEMA "{schema}" CASCADE"#))
        .await
        .unwrap();
}

/// Test that cleanup succeeds even when a table is dropped during the test
/// This simulates the scenario where tests create temporary tables and drop them
#[cfg_attr(not(test_postgres), ignore = "set REWINDLY_TEST_POSTGRES=1")]
#[tokio::test]
async fn test_cleanup_skips_dropped_tables() {
    require_database();

    let postgres_upstream_port = postgres_port();
    let http_port = 16590;
    let proxy_port = 16591;
    let server = TestServer::start(http_port).await;

    // Create session
    server
        .create_session(proxy_port, postgres_upstream_port)
        .await
        .unwrap();

    // Connect through proxy
    let proxy_url = format!(
        "host=127.0.0.1 port={} user={} password={} dbname=rewindly_test",
        proxy_port,
        postgres_user(),
        postgres_password()
    );
    let (proxy_client, proxy_conn) = tokio_postgres::connect(&proxy_url, NoTls).await.unwrap();
    tokio::spawn(async move {
        if let Err(e) = proxy_conn.await {
            eprintln!("Proxy connection error: {}", e);
        }
    });

    // Wait for proxy to be connected and call setup
    server.wait_for_connected(proxy_port).await;
    server.setup_session(proxy_port).await.unwrap();

    // Start test
    server
        .start_test(proxy_port, "test_dropped_table")
        .await
        .unwrap();

    // Create a temporary table during the test
    proxy_client
        .execute(
            "CREATE TABLE temp_test_table (id SERIAL PRIMARY KEY, name TEXT)",
            &[],
        )
        .await
        .unwrap();

    // Insert data (this causes the table to be tracked)
    proxy_client
        .execute("INSERT INTO temp_test_table (name) VALUES ('test')", &[])
        .await
        .unwrap();

    proxy_client
        .execute("CREATE SCHEMA IF NOT EXISTS cleanup_drop_schema", &[])
        .await
        .unwrap();
    proxy_client
        .execute(
            "CREATE TABLE cleanup_drop_schema.qualified_temp_table (
                id SERIAL PRIMARY KEY,
                name TEXT
            )",
            &[],
        )
        .await
        .unwrap();
    proxy_client
        .execute(
            "INSERT INTO cleanup_drop_schema.qualified_temp_table (name) VALUES ('test')",
            &[],
        )
        .await
        .unwrap();

    // Drop the table during the test (simulates dynamic table cleanup in test)
    proxy_client
        .execute("DROP TABLE temp_test_table", &[])
        .await
        .unwrap();
    proxy_client
        .execute("DROP TABLE cleanup_drop_schema.qualified_temp_table", &[])
        .await
        .unwrap();

    // End test - this should succeed even though the table was dropped
    // Previously this would fail with "does not exist" error
    server.end_test(proxy_port).await.unwrap();

    // Verify session is back to connected state
    let session = server.get_session(proxy_port).await.unwrap();
    assert_eq!(session["state"], "connected");

    proxy_client
        .execute("DROP SCHEMA cleanup_drop_schema", &[])
        .await
        .unwrap();
}

#[cfg_attr(not(test_postgres), ignore = "set REWINDLY_TEST_POSTGRES=1")]
#[tokio::test]
async fn test_multiple_proxy_connections_share_tracking_and_cleanup() {
    require_database();

    let postgres_upstream_port = postgres_port();
    let http_port = 16610;
    let proxy_port = 16611;
    let server = TestServer::start(http_port).await;

    let direct_client = connect_to_postgres(&postgres_host(), postgres_upstream_port)
        .await
        .unwrap();
    setup_test_table(&direct_client).await.unwrap();
    direct_client
        .batch_execute("DROP TABLE IF EXISTS rewindly_second_writer")
        .await
        .unwrap();
    direct_client
        .batch_execute("CREATE TABLE rewindly_second_writer (id INT PRIMARY KEY)")
        .await
        .unwrap();

    server
        .create_session(proxy_port, postgres_upstream_port)
        .await
        .unwrap();

    let first = connect_to_postgres("127.0.0.1", proxy_port).await.unwrap();
    let second = connect_to_postgres("127.0.0.1", proxy_port).await.unwrap();
    server.wait_for_connected(proxy_port).await;

    let session = server.get_session(proxy_port).await.unwrap();
    assert_eq!(session["connected_connections"], 2);

    server.setup_session(proxy_port).await.unwrap();
    server
        .start_test(proxy_port, "multiple connections")
        .await
        .unwrap();

    let (first_result, second_result) = tokio::join!(
        first.execute("INSERT INTO test_users (name) VALUES ('first')", &[]),
        second.execute("INSERT INTO rewindly_second_writer VALUES (2)", &[])
    );
    first_result.unwrap();
    second_result.unwrap();
    assert_writer_rows(&direct_client, 1).await;

    server.end_test(proxy_port).await.unwrap();
    assert_writer_rows(&direct_client, 0).await;

    direct_client
        .batch_execute("DROP TABLE rewindly_second_writer")
        .await
        .unwrap();

    drop(first);
    drop(second);
    server.delete_session(proxy_port).await.unwrap();
}

#[cfg_attr(not(test_postgres), ignore = "set REWINDLY_TEST_POSTGRES=1")]
#[tokio::test]
async fn test_commit_and_rollback_use_real_database_transactions() {
    require_database();

    let upstream_port = postgres_port();
    let http_port = 16620;
    let proxy_port = 16621;
    let server = TestServer::start(http_port).await;
    let direct = connect_to_postgres(&postgres_host(), upstream_port)
        .await
        .unwrap();
    setup_test_table(&direct).await.unwrap();

    server
        .create_session(proxy_port, upstream_port)
        .await
        .unwrap();
    let mut proxy = connect_to_postgres("127.0.0.1", proxy_port).await.unwrap();
    server.wait_for_connected(proxy_port).await;
    server.setup_session(proxy_port).await.unwrap();
    server
        .start_test(proxy_port, "real transactions")
        .await
        .unwrap();

    let committed = proxy.transaction().await.unwrap();
    committed
        .execute("INSERT INTO test_users (name) VALUES ('committed')", &[])
        .await
        .unwrap();
    committed.commit().await.unwrap();

    let rolled_back = proxy.transaction().await.unwrap();
    rolled_back
        .execute("INSERT INTO test_users (name) VALUES ('rolled back')", &[])
        .await
        .unwrap();
    rolled_back.rollback().await.unwrap();

    assert_eq!(count_rows(&direct).await.unwrap(), 1);
    server.end_test(proxy_port).await.unwrap();
    assert_eq!(count_rows(&direct).await.unwrap(), 0);

    server
        .start_test(proxy_port, "rollback only")
        .await
        .unwrap();
    let rolled_back = proxy.transaction().await.unwrap();
    rolled_back
        .execute("INSERT INTO test_users (name) VALUES ('rolled back')", &[])
        .await
        .unwrap();
    let row = rolled_back
        .query_one("SELECT COUNT(*) FROM test_users", &[])
        .await
        .unwrap();
    assert_eq!(row.get::<_, i64>(0), 1);
    rolled_back.rollback().await.unwrap();

    assert_eq!(count_rows(&direct).await.unwrap(), 0);
    let response = server.end_test_response(proxy_port).await.unwrap();
    assert_eq!(response["restore_tables"], serde_json::json!([]));
    assert_eq!(response["restore_all_dependents"], false);
    assert_eq!(count_rows(&direct).await.unwrap(), 0);
    server.delete_session(proxy_port).await.unwrap();
}

#[cfg_attr(not(test_postgres), ignore = "set REWINDLY_TEST_POSTGRES=1")]
#[tokio::test]
async fn test_cached_baseline_changes_are_reported_for_adapter_restoration() {
    require_database();

    let upstream_port = postgres_port();
    let http_port = 16630;
    let proxy_port = 16631;
    let server = TestServer::start(http_port).await;
    let direct = connect_to_postgres(&postgres_host(), upstream_port)
        .await
        .unwrap();
    setup_test_table(&direct).await.unwrap();
    direct
        .execute(
            "INSERT INTO test_users (id, name) VALUES (1, 'first'), (2, 'second')",
            &[],
        )
        .await
        .unwrap();

    server
        .create_session_with_except_tables(
            proxy_port,
            upstream_port,
            serde_json::json!({ "test_users": { "cached": true } }),
        )
        .await
        .unwrap();
    let proxy = connect_to_postgres("127.0.0.1", proxy_port).await.unwrap();
    server.wait_for_connected(proxy_port).await;
    server.setup_session(proxy_port).await.unwrap();
    server
        .start_test(proxy_port, "mutable baseline")
        .await
        .unwrap();

    proxy
        .batch_execute(
            "UPDATE test_users SET name = 'changed' WHERE id = 1;
             DELETE FROM test_users WHERE id = 2;
             INSERT INTO test_users (id, name) VALUES (3, 'created');",
        )
        .await
        .unwrap();

    let response = server.end_test_response(proxy_port).await.unwrap();
    assert!(response_restores_table(&response, "test_users"));
    let rows = direct
        .query("SELECT id, name FROM test_users ORDER BY id", &[])
        .await
        .unwrap();
    let remaining: Vec<(i32, String)> = rows.iter().map(|row| (row.get(0), row.get(1))).collect();
    assert_eq!(remaining, vec![(1, "changed".to_string())]);
    server.delete_session(proxy_port).await.unwrap();
}

#[cfg_attr(not(test_postgres), ignore = "set REWINDLY_TEST_POSTGRES=1")]
#[tokio::test]
async fn test_cleanup_reports_non_table_errors() {
    require_database();

    let client = connect_to_postgres(&postgres_host(), postgres_port())
        .await
        .unwrap();
    client
        .execute("DROP VIEW IF EXISTS cleanup_error_view", &[])
        .await
        .unwrap();
    client
        .execute("CREATE VIEW cleanup_error_view AS SELECT 1 AS id", &[])
        .await
        .unwrap();

    let connection_url = format!(
        "host={} port={} user={} password={} dbname=rewindly_test",
        postgres_host(),
        postgres_port(),
        postgres_user(),
        postgres_password()
    );
    let error = PostgresExecutor::default()
        .cleanup_tables(
            &connection_url,
            &[r#""cleanup_error_view""#.to_string()],
            None,
        )
        .await
        .expect_err("cleaning a view as a table must report the PostgreSQL error");
    assert!(error.to_string().contains("failed to disable triggers"));

    client
        .execute("DROP VIEW cleanup_error_view", &[])
        .await
        .unwrap();
}

#[cfg_attr(not(test_postgres), ignore = "set REWINDLY_TEST_POSTGRES=1")]
#[tokio::test]
async fn test_passthrough_mode() {
    require_database();

    let postgres_upstream_port = postgres_port();
    let http_port = 16700;
    let proxy_port = 16701;

    // Connect to upstream directly to set up test table
    let upstream_client = connect_to_postgres(&postgres_host(), postgres_upstream_port)
        .await
        .unwrap();
    setup_test_table(&upstream_client).await.unwrap();

    // Start server
    let server = TestServer::start(http_port).await;

    // Create passthrough session
    server
        .create_session_passthrough(proxy_port, postgres_upstream_port)
        .await
        .unwrap();

    // Connect through proxy
    let proxy_client = connect_to_postgres("127.0.0.1", proxy_port).await.unwrap();

    // Wait for connection
    server.wait_for_connected(proxy_port).await;

    // In passthrough mode, setup is not required but we call it anyway
    server.setup_session(proxy_port).await.unwrap();

    // Execute queries through passthrough proxy
    proxy_client
        .execute("INSERT INTO test_users (name) VALUES ('alice')", &[])
        .await
        .unwrap();

    proxy_client
        .execute("INSERT INTO test_users (name) VALUES ('bob')", &[])
        .await
        .unwrap();

    // Verify data was inserted
    let count = count_rows(&proxy_client).await.unwrap();
    assert_eq!(
        count, 2,
        "Should have 2 rows inserted through passthrough proxy"
    );

    // Check session status - tables should NOT be tracked in passthrough mode
    let session = server.get_session(proxy_port).await.unwrap();
    assert_eq!(session["state"], "connected");
    let tables = session["tables"].as_array().unwrap();
    assert!(
        tables.is_empty(),
        "Passthrough mode should not track tables, but found: {:?}",
        tables
    );

    // Clean up directly (passthrough doesn't do cleanup)
    upstream_client
        .execute("DELETE FROM test_users", &[])
        .await
        .unwrap();
}

async fn cleanup_events(client: &tokio_postgres::Client) -> Vec<String> {
    client
        .query(
            "SELECT name FROM cleanup_order_test.audit ORDER BY seq",
            &[],
        )
        .await
        .unwrap()
        .iter()
        .map(|row| row.get(0))
        .collect()
}

async fn assert_cleanup_baseline(client: &tokio_postgres::Client) {
    for name in ["a_parent", "z_child"] {
        let rows = client
            .query(&format!("SELECT id FROM cleanup_order_test.{name}"), &[])
            .await
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].get::<_, i64>(0), 1);
    }
}

async fn create_cleanup_order_schema(client: &tokio_postgres::Client) {
    client
        .batch_execute(
            r#"
        DROP SCHEMA IF EXISTS cleanup_order_test CASCADE;
        CREATE SCHEMA cleanup_order_test;
        CREATE TABLE cleanup_order_test.a_parent (id bigint PRIMARY KEY, ref bigint);
        CREATE TABLE cleanup_order_test.z_child (id bigint PRIMARY KEY, ref bigint
            CONSTRAINT child_parent_fk REFERENCES cleanup_order_test.a_parent(id));
        CREATE TABLE cleanup_order_test.audit (seq bigserial, name text);
        CREATE FUNCTION cleanup_order_test.audit_delete() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            INSERT INTO cleanup_order_test.audit(name) VALUES (TG_TABLE_NAME);
            RETURN OLD;
        END $$;
        CREATE TRIGGER audit_delete AFTER DELETE ON cleanup_order_test.a_parent
            FOR EACH ROW EXECUTE FUNCTION cleanup_order_test.audit_delete();
        CREATE TRIGGER audit_delete AFTER DELETE ON cleanup_order_test.z_child
            FOR EACH ROW EXECUTE FUNCTION cleanup_order_test.audit_delete();
        INSERT INTO cleanup_order_test.a_parent VALUES (1, NULL), (2, NULL);
        INSERT INTO cleanup_order_test.z_child VALUES (1, 1), (2, 2);
    "#,
        )
        .await
        .unwrap();
}

async fn reverse_cleanup_dependency(client: &tokio_postgres::Client) {
    client
        .batch_execute(
            r#"
        TRUNCATE cleanup_order_test.audit;
        ALTER TABLE cleanup_order_test.z_child DROP CONSTRAINT child_parent_fk;
        ALTER TABLE cleanup_order_test.a_parent ADD CONSTRAINT parent_child_fk
            FOREIGN KEY(ref) REFERENCES cleanup_order_test.z_child(id);
        INSERT INTO cleanup_order_test.z_child VALUES (2, NULL);
        INSERT INTO cleanup_order_test.a_parent VALUES (2, 2);
    "#,
        )
        .await
        .unwrap();
}

async fn create_cleanup_cycle(client: &tokio_postgres::Client) {
    client
        .batch_execute(
            r#"
        TRUNCATE cleanup_order_test.audit;
        INSERT INTO cleanup_order_test.a_parent VALUES (2, NULL);
        INSERT INTO cleanup_order_test.z_child VALUES (2, 2);
        UPDATE cleanup_order_test.a_parent SET ref=2 WHERE id=2;
        ALTER TABLE cleanup_order_test.z_child ADD CONSTRAINT child_parent_fk
            FOREIGN KEY(ref) REFERENCES cleanup_order_test.a_parent(id);
    "#,
        )
        .await
        .unwrap();
}

async fn assert_cleanup_triggers_enabled(client: &tokio_postgres::Client) {
    let disabled: i64 = client
        .query_one(
            "SELECT count(*) FROM pg_trigger t JOIN pg_class c ON c.oid=t.tgrelid
         JOIN pg_namespace n ON n.oid=c.relnamespace
         WHERE n.nspname='cleanup_order_test' AND t.tgenabled <> 'O'",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(disabled, 0);
}

fn cleanup_order_cache(tables: &[String]) -> rewindlyd::pk_cache::PkCache {
    use rewindlyd::pk_cache::{PkColumnInfo, PkValue, SqlValue, TableBaseline};

    let baseline = TableBaseline::new(
        vec![PkColumnInfo {
            name: "id".into(),
            data_type: "bigint".into(),
            column_type: None,
        }],
        [PkValue::Single(SqlValue::Integer(1))]
            .into_iter()
            .collect(),
    );

    tables
        .iter()
        .map(|name| (name.clone(), baseline.clone()))
        .collect()
}

#[cfg_attr(not(test_postgres), ignore = "set REWINDLY_TEST_POSTGRES=1")]
#[tokio::test]
async fn test_combined_cleanup_orders_current_foreign_keys_and_preserves_cycle_fallback() {
    require_database();

    let client = connect_to_postgres(&postgres_host(), postgres_port())
        .await
        .unwrap();
    let url = format!(
        "host={} port={} user={} password={} dbname=rewindly_test",
        postgres_host(),
        postgres_port(),
        postgres_user(),
        postgres_password()
    );

    create_cleanup_order_schema(&client).await;
    let tables = vec![r#""a_parent""#.to_string(), r#""z_child""#.to_string()];
    let cache = cleanup_order_cache(&tables);
    let executor = PostgresExecutor::default();

    executor
        .cleanup_tables_and_pk_cache(&url, &[], &tables, &cache, Some("cleanup_order_test"))
        .await
        .unwrap();
    // Both row triggers must execute: falling back to disabled triggers would
    // produce no audit events and would not prove the ordered fast path worked.
    assert_eq!(cleanup_events(&client).await, ["z_child", "a_parent"]);
    assert_cleanup_baseline(&client).await;

    reverse_cleanup_dependency(&client).await;
    executor
        .cleanup_tables_and_pk_cache(&url, &[], &tables, &cache, Some("cleanup_order_test"))
        .await
        .unwrap();
    assert_eq!(cleanup_events(&client).await, ["a_parent", "z_child"]);

    create_cleanup_cycle(&client).await;
    if let Ok(admin_url) = std::env::var("REWINDLY_TEST_POSTGRES_ADMIN_URL") {
        // The cycle requires disabling internal FK triggers, which needs a superuser.
        executor
            .cleanup_tables_and_pk_cache(
                &admin_url,
                &[],
                &tables,
                &cache,
                Some("cleanup_order_test"),
            )
            .await
            .unwrap();
        assert_cleanup_baseline(&client).await;
    } else {
        eprintln!("Skipping cyclic FK fallback (set REWINDLY_TEST_POSTGRES_ADMIN_URL)");
    }

    assert_cleanup_triggers_enabled(&client).await;
    client
        .batch_execute("DROP SCHEMA cleanup_order_test CASCADE")
        .await
        .unwrap();
}

#[tokio::test]
#[cfg_attr(
    not(all(test_postgres, test_postgres_admin)),
    ignore = "requires REWINDLY_TEST_POSTGRES_ADMIN_URL"
)]
async fn combined_cleanup_reconnects_when_its_backend_is_terminated() {
    require_database();
    let admin_url = std::env::var("REWINDLY_TEST_POSTGRES_ADMIN_URL").unwrap();
    let (mut admin, admin_connection) = tokio_postgres::connect(&admin_url, NoTls).await.unwrap();
    tokio::spawn(admin_connection);
    let client = connect_to_postgres(&postgres_host(), postgres_port())
        .await
        .unwrap();
    client.batch_execute(
        "CREATE SCHEMA cleanup_reconnect_test;
         CREATE TABLE cleanup_reconnect_test.parent (id int PRIMARY KEY);
         CREATE TABLE cleanup_reconnect_test.child (id int REFERENCES cleanup_reconnect_test.parent);
         INSERT INTO cleanup_reconnect_test.parent VALUES (1);
         INSERT INTO cleanup_reconnect_test.child VALUES (1);",
    ).await.unwrap();
    let lock = admin.transaction().await.unwrap();
    lock.batch_execute("LOCK TABLE cleanup_reconnect_test.child IN ACCESS EXCLUSIVE MODE")
        .await
        .unwrap();

    let url = format!(
        "host={} port={} user={} password={} dbname=rewindly_test application_name=cleanup_reconnect_test",
        postgres_host(), postgres_port(), postgres_user(), postgres_password()
    );
    let cleanup = tokio::spawn(async move {
        PostgresExecutor::default()
            .cleanup_tables_and_pk_cache(
                &url,
                &["cleanup_reconnect_test.child".to_owned()],
                &[],
                &Default::default(),
                None,
            )
            .await
    });

    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            // Clear the transaction-local pg_stat_activity snapshot before polling.
            lock.execute("SELECT pg_stat_clear_snapshot()", &[])
                .await
                .unwrap();
            if let Some(row) = lock
                .query_opt(
                    "SELECT pg_terminate_backend(pid, 5000) FROM pg_stat_activity
                 WHERE application_name = 'cleanup_reconnect_test' AND wait_event_type = 'Lock'",
                    &[],
                )
                .await
                .unwrap()
            {
                assert!(row.get::<_, bool>(0));
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    lock.rollback().await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), cleanup)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let remaining: i64 = client
        .query_one("SELECT count(*) FROM cleanup_reconnect_test.child", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(remaining, 0);
    client
        .batch_execute("DROP SCHEMA cleanup_reconnect_test CASCADE")
        .await
        .unwrap();
}

#[cfg_attr(not(test_postgres), ignore = "set REWINDLY_TEST_POSTGRES=1")]
#[tokio::test]
async fn qualified_native_keys_and_truncate_targets() {
    require_database();
    let direct = connect_to_postgres(&postgres_host(), postgres_port())
        .await
        .unwrap();
    direct.batch_execute("DROP TABLE IF EXISTS native_keys, other_keys;
        DROP TYPE IF EXISTS rw_color;
        CREATE TYPE rw_color AS ENUM ('red','blue');
        CREATE TABLE native_keys (a date,b numeric,c bytea,d rw_color,PRIMARY KEY(a,b,c,d));
        DROP SCHEMA IF EXISTS rw_shadow CASCADE;
        CREATE SCHEMA rw_shadow;
        CREATE TABLE rw_shadow.other_keys(id date PRIMARY KEY);
        CREATE TABLE other_keys (id date PRIMARY KEY);
        INSERT INTO native_keys VALUES ('2026-01-01',12345678901234567890.1234,decode('ff00','hex'),'red');
        INSERT INTO other_keys VALUES ('2026-01-01')").await.unwrap();
    let server = TestServer::start(14970).await;
    let port = 14971;
    server
        .create_session_with_except_tables(
            port,
            postgres_port(),
            serde_json::json!({"native_keys":{"cached":true},"other_keys":{"cached":true}}),
        )
        .await
        .unwrap();
    let proxy = connect_to_postgres("127.0.0.1", port).await.unwrap();
    server.setup_session(port).await.unwrap();
    server.start_test(port, "native keys").await.unwrap();
    proxy
        .execute(
            "INSERT INTO public.native_keys VALUES ('2026-01-02',1,'b','blue')",
            &[],
        )
        .await
        .unwrap();
    proxy
        .batch_execute(
            "INSERT INTO public.other_keys VALUES ('2026-01-02');
        INSERT INTO rw_shadow.other_keys VALUES ('2026-01-03')",
        )
        .await
        .unwrap();
    server.end_test(port).await.unwrap();
    let other = direct
        .query_one("SELECT id::text FROM other_keys", &[])
        .await
        .unwrap();
    assert_eq!(other.get::<_, String>(0), "2026-01-01");
    assert!(direct
        .query("SELECT * FROM rw_shadow.other_keys", &[])
        .await
        .unwrap()
        .is_empty());
    let row = direct
        .query_one("SELECT d::text FROM native_keys", &[])
        .await
        .unwrap();
    assert_eq!(row.get::<_, String>(0), "red");
    for prepared in [false, true] {
        server.start_test(port, "truncate").await.unwrap();
        let sql = "TRUNCATE public.native_keys, other_keys CASCADE";
        if prepared {
            proxy.execute(sql, &[]).await.unwrap();
        } else {
            proxy.batch_execute(sql).await.unwrap();
        }
        let result = server.end_test_response(port).await.unwrap();
        for table in ["\"native_keys\"", "\"other_keys\""] {
            assert!(
                result["restore_tables"]
                    .as_array()
                    .unwrap()
                    .contains(&serde_json::json!(table)),
                "{result}"
            );
        }
        assert_eq!(result["restore_all_dependents"], true);
    }
    server.delete_session(port).await.unwrap();
    direct
        .batch_execute(
            "DROP TABLE native_keys, other_keys; DROP TYPE rw_color; DROP SCHEMA rw_shadow CASCADE",
        )
        .await
        .unwrap();
}

#[cfg_attr(not(test_postgres), ignore = "set REWINDLY_TEST_POSTGRES=1")]
#[tokio::test]
async fn tracks_copy_sql_execute_and_merge() {
    require_database();
    let direct = connect_to_postgres(&postgres_host(), postgres_port())
        .await
        .unwrap();
    direct
        .batch_execute("DROP TABLE IF EXISTS dialect_items; CREATE TABLE dialect_items(id int)")
        .await
        .unwrap();
    let server = TestServer::start(14972).await;
    let port = 14973;
    server.create_session(port, postgres_port()).await.unwrap();
    let proxy = connect_to_postgres("127.0.0.1", port).await.unwrap();
    proxy
        .batch_execute("PREPARE ins(int) AS INSERT INTO dialect_items VALUES ($1)")
        .await
        .unwrap();
    server.setup_session(port).await.unwrap();
    server.start_test(port, "copy").await.unwrap();
    let sink = proxy
        .copy_in("COPY dialect_items FROM STDIN WITH (FORMAT binary)")
        .await
        .unwrap();
    let writer = tokio_postgres::binary_copy::BinaryCopyInWriter::new(
        sink,
        &[tokio_postgres::types::Type::INT4],
    );
    tokio::pin!(writer);
    writer.as_mut().write(&[&42i32]).await.unwrap();
    assert_eq!(writer.as_mut().finish().await.unwrap(), 1);
    server.end_test(port).await.unwrap();
    assert!(direct
        .query("SELECT * FROM dialect_items", &[])
        .await
        .unwrap()
        .is_empty());
    server.start_test(port, "after copy").await.unwrap();
    assert!(proxy.prepare("SELECT FROM").await.is_err());
    let insert = proxy
        .prepare("INSERT INTO dialect_items VALUES (7)")
        .await
        .unwrap();
    assert!(proxy.batch_execute("SELECT 1/0").await.is_err());
    assert_eq!(proxy.execute(&insert, &[]).await.unwrap(), 1);
    server.end_test(port).await.unwrap();
    assert!(
        direct
            .query("SELECT * FROM dialect_items", &[])
            .await
            .unwrap()
            .is_empty(),
        "prepared insert leaked after COPY"
    );
    let mut queries = vec!["EXECUTE ins(5)"];
    if direct
        .query_one("SHOW server_version_num", &[])
        .await
        .unwrap()
        .get::<_, String>(0)
        .parse::<u32>()
        .unwrap()
        >= 150000
    {
        queries.push("MERGE INTO dialect_items t USING (VALUES (1)) s(id) ON t.id=s.id WHEN NOT MATCHED THEN INSERT VALUES (s.id)");
    }
    for sql in queries {
        server.start_test(port, "dialect").await.unwrap();
        proxy.batch_execute(sql).await.unwrap();
        server.end_test(port).await.unwrap();
        assert!(
            direct
                .query("SELECT * FROM dialect_items", &[])
                .await
                .unwrap()
                .is_empty(),
            "{sql}"
        );
    }
    server.delete_session(port).await.unwrap();
}

#[path = "postgres/pool.rs"]
mod pool;

#[cfg_attr(not(test_postgres), ignore = "set REWINDLY_TEST_POSTGRES=1")]
#[tokio::test]
async fn fixed_width_keys_preserve_every_seed() -> anyhow::Result<()> {
    require_database();
    let client = connect_to_postgres(&postgres_host(), postgres_port()).await?;
    client
        .batch_execute(
            "DROP TABLE IF EXISTS char_keys,bit_keys,compound_keys;
        CREATE TABLE char_keys(id char(3) PRIMARY KEY);
        CREATE TABLE bit_keys(id bit(4) PRIMARY KEY);
        CREATE TABLE compound_keys(id char(36),tenant int, PRIMARY KEY(id,tenant));
        INSERT INTO char_keys VALUES ('ABC');
        INSERT INTO bit_keys VALUES (B'1010');
        INSERT INTO compound_keys VALUES ('12345678-1234-1234-1234-123456789012',1)",
        )
        .await?;
    let server = TestServer::start(14975).await;
    let port = 14976;
    server.create_session_with_except_tables(port,postgres_port(),serde_json::json!({
        "bit_keys":{"cached":true},"char_keys":{"cached":true},"compound_keys":{"cached":true}
    })).await.unwrap();
    let proxy = connect_to_postgres("127.0.0.1", port).await?;
    server.setup_session(port).await.unwrap();
    server.start_test(port, "fixed width").await.unwrap();
    proxy
        .batch_execute(
            "INSERT INTO char_keys VALUES ('ABD');
        INSERT INTO bit_keys VALUES (B'1011');
        INSERT INTO compound_keys VALUES ('12345678-1234-1234-1234-123456789013',1)",
        )
        .await?;
    server.end_test(port).await.unwrap();
    let rows=client.query("SELECT id::text FROM char_keys UNION ALL SELECT id::text FROM bit_keys UNION ALL SELECT id::text FROM compound_keys ORDER BY 1",&[]).await?;
    let keys: Vec<String> = rows.iter().map(|r| r.get(0)).collect();
    assert_eq!(
        keys,
        ["1010", "12345678-1234-1234-1234-123456789012", "ABC"]
    );
    server.delete_session(port).await.unwrap();
    Ok(())
}

#[cfg_attr(not(test_postgres), ignore = "set REWINDLY_TEST_POSTGRES=1")]
#[tokio::test]
async fn duplicate_sql_prepare_retains_original_insert() -> anyhow::Result<()> {
    require_database();
    let server = TestServer::start(14977).await;
    let port = 14978;
    server.create_session(port, postgres_port()).await.unwrap();
    let proxy = connect_to_postgres("127.0.0.1", port).await?;
    proxy
        .batch_execute(
            "DROP TABLE IF EXISTS duplicate_items; CREATE TABLE duplicate_items(id int);
        PREPARE x AS INSERT INTO duplicate_items VALUES (1)",
        )
        .await?;
    server.setup_session(port).await.unwrap();
    server.start_test(port, "duplicate").await.unwrap();
    let error = proxy
        .batch_execute("PREPARE x AS SELECT 1")
        .await
        .unwrap_err();
    assert_eq!(
        error.code(),
        Some(&tokio_postgres::error::SqlState::DUPLICATE_PSTATEMENT)
    );
    proxy.batch_execute("EXECUTE x").await?;
    server.end_test(port).await.unwrap();
    assert!(proxy
        .query("SELECT * FROM duplicate_items", &[])
        .await?
        .is_empty());
    server.delete_session(port).await.unwrap();
    Ok(())
}

#[cfg_attr(not(test_postgres), ignore = "set REWINDLY_TEST_POSTGRES=1")]
#[tokio::test]
async fn retry_failed_sql_prepare() -> anyhow::Result<()> {
    require_database();
    let server = TestServer::start(14979).await;
    let port = 14980;
    server.create_session(port, postgres_port()).await.unwrap();
    let proxy = connect_to_postgres("127.0.0.1", port).await?;
    proxy
        .batch_execute("DROP TABLE IF EXISTS retry_items; CREATE TABLE retry_items(id int)")
        .await?;
    server.setup_session(port).await.unwrap();
    server.start_test(port, "retry prepare").await.unwrap();
    let err = proxy
        .batch_execute("PREPARE x AS INSERT INTO rw_missing_table VALUES (1)")
        .await
        .unwrap_err();
    assert_eq!(
        err.code(),
        Some(&tokio_postgres::error::SqlState::UNDEFINED_TABLE)
    );
    proxy
        .batch_execute("PREPARE x AS INSERT INTO retry_items VALUES (1)")
        .await?;
    proxy.batch_execute("EXECUTE x").await?;
    assert_eq!(
        proxy.query("SELECT * FROM retry_items", &[]).await?.len(),
        1
    );
    server.end_test(port).await.unwrap();
    assert!(proxy
        .query("SELECT * FROM retry_items", &[])
        .await?
        .is_empty());
    server.delete_session(port).await.unwrap();
    Ok(())
}

#[cfg_attr(not(test_postgres), ignore = "set REWINDLY_TEST_POSTGRES=1")]
#[tokio::test]
async fn rejected_deallocate_keeps_sql_prepare() -> anyhow::Result<()> {
    require_database();
    let server = TestServer::start(14981).await;
    let port = 14982;
    server.create_session(port, postgres_port()).await.unwrap();
    let proxy = connect_to_postgres("127.0.0.1", port).await?;
    proxy
        .batch_execute(
            "DROP TABLE IF EXISTS retained_items; CREATE TABLE retained_items(id int);
        PREPARE x AS INSERT INTO retained_items VALUES (1)",
        )
        .await?;
    server.setup_session(port).await.unwrap();
    server
        .start_test(port, "rejected deallocate")
        .await
        .unwrap();
    assert!(proxy.batch_execute("BEGIN; SELECT 1/0").await.is_err());
    let err = proxy.batch_execute("DEALLOCATE x").await.unwrap_err();
    assert_eq!(
        err.code(),
        Some(&tokio_postgres::error::SqlState::IN_FAILED_SQL_TRANSACTION)
    );
    proxy
        .batch_execute("ROLLBACK; BEGIN; EXECUTE x; COMMIT")
        .await?;
    assert_eq!(
        proxy
            .query("SELECT * FROM retained_items", &[])
            .await?
            .len(),
        1
    );
    server.end_test(port).await.unwrap();
    assert!(proxy
        .query("SELECT * FROM retained_items", &[])
        .await?
        .is_empty());
    server.delete_session(port).await.unwrap();
    Ok(())
}

#[cfg_attr(not(test_postgres), ignore = "set REWINDLY_TEST_POSTGRES=1")]
#[tokio::test]
async fn sql_prepare_commits_only_completed_commands() -> anyhow::Result<()> {
    require_database();
    let server = TestServer::start(14983).await;
    let port = 14984;
    server.create_session(port, postgres_port()).await.unwrap();
    let proxy = connect_to_postgres("127.0.0.1", port).await?;
    proxy
        .batch_execute("DROP TABLE IF EXISTS batch_items; CREATE TABLE batch_items(id int)")
        .await?;
    server.setup_session(port).await.unwrap();
    let err = proxy
        .batch_execute(
            "SELECT 1; PREPARE x AS INSERT INTO batch_items VALUES (1);
        SELECT 1/0; DEALLOCATE x",
        )
        .await
        .unwrap_err();
    assert_eq!(
        err.code(),
        Some(&tokio_postgres::error::SqlState::DIVISION_BY_ZERO)
    );
    server.start_test(port, "partial batch").await.unwrap();
    proxy.batch_execute("EXECUTE x").await?;
    server.end_test(port).await.unwrap();
    assert!(proxy
        .query("SELECT * FROM batch_items", &[])
        .await?
        .is_empty());

    server.start_test(port, "rebind").await.unwrap();
    proxy
        .batch_execute("DEALLOCATE x; PREPARE x AS INSERT INTO batch_items VALUES (2); EXECUTE x")
        .await?;
    server.end_test(port).await.unwrap();
    assert!(proxy
        .query("SELECT * FROM batch_items", &[])
        .await?
        .is_empty());

    server.start_test(port, "extended SQL").await.unwrap();
    let deallocate = proxy.prepare("DEALLOCATE x").await?;
    proxy.execute(&deallocate, &[]).await?;
    proxy
        .execute("PREPARE x AS INSERT INTO batch_items VALUES (3)", &[])
        .await?;
    proxy.execute("EXECUTE x", &[]).await?;
    assert_eq!(
        proxy.query("SELECT * FROM batch_items", &[]).await?.len(),
        1
    );
    server.end_test(port).await.unwrap();
    assert!(proxy
        .query("SELECT * FROM batch_items", &[])
        .await?
        .is_empty());
    server.delete_session(port).await.unwrap();
    Ok(())
}

#[cfg_attr(not(test_postgres), ignore = "set REWINDLY_TEST_POSTGRES=1")]
#[tokio::test]
async fn sql_execute_uses_driver_prepared_statement() -> anyhow::Result<()> {
    require_database();
    let server = TestServer::start(14985).await;
    let port = 14986;
    server.create_session(port, postgres_port()).await.unwrap();
    let proxy = connect_to_postgres("127.0.0.1", port).await?;
    proxy
        .batch_execute("DROP TABLE IF EXISTS driver_items; CREATE TABLE driver_items(id int)")
        .await?;
    let sql = "INSERT INTO driver_items VALUES ($1)";
    let statement = proxy.prepare(sql).await?;
    let name: String = proxy
        .query_one(
            "SELECT quote_ident(name) FROM pg_prepared_statements
             WHERE statement = $1 AND NOT from_sql",
            &[&sql],
        )
        .await?
        .get(0);
    server.setup_session(port).await.unwrap();
    server
        .start_test(port, "SQL execute of wire Parse")
        .await
        .unwrap();
    proxy
        .batch_execute(&format!(
            "BEGIN; EXECUTE {name}(1); ROLLBACK; BEGIN; EXECUTE {name}(2); COMMIT"
        ))
        .await?;
    assert_eq!(
        proxy
            .query_one("SELECT id FROM driver_items", &[])
            .await?
            .get::<_, i32>(0),
        2
    );
    server.end_test(port).await.unwrap();
    assert!(proxy
        .query("SELECT * FROM driver_items", &[])
        .await?
        .is_empty());
    // A rejected SQL PREPARE must not replace the driver's plan.
    server
        .start_test(port, "duplicate across protocols")
        .await
        .unwrap();
    let error = proxy
        .batch_execute(&format!("PREPARE {name} AS SELECT 1"))
        .await
        .unwrap_err();
    assert_eq!(
        error.code(),
        Some(&tokio_postgres::error::SqlState::DUPLICATE_PSTATEMENT)
    );
    proxy.execute(&statement, &[&3i32]).await?;
    server.end_test(port).await.unwrap();
    assert!(proxy
        .query("SELECT * FROM driver_items", &[])
        .await?
        .is_empty());
    drop(statement);
    server.delete_session(port).await.unwrap();
    Ok(())
}
