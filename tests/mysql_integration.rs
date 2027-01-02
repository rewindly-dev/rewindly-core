//! Integration tests for MySQL support
//!
//! Run with:
//!   REWINDLY_TEST_MYSQL=1 cargo test --test mysql_integration -- --test-threads=1
//!
//! Environment variables:
//!   REWINDLY_TEST_MYSQL=1         - Enable MySQL integration tests
//!   REWINDLY_TEST_MYSQL_HOST      - Upstream MySQL host (default: 127.0.0.1)
//!   REWINDLY_TEST_MYSQL_PORT      - Upstream MySQL port (default: 3306)
//!   REWINDLY_TEST_MYSQL_USER      - MySQL user (default: rewindly)
//!   REWINDLY_TEST_MYSQL_PASSWORD  - MySQL password (default: rewindly)
//!
//! Note: HOST/PORT only affect the upstream database connection. Proxy connections
//! always use 127.0.0.1 with test-specific ports since the proxy runs locally.
//!
//! Requires MySQL running (use `docker compose up -d --wait mysql97` or `docker compose up -d --wait mysql84`)

use std::sync::Arc;
use std::time::Duration;
use tokio::time::sleep;

fn require_database() {
    assert_eq!(
        std::env::var("REWINDLY_TEST_MYSQL").as_deref(),
        Ok("1"),
        "set REWINDLY_TEST_MYSQL=1 for a disposable database"
    );
}

fn mysql_host() -> String {
    std::env::var("REWINDLY_TEST_MYSQL_HOST").unwrap_or_else(|_| "127.0.0.1".to_string())
}

fn mysql_port() -> u16 {
    std::env::var("REWINDLY_TEST_MYSQL_PORT")
        .ok()
        .and_then(|p| p.parse().ok())
        .unwrap_or(3306)
}

fn mysql_user() -> String {
    std::env::var("REWINDLY_TEST_MYSQL_USER").unwrap_or_else(|_| "rewindly".to_string())
}

fn mysql_password() -> String {
    std::env::var("REWINDLY_TEST_MYSQL_PASSWORD").unwrap_or_else(|_| "rewindly".to_string())
}

/// MySQL major version (5, 8, etc.)
async fn mysql_major_version(conn: &mut mysql_async::Conn) -> mysql_async::Result<u8> {
    use mysql_async::prelude::*;

    let version: String = conn
        .query_first("SELECT VERSION()")
        .await?
        .unwrap_or_default();
    // VERSION() returns something like "5.7.44" or "8.0.35-0ubuntu0.22.04.1"
    let major = version
        .split('.')
        .next()
        .and_then(|s| s.parse().ok())
        .unwrap_or(8);
    Ok(major)
}

async fn setup_test_table(conn: &mut mysql_async::Conn) -> mysql_async::Result<()> {
    use mysql_async::prelude::*;

    conn.query_drop("DROP TABLE IF EXISTS test_users").await?;
    conn.query_drop(
        "CREATE TABLE test_users (
            id INT AUTO_INCREMENT PRIMARY KEY,
            name VARCHAR(255) NOT NULL
        )",
    )
    .await?;
    Ok(())
}

async fn count_rows(conn: &mut mysql_async::Conn) -> mysql_async::Result<u64> {
    use mysql_async::prelude::*;

    let count: Option<u64> = conn.query_first("SELECT COUNT(*) FROM test_users").await?;
    Ok(count.unwrap_or(0))
}

async fn assert_writer_rows(conn: &mut mysql_async::Conn, expected: u64) {
    use mysql_async::prelude::*;

    assert_eq!(count_rows(conn).await.unwrap(), expected);
    let second: Option<u64> = conn
        .query_first("SELECT COUNT(*) FROM rewindly_second_writer")
        .await
        .unwrap();
    assert_eq!(second, Some(expected));
}

struct TestServer {
    http_port: u16,
    _handle: tokio::task::JoinHandle<()>,
}

impl TestServer {
    async fn start(http_port: u16) -> Self {
        use rewindlyd::api::{create_router, AppState};
        use rewindlyd::engine::mysql::MySqlEngine;
        use rewindlyd::engine::DatabaseType;
        use rewindlyd::session::create_session_manager;

        let engine = MySqlEngine::new();
        let sessions = create_session_manager();

        let app_state = Arc::new(AppState {
            sessions,
            protocol: engine.protocol,
            executor: engine.executor,
            db_type: DatabaseType::MySQL,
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
                "upstream": format!("{}:{}", mysql_host(), upstream_port),
                "database": "rewindly_test",
                "user": mysql_user(),
                "password": mysql_password()
            }))
            .send()
            .await
            .map_err(|e| e.to_string())?;

        if res.status().is_success() {
            sleep(Duration::from_millis(50)).await;
            Ok(())
        } else {
            Err(format!("Failed to create session: {}", res.status()))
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
                "upstream": format!("{}:{}", mysql_host(), upstream_port),
                "database": "rewindly_test",
                "user": mysql_user(),
                "password": mysql_password()
            }))
            .send()
            .await
            .unwrap();

        let status = res.status().as_u16();
        let body = res.text().await.unwrap_or_default();
        (status, body)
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
                "upstream": format!("{}:{}", mysql_host(), upstream_port),
                "database": "rewindly_test",
                "user": mysql_user(),
                "password": mysql_password(),
                "except_tables": except_tables
            }))
            .send()
            .await
            .map_err(|e| e.to_string())?;

        if res.status().is_success() {
            sleep(Duration::from_millis(50)).await;
            Ok(())
        } else {
            let body = res.text().await.unwrap_or_default();
            Err(format!("Failed to create session: {}", body))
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
                "upstream": format!("{}:{}", mysql_host(), upstream_port),
                "database": "rewindly_test",
                "user": mysql_user(),
                "password": mysql_password(),
                "passthrough": true
            }))
            .send()
            .await
            .map_err(|e| e.to_string())?;

        if res.status().is_success() {
            sleep(Duration::from_millis(50)).await;
            Ok(())
        } else {
            let body = res.text().await.unwrap_or_default();
            Err(format!("Failed to create session: {}", body))
        }
    }
}

fn response_restores_table(response: &serde_json::Value, table: &str) -> bool {
    response["restore_tables"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(serde_json::Value::as_str)
        .any(|identifier| identifier.trim_matches('`').ends_with(table))
}

#[cfg_attr(not(test_mysql), ignore = "set REWINDLY_TEST_MYSQL=1")]
#[tokio::test]
async fn test_text_protocol_cleanup() {
    require_database();

    use mysql_async::prelude::*;

    let mysql_upstream_port = mysql_port();
    let http_port = 14000;
    let proxy_port = 14001;

    // Start server
    let server = TestServer::start(http_port).await;

    // Create session
    server
        .create_session(proxy_port, mysql_upstream_port)
        .await
        .unwrap();

    // Connect directly to MySQL to set up test table (as rewindly user - table owner)
    let direct_url = format!(
        "mysql://{}:{}@{}:{}/rewindly_test",
        mysql_user(),
        mysql_password(),
        mysql_host(),
        mysql_upstream_port
    );
    let direct_pool = mysql_async::Pool::new(direct_url.as_str());
    let mut direct_conn = direct_pool.get_conn().await.unwrap();
    setup_test_table(&mut direct_conn).await.unwrap();
    drop(direct_conn);
    direct_pool.disconnect().await.unwrap();

    // Connect through proxy
    let proxy_url = format!(
        "mysql://{}:{}@127.0.0.1:{}/rewindly_test",
        mysql_user(),
        mysql_password(),
        proxy_port
    );
    let proxy_pool = mysql_async::Pool::new(proxy_url.as_str());
    let mut conn = proxy_pool.get_conn().await.unwrap();

    // Wait for connection to be established
    server.wait_for_connected(proxy_port).await;

    // Setup session (required before starting tests)
    server.setup_session(proxy_port).await.unwrap();

    // Start test via HTTP
    server
        .start_test(proxy_port, "test_text_protocol")
        .await
        .unwrap();

    // Insert using text protocol
    conn.query_drop("INSERT INTO test_users (name) VALUES ('Alice')")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO test_users (name) VALUES ('Bob')")
        .await
        .unwrap();

    // Verify rows exist
    assert_eq!(count_rows(&mut conn).await.unwrap(), 2);

    // End test (should cleanup) via HTTP
    server.end_test(proxy_port).await.unwrap();

    // Verify cleanup
    let count = count_rows(&mut conn).await.unwrap();
    assert_eq!(count, 0, "Expected 0 rows after cleanup, got {}", count);

    drop(conn);
    proxy_pool.disconnect().await.unwrap();
}

#[cfg_attr(not(test_mysql), ignore = "set REWINDLY_TEST_MYSQL=1")]
#[tokio::test]
async fn test_binary_protocol_cleanup() {
    require_database();

    use mysql_async::prelude::*;

    let mysql_upstream_port = mysql_port();
    let http_port = 14100;
    let proxy_port = 14101;

    // Start server
    let server = TestServer::start(http_port).await;

    // Create session
    server
        .create_session(proxy_port, mysql_upstream_port)
        .await
        .unwrap();

    // Connect directly to MySQL to set up test table (as rewindly user - table owner)
    let direct_url = format!(
        "mysql://{}:{}@{}:{}/rewindly_test",
        mysql_user(),
        mysql_password(),
        mysql_host(),
        mysql_upstream_port
    );
    let direct_pool = mysql_async::Pool::new(direct_url.as_str());
    let mut direct_conn = direct_pool.get_conn().await.unwrap();
    setup_test_table(&mut direct_conn).await.unwrap();
    drop(direct_conn);
    direct_pool.disconnect().await.unwrap();

    // Connect through proxy
    let proxy_url = format!(
        "mysql://{}:{}@127.0.0.1:{}/rewindly_test",
        mysql_user(),
        mysql_password(),
        proxy_port
    );
    let proxy_pool = mysql_async::Pool::new(proxy_url.as_str());
    let mut conn = proxy_pool.get_conn().await.unwrap();

    // Wait for connection to be established
    server.wait_for_connected(proxy_port).await;

    // Setup session (required before starting tests)
    server.setup_session(proxy_port).await.unwrap();

    // The statement is prepared before tracking starts and executed inside the test.
    let insert = conn
        .prep("INSERT INTO test_users (name) VALUES (?)")
        .await
        .unwrap();

    // Start test via HTTP
    server
        .start_test(proxy_port, "test_binary_protocol")
        .await
        .unwrap();

    conn.exec_drop(&insert, ("Charlie",)).await.unwrap();
    conn.exec_drop(&insert, ("Diana",)).await.unwrap();

    // Binary result rows start with 0x00 too. Reading them must leave
    // the prepared statement tracker available for the next execute.
    let rows: Vec<String> = conn
        .exec("SELECT REPEAT(name, 10) FROM test_users ORDER BY id", ())
        .await
        .unwrap();
    assert_eq!(rows, ["Charlie".repeat(10), "Diana".repeat(10)]);
    conn.exec_drop(&insert, ("Eve",)).await.unwrap();

    // Verify rows exist
    assert_eq!(count_rows(&mut conn).await.unwrap(), 3);

    // End test (should cleanup) via HTTP
    server.end_test(proxy_port).await.unwrap();

    // Verify cleanup
    let count = count_rows(&mut conn).await.unwrap();
    assert_eq!(count, 0, "Expected 0 rows after cleanup, got {}", count);

    drop(conn);
    proxy_pool.disconnect().await.unwrap();
}

// =============================================================================
// Control plane tests (no MySQL required)
// =============================================================================

#[tokio::test]
async fn test_session_not_found() {
    let http_port = 14200;
    let server = TestServer::start(http_port).await;

    // GET non-existent session
    let err = server.get_session(19999).await.unwrap_err();
    assert_eq!(err.0, 404);
    assert!(err.1.contains("not found"));

    // DELETE non-existent session
    let err = server.delete_session(19999).await.unwrap_err();
    assert_eq!(err.0, 404);

    // Start test on non-existent session
    let (status, body) = server.start_test_raw(19999, "test").await;
    assert_eq!(status, 404);
    assert!(body.contains("not found"));
}

#[tokio::test]
async fn test_port_conflict() {
    let http_port = 14210;
    let proxy_port = 14211;
    let server = TestServer::start(http_port).await;

    // Create first session
    let (status, _) = server.create_session_raw(proxy_port, 3306).await;
    assert_eq!(status, 201);

    // Try to create second session on same port - should fail
    let (status, body) = server.create_session_raw(proxy_port, 3306).await;
    assert_eq!(status, 409);
    assert!(body.contains("Failed to bind port") || body.contains("already in use"));
}

#[tokio::test]
async fn test_start_test_requires_setup() {
    let http_port = 14220;
    let proxy_port = 14221;
    let server = TestServer::start(http_port).await;

    // Create session (no upstream connection yet)
    server.create_session(proxy_port, 39999).await.unwrap(); // Invalid upstream port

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
    let http_port = 14230;
    let proxy_port = 14231;
    let server = TestServer::start(http_port).await;

    // Create session
    server.create_session(proxy_port, 3306).await.unwrap();

    // Verify it exists
    let session = server.get_session(proxy_port).await.unwrap();
    assert_eq!(session["port"], proxy_port);

    // Delete session
    server.delete_session(proxy_port).await.unwrap();

    // Verify it's gone
    let err = server.get_session(proxy_port).await.unwrap_err();
    assert_eq!(err.0, 404);
}

#[cfg_attr(not(test_mysql), ignore = "set REWINDLY_TEST_MYSQL=1")]
#[tokio::test]
async fn test_mixed_prepare_types() {
    require_database();

    use mysql_async::prelude::*;

    let mysql_upstream_port = mysql_port();
    let http_port = 14300;
    let proxy_port = 14301;

    // Start server
    let server = TestServer::start(http_port).await;

    // Create session
    server
        .create_session(proxy_port, mysql_upstream_port)
        .await
        .unwrap();

    // Connect directly to MySQL to set up test table (as rewindly user - table owner)
    let direct_url = format!(
        "mysql://{}:{}@{}:{}/rewindly_test",
        mysql_user(),
        mysql_password(),
        mysql_host(),
        mysql_upstream_port
    );
    let direct_pool = mysql_async::Pool::new(direct_url.as_str());
    let mut direct_conn = direct_pool.get_conn().await.unwrap();
    setup_test_table(&mut direct_conn).await.unwrap();
    drop(direct_conn);
    direct_pool.disconnect().await.unwrap();

    // Connect through proxy
    let proxy_url = format!(
        "mysql://{}:{}@127.0.0.1:{}/rewindly_test",
        mysql_user(),
        mysql_password(),
        proxy_port
    );
    let proxy_pool = mysql_async::Pool::new(proxy_url.as_str());
    let mut conn = proxy_pool.get_conn().await.unwrap();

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
    let select_stmt = "SELECT * FROM test_users WHERE id = ?";
    let insert_stmt = "INSERT INTO test_users (name) VALUES (?)";

    let _stmt1 = conn.prep(select_stmt).await.unwrap();
    let stmt2 = conn.prep(insert_stmt).await.unwrap();

    // Execute the INSERT statement
    conn.exec_drop(&stmt2, ("Alice",)).await.unwrap();

    // Verify row exists
    assert_eq!(count_rows(&mut conn).await.unwrap(), 1);

    // End test (should cleanup)
    server.end_test(proxy_port).await.unwrap();

    // Verify cleanup
    let count = count_rows(&mut conn).await.unwrap();
    assert_eq!(count, 0, "Expected 0 rows after cleanup, got {}", count);

    drop(conn);
    proxy_pool.disconnect().await.unwrap();
}

#[cfg_attr(not(test_mysql), ignore = "set REWINDLY_TEST_MYSQL=1")]
#[tokio::test]
async fn test_dirty_state_prevents_new_test() {
    require_database();

    use mysql_async::prelude::*;

    let mysql_upstream_port = mysql_port();
    let http_port = 14240;
    let proxy_port = 14241;

    let server = TestServer::start(http_port).await;

    // Create session
    server
        .create_session(proxy_port, mysql_upstream_port)
        .await
        .unwrap();

    // Connect directly to MySQL to set up test table (as rewindly user - table owner)
    let direct_url = format!(
        "mysql://{}:{}@{}:{}/rewindly_test",
        mysql_user(),
        mysql_password(),
        mysql_host(),
        mysql_upstream_port
    );
    let direct_pool = mysql_async::Pool::new(direct_url.as_str());
    let mut direct_conn = direct_pool.get_conn().await.unwrap();
    setup_test_table(&mut direct_conn).await.unwrap();
    drop(direct_conn);
    direct_pool.disconnect().await.unwrap();

    // Connect through proxy
    let proxy_url = format!(
        "mysql://{}:{}@127.0.0.1:{}/rewindly_test",
        mysql_user(),
        mysql_password(),
        proxy_port
    );
    let proxy_pool = mysql_async::Pool::new(proxy_url.as_str());
    let mut conn = proxy_pool.get_conn().await.unwrap();

    // Wait for connection to be established
    server.wait_for_connected(proxy_port).await;

    // Setup session (required before starting tests)
    server.setup_session(proxy_port).await.unwrap();

    // Start first test
    server.start_test(proxy_port, "test1").await.unwrap();

    // Insert data (touches table)
    conn.query_drop("INSERT INTO test_users (name) VALUES ('Alice')")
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
    drop(conn);
    proxy_pool.disconnect().await.unwrap();
}

// =============================================================================
// PK cache tests
// =============================================================================

async fn setup_pk_cache_test_table(conn: &mut mysql_async::Conn) -> mysql_async::Result<()> {
    use mysql_async::prelude::*;

    conn.query_drop("DROP TABLE IF EXISTS pk_cache_test")
        .await?;
    conn.query_drop(
        "CREATE TABLE pk_cache_test (
            id BIGINT AUTO_INCREMENT PRIMARY KEY,
            name VARCHAR(255) NOT NULL
        )",
    )
    .await?;
    Ok(())
}

async fn setup_uuid_pk_test_table(
    conn: &mut mysql_async::Conn,
    mysql_version: u8,
) -> mysql_async::Result<()> {
    use mysql_async::prelude::*;

    conn.query_drop("DROP TABLE IF EXISTS uuid_pk_test").await?;

    if mysql_version >= 8 {
        // MySQL 8.0+: Use DEFAULT (UUID()) expression
        conn.query_drop(
            "CREATE TABLE uuid_pk_test (
                id CHAR(36) PRIMARY KEY DEFAULT (UUID()),
                name VARCHAR(255) NOT NULL
            )",
        )
        .await?;
    } else {
        // MySQL 5.7: No DEFAULT expression support
        conn.query_drop(
            "CREATE TABLE uuid_pk_test (
                id CHAR(36) PRIMARY KEY,
                name VARCHAR(255) NOT NULL
            )",
        )
        .await?;
    }
    Ok(())
}

/// Tests that PK caching preserves seed data while cleaning up test data.
#[cfg_attr(not(test_mysql), ignore = "set REWINDLY_TEST_MYSQL=1")]
#[tokio::test]
async fn test_pk_cache_preserves_seed_data() {
    require_database();

    use mysql_async::prelude::*;

    let mysql_upstream_port = mysql_port();
    let http_port = 14700;
    let proxy_port = 14701;

    // Connect directly to MySQL to set up test table
    let direct_url = format!(
        "mysql://{}:{}@{}:{}/rewindly_test",
        mysql_user(),
        mysql_password(),
        mysql_host(),
        mysql_upstream_port
    );
    let direct_pool = mysql_async::Pool::new(direct_url.as_str());
    let mut direct_conn = direct_pool.get_conn().await.unwrap();
    setup_pk_cache_test_table(&mut direct_conn).await.unwrap();

    // Insert seed data BEFORE session creation
    direct_conn
        .query_drop("INSERT INTO pk_cache_test (name) VALUES ('seed1')")
        .await
        .unwrap();
    direct_conn
        .query_drop("INSERT INTO pk_cache_test (name) VALUES ('seed2')")
        .await
        .unwrap();

    // Verify seed data exists
    let seed_count: Option<u64> = direct_conn
        .query_first("SELECT COUNT(*) FROM pk_cache_test")
        .await
        .unwrap();
    assert_eq!(seed_count.unwrap(), 2, "Should have 2 seed rows");

    drop(direct_conn);
    direct_pool.disconnect().await.unwrap();

    // Start server
    let server = TestServer::start(http_port).await;

    // Create session with PK caching for the table
    server
        .create_session_with_except_tables(
            proxy_port,
            mysql_upstream_port,
            serde_json::json!({
                "pk_cache_test": { "cached": true }
            }),
        )
        .await
        .unwrap();

    // Connect through proxy
    let proxy_url = format!(
        "mysql://{}:{}@127.0.0.1:{}/rewindly_test",
        mysql_user(),
        mysql_password(),
        proxy_port
    );
    let proxy_pool = mysql_async::Pool::new(proxy_url.as_str());
    let mut conn = proxy_pool.get_conn().await.unwrap();

    server.wait_for_connected(proxy_port).await;

    // Setup session (builds PK cache with current seed data PKs)
    server.setup_session(proxy_port).await.unwrap();

    // Start test
    server
        .start_test(proxy_port, "test_pk_cache")
        .await
        .unwrap();

    // Insert test data
    conn.query_drop("INSERT INTO pk_cache_test (name) VALUES ('test1')")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO pk_cache_test (name) VALUES ('test2')")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO pk_cache_test (name) VALUES ('test3')")
        .await
        .unwrap();

    // Verify total rows (seed + test)
    let total_count: Option<u64> = conn
        .query_first("SELECT COUNT(*) FROM pk_cache_test")
        .await
        .unwrap();
    assert_eq!(
        total_count.unwrap(),
        5,
        "Should have 5 rows (2 seed + 3 test)"
    );

    // End test - should clean up only test data, preserving seed
    server.end_test(proxy_port).await.unwrap();

    // Verify only seed data remains
    let remaining_count: Option<u64> = conn
        .query_first("SELECT COUNT(*) FROM pk_cache_test")
        .await
        .unwrap();
    assert_eq!(
        remaining_count.unwrap(),
        2,
        "Should have only 2 seed rows after cleanup"
    );

    // Verify the exact seed rows remain (by name)
    let names: Vec<String> = conn
        .query("SELECT name FROM pk_cache_test ORDER BY name")
        .await
        .unwrap();
    assert_eq!(
        names,
        vec!["seed1", "seed2"],
        "Seed data should be preserved"
    );

    drop(conn);
    proxy_pool.disconnect().await.unwrap();
}

/// Tests that multiple test runs can use the same seed data.
#[cfg_attr(not(test_mysql), ignore = "set REWINDLY_TEST_MYSQL=1")]
#[tokio::test]
async fn test_pk_cache_multiple_test_runs() {
    require_database();

    use mysql_async::prelude::*;

    let mysql_upstream_port = mysql_port();
    let http_port = 14710;
    let proxy_port = 14711;

    // Set up table and seed data
    let direct_url = format!(
        "mysql://{}:{}@{}:{}/rewindly_test",
        mysql_user(),
        mysql_password(),
        mysql_host(),
        mysql_upstream_port
    );
    let direct_pool = mysql_async::Pool::new(direct_url.as_str());
    let mut direct_conn = direct_pool.get_conn().await.unwrap();
    setup_pk_cache_test_table(&mut direct_conn).await.unwrap();

    direct_conn
        .query_drop("INSERT INTO pk_cache_test (name) VALUES ('seed')")
        .await
        .unwrap();

    drop(direct_conn);
    direct_pool.disconnect().await.unwrap();

    // Start server
    let server = TestServer::start(http_port).await;

    // Create session with PK caching
    server
        .create_session_with_except_tables(
            proxy_port,
            mysql_upstream_port,
            serde_json::json!({
                "pk_cache_test": { "cached": true }
            }),
        )
        .await
        .unwrap();

    let proxy_url = format!(
        "mysql://{}:{}@127.0.0.1:{}/rewindly_test",
        mysql_user(),
        mysql_password(),
        proxy_port
    );
    let proxy_pool = mysql_async::Pool::new(proxy_url.as_str());
    let mut conn = proxy_pool.get_conn().await.unwrap();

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
        conn.query_drop(format!(
            "INSERT INTO pk_cache_test (name) VALUES ('test_run_{}')",
            i
        ))
        .await
        .unwrap();

        // Verify we have seed + test data
        let count: Option<u64> = conn
            .query_first("SELECT COUNT(*) FROM pk_cache_test")
            .await
            .unwrap();
        assert_eq!(
            count.unwrap(),
            2,
            "Run {}: Should have 2 rows during test",
            i
        );

        // End test
        server.end_test(proxy_port).await.unwrap();

        // Verify only seed remains
        let count: Option<u64> = conn
            .query_first("SELECT COUNT(*) FROM pk_cache_test")
            .await
            .unwrap();
        assert_eq!(
            count.unwrap(),
            1,
            "Run {}: Should have only 1 seed row after cleanup",
            i
        );
    }

    // Final verification: seed data is still there
    let names: Vec<String> = conn.query("SELECT name FROM pk_cache_test").await.unwrap();
    assert_eq!(
        names,
        vec!["seed"],
        "Seed data should persist across all test runs"
    );

    drop(conn);
    proxy_pool.disconnect().await.unwrap();
}

/// Tests PK caching with CHAR(36) UUID primary keys.
#[cfg_attr(not(test_mysql), ignore = "set REWINDLY_TEST_MYSQL=1")]
#[tokio::test]
async fn test_pk_cache_uuid_primary_key() {
    require_database();

    use mysql_async::prelude::*;

    let mysql_upstream_port = mysql_port();
    let http_port = 14720;
    let proxy_port = 14721;

    let direct_url = format!(
        "mysql://{}:{}@{}:{}/rewindly_test",
        mysql_user(),
        mysql_password(),
        mysql_host(),
        mysql_upstream_port
    );
    let direct_pool = mysql_async::Pool::new(direct_url.as_str());
    let mut direct_conn = direct_pool.get_conn().await.unwrap();

    // Detect MySQL version for version-specific syntax
    let mysql_version = mysql_major_version(&mut direct_conn).await.unwrap();

    setup_uuid_pk_test_table(&mut direct_conn, mysql_version)
        .await
        .unwrap();

    // Insert seed data (version-specific syntax)
    if mysql_version >= 8 {
        // MySQL 8.0+: DEFAULT (UUID()) auto-generates the UUID
        direct_conn
            .query_drop("INSERT INTO uuid_pk_test (name) VALUES ('seed_uuid')")
            .await
            .unwrap();
    } else {
        // MySQL 5.7: Must provide explicit UUID
        direct_conn
            .query_drop(
                "INSERT INTO uuid_pk_test (id, name) VALUES ('a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', 'seed_uuid')",
            )
            .await
            .unwrap();
    }

    drop(direct_conn);
    direct_pool.disconnect().await.unwrap();

    let server = TestServer::start(http_port).await;

    server
        .create_session_with_except_tables(
            proxy_port,
            mysql_upstream_port,
            serde_json::json!({
                "uuid_pk_test": { "cached": true }
            }),
        )
        .await
        .unwrap();

    let proxy_url = format!(
        "mysql://{}:{}@127.0.0.1:{}/rewindly_test",
        mysql_user(),
        mysql_password(),
        proxy_port
    );
    let proxy_pool = mysql_async::Pool::new(proxy_url.as_str());
    let mut conn = proxy_pool.get_conn().await.unwrap();

    server.wait_for_connected(proxy_port).await;
    server.setup_session(proxy_port).await.unwrap();

    server.start_test(proxy_port, "test_uuid_pk").await.unwrap();

    // Insert test data (version-specific syntax)
    if mysql_version >= 8 {
        conn.query_drop("INSERT INTO uuid_pk_test (name) VALUES ('test_uuid')")
            .await
            .unwrap();
    } else {
        conn.query_drop(
            "INSERT INTO uuid_pk_test (id, name) VALUES ('b1ffbc99-9c0b-4ef8-bb6d-6bb9bd380b22', 'test_uuid')",
        )
        .await
        .unwrap();
    }

    // Verify both rows exist
    let count: Option<u64> = conn
        .query_first("SELECT COUNT(*) FROM uuid_pk_test")
        .await
        .unwrap();
    assert_eq!(count.unwrap(), 2, "Should have 2 rows");

    // End test
    server.end_test(proxy_port).await.unwrap();

    // Verify only seed remains
    let count: Option<u64> = conn
        .query_first("SELECT COUNT(*) FROM uuid_pk_test")
        .await
        .unwrap();
    assert_eq!(count.unwrap(), 1, "Should have only seed row after cleanup");

    let name: Option<String> = conn
        .query_first("SELECT name FROM uuid_pk_test")
        .await
        .unwrap();
    assert_eq!(name.unwrap(), "seed_uuid", "Seed data should be preserved");

    drop(conn);
    proxy_pool.disconnect().await.unwrap();
}

/// Test that cleanup succeeds even when a table is dropped during the test
/// This simulates the scenario where tests create temporary tables and drop them
#[cfg_attr(not(test_mysql), ignore = "set REWINDLY_TEST_MYSQL=1")]
#[tokio::test]
async fn test_cleanup_skips_dropped_tables() {
    use mysql_async::prelude::*;

    require_database();

    let mysql_upstream_port = mysql_port();
    let http_port = 14390;
    let proxy_port = 14391;
    let server = TestServer::start(http_port).await;

    // Create session
    server
        .create_session(proxy_port, mysql_upstream_port)
        .await
        .unwrap();

    // Connect through proxy
    let proxy_url = format!(
        "mysql://{}:{}@127.0.0.1:{}/rewindly_test",
        mysql_user(),
        mysql_password(),
        proxy_port
    );
    let proxy_pool = mysql_async::Pool::new(proxy_url.as_str());
    let mut conn = proxy_pool.get_conn().await.unwrap();

    server.wait_for_connected(proxy_port).await;
    server.setup_session(proxy_port).await.unwrap();

    // Start test
    server
        .start_test(proxy_port, "test_dropped_table")
        .await
        .unwrap();

    // Create a temporary table during the test
    conn.query_drop(
        "CREATE TABLE temp_test_table (id INT AUTO_INCREMENT PRIMARY KEY, name VARCHAR(255))",
    )
    .await
    .unwrap();

    // Insert data (this causes the table to be tracked)
    conn.query_drop("INSERT INTO temp_test_table (name) VALUES ('test')")
        .await
        .unwrap();

    // Drop the table during the test (simulates dynamic table cleanup in test)
    conn.query_drop("DROP TABLE temp_test_table").await.unwrap();

    // End test - this should succeed even though the table was dropped
    // Previously this would fail with "doesn't exist" error
    server.end_test(proxy_port).await.unwrap();

    // Verify session is back to connected state
    let session = server.get_session(proxy_port).await.unwrap();
    assert_eq!(session["state"], "connected");

    drop(conn);
    proxy_pool.disconnect().await.unwrap();
}

#[cfg_attr(not(test_mysql), ignore = "set REWINDLY_TEST_MYSQL=1")]
#[tokio::test]
async fn test_multiple_proxy_connections_share_tracking_and_cleanup() {
    use mysql_async::prelude::*;

    require_database();

    let mysql_upstream_port = mysql_port();
    let http_port = 14410;
    let proxy_port = 14411;
    let server = TestServer::start(http_port).await;

    let direct_url = format!(
        "mysql://{}:{}@{}:{}/rewindly_test",
        mysql_user(),
        mysql_password(),
        mysql_host(),
        mysql_upstream_port
    );
    let direct_pool = mysql_async::Pool::new(direct_url.as_str());
    let mut direct_conn = direct_pool.get_conn().await.unwrap();
    setup_test_table(&mut direct_conn).await.unwrap();
    direct_conn
        .query_drop("DROP TABLE IF EXISTS rewindly_second_writer")
        .await
        .unwrap();
    direct_conn
        .query_drop("CREATE TABLE rewindly_second_writer (id INT PRIMARY KEY)")
        .await
        .unwrap();

    server
        .create_session(proxy_port, mysql_upstream_port)
        .await
        .unwrap();
    let proxy_url = format!(
        "mysql://{}:{}@127.0.0.1:{}/rewindly_test",
        mysql_user(),
        mysql_password(),
        proxy_port
    );
    let proxy_pool = mysql_async::Pool::new(proxy_url.as_str());
    let mut first = proxy_pool.get_conn().await.unwrap();
    let mut second = proxy_pool.get_conn().await.unwrap();
    server.wait_for_connected(proxy_port).await;

    let session = server.get_session(proxy_port).await.unwrap();
    assert_eq!(session["connected_connections"], 2);

    server.setup_session(proxy_port).await.unwrap();
    server
        .start_test(proxy_port, "multiple connections")
        .await
        .unwrap();

    let (first_result, second_result) = tokio::join!(
        first.query_drop("INSERT INTO test_users (name) VALUES ('first')"),
        second.query_drop("INSERT INTO rewindly_second_writer VALUES (2)")
    );
    first_result.unwrap();
    second_result.unwrap();
    assert_writer_rows(&mut direct_conn, 1).await;

    server.end_test(proxy_port).await.unwrap();
    assert_writer_rows(&mut direct_conn, 0).await;

    direct_conn
        .query_drop("DROP TABLE rewindly_second_writer")
        .await
        .unwrap();

    drop(first);
    drop(second);
    proxy_pool.disconnect().await.unwrap();
    drop(direct_conn);
    direct_pool.disconnect().await.unwrap();
    server.delete_session(proxy_port).await.unwrap();
}

#[cfg_attr(not(test_mysql), ignore = "set REWINDLY_TEST_MYSQL=1")]
#[tokio::test]
async fn test_commit_and_rollback_use_real_database_transactions() {
    use mysql_async::prelude::*;

    require_database();

    let upstream_port = mysql_port();
    let http_port = 14420;
    let proxy_port = 14421;
    let server = TestServer::start(http_port).await;
    let direct_url = format!(
        "mysql://{}:{}@{}:{}/rewindly_test",
        mysql_user(),
        mysql_password(),
        mysql_host(),
        upstream_port
    );
    let direct_pool = mysql_async::Pool::new(direct_url.as_str());
    let mut direct = direct_pool.get_conn().await.unwrap();
    setup_test_table(&mut direct).await.unwrap();

    server
        .create_session(proxy_port, upstream_port)
        .await
        .unwrap();
    let proxy_url = format!(
        "mysql://{}:{}@127.0.0.1:{}/rewindly_test",
        mysql_user(),
        mysql_password(),
        proxy_port
    );
    let proxy_pool = mysql_async::Pool::new(proxy_url.as_str());
    let mut proxy = proxy_pool.get_conn().await.unwrap();
    server.wait_for_connected(proxy_port).await;
    server.setup_session(proxy_port).await.unwrap();
    server
        .start_test(proxy_port, "real transactions")
        .await
        .unwrap();

    let mut committed = proxy
        .start_transaction(mysql_async::TxOpts::default())
        .await
        .unwrap();
    committed
        .query_drop("INSERT INTO test_users (name) VALUES ('committed')")
        .await
        .unwrap();
    committed.commit().await.unwrap();

    let mut rolled_back = proxy
        .start_transaction(mysql_async::TxOpts::default())
        .await
        .unwrap();
    rolled_back
        .query_drop("INSERT INTO test_users (name) VALUES ('rolled back')")
        .await
        .unwrap();
    rolled_back.rollback().await.unwrap();

    assert_eq!(count_rows(&mut direct).await.unwrap(), 1);
    server.end_test(proxy_port).await.unwrap();
    assert_eq!(count_rows(&mut direct).await.unwrap(), 0);

    server
        .start_test(proxy_port, "rollback only")
        .await
        .unwrap();
    let mut rolled_back = proxy
        .start_transaction(mysql_async::TxOpts::default())
        .await
        .unwrap();
    rolled_back
        .query_drop("INSERT INTO test_users (name) VALUES ('rolled back')")
        .await
        .unwrap();
    let count: Option<u64> = rolled_back
        .query_first("SELECT COUNT(*) FROM test_users")
        .await
        .unwrap();
    assert_eq!(count, Some(1));
    rolled_back.rollback().await.unwrap();

    assert_eq!(count_rows(&mut direct).await.unwrap(), 0);
    let response = server.end_test_response(proxy_port).await.unwrap();
    assert_eq!(response["restore_tables"], serde_json::json!([]));
    assert_eq!(response["restore_all_dependents"], false);
    assert_eq!(count_rows(&mut direct).await.unwrap(), 0);

    drop(proxy);
    proxy_pool.disconnect().await.unwrap();
    drop(direct);
    direct_pool.disconnect().await.unwrap();
    server.delete_session(proxy_port).await.unwrap();
}

#[cfg_attr(not(test_mysql), ignore = "set REWINDLY_TEST_MYSQL=1")]
#[tokio::test]
async fn test_cached_baseline_changes_are_reported_for_adapter_restoration() {
    use mysql_async::prelude::*;

    require_database();

    let upstream_port = mysql_port();
    let http_port = 14430;
    let proxy_port = 14431;
    let server = TestServer::start(http_port).await;
    let direct_url = format!(
        "mysql://{}:{}@{}:{}/rewindly_test",
        mysql_user(),
        mysql_password(),
        mysql_host(),
        upstream_port
    );
    let direct_pool = mysql_async::Pool::new(direct_url.as_str());
    let mut direct = direct_pool.get_conn().await.unwrap();
    setup_test_table(&mut direct).await.unwrap();
    direct
        .query_drop("INSERT INTO test_users (id, name) VALUES (1, 'first'), (2, 'second')")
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
    let proxy_url = format!(
        "mysql://{}:{}@127.0.0.1:{}/rewindly_test",
        mysql_user(),
        mysql_password(),
        proxy_port
    );
    let proxy_pool = mysql_async::Pool::new(proxy_url.as_str());
    let mut proxy = proxy_pool.get_conn().await.unwrap();
    server.wait_for_connected(proxy_port).await;
    server.setup_session(proxy_port).await.unwrap();
    server
        .start_test(proxy_port, "mutable baseline")
        .await
        .unwrap();

    proxy
        .query_drop("UPDATE test_users SET name = 'changed' WHERE id = 1")
        .await
        .unwrap();
    proxy
        .query_drop("DELETE FROM test_users WHERE id = 2")
        .await
        .unwrap();
    proxy
        .query_drop("INSERT INTO test_users (id, name) VALUES (3, 'created')")
        .await
        .unwrap();

    let response = server.end_test_response(proxy_port).await.unwrap();
    assert!(response_restores_table(&response, "test_users"));
    let remaining: Vec<(u64, String)> = direct
        .query("SELECT id, name FROM test_users ORDER BY id")
        .await
        .unwrap();
    assert_eq!(remaining, vec![(1, "changed".to_string())]);

    drop(proxy);
    proxy_pool.disconnect().await.unwrap();
    drop(direct);
    direct_pool.disconnect().await.unwrap();
    server.delete_session(proxy_port).await.unwrap();
}

#[cfg_attr(not(test_mysql), ignore = "set REWINDLY_TEST_MYSQL=1")]
#[tokio::test]
async fn test_passthrough_mode() {
    require_database();

    use mysql_async::prelude::*;

    let mysql_upstream_port = mysql_port();
    let http_port = 14700;
    let proxy_port = 14701;

    // Connect to upstream directly to set up test table
    let upstream_url = format!(
        "mysql://{}:{}@{}:{}/rewindly_test",
        mysql_user(),
        mysql_password(),
        mysql_host(),
        mysql_upstream_port
    );
    let upstream_pool = mysql_async::Pool::new(upstream_url.as_str());
    let mut upstream_conn = upstream_pool.get_conn().await.unwrap();

    // Setup test table
    upstream_conn
        .query_drop("DROP TABLE IF EXISTS passthrough_test")
        .await
        .unwrap();
    upstream_conn
        .query_drop(
            "CREATE TABLE passthrough_test (id INT AUTO_INCREMENT PRIMARY KEY, name VARCHAR(255))",
        )
        .await
        .unwrap();

    // Start server
    let server = TestServer::start(http_port).await;

    // Create passthrough session
    server
        .create_session_passthrough(proxy_port, mysql_upstream_port)
        .await
        .unwrap();

    // Connect through proxy
    let proxy_url = format!(
        "mysql://{}:{}@127.0.0.1:{}/rewindly_test",
        mysql_user(),
        mysql_password(),
        proxy_port
    );
    let proxy_pool = mysql_async::Pool::new(proxy_url.as_str());
    let mut proxy_conn = proxy_pool.get_conn().await.unwrap();

    // Wait for connection
    server.wait_for_connected(proxy_port).await;

    // In passthrough mode, setup is not required but we call it anyway
    server.setup_session(proxy_port).await.unwrap();

    // Execute queries through passthrough proxy
    proxy_conn
        .query_drop("INSERT INTO passthrough_test (name) VALUES ('alice')")
        .await
        .unwrap();

    proxy_conn
        .query_drop("INSERT INTO passthrough_test (name) VALUES ('bob')")
        .await
        .unwrap();

    // Verify data was inserted
    let count: Vec<i64> = proxy_conn
        .query("SELECT COUNT(*) FROM passthrough_test")
        .await
        .unwrap();
    assert_eq!(
        count[0], 2,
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
    upstream_conn
        .query_drop("DROP TABLE passthrough_test")
        .await
        .unwrap();
}

#[cfg_attr(not(test_mysql), ignore = "set REWINDLY_TEST_MYSQL=1")]
#[tokio::test]
async fn ordinary_cleanup_batch_continues_after_a_dropped_table() {
    require_database();
    use mysql_async::prelude::Queryable;
    use rewindlyd::engine::{mysql::MySqlExecutor, QueryExecutor};
    let url = format!(
        "mysql://{}:{}@{}:{}/rewindly_test",
        mysql_user(),
        mysql_password(),
        mysql_host(),
        mysql_port(),
    );
    let mut conn = mysql_async::Conn::new(mysql_async::Opts::from_url(&url).unwrap())
        .await
        .unwrap();
    conn.query_drop(
        "DROP TABLE IF EXISTS batch_first, batch_last;
         CREATE TABLE batch_first (id INT); CREATE TABLE batch_last (id INT);
                     INSERT INTO batch_first VALUES (1); INSERT INTO batch_last VALUES (2)",
    )
    .await
    .unwrap();

    let executor = MySqlExecutor::default();
    let tables = ["batch_first", "batch_missing", "batch_last"].map(str::to_owned);
    executor.cleanup_tables(&url, &tables, None).await.unwrap();

    let count = "SELECT (SELECT COUNT(*) FROM batch_first), (SELECT COUNT(*) FROM batch_last)";
    let remaining: Option<(u64, u64)> = conn.query_first(count).await.unwrap();
    assert_eq!(remaining, Some((0, 0)));

    conn.query_drop("INSERT INTO batch_first VALUES (3); INSERT INTO batch_last VALUES (4)")
        .await
        .unwrap();
    let tables = ["batch_first", "batch_last"].map(str::to_owned);
    executor.cleanup_tables(&url, &tables, None).await.unwrap();
    let remaining: Option<(u64, u64)> = conn.query_first(count).await.unwrap();
    assert_eq!(remaining, Some((0, 0)));
    conn.query_drop("DROP TABLE batch_first, batch_last")
        .await
        .unwrap();
}

#[path = "mysql/cleanup.rs"]
mod cleanup;
