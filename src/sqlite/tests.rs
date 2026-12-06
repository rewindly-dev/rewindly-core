use super::*;
use axum::{
    body::{to_bytes, Body},
    http::Request,
};
use serde_json::{json, Value};
use tower::ServiceExt;

async fn request(
    app: &Router,
    method: &str,
    path: &str,
    body: Value,
    expected: StatusCode,
) -> Value {
    let request = Request::builder()
        .method(method)
        .uri(path)
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))
        .unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 8192).await.unwrap();
    assert_eq!(status, expected, "{method} {path}: {bytes:?}");
    if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap()
    }
}

async fn session_request(app: &Router, method: &str, suffix: &str, expected: StatusCode) -> Value {
    request(
        app,
        method,
        &format!("/sessions/1{suffix}"),
        Value::Null,
        expected,
    )
    .await
}

async fn active_session() -> (Router, NamedTempFile) {
    let file = NamedTempFile::new().unwrap();
    Connection::open(file.path())
        .unwrap()
        .execute_batch("CREATE TABLE items(id INTEGER); INSERT INTO items VALUES (1)")
        .unwrap();
    let app = create_router();
    request(
        &app,
        "POST",
        "/sessions",
        json!({"port": 1, "database": file.path()}),
        StatusCode::CREATED,
    )
    .await;
    session_request(&app, "POST", "/setup", StatusCode::NO_CONTENT).await;
    request(
        &app,
        "POST",
        "/sessions/1/test",
        json!({"name": "write"}),
        StatusCode::OK,
    )
    .await;
    (app, file)
}

fn assert_baseline(file: &NamedTempFile) {
    let id: i64 = Connection::open(file.path())
        .unwrap()
        .query_row("SELECT id FROM items", [], |row| row.get(0))
        .unwrap();
    assert_eq!(id, 1);
}

#[tokio::test]
async fn failed_delete_reserves_database_until_restore_succeeds() {
    let (app, file) = active_session().await;
    let writer = Connection::open(file.path()).unwrap();
    writer
        .execute_batch("UPDATE items SET id = 2; BEGIN IMMEDIATE")
        .unwrap();
    session_request(&app, "DELETE", "", StatusCode::CONFLICT).await;
    drop(writer);

    let status = session_request(&app, "GET", "", StatusCode::OK).await;
    assert_eq!(status["state"], "testing");
    assert_eq!(status["test"], "write");
    request(
        &app,
        "POST",
        "/sessions",
        json!({"port": 2, "database": file.path()}),
        StatusCode::CONFLICT,
    )
    .await;
    request(
        &app,
        "POST",
        "/sessions/1/test",
        json!({"name": "next"}),
        StatusCode::CONFLICT,
    )
    .await;

    session_request(&app, "DELETE", "", StatusCode::NO_CONTENT).await;
    session_request(&app, "GET", "", StatusCode::NOT_FOUND).await;
    assert_baseline(&file);
}

#[tokio::test]
async fn end_retries_after_missing_database_without_recreating_it() {
    let (app, file) = active_session().await;
    Connection::open(file.path())
        .unwrap()
        .execute_batch("DROP TABLE items")
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let moved = dir.path().join("moved.db");
    std::fs::rename(file.path(), &moved).unwrap();
    session_request(&app, "POST", "/test/end", StatusCode::INTERNAL_SERVER_ERROR).await;
    assert!(!file.path().exists());
    std::fs::rename(moved, file.path()).unwrap();

    session_request(&app, "POST", "/setup", StatusCode::CONFLICT).await;
    let result = session_request(&app, "POST", "/test/end", StatusCode::OK).await;
    assert_eq!(
        result,
        json!({"restore_tables": [], "restore_all_dependents": false})
    );
    let status = session_request(&app, "GET", "", StatusCode::OK).await;
    assert_eq!(status["state"], "connected");
    assert_eq!(status["test"], Value::Null);
    assert_baseline(&file);
}
