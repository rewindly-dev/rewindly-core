use axum::{
    body::{to_bytes, Body},
    http::{Request, StatusCode},
    Router,
};
use rusqlite::Connection;
use serde_json::{json, Value};
use tempfile::TempDir;
use tower::ServiceExt;

struct Database {
    _directory: TempDir,
    path: std::path::PathBuf,
}

impl Database {
    fn new(wal: bool) -> Self {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("test.sqlite3");
        let db = Connection::open(&path).unwrap();
        if wal {
            db.execute_batch("PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0;")
                .unwrap();
        }
        db.execute_batch("
            PRAGMA foreign_keys=ON;
            CREATE TABLE parents (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT, data BLOB);
            CREATE TABLE children (id INTEGER PRIMARY KEY, parent_id INTEGER REFERENCES parents(id) ON DELETE CASCADE);
            INSERT INTO parents VALUES (1, 'baseline', X'00ff');
            INSERT INTO parents VALUES (2, 'preserve', NULL);
            INSERT INTO children VALUES (1, 1);
        ").unwrap();
        Self {
            _directory: directory,
            path,
        }
    }

    fn connect(&self) -> Connection {
        let db = Connection::open(&self.path).unwrap();
        db.execute_batch("PRAGMA foreign_keys=ON;").unwrap();
        db
    }

    fn assert_baseline(&self) {
        let db = self.connect();
        let rows: Vec<(i64, String, Option<Vec<u8>>)> = db
            .prepare("SELECT * FROM parents ORDER BY id")
            .unwrap()
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(
            rows,
            vec![
                (1, "baseline".into(), Some(vec![0, 255])),
                (2, "preserve".into(), None)
            ]
        );
        assert_eq!(
            db.query_row("SELECT count(*) FROM children", [], |r| r.get::<_, i64>(0))
                .unwrap(),
            1
        );
        assert_eq!(
            db.query_row(
                "SELECT seq FROM sqlite_sequence WHERE name='parents'",
                [],
                |r| r.get::<_, i64>(0)
            )
            .unwrap(),
            2
        );
        assert_eq!(
            db.query_row(
                "SELECT count(*) FROM sqlite_schema WHERE name='test_only'",
                [],
                |r| r.get::<_, i64>(0)
            )
            .unwrap(),
            0
        );
        assert_eq!(
            db.query_row("PRAGMA integrity_check", [], |r| r.get::<_, String>(0))
                .unwrap(),
            "ok"
        );
    }
}

async fn request(app: &Router, method: &str, path: &str, body: Value) -> (StatusCode, Value) {
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method(method)
                .uri(path)
                .header("content-type", "application/json")
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

async fn expect(app: &Router, method: &str, path: &str, body: Value, status: StatusCode) -> Value {
    let (actual, response) = request(app, method, path, body).await;
    assert_eq!(actual, status, "{method} {path}: {response}");
    response
}

async fn create(app: &Router, database: &Database, port: u16) {
    let response = expect(
        app,
        "POST",
        "/sessions",
        json!({"port":port,"database":database.path}),
        StatusCode::CREATED,
    )
    .await;
    assert_eq!(response["state"], "connected");
}

async fn setup(app: &Router, port: u16) {
    expect(
        app,
        "POST",
        &format!("/sessions/{port}/setup"),
        json!({}),
        StatusCode::NO_CONTENT,
    )
    .await;
}

async fn start(app: &Router, port: u16) {
    expect(
        app,
        "POST",
        &format!("/sessions/{port}/test"),
        json!({"name":"example"}),
        StatusCode::OK,
    )
    .await;
}

#[tokio::test]
async fn restores_committed_writes_deletes_schema_blobs_and_sequences_in_both_journal_modes() {
    for wal in [false, true] {
        let database = Database::new(wal);
        let app = rewindlyd::sqlite::create_router();
        create(&app, &database, 16300).await;
        setup(&app, 16300).await;
        for _ in 0..2 {
            start(&app, 16300).await;
            let db = database.connect();
            db.execute_batch(
                "
                BEGIN;
                DELETE FROM parents WHERE id=1;
                UPDATE parents SET name='updated' WHERE id=2;
                INSERT INTO parents(name) VALUES ('committed');
                SAVEPOINT inner_test;
                INSERT INTO parents(name) VALUES ('savepoint rollback');
                ROLLBACK TO inner_test;
                RELEASE inner_test;
                COMMIT;
                BEGIN;
                INSERT INTO parents(name) VALUES ('transaction rollback');
                ROLLBACK;
                CREATE TABLE test_only (id INTEGER PRIMARY KEY);
            ",
            )
            .unwrap();
            let other_connection = database.connect();
            assert_eq!(
                other_connection
                    .query_row("SELECT name FROM parents WHERE id=2", [], |r| r
                        .get::<_, String>(0))
                    .unwrap(),
                "updated"
            );
            other_connection
                .execute("INSERT INTO parents(name) VALUES ('second connection')", [])
                .unwrap();
            drop(other_connection);
            drop(db);
            let result = expect(
                &app,
                "POST",
                "/sessions/16300/test/end",
                json!({}),
                StatusCode::OK,
            )
            .await;
            assert_eq!(
                result,
                json!({"restore_tables":[],"restore_all_dependents":false})
            );
            database.assert_baseline();
        }
        expect(
            &app,
            "DELETE",
            "/sessions/16300",
            json!({}),
            StatusCode::NO_CONTENT,
        )
        .await;
        database.assert_baseline();
    }
}

#[tokio::test]
async fn setup_captures_committed_wal_pages_without_copying_the_main_file_alone() {
    let database = Database::new(true);
    let app = rewindlyd::sqlite::create_router();
    create(&app, &database, 1).await;
    let keeper = database.connect();
    keeper
        .execute_batch("PRAGMA wal_autocheckpoint=0; INSERT INTO parents(name) VALUES ('in WAL');")
        .unwrap();
    // Keep this idle handle open to prove backup includes uncheckpointed pages.
    setup(&app, 1).await;
    drop(keeper);
    start(&app, 1).await;
    database
        .connect()
        .execute("DELETE FROM parents WHERE name='in WAL'", [])
        .unwrap();
    expect(
        &app,
        "POST",
        "/sessions/1/test/end",
        json!({}),
        StatusCode::OK,
    )
    .await;
    assert_eq!(
        database
            .connect()
            .query_row(
                "SELECT count(*) FROM parents WHERE name='in WAL'",
                [],
                |r| r.get::<_, i64>(0)
            )
            .unwrap(),
        1
    );
}

#[tokio::test]
async fn enforces_lifecycle_and_preserves_original_baseline() {
    let database = Database::new(false);
    let app = rewindlyd::sqlite::create_router();
    expect(&app, "GET", "/sessions/1", json!({}), StatusCode::NOT_FOUND).await;
    create(&app, &database, 1).await;
    expect(
        &app,
        "POST",
        "/sessions/1/test",
        json!({"name":"early"}),
        StatusCode::PRECONDITION_FAILED,
    )
    .await;
    expect(
        &app,
        "POST",
        "/sessions/1/test/end",
        json!({}),
        StatusCode::CONFLICT,
    )
    .await;
    setup(&app, 1).await;
    expect(
        &app,
        "POST",
        "/sessions/1/setup",
        json!({}),
        StatusCode::CONFLICT,
    )
    .await;
    start(&app, 1).await;
    expect(
        &app,
        "POST",
        "/sessions/1/test",
        json!({"name":"nested"}),
        StatusCode::CONFLICT,
    )
    .await;
    expect(
        &app,
        "POST",
        "/sessions/1/setup",
        json!({}),
        StatusCode::CONFLICT,
    )
    .await;
    let status = expect(&app, "GET", "/sessions/1", json!({}), StatusCode::OK).await;
    assert_eq!(status["state"], "testing");
    assert_eq!(status["connected_connections"], 0);
    database
        .connect()
        .execute("DELETE FROM parents", [])
        .unwrap();
    expect(
        &app,
        "DELETE",
        "/sessions/1",
        json!({}),
        StatusCode::NO_CONTENT,
    )
    .await;
    database.assert_baseline();
    expect(&app, "GET", "/sessions/1", json!({}), StatusCode::NOT_FOUND).await;
    create(&app, &database, 1).await;
    expect(
        &app,
        "DELETE",
        "/sessions/1",
        json!({}),
        StatusCode::NO_CONTENT,
    )
    .await;
}

#[tokio::test]
async fn failed_restore_keeps_testing_and_can_be_retried_including_delete() {
    let database = Database::new(false);
    let app = rewindlyd::sqlite::create_router();
    create(&app, &database, 1).await;
    setup(&app, 1).await;
    start(&app, 1).await;
    let writer = database.connect();
    writer
        .execute_batch("BEGIN IMMEDIATE; DELETE FROM parents;")
        .unwrap();
    for (method, path) in [("POST", "/sessions/1/test/end"), ("DELETE", "/sessions/1")] {
        expect(&app, method, path, json!({}), StatusCode::CONFLICT).await;
        let state = expect(&app, "GET", "/sessions/1", json!({}), StatusCode::OK).await;
        assert_eq!(state["state"], "testing");
        expect(
            &app,
            "POST",
            "/sessions/1/test",
            json!({"name":"too soon"}),
            StatusCode::CONFLICT,
        )
        .await;
    }
    writer.execute_batch("COMMIT").unwrap();
    drop(writer);
    expect(
        &app,
        "POST",
        "/sessions/1/test/end",
        json!({}),
        StatusCode::OK,
    )
    .await;
    database.assert_baseline();
}

#[tokio::test]
async fn isolates_workers_and_rejects_shared_files_and_identifiers() {
    let one = Database::new(false);
    let two = Database::new(false);
    let app = rewindlyd::sqlite::create_router();
    create(&app, &one, 1).await;
    expect(
        &app,
        "POST",
        "/sessions",
        json!({"port":2,"database":one.path}),
        StatusCode::CONFLICT,
    )
    .await;
    expect(
        &app,
        "POST",
        "/sessions",
        json!({"port":1,"database":two.path}),
        StatusCode::CONFLICT,
    )
    .await;
    create(&app, &two, 2).await;
    tokio::join!(setup(&app, 1), setup(&app, 2));
    tokio::join!(start(&app, 1), start(&app, 2));
    one.connect().execute("DELETE FROM parents", []).unwrap();
    two.connect()
        .execute("UPDATE parents SET name='worker two'", [])
        .unwrap();
    expect(
        &app,
        "POST",
        "/sessions/1/test/end",
        json!({}),
        StatusCode::OK,
    )
    .await;
    one.assert_baseline();
    assert_eq!(
        two.connect()
            .query_row("SELECT name FROM parents WHERE id=1", [], |r| r
                .get::<_, String>(0))
            .unwrap(),
        "worker two"
    );
    // Compatibility endpoint is supported for SQLite too.
    expect(
        &app,
        "DELETE",
        "/sessions/2/test",
        json!({}),
        StatusCode::OK,
    )
    .await;
    two.assert_baseline();
}

#[tokio::test]
async fn rejects_unsupported_options_and_non_file_databases() {
    let database = Database::new(false);
    let app = rewindlyd::sqlite::create_router();
    for path in [
        "",
        ":memory:",
        "file:/tmp/test.sqlite3",
        "relative.sqlite3",
        "/missing-rewindly-dir/db.sqlite3",
    ] {
        expect(
            &app,
            "POST",
            "/sessions",
            json!({"port":1,"database":path}),
            StatusCode::BAD_REQUEST,
        )
        .await;
    }
    expect(
        &app,
        "POST",
        "/sessions",
        json!({"port":1,"database":database.path.parent().unwrap()}),
        StatusCode::BAD_REQUEST,
    )
    .await;
    for (key, value) in [
        ("upstream", json!("localhost")),
        ("user", json!("root")),
        ("password", json!("secret")),
        ("search_path", json!("public")),
        ("except_tables", json!({"parents":{"cached":true}})),
        ("passthrough", json!(true)),
    ] {
        let mut body = json!({"port":1,"database":database.path});
        body[key] = value;
        expect(&app, "POST", "/sessions", body, StatusCode::BAD_REQUEST).await;
    }
    create(&app, &database, 1).await;
}

#[cfg(unix)]
#[tokio::test]
async fn rejects_symlink_and_hardlink_aliases_and_file_replacement() {
    let database = Database::new(false);
    let app = rewindlyd::sqlite::create_router();
    create(&app, &database, 1).await;
    setup(&app, 1).await;
    let alias = database.path.with_extension("alias");
    std::os::unix::fs::symlink(&database.path, &alias).unwrap();
    expect(
        &app,
        "POST",
        "/sessions",
        json!({"port":2,"database":alias}),
        StatusCode::CONFLICT,
    )
    .await;
    let hardlink = database.path.with_extension("hardlink");
    std::fs::hard_link(&database.path, &hardlink).unwrap();
    expect(
        &app,
        "POST",
        "/sessions",
        json!({"port":2,"database":hardlink}),
        StatusCode::CONFLICT,
    )
    .await;
    start(&app, 1).await;
    std::fs::rename(&database.path, database.path.with_extension("old")).unwrap();
    Connection::open(&database.path).unwrap();
    expect(
        &app,
        "POST",
        "/sessions/1/test/end",
        json!({}),
        StatusCode::CONFLICT,
    )
    .await;
    assert_eq!(
        Connection::open(&database.path)
            .unwrap()
            .query_row("SELECT count(*) FROM sqlite_schema", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        0
    );
}
