use super::{mysql_host, mysql_password, mysql_port, mysql_user, require_database, TestServer};
use mysql_async::{prelude::Queryable, Conn, Opts};
use rewindlyd::engine::{mysql::MySqlExecutor, QueryExecutor};

fn connection_url(host: &str, port: u16) -> String {
    format!(
        "mysql://{}:{}@{host}:{port}/rewindly_test",
        mysql_user(),
        mysql_password()
    )
}

async fn fixture(sql: &str) -> anyhow::Result<(Conn, MySqlExecutor, String)> {
    let url = connection_url(&mysql_host(), mysql_port());
    let mut conn = Conn::new(Opts::from_url(&url)?).await?;
    conn.query_drop(sql).await?;
    Ok((conn, MySqlExecutor::default(), url))
}

#[cfg_attr(not(test_mysql), ignore = "set REWINDLY_TEST_MYSQL=1")]
#[tokio::test]
async fn composite_keys_preserve_only_exact_pairs() -> anyhow::Result<()> {
    require_database();
    let (mut conn, executor, url) = fixture(
        "DROP TABLE IF EXISTS memberships;
         CREATE TABLE memberships (team INT, code VARCHAR(16), PRIMARY KEY (team, code));
         INSERT INTO memberships VALUES (1, 'a'), (2, 'b')",
    )
    .await?;
    let tables = ["memberships".to_owned()];
    let cache = executor.cache_tables_baseline(&url, &tables, None).await?;
    conn.query_drop("INSERT INTO memberships VALUES (1, 'b'), (2, 'a')")
        .await?;
    executor
        .cleanup_with_pk_cache(&url, &tables, &cache, None)
        .await?;
    let rows: Vec<(u32, String)> = conn
        .query("SELECT team, code FROM memberships ORDER BY team")
        .await?;
    assert_eq!(rows, [(1, "a".into()), (2, "b".into())]);
    conn.query_drop("DROP TABLE memberships").await?;
    Ok(())
}

#[cfg_attr(not(test_mysql), ignore = "set REWINDLY_TEST_MYSQL=1")]
#[tokio::test]
async fn parent_first_cleanup_removes_both_sides_of_foreign_key() -> anyhow::Result<()> {
    require_database();
    let (mut conn, executor, url) = fixture(
        "DROP TABLE IF EXISTS fk_child; DROP TABLE IF EXISTS fk_parent;
         CREATE TABLE fk_parent (id INT PRIMARY KEY) ENGINE=InnoDB;
         CREATE TABLE fk_child (
             parent_id INT, FOREIGN KEY (parent_id) REFERENCES fk_parent(id)
         ) ENGINE=InnoDB;
         INSERT INTO fk_parent VALUES (1); INSERT INTO fk_child VALUES (1)",
    )
    .await?;
    let tables = ["fk_parent", "fk_child"].map(str::to_owned);
    executor.cleanup_tables(&url, &tables, None).await?;
    let counts: Option<(u64, u64)> = conn
        .query_first("SELECT (SELECT COUNT(*) FROM fk_parent), (SELECT COUNT(*) FROM fk_child)")
        .await?;
    assert_eq!(counts, Some((0, 0)));
    conn.query_drop("DROP TABLE fk_child; DROP TABLE fk_parent")
        .await?;
    Ok(())
}

#[cfg_attr(not(test_mysql), ignore = "set REWINDLY_TEST_MYSQL=1")]
#[tokio::test]
async fn bulk_cleanup_reuses_distinct_baselines_across_tests() -> anyhow::Result<()> {
    require_database();
    let (mut conn, executor, url) = fixture(
        "DROP TABLE IF EXISTS bulk_a, bulk_b, bulk_ordinary;
         CREATE TABLE bulk_a (id INT PRIMARY KEY);
         CREATE TABLE bulk_b (id INT PRIMARY KEY);
         CREATE TABLE bulk_ordinary (id INT);
         INSERT INTO bulk_a VALUES (1); INSERT INTO bulk_b VALUES (2)",
    )
    .await?;
    let tables = ["bulk_a", "bulk_b"].map(str::to_owned);
    let cache = executor.cache_tables_baseline(&url, &tables, None).await?;
    for _ in 0..2 {
        conn.query_drop(
            "INSERT INTO bulk_a VALUES (2); INSERT INTO bulk_b VALUES (1);
             INSERT INTO bulk_ordinary VALUES (3)",
        )
        .await?;
        executor
            .cleanup_tables_and_pk_cache(&url, &["bulk_ordinary".into()], &tables, &cache, None)
            .await?;
        let rows: Vec<(u32, u32)> = conn
            .query("SELECT a.id, b.id FROM bulk_a a CROSS JOIN bulk_b b")
            .await?;
        assert_eq!(rows, [(1, 2)]);
        assert_eq!(
            conn.query_first::<u64, _>("SELECT COUNT(*) FROM bulk_ordinary")
                .await?,
            Some(0)
        );
    }
    conn.query_drop("DROP TABLE bulk_a, bulk_b, bulk_ordinary")
        .await?;
    Ok(())
}

#[cfg_attr(not(test_mysql), ignore = "set REWINDLY_TEST_MYSQL=1")]
#[tokio::test]
async fn empty_baseline_deletes_all_new_rows() -> anyhow::Result<()> {
    require_database();
    let (mut conn, executor, url) =
        fixture("DROP TABLE IF EXISTS empty_seed; CREATE TABLE empty_seed (id INT PRIMARY KEY)")
            .await?;
    let tables = ["empty_seed".to_owned()];
    let cache = executor.cache_tables_baseline(&url, &tables, None).await?;
    assert!(cache["empty_seed"].is_empty());
    conn.query_drop("INSERT INTO empty_seed VALUES (1), (2)")
        .await?;
    executor
        .cleanup_with_pk_cache(&url, &tables, &cache, None)
        .await?;
    assert_eq!(
        conn.query_first::<u64, _>("SELECT COUNT(*) FROM empty_seed")
            .await?,
        Some(0)
    );
    conn.query_drop("DROP TABLE empty_seed").await?;
    Ok(())
}

#[cfg_attr(not(test_mysql), ignore = "set REWINDLY_TEST_MYSQL=1")]
#[tokio::test]
async fn missing_primary_key_does_not_turn_into_an_empty_baseline() -> anyhow::Result<()> {
    require_database();
    let (mut conn, executor, url) = fixture(
        "DROP TABLE IF EXISTS no_key_seed; CREATE TABLE no_key_seed (id INT);
         INSERT INTO no_key_seed VALUES (1)",
    )
    .await?;
    let tables = ["no_key_seed".to_owned()];
    let cache = executor.cache_tables_baseline(&url, &tables, None).await?;
    assert!(!cache.contains_key("no_key_seed"));
    executor
        .cleanup_with_pk_cache(&url, &tables, &cache, None)
        .await?;
    assert_eq!(
        conn.query::<u32, _>("SELECT id FROM no_key_seed").await?,
        [1]
    );
    conn.query_drop("DROP TABLE no_key_seed").await?;
    Ok(())
}

#[cfg_attr(not(test_mysql), ignore = "set REWINDLY_TEST_MYSQL=1")]
#[tokio::test]
async fn view_error_is_reported_and_later_tables_are_cleaned() -> anyhow::Result<()> {
    require_database();
    let (mut conn, executor, url) = fixture(
        "CREATE OR REPLACE VIEW cleanup_view AS SELECT 1 AS id;
         DROP TABLE IF EXISTS after_view; CREATE TABLE after_view (id INT);
         INSERT INTO after_view VALUES (1)",
    )
    .await?;
    let tables = ["cleanup_view", "after_view"].map(str::to_owned);
    let error = executor
        .cleanup_tables(&url, &tables, None)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("cleanup_view"), "{error}");
    assert_eq!(
        conn.query_first::<u64, _>("SELECT COUNT(*) FROM after_view")
            .await?,
        Some(0)
    );
    conn.query_drop("DROP VIEW cleanup_view; DROP TABLE after_view")
        .await?;
    Ok(())
}

#[cfg_attr(not(test_mysql), ignore = "set REWINDLY_TEST_MYSQL=1")]
#[tokio::test]
async fn large_baseline_fits_small_client_packets() -> anyhow::Result<()> {
    require_database();
    let (mut conn, executor, url) = fixture(
        "DROP TABLE IF EXISTS packet_items; CREATE TABLE packet_items (id INT PRIMARY KEY);
         INSERT INTO packet_items WITH RECURSIVE ids(n) AS (
            SELECT 1 UNION ALL SELECT n+1 FROM ids WHERE n < 1000
         ) SELECT n FROM ids",
    )
    .await?;
    // Limit only the executor's driver. The server settings are shared across tests.
    let url = format!("{url}?max_allowed_packet=1024");
    let tables = ["packet_items".to_owned()];
    let cache = executor.cache_tables_baseline(&url, &tables, None).await?;
    assert_eq!(cache["packet_items"].baseline_pks.len(), 1000);
    conn.query_drop("INSERT INTO packet_items VALUES (0), (1001)")
        .await?;
    executor
        .cleanup_with_pk_cache(&url, &tables, &cache, None)
        .await?;
    let ids: Vec<u32> = conn
        .query("SELECT id FROM packet_items ORDER BY id")
        .await?;
    assert_eq!(ids, (1..=1000).collect::<Vec<_>>());
    conn.query_drop("DROP TABLE packet_items").await?;
    Ok(())
}

#[cfg_attr(not(test_mysql), ignore = "set REWINDLY_TEST_MYSQL=1")]
#[tokio::test]
async fn qualified_cached_table_matches_proxy_writes() -> anyhow::Result<()> {
    require_database();
    let (mut direct, _, _) = fixture(
        "DROP TABLE IF EXISTS qualified_items; CREATE TABLE qualified_items (id INT PRIMARY KEY);
         INSERT INTO qualified_items VALUES (1)",
    )
    .await?;
    let server = TestServer::start(14730).await;
    let port = 14731;
    server
        .create_session_with_except_tables(
            port,
            mysql_port(),
            serde_json::json!({
                "rewindly_test.qualified_items": {"cached": true}
            }),
        )
        .await
        .unwrap();
    let mut proxy = Conn::new(Opts::from_url(&connection_url("127.0.0.1", port))?).await?;
    server.wait_for_connected(port).await;
    server.setup_session(port).await.unwrap();
    server.start_test(port, "qualified direct").await.unwrap();
    proxy
        .query_drop("INSERT INTO `rewindly_test`.`qualified_items` VALUES (2)")
        .await?;
    server.end_test(port).await.unwrap();
    let ids: Vec<u32> = direct.query("SELECT id FROM qualified_items").await?;
    assert_eq!(ids, [1]);

    server.start_test(port, "qualified prepared").await.unwrap();
    proxy
        .exec_drop("INSERT INTO rewindly_test.qualified_items VALUES (?)", (3,))
        .await?;
    server.end_test(port).await.unwrap();
    let ids: Vec<u32> = direct.query("SELECT id FROM qualified_items").await?;
    assert_eq!(ids, [1]);
    server.delete_session(port).await.unwrap();
    direct.query_drop("DROP TABLE qualified_items").await?;
    Ok(())
}

#[cfg_attr(not(test_mysql), ignore = "set REWINDLY_TEST_MYSQL=1")]
#[tokio::test]
async fn qualified_writes_preserve_native_keys() -> anyhow::Result<()> {
    require_database();
    let (mut direct, _, _) = fixture(
        "DROP TABLE IF EXISTS native_keys;
         CREATE TABLE native_keys (a DATE,b DECIMAL(24,4),c TINYINT,d ENUM('a','b'),e BINARY(16), PRIMARY KEY(a,b,c,d,e));
         INSERT INTO native_keys VALUES ('2026-01-01',12345678901234567890.1234,-1,'a',X'FF00')"
    ).await?;
    let server = TestServer::start(14732).await;
    let port = 14733;
    server
        .create_session_with_except_tables(
            port,
            mysql_port(),
            serde_json::json!({"native_keys":{"cached":true}}),
        )
        .await
        .unwrap();
    let mut proxy = Conn::new(Opts::from_url(&connection_url("127.0.0.1", port))?).await?;
    server.setup_session(port).await.unwrap();
    server.start_test(port, "native keys").await.unwrap();
    proxy
        .exec_drop(
            "INSERT INTO rewindly_test.native_keys VALUES ('2026-01-02',1,?,'b',X'FE')",
            (2,),
        )
        .await?;
    proxy
        .query_drop("UPDATE rewindly_test.native_keys SET c=c")
        .await?;
    let result = server.end_test_response(port).await.unwrap();
    assert_eq!(
        result["restore_tables"],
        serde_json::json!(["`native_keys`"])
    );
    assert_eq!(
        direct.query::<i32, _>("SELECT c FROM native_keys").await?,
        [-1]
    );
    server.delete_session(port).await.unwrap();
    Ok(())
}

#[cfg_attr(not(test_mysql), ignore = "set REWINDLY_TEST_MYSQL=1")]
#[tokio::test]
async fn mysql_insert_forms_are_cleaned_independently() -> anyhow::Result<()> {
    require_database();
    let (mut direct, _, _) =
        fixture("DROP TABLE IF EXISTS dialect_items; CREATE TABLE dialect_items (v VARCHAR(20))")
            .await?;
    let server = TestServer::start(14734).await;
    let port = 14735;
    server.create_session(port, mysql_port()).await.unwrap();
    let mut proxy = Conn::new(Opts::from_url(&connection_url("127.0.0.1", port))?).await?;
    proxy
        .query_drop("PREPARE ins FROM 'INSERT INTO dialect_items SET v=1'")
        .await?;
    server.setup_session(port).await.unwrap();
    for query in [
        r"INSERT INTO dialect_items VALUES ('it\'s')",
        "INSERT INTO dialect_items SET v=1",
        "# hello\nINSERT INTO dialect_items VALUES (2)",
        "EXECUTE ins",
        "PREPARE batch FROM 'INSERT INTO dialect_items VALUES (''a;b'')'; EXECUTE batch; DEALLOCATE PREPARE batch",
    ] {
        server.start_test(port, "dialect").await.unwrap();
        proxy.query_drop(query).await?;
        server.end_test(port).await.unwrap();
        assert_eq!(
            direct
                .query_first::<u64, _>("SELECT COUNT(*) FROM dialect_items")
                .await?,
            Some(0),
            "{query}"
        );
    }
    server.delete_session(port).await.unwrap();
    Ok(())
}

#[cfg_attr(not(test_mysql), ignore = "set REWINDLY_TEST_MYSQL=1")]
#[tokio::test]
async fn text_prefix_primary_key_preserves_long_seed() -> anyhow::Result<()> {
    require_database();
    let (mut conn, executor, url) = fixture(
        "DROP TABLE IF EXISTS prefix_items;
        CREATE TABLE prefix_items (id TEXT, PRIMARY KEY(id(50)));
        INSERT INTO prefix_items VALUES (REPEAT('x', 80))",
    )
    .await?;
    let tables = ["prefix_items".to_owned()];
    let cache = executor.cache_tables_baseline(&url, &tables, None).await?;
    conn.query_drop("INSERT INTO prefix_items VALUES (CONCAT(REPEAT('x',49),'y'))")
        .await?;
    executor
        .cleanup_with_pk_cache(&url, &tables, &cache, None)
        .await?;
    assert_eq!(
        conn.query::<String, _>("SELECT id FROM prefix_items")
            .await?,
        ["x".repeat(80)]
    );
    Ok(())
}

async fn check_prefix_key(column: &str, seed: &str, inserted: &str) -> anyhow::Result<()> {
    require_database();
    let (mut conn, executor, url) = fixture(&format!(
        "DROP TABLE IF EXISTS prefix_items;
        CREATE TABLE prefix_items (id {column}, PRIMARY KEY(id(50))) DEFAULT CHARSET=utf8mb4;
        INSERT INTO prefix_items VALUES ({seed})"
    ))
    .await?;
    let tables = ["prefix_items".to_owned()];
    let cache = executor.cache_tables_baseline(&url, &tables, None).await?;
    for _ in 0..2 {
        conn.query_drop(format!("INSERT INTO prefix_items VALUES ({inserted})"))
            .await?;
        executor
            .cleanup_with_pk_cache(&url, &tables, &cache, None)
            .await?;
        assert_eq!(
            conn.query::<u8, _>(format!(
                "SELECT BINARY id = BINARY {seed} FROM prefix_items"
            ))
            .await?,
            [1]
        );
    }
    Ok(())
}

#[cfg_attr(not(test_mysql), ignore = "set REWINDLY_TEST_MYSQL=1")]
#[tokio::test]
async fn blob_prefix_preserves_invalid_utf8() -> anyhow::Result<()> {
    check_prefix_key("BLOB", "X'FF0080'", "X'FF0081'").await
}

#[cfg_attr(not(test_mysql), ignore = "set REWINDLY_TEST_MYSQL=1")]
#[tokio::test]
async fn wide_varchar_prefix_preserves_long_seed() -> anyhow::Result<()> {
    check_prefix_key(
        "VARCHAR(1000)",
        "REPEAT('x',900)",
        "CONCAT(REPEAT('x',49),'y')",
    )
    .await
}

#[cfg_attr(not(test_mysql), ignore = "set REWINDLY_TEST_MYSQL=1")]
#[tokio::test]
async fn cached_unique_key_without_primary_preserves_seed() -> anyhow::Result<()> {
    require_database();
    let (mut direct, _, _) = fixture(
        "DROP TABLE IF EXISTS unique_seed;
        CREATE TABLE unique_seed (id INT NOT NULL UNIQUE);
        INSERT INTO unique_seed VALUES (1)",
    )
    .await?;
    let server = TestServer::start(14736).await;
    let port = 14737;
    server
        .create_session_with_except_tables(
            port,
            mysql_port(),
            serde_json::json!({"unique_seed":{"cached":true}}),
        )
        .await
        .unwrap();
    let mut proxy = Conn::new(Opts::from_url(&connection_url("127.0.0.1", port))?).await?;
    server.setup_session(port).await.unwrap();
    for prepared in [false, true] {
        server.start_test(port, "unique key").await.unwrap();
        if prepared {
            proxy
                .exec_drop("INSERT INTO unique_seed VALUES (?)", (2,))
                .await?;
        } else {
            proxy
                .query_drop("INSERT INTO unique_seed VALUES (2)")
                .await?;
        }
        server.end_test(port).await.unwrap();
        assert_eq!(
            direct.query::<i32, _>("SELECT id FROM unique_seed").await?,
            [1]
        );
    }
    server.delete_session(port).await.unwrap();
    Ok(())
}

#[cfg_attr(not(test_mysql), ignore = "set REWINDLY_TEST_MYSQL=1")]
#[tokio::test]
async fn cached_key_selection_respects_mysql_pri_columns() -> anyhow::Result<()> {
    require_database();
    let (mut conn, executor, url) = fixture(
        "DROP TABLE IF EXISTS nullable_key,implicit_key,explicit_key;
        CREATE TABLE nullable_key(id INT UNIQUE);
        CREATE TABLE implicit_key(a INT NOT NULL,b INT NOT NULL,c INT NOT NULL,
            UNIQUE KEY z_first(b,a), UNIQUE KEY a_other(c));
        CREATE TABLE explicit_key(a INT NOT NULL UNIQUE,b INT PRIMARY KEY);
        INSERT INTO implicit_key VALUES (1,1,1),(2,2,2)",
    )
    .await?;
    let tables = ["nullable_key", "implicit_key", "explicit_key"].map(str::to_owned);
    let cache = executor.cache_tables_baseline(&url, &tables, None).await?;
    assert!(!cache.contains_key("nullable_key"));
    let names = |name: &str| {
        cache[name]
            .pk_columns
            .iter()
            .map(|c| c.name.as_str())
            .collect::<Vec<_>>()
    };
    assert_eq!(names("explicit_key"), ["b"]);
    assert_eq!(names("implicit_key"), ["a", "b"]);
    conn.query_drop("INSERT INTO implicit_key VALUES (1,2,3),(2,1,4)")
        .await?;
    executor
        .cleanup_with_pk_cache(&url, &["implicit_key".to_owned()], &cache, None)
        .await?;
    assert_eq!(
        conn.query::<i32, _>("SELECT c FROM implicit_key ORDER BY c")
            .await?,
        [1, 2]
    );
    Ok(())
}

#[cfg_attr(not(test_mysql), ignore = "set REWINDLY_TEST_MYSQL=1")]
#[tokio::test]
async fn composite_prefixes_follow_the_explicit_primary_index() -> anyhow::Result<()> {
    require_database();
    let (mut conn, executor, url) = fixture(
        "DROP TABLE IF EXISTS composite_prefix;
         CREATE TABLE composite_prefix (
             a VARCHAR(1000), b VARBINARY(1000), PRIMARY KEY (b(3), a(20)), KEY secondary (a(4))
         ) DEFAULT CHARSET=utf8mb4;
         INSERT INTO composite_prefix VALUES (REPEAT('x',900), X'FF0080'), (REPEAT('y',900), X'FF0081')",
    ).await?;
    let tables = ["composite_prefix".to_owned()];
    let cache = executor.cache_tables_baseline(&url, &tables, None).await?;
    conn.query_drop(
        "INSERT INTO composite_prefix VALUES (REPEAT('x',900), X'FF0081'), (REPEAT('y',900), X'FF0080')",
    ).await?;
    executor
        .cleanup_with_pk_cache(&url, &tables, &cache, None)
        .await?;
    let rows: Vec<(String, String)> = conn
        .query("SELECT a, HEX(b) FROM composite_prefix ORDER BY a")
        .await?;
    assert_eq!(
        rows,
        [
            ("x".repeat(900), "FF0080".into()),
            ("y".repeat(900), "FF0081".into())
        ]
    );
    Ok(())
}

#[cfg_attr(not(test_mysql), ignore = "set REWINDLY_TEST_MYSQL=1")]
#[tokio::test]
async fn setup_rejects_unique_prefix_until_primary_key_is_available() -> anyhow::Result<()> {
    require_database();
    let (mut direct, _, _) = fixture(
        "DROP TABLE IF EXISTS prefix_only;
         CREATE TABLE prefix_only (id TEXT NOT NULL, UNIQUE(id(50)));
         INSERT INTO prefix_only VALUES ('seed')",
    )
    .await?;
    let server = TestServer::start(14738).await;
    let port = 14739;
    server
        .create_session_with_except_tables(
            port,
            mysql_port(),
            serde_json::json!({"prefix_only":{"cached":true}}),
        )
        .await
        .unwrap();
    let mut proxy = Conn::new(Opts::from_url(&connection_url("127.0.0.1", port))?).await?;
    let response = reqwest::Client::new()
        .post(format!(
            "http://127.0.0.1:{}/sessions/{port}/setup",
            server.http_port
        ))
        .send()
        .await?;
    assert_eq!(response.status(), 400);
    let error = response.text().await?;
    assert!(
        error.contains("prefix_only") && error.contains("no usable primary key"),
        "{error}"
    );
    assert!(server.start_test(port, "invalid baseline").await.is_err());

    direct
        .query_drop("ALTER TABLE prefix_only ADD PRIMARY KEY(id(50))")
        .await?;
    server.setup_session(port).await.unwrap();
    server.start_test(port, "fixed key").await.unwrap();
    proxy
        .query_drop("INSERT INTO prefix_only VALUES ('test')")
        .await?;
    server.end_test(port).await.unwrap();
    assert_eq!(
        direct
            .query::<String, _>("SELECT id FROM prefix_only")
            .await?,
        ["seed"]
    );
    server.delete_session(port).await.unwrap();
    Ok(())
}
