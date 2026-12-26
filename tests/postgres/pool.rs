use super::{
    postgres_host, postgres_password, postgres_port, postgres_user, require_database, TestServer,
};
use serde::Deserialize;
use serde_json::json;
use tokio_postgres::{Client, Config, NoTls};

#[derive(Deserialize)]
struct Lease {
    database: String,
    id: u16,
    port: u16,
    setup: bool,
    token: String,
}

const POOL: &str = "http://127.0.0.1:14974/pools/real";

fn pool_spec(prefix: &str) -> serde_json::Value {
    json!({
        "engine":"postgres","size":2,"database":prefix,
        "upstream":format!("{}:{}",postgres_host(),postgres_port()),
        "user":postgres_user(),"password":postgres_password(),
        "except_tables":{"items":{"cached":true}}
    })
}

impl Lease {
    async fn acquire(prefix: &str) -> anyhow::Result<Self> {
        Ok(reqwest::Client::new()
            .post(format!("{POOL}/acquire"))
            .json(&pool_spec(prefix))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?)
    }

    async fn action(&self, action: &str) -> anyhow::Result<()> {
        let mut request = reqwest::Client::new()
            .post(format!("{POOL}/{}/{action}", self.id))
            .header("Rewindly-Lease", &self.token);
        if action == "start" {
            request = request.json(&json!({"name":"worker"}));
        }
        request.send().await?.error_for_status()?;
        Ok(())
    }

    async fn start(&self) -> anyhow::Result<Client> {
        let (db, connection) = Config::new()
            .host("127.0.0.1")
            .port(self.port)
            .user(postgres_user())
            .password(postgres_password())
            .dbname(&self.database)
            .connect(NoTls)
            .await?;
        tokio::spawn(connection);
        if self.setup {
            db.batch_execute(
                "CREATE TABLE items(id integer PRIMARY KEY); INSERT INTO items VALUES (1)",
            )
            .await?;
            self.action("setup").await?;
        }
        self.action("start").await?;
        assert_eq!(ids(&db).await?, [1]);
        db.execute("INSERT INTO items VALUES (2)", &[]).await?;
        Ok(db)
    }

    async fn finish(self, db: Client) -> anyhow::Result<()> {
        self.action("end").await?;
        assert_eq!(ids(&db).await?, [1]);
        drop(db);
        self.action("release").await
    }
}

async fn ids(db: &Client) -> anyhow::Result<Vec<i32>> {
    Ok(db
        .query("SELECT id FROM items ORDER BY id", &[])
        .await?
        .iter()
        .map(|r| r.get(0))
        .collect())
}

async fn run_workers(prefix: &str) -> anyhow::Result<()> {
    let (first, second) = tokio::try_join!(Lease::acquire(prefix), Lease::acquire(prefix))?;
    assert!(first.setup && second.setup);
    assert_ne!(first.database, second.database);
    assert_ne!(first.port, second.port);
    let (a, b) = tokio::try_join!(first.start(), second.start())?;
    let id = first.id;
    first.finish(a).await?;
    let child = tokio::process::Command::new(std::env::current_exe()?)
        .args(["--exact", "pool::two_slots_and_process_handoff"])
        .env("RW_BORROW_SLOT", format!("{prefix}:{id}"))
        .kill_on_drop(true)
        .output();
    let output = tokio::time::timeout(std::time::Duration::from_secs(30), child).await??;
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stdout)
    );
    assert!(String::from_utf8_lossy(&output.stdout).contains("1 passed"));
    assert_eq!(ids(&b).await?, [1, 2]);
    second.finish(b).await?;
    reqwest::Client::new()
        .post(format!("{POOL}/destroy"))
        .json(&pool_spec(prefix))
        .send()
        .await?
        .error_for_status()?;
    Ok(())
}

#[cfg_attr(
    not(all(test_postgres, test_postgres_admin)),
    ignore = "requires PostgreSQL and admin URL"
)]
#[tokio::test]
async fn two_slots_and_process_handoff() -> anyhow::Result<()> {
    require_database();
    if let Ok(slot) = std::env::var("RW_BORROW_SLOT") {
        let (prefix, id) = slot.split_once(':').unwrap();
        let lease = Lease::acquire(prefix).await?;
        assert_eq!(lease.id, id.parse::<u16>()?);
        assert!(!lease.setup);
        let db = lease.start().await?;
        return lease.finish(db).await;
    }
    let _server = TestServer::start(14974).await;
    let (admin, connection) =
        tokio_postgres::connect(&std::env::var("REWINDLY_TEST_POSTGRES_ADMIN_URL")?, NoTls).await?;
    tokio::spawn(connection);
    let prefix = format!("rw_{}", uuid::Uuid::new_v4().simple());
    let owner = postgres_user().replace('"', "\"\"");
    for id in 0..2 {
        admin
            .batch_execute(&format!("CREATE DATABASE {prefix}_{id} OWNER \"{owner}\""))
            .await?;
    }
    let result = tokio::spawn({
        let prefix = prefix.clone();
        async move { run_workers(&prefix).await }
    })
    .await;
    for id in 0..2 {
        admin
            .batch_execute(&format!("DROP DATABASE {prefix}_{id} WITH (FORCE)"))
            .await?;
    }
    result?
}
