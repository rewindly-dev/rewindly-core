//! Measure PostgreSQL traffic through the public SQL and HTTP interfaces.
mod sql_bench;

use anyhow::{ensure, Context, Result};
use serde_json::{json, Value};
use sql_bench::{Connection, Database};
use tokio_postgres::{config::Host, Client, Config, NoTls};

struct Postgres {
    host: String,
    port: u16,
    user: String,
    password: String,
    admin_database: String,
}

struct PgConnection {
    client: Client,
    task: tokio::task::JoinHandle<Result<(), tokio_postgres::Error>>,
}

impl Database for Postgres {
    type Conn = PgConnection;
    const ORDERS_IDENTIFIER: &'static str = r#""orders""#;
    const VERSION_KEY: &'static str = "postgres_version";
    const TABLE_DEFINITION: &'static str = "(id INTEGER PRIMARY KEY, payload VARCHAR(64) NOT NULL)";

    fn from_env() -> Result<Self> {
        let url = std::env::var("REWINDLY_BENCH_POSTGRES_URL")
            .context("set REWINDLY_BENCH_POSTGRES_URL for a dedicated PostgreSQL instance")?;
        ensure!(
            url.starts_with("postgres://") || url.starts_with("postgresql://"),
            "expected a PostgreSQL URL"
        );
        ensure!(
            !url.contains('?'),
            "benchmark URL must not contain query parameters"
        );
        let config: Config = url
            .parse()
            .map_err(|_| anyhow::anyhow!("invalid PostgreSQL benchmark URL"))?;
        let [Host::Tcp(host)] = config.get_hosts() else {
            anyhow::bail!("expected one TCP host");
        };
        Ok(Self {
            host: host.clone(),
            port: config.get_ports().first().copied().unwrap_or(5432),
            user: config.get_user().context("missing PostgreSQL user")?.into(),
            password: std::str::from_utf8(config.get_password().unwrap_or_default())?.into(),
            admin_database: config.get_dbname().unwrap_or("postgres").into(),
        })
    }

    fn session_config(&self) -> Value {
        json!({
            "upstream": format!("{}:{}", self.host, self.port),
            "user": self.user,
            "password": self.password,
        })
    }

    async fn connect(
        &self,
        database: Option<&str>,
        proxy_port: Option<u16>,
    ) -> Result<PgConnection> {
        let host = if proxy_port.is_some() {
            "127.0.0.1"
        } else {
            &self.host
        };
        let (client, connection) = Config::new()
            .host(host)
            .port(proxy_port.unwrap_or(self.port))
            .user(&self.user)
            .password(&self.password)
            .dbname(database.unwrap_or(&self.admin_database))
            .connect(NoTls)
            .await?;
        Ok(PgConnection {
            client,
            task: tokio::spawn(connection),
        })
    }

    async fn version(admin: &mut PgConnection) -> Result<String> {
        Ok(admin
            .client
            .query_one("SHOW server_version", &[])
            .await?
            .try_get(0)?)
    }
}

impl Connection for PgConnection {
    async fn execute_sql(&mut self, sql: &str) -> Result<()> {
        Ok(self.client.batch_execute(sql).await?)
    }

    async fn rows(&mut self, sql: &str) -> Result<Vec<(u32, String)>> {
        self.client
            .query(sql, &[])
            .await?
            .into_iter()
            .map(|row| {
                let id: i32 = row.try_get(0)?;
                Ok((id.try_into()?, row.try_get(1)?))
            })
            .collect()
    }

    async fn close(self) -> Result<()> {
        drop(self.client);
        self.task.await??;
        Ok(())
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    sql_bench::run::<Postgres>().await
}
