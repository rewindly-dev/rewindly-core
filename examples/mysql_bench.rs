//! Measure MySQL traffic through the public SQL and HTTP interfaces.
mod sql_bench;

use anyhow::{Context, Result};
use mysql_async::{prelude::Queryable, Conn, Opts, OptsBuilder};
use serde_json::{json, Value};
use sql_bench::{Connection, Database};

struct MySql(Opts);

impl Database for MySql {
    type Conn = Conn;
    const ORDERS_IDENTIFIER: &'static str = "`orders`";
    const VERSION_KEY: &'static str = "mysql_version";
    const TABLE_DEFINITION: &'static str =
        "(id INT UNSIGNED PRIMARY KEY, payload VARCHAR(64) NOT NULL) ENGINE=InnoDB";

    fn from_env() -> Result<Self> {
        let url = std::env::var("REWINDLY_BENCH_MYSQL_URL")
            .context("set REWINDLY_BENCH_MYSQL_URL for a dedicated MySQL instance")?;
        let opts =
            Opts::from_url(&url).map_err(|_| anyhow::anyhow!("invalid MySQL benchmark URL"))?;
        Ok(Self(
            OptsBuilder::from_opts(opts)
                .db_name::<String>(None)
                .prefer_socket(false)
                .into(),
        ))
    }

    fn session_config(&self) -> Value {
        json!({
            "upstream": format!("{}:{}", self.0.ip_or_hostname(), self.0.tcp_port()),
            "user": self.0.user().unwrap_or_default(),
            "password": self.0.pass().unwrap_or_default(),
        })
    }

    async fn connect(&self, database: Option<&str>, proxy_port: Option<u16>) -> Result<Conn> {
        let mut opts = OptsBuilder::from_opts(self.0.clone()).db_name(database);
        if let Some(port) = proxy_port {
            opts = opts.ip_or_hostname("127.0.0.1").tcp_port(port);
        }
        Ok(Conn::new(opts).await?)
    }

    async fn version(admin: &mut Conn) -> Result<String> {
        admin
            .query_first("SELECT VERSION()")
            .await?
            .context("missing MySQL version")
    }
}

impl Connection for Conn {
    async fn execute_sql(&mut self, sql: &str) -> Result<()> {
        Ok(self.query_drop(sql).await?)
    }

    async fn rows(&mut self, sql: &str) -> Result<Vec<(u32, String)>> {
        Ok(self.query(sql).await?)
    }

    async fn close(self) -> Result<()> {
        Ok(self.disconnect().await?)
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    sql_bench::run::<MySql>().await
}
