use anyhow::{ensure, Context, Result};
use clap::Parser;
use reqwest::{Client, StatusCode};
use serde::Serialize;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::net::TcpListener;
use std::time::Instant;

#[derive(Parser)]
struct Args {
    /// HTTP control plane for the baseline daemon.
    #[arg(long, default_value = "http://127.0.0.1:13000")]
    control_plane: String,
    /// Optional second daemon. Runs alternate baseline/candidate order by round.
    #[arg(long)]
    candidate_control_plane: Option<String>,
    #[arg(long, default_value_t = 4, value_parser = clap::value_parser!(u32).range(1..))]
    rounds: u32,
    #[arg(long, default_value_t = 100, value_parser = clap::value_parser!(u32).range(1..))]
    iterations: u32,
    #[arg(long, default_value_t = 10)]
    warmup: u32,
    /// Run only the three SELECT paths.
    #[arg(long)]
    select_only: bool,
    /// Run only the order transaction with the same schema as the full run.
    #[arg(long, conflicts_with = "select_only")]
    order_only: bool,
    /// Number of tables per class (ordinary and cached).
    #[arg(long, default_value_t = 4, value_parser = clap::value_parser!(u32).range(1..=100))]
    tables: u32,
    /// Baseline rows in each cached table and rows returned by each SELECT scan.
    #[arg(long, default_value_t = 256, value_parser = clap::value_parser!(u32).range(1..=100_000))]
    rows: u32,
}

impl Args {
    fn validate(&self) -> Result<()> {
        ensure!(
            self.warmup.checked_add(self.iterations).is_some(),
            "warmup and iterations overflow"
        );
        if let Some(candidate) = &self.candidate_control_plane {
            ensure!(
                candidate.trim_end_matches('/') != self.control_plane.trim_end_matches('/'),
                "baseline and candidate must use different control planes"
            );
        }

        Ok(())
    }

    fn variants(&self, round: u32) -> Vec<(&'static str, &str)> {
        let mut variants = vec![("baseline", self.control_plane.as_str())];
        if let Some(candidate) = &self.candidate_control_plane {
            variants.push(("candidate", candidate.as_str()));
        }
        if round % 2 == 1 {
            variants.reverse();
        }

        variants
    }
}

#[derive(Serialize)]
struct Sample {
    round: u32,
    variant: &'static str,
    case: &'static str,
    operation: &'static str,
    iteration: u32,
    elapsed_us: f64,
}

pub trait Connection: Sized {
    async fn execute_sql(&mut self, sql: &str) -> Result<()>;
    async fn rows(&mut self, sql: &str) -> Result<Vec<(u32, String)>>;
    async fn close(self) -> Result<()>;
}

pub trait Database: Sized {
    type Conn: Connection;
    const ORDERS_IDENTIFIER: &'static str;
    const VERSION_KEY: &'static str;
    const TABLE_DEFINITION: &'static str;
    fn from_env() -> Result<Self>;
    fn session_config(&self) -> Value;
    async fn connect(&self, database: Option<&str>, proxy_port: Option<u16>) -> Result<Self::Conn>;
    async fn version(admin: &mut Self::Conn) -> Result<String>;
}

#[derive(Clone, Copy)]
enum Workload {
    ReadOnly,
    Ordinary,
    Cached,
    Mixed,
    Order,
}

impl Workload {
    fn name(self) -> &'static str {
        match self {
            Self::ReadOnly => "read_only_test",
            Self::Ordinary => "ordinary_cleanup",
            Self::Cached => "cached_cleanup",
            Self::Mixed => "mixed_cleanup",
            Self::Order => "order_transaction",
        }
    }

    fn write_tables(self, count: u32) -> Vec<(String, bool)> {
        let ordinary = matches!(self, Workload::Ordinary | Workload::Mixed);
        let cached = self.cached();
        (0..count)
            .flat_map(|index| {
                [
                    ordinary.then(|| (format!("ordinary_{index}"), false)),
                    cached.then(|| (format!("cached_{index}"), true)),
                ]
                .into_iter()
                .flatten()
            })
            .collect()
    }

    async fn execute(
        self,
        proxy: &mut impl Connection,
        tables: &[(String, bool)],
    ) -> Result<Option<Vec<(u32, String)>>> {
        let observed = match self {
            Workload::ReadOnly => Some(
                proxy
                    .rows("SELECT id, payload FROM cached_0 WHERE id = 1")
                    .await?,
            ),
            Workload::Order => {
                proxy.execute_sql("BEGIN").await?;
                proxy
                    .execute_sql("INSERT INTO orders VALUES (1, 'pending')")
                    .await?;
                proxy
                    .execute_sql("INSERT INTO order_items VALUES (1, 1, 'a'), (2, 1, 'b')")
                    .await?;
                proxy
                    .execute_sql("UPDATE orders SET payload = 'paid' WHERE id = 1")
                    .await?;
                proxy.execute_sql("COMMIT").await?;
                Some(
                    proxy
                        .rows(
                            "SELECT i.id, i.payload FROM order_items i
                        JOIN orders o ON o.id = i.order_id
                        WHERE o.id = 1 AND o.payload = 'paid' ORDER BY i.id",
                        )
                        .await?,
                )
            }
            _ => None,
        };
        for (table, _) in tables {
            proxy
                .execute_sql(&format!("INSERT INTO {table} VALUES (0, 'during-test')"))
                .await?;
        }

        Ok(observed)
    }

    async fn verify_observed_rows(
        self,
        direct: &mut impl Connection,
        observed: Option<Vec<(u32, String)>>,
        baseline: &[(u32, String)],
    ) -> Result<()> {
        if let Some(rows) = observed {
            match self {
                Workload::ReadOnly => {
                    ensure!(rows == baseline[..1], "wrong lookup result")
                }
                Workload::Order => {
                    ensure!(
                        rows == [(1, "a".to_owned()), (2, "b".to_owned())],
                        "wrong order result"
                    );
                    for table in ["orders", "order_items"] {
                        verify_rows(direct, table, &[]).await?;
                    }
                }
                _ => unreachable!(),
            }
        }
        Ok(())
    }

    fn cached(self) -> bool {
        matches!(self, Self::Cached | Self::Mixed)
    }
}

struct Trial<'a, D: Database> {
    args: &'a Args,
    http: &'a Client,
    control_plane: &'a str,
    round: u32,
    variant: &'static str,
    db: &'a D,
    database: &'a str,
    baseline: &'a [(u32, String)],
    samples: &'a mut Vec<Sample>,
}

impl<D: Database> Trial<'_, D> {
    fn record(&mut self, case: &'static str, operation: &'static str, iteration: u32, us: f64) {
        self.samples.push(Sample {
            round: self.round,
            variant: self.variant,
            case,
            operation,
            iteration,
            elapsed_us: us,
        });
    }

    async fn create_session(&self, cached: bool, passthrough: bool) -> Result<(String, u16)> {
        let listener = TcpListener::bind(("127.0.0.1", 0))?;
        let port = listener.local_addr()?.port();
        let cached_tables = (0..self.args.tables)
            .filter(|_| cached)
            .map(|table| (format!("cached_{table}"), json!({"cached": true})))
            .collect::<serde_json::Map<_, _>>();
        let mut body = self.db.session_config();
        body["port"] = json!(port);
        body["database"] = json!(self.database);
        body["except_tables"] = json!(cached_tables);
        body["passthrough"] = json!(passthrough);
        let sessions = format!("{}/sessions", self.control_plane.trim_end_matches('/'));
        drop(listener);
        request(self.http.post(&sessions).json(&body), StatusCode::CREATED).await?;
        Ok((format!("{sessions}/{port}"), port))
    }

    async fn delete_session(&self, session: &str) -> Result<()> {
        request(self.http.delete(session), StatusCode::NO_CONTENT).await?;
        Ok(())
    }

    async fn lifecycle_case(&mut self, workload: Workload, direct: &mut D::Conn) -> Result<()> {
        let case = workload.name();
        let (session, port) = self.create_session(workload.cached(), false).await?;
        eprintln!("  {case}: proxy port {port}");
        let result = self
            .lifecycle_samples(workload, &session, port, direct)
            .await;
        let cleanup = self.delete_session(&session).await;
        result.and(cleanup)
    }

    async fn lifecycle_samples(
        &mut self,
        workload: Workload,
        session: &str,
        port: u16,
        direct: &mut D::Conn,
    ) -> Result<()> {
        let case = workload.name();
        let mut proxy = self.db.connect(Some(self.database), Some(port)).await?;
        proxy.execute_sql("SELECT 1").await?;
        let setup = self.http.post(format!("{session}/setup"));
        let started = Instant::now();
        request(setup, StatusCode::NO_CONTENT).await?;
        self.record(case, "setup", 0, elapsed_us(started));

        let tables = workload.write_tables(self.args.tables);
        let expected_restore = if matches!(workload, Workload::Order) {
            // UPDATE marks the table for adapter restoration even for newly inserted rows.
            json!([D::ORDERS_IDENTIFIER])
        } else {
            json!([])
        };
        for iteration in 0..self.args.warmup + self.args.iterations {
            let start = self.http.post(format!("{session}/test")).json(&json!({
                "name": format!("bench_{iteration}")
            }));
            let test_started = Instant::now();
            request(start, StatusCode::CREATED).await?.bytes().await?;
            let observed = workload.execute(&mut proxy, &tables).await?;

            let end = self.http.post(format!("{session}/test/end"));
            let started = Instant::now();
            let response = request(end, StatusCode::OK).await?.bytes().await?;
            let us = elapsed_us(started);
            let test_us = elapsed_us(test_started);
            workload
                .verify_observed_rows(direct, observed, self.baseline)
                .await?;
            let response: Value = serde_json::from_slice(&response)?;
            ensure!(
                response["restore_tables"] == expected_restore
                    && response["restore_all_dependents"] == false,
                "{case} returned unexpected restore metadata: {response}"
            );
            for (table, cached) in &tables {
                let expected = if *cached { self.baseline } else { &[] };
                verify_rows(direct, table, expected).await?;
            }
            if iteration >= self.args.warmup {
                self.record(case, "test_total", iteration - self.args.warmup, test_us);
                self.record(case, "test_end", iteration - self.args.warmup, us);
            }
        }
        proxy.close().await?;
        Ok(())
    }

    async fn read_case(&mut self, case: &'static str, passthrough: bool) -> Result<()> {
        let (session, port) = self.create_session(false, passthrough).await?;
        eprintln!("  {case}: proxy port {port}");
        let result = async {
            let mut proxy = self.db.connect(Some(self.database), Some(port)).await?;
            proxy.execute_sql("SELECT 1").await?;
            if !passthrough {
                request(
                    self.http.post(format!("{session}/setup")),
                    StatusCode::NO_CONTENT,
                )
                .await?;
                let start = self
                    .http
                    .post(format!("{session}/test"))
                    .json(&json!({"name": "reads"}));
                request(start, StatusCode::CREATED).await?;
            }
            self.read_samples(case, &mut proxy).await?;
            if !passthrough {
                request(
                    self.http.post(format!("{session}/test/end")),
                    StatusCode::OK,
                )
                .await?;
            }
            proxy.close().await?;
            Ok(())
        }
        .await;
        let cleanup = self.delete_session(&session).await;
        result.and(cleanup)
    }

    async fn read_samples(&mut self, case: &'static str, conn: &mut D::Conn) -> Result<()> {
        for iteration in 0..self.args.warmup + self.args.iterations {
            let started = Instant::now();
            let rows: Vec<(u32, String)> = conn
                .rows("SELECT id, payload FROM cached_0 ORDER BY id")
                .await?;
            let us = elapsed_us(started);
            ensure!(rows == self.baseline, "{case} returned unexpected rows");
            if iteration >= self.args.warmup {
                self.record(case, "select", iteration - self.args.warmup, us);
            }
        }
        Ok(())
    }

    async fn prepare_schema(&self, direct: &mut D::Conn) -> Result<()> {
        let cached_count = if self.args.select_only {
            1
        } else {
            self.args.tables
        };
        for index in 0..cached_count {
            direct
                .execute_sql(&format!(
                    "CREATE TABLE cached_{index} {}",
                    D::TABLE_DEFINITION
                ))
                .await?;
            for rows in self.baseline.chunks(500) {
                let values = rows
                    .iter()
                    .map(|(id, payload)| format!("({id}, '{payload}')"))
                    .collect::<Vec<_>>()
                    .join(",");
                direct
                    .execute_sql(&format!("INSERT INTO cached_{index} VALUES {values}"))
                    .await?;
            }
        }
        if !self.args.select_only {
            for index in 0..self.args.tables {
                direct
                    .execute_sql(&format!(
                        "CREATE TABLE ordinary_{index} {}",
                        D::TABLE_DEFINITION
                    ))
                    .await?;
            }
            direct
                .execute_sql(
                    "CREATE TABLE orders (id INTEGER PRIMARY KEY, payload VARCHAR(64) NOT NULL)",
                )
                .await?;
            direct.execute_sql("CREATE TABLE order_items (id INTEGER PRIMARY KEY, order_id INTEGER NOT NULL, payload VARCHAR(64) NOT NULL, FOREIGN KEY (order_id) REFERENCES orders(id))").await?;
        }
        Ok(())
    }

    async fn run_in_fresh_database(&mut self, admin: &mut D::Conn) -> Result<()> {
        let database = self.database;
        let variant = self.variant;
        let round = self.round;

        admin
            .execute_sql(&format!("CREATE DATABASE {database}"))
            .await?;
        eprintln!("Round {} {variant}: {database}", round + 1);

        let result = self.run().await;
        let cleanup = admin
            .execute_sql(&format!("DROP DATABASE {database}"))
            .await;

        result.with_context(|| format!("round {} {variant}, database {database}", round + 1))?;
        cleanup.with_context(|| format!("drop benchmark database {database}"))?;
        Ok(())
    }

    async fn run(&mut self) -> Result<()> {
        let mut direct = self.db.connect(Some(self.database), None).await?;
        self.prepare_schema(&mut direct).await?;
        if !self.args.select_only {
            if self.args.order_only {
                self.lifecycle_case(Workload::Order, &mut direct)
                    .await
                    .context("order_transaction")?;
                return direct.close().await;
            }
            for workload in [
                Workload::ReadOnly,
                Workload::Ordinary,
                Workload::Cached,
                Workload::Mixed,
                Workload::Order,
            ] {
                self.lifecycle_case(workload, &mut direct)
                    .await
                    .with_context(|| workload.name())?;
            }
        }
        let mut read_modes = ["direct_select", "passthrough_select", "tracking_select"];
        let mode_count = read_modes.len();
        read_modes.rotate_left(self.round as usize % mode_count);
        for case in read_modes {
            match case {
                "direct_select" => self.read_samples(case, &mut direct).await?,
                _ => self.read_case(case, case == "passthrough_select").await?,
            }
        }
        direct.close().await?;
        Ok(())
    }
}

async fn verify_rows(
    conn: &mut impl Connection,
    table: &str,
    expected: &[(u32, String)],
) -> Result<()> {
    let rows: Vec<(u32, String)> = conn
        .rows(&format!("SELECT id, payload FROM {table} ORDER BY id"))
        .await?;
    ensure!(rows == expected, "cleanup produced wrong rows in {table}");
    Ok(())
}

async fn request(
    request: reqwest::RequestBuilder,
    expected: StatusCode,
) -> Result<reqwest::Response> {
    let response = request.send().await?;
    let status = response.status();
    if status != expected {
        let url = response.url().clone();
        anyhow::bail!(
            "{url} returned {status}, expected {expected}: {}",
            response.text().await?
        );
    }
    Ok(response)
}

fn summarize(samples: &[Sample]) -> Vec<Value> {
    let mut by_round = BTreeMap::<_, Vec<f64>>::new();
    for sample in samples {
        by_round
            .entry((sample.round, sample.variant, sample.case, sample.operation))
            .or_default()
            .push(sample.elapsed_us);
    }
    by_round
        .into_iter()
        .map(|((round, variant, case, operation), mut times)| {
            times.sort_unstable_by(f64::total_cmp);
            let percentile = |p: usize| times[(times.len() * p).div_ceil(100) - 1];
            json!({
                "round": round,
                "variant": variant,
                "case": case,
                "operation": operation,
                "count": times.len(),
                "p50_us": percentile(50),
                "p95_us": percentile(95),
            })
        })
        .collect()
}

fn elapsed_us(started: Instant) -> f64 {
    started.elapsed().as_secs_f64() * 1e6
}

pub async fn run<D: Database>() -> Result<()> {
    let args = Args::parse();
    args.validate()?;

    let db = D::from_env()?;
    let mut admin = db.connect(None, None).await?;
    let version = D::version(&mut admin).await?;

    let http = Client::builder()
        .no_proxy()
        .timeout(std::time::Duration::from_secs(120))
        .build()?;
    let baseline: Vec<_> = (1..=args.rows)
        .map(|id| (id, format!("baseline-{id:024}")))
        .collect();
    let mut samples = Vec::new();

    for round in 0..args.rounds {
        for (variant, control_plane) in args.variants(round) {
            let database = format!("rewindly_bench_{}", uuid::Uuid::new_v4().simple());
            Trial {
                args: &args,
                http: &http,
                control_plane,
                round,
                variant,
                db: &db,
                database: &database,
                baseline: &baseline,
                samples: &mut samples,
            }
            .run_in_fresh_database(&mut admin)
            .await?;
        }
    }
    admin.close().await?;

    serde_json::to_writer_pretty(
        std::io::stdout().lock(),
        &json!({
            "format_version": 2,
            (D::VERSION_KEY): version,
            "rounds": args.rounds,
            "iterations": args.iterations,
            "warmup": args.warmup,
            "select_only": args.select_only,
            "order_only": args.order_only,
            "tables_per_class": args.tables,
            "baseline_rows_per_cached_table": args.rows,
            "summary_by_round": summarize(&samples),
            "samples": samples,
        }),
    )?;
    println!();
    Ok(())
}
