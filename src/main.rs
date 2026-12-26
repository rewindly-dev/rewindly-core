use anyhow::Context;
use clap::{Parser, ValueEnum};
use std::future::IntoFuture;
use std::sync::Arc;
use tracing::info;
use tracing_subscriber::EnvFilter;

use rewindlyd::api::{create_router, AppState};
use rewindlyd::engine::mysql::MySqlEngine;
use rewindlyd::engine::postgres::PostgresEngine;
use rewindlyd::session::create_session_manager;

#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum DbType {
    Mysql,
    Postgres,
    Sqlite,
}

const VERSION: &str = concat!(env!("CARGO_PKG_VERSION"), " (", env!("GIT_REVISION"), ")");

#[derive(Parser, Debug)]
#[command(name = "rewindlyd")]
#[command(about = "Database proxy for clean-state testing")]
#[command(version = VERSION)]
struct Args {
    /// Database type (required: mysql, postgres or sqlite)
    #[arg(long, value_enum)]
    db_type: DbType,

    /// HTTP API address
    #[arg(long, default_value = "127.0.0.1:13000")]
    http_addr: String,

    /// Log level (trace, debug, info, warn, error)
    #[arg(long, default_value = "info")]
    log_level: String,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args = Args::parse();

    let filter = EnvFilter::try_new(&args.log_level).unwrap_or_else(|_| EnvFilter::new("info"));
    tracing_subscriber::fmt().with_env_filter(filter).init();

    let version = env!("CARGO_PKG_VERSION");
    let git_revision = env!("GIT_REVISION");
    info!("Starting rewindlyd v{} ({})", version, git_revision);
    info!("Database type: {:?}", args.db_type);
    info!("HTTP API: {}", args.http_addr);

    let router = router_for(args.db_type);

    let listener = tokio::net::TcpListener::bind(&args.http_addr)
        .await
        .with_context(|| format!("Failed to bind HTTP listener at {}", args.http_addr))?;
    info!("HTTP API listening on {}", args.http_addr);

    let server = axum::serve(listener, router).into_future();

    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut sigint = signal(SignalKind::interrupt())?;
        let mut sigterm = signal(SignalKind::terminate())?;

        tokio::select! {
            result = server => {
                if let Err(e) = result {
                    tracing::error!("HTTP server error: {}", e);
                }
            }
            _ = sigint.recv() => {
                info!("SIGINT received, shutting down...");
            }
            _ = sigterm.recv() => {
                info!("SIGTERM received, shutting down...");
            }
        }
    }

    #[cfg(not(unix))]
    {
        tokio::select! {
            result = server => {
                if let Err(e) = result {
                    tracing::error!("HTTP server error: {}", e);
                }
            }
            _ = tokio::signal::ctrl_c() => {
                info!("Ctrl+C received, shutting down...");
            }
        }
    }

    rewindlyd::bench::stats().log_summary();
    Ok(())
}

fn router_for(db_type: DbType) -> axum::Router {
    match db_type {
        DbType::Sqlite => rewindlyd::sqlite::create_router(),
        DbType::Mysql => {
            let engine = MySqlEngine::new();
            create_router(Arc::new(AppState {
                sessions: create_session_manager(),
                protocol: engine.protocol,
                executor: engine.executor,
                db_type: rewindlyd::engine::DatabaseType::MySQL,
            }))
        }
        DbType::Postgres => {
            let engine = PostgresEngine::new();
            create_router(Arc::new(AppState {
                sessions: create_session_manager(),
                protocol: engine.protocol,
                executor: engine.executor,
                db_type: rewindlyd::engine::DatabaseType::PostgreSQL,
            }))
        }
    }
}
