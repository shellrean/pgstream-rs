use std::time::Duration;

use clap::Parser;
use pgstream_server::{PgStreamServer, PostgresStorage, ServerConfig};
use tokio::sync::watch;
use tracing::info;
use tracing_subscriber::EnvFilter;

#[derive(Debug, Parser)]
#[command(
    name = "pgstream-server",
    version,
    about = "Lightweight Kafka-inspired TCP message broker backed by PostgreSQL"
)]
struct Cli {
    /// PostgreSQL connection URL (e.g. postgres://user:pass@localhost:5432/pgstream)
    #[arg(long, env = "DATABASE_URL")]
    database_url: String,

    /// TCP address to listen on
    #[arg(long, env = "PGSTREAM_LISTEN", default_value = "0.0.0.0:9092")]
    listen: String,

    /// Maximum PostgreSQL pool connections
    #[arg(long, env = "PGSTREAM_DB_MAX_CONNECTIONS", default_value_t = 20)]
    db_max_connections: u32,

    /// Run embedded schema migrations automatically on startup
    #[arg(
        long,
        env = "PGSTREAM_AUTO_MIGRATE",
        default_value_t = true,
        action = clap::ArgAction::Set
    )]
    auto_migrate: bool,

    /// Maximum long-poll wait timeout in milliseconds
    #[arg(long, env = "PGSTREAM_MAX_WAIT_MS", default_value_t = 30_000)]
    max_wait_timeout_ms: u32,

    /// Background retention cleanup interval in seconds
    #[arg(long, env = "PGSTREAM_RETENTION_INTERVAL_SECS", default_value_t = 30)]
    retention_interval_secs: u64,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let cli = Cli::parse();

    info!(listen = %cli.listen, "starting pgstream-server");
    let storage = PostgresStorage::connect(&cli.database_url, cli.db_max_connections).await?;

    let config = ServerConfig {
        listen_addr: cli.listen,
        max_wait_timeout_ms: cli.max_wait_timeout_ms,
        retention_interval: Duration::from_secs(cli.retention_interval_secs),
        ..ServerConfig::default()
    };

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    tokio::spawn(async move {
        wait_for_shutdown_signal().await;
        info!("shutdown signal received, initiating graceful shutdown");
        let _ = shutdown_tx.send(true);
    });

    PgStreamServer::serve_postgres(storage, config, cli.auto_migrate, shutdown_rx).await?;
    Ok(())
}

async fn wait_for_shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };

    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sigterm) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sigterm.recv().await;
        } else {
            std::future::pending::<()>().await;
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {}
        _ = terminate => {}
    }
}
