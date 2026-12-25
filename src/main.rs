use clap::Parser;
use otelmini::{Config, Limits};
use std::net::IpAddr;
use std::path::PathBuf;
use std::time::Duration;

/// OTLP collector for development and test environments.
///
/// Every option can also be set through the environment variable shown
/// with it. A command line option wins over its variable.
#[derive(Parser, Debug)]
#[command(version)]
struct Args {
    /// Address to listen on. Use 0.0.0.0 to accept senders in containers
    /// or on other hosts.
    #[arg(long, default_value = "127.0.0.1", env = "OTELMINI_BIND")]
    bind: IpAddr,

    /// OTLP/gRPC port.
    #[arg(long, default_value_t = 4317, env = "OTELMINI_GRPC_PORT")]
    grpc_port: u16,

    /// OTLP/HTTP port.
    #[arg(long, default_value_t = 4318, env = "OTELMINI_HTTP_PORT")]
    http_port: u16,

    /// Query and test hook API port.
    #[arg(long, default_value_t = 4319, env = "OTELMINI_API_PORT")]
    api_port: u16,

    /// Records kept per signal before the oldest is dropped.
    #[arg(long, default_value_t = 100_000, env = "OTELMINI_MAX_RECORDS")]
    max_records: usize,

    /// Drop records older than this, for example 30m. Off by default.
    #[arg(long, value_parser = humantime::parse_duration, env = "OTELMINI_MAX_AGE")]
    max_age: Option<Duration>,

    /// Largest request body in bytes, before decompression.
    #[arg(long, default_value_t = 16 << 20, env = "OTELMINI_MAX_BODY_BYTES")]
    max_body_bytes: usize,

    /// Largest request body in bytes, after decompression.
    #[arg(long, default_value_t = 64 << 20, env = "OTELMINI_MAX_DECOMPRESSED_BYTES")]
    max_decompressed_bytes: usize,

    /// Also write everything received to logs.jsonl, spans.jsonl,
    /// metrics.jsonl and rejected.jsonl in this directory.
    #[arg(long, env = "OTELMINI_JSONL_DIR")]
    jsonl_dir: Option<PathBuf>,

    /// Size in bytes at which a jsonl file is renamed to <name>.1 and
    /// started again.
    #[arg(long, default_value_t = 64 << 20, env = "OTELMINI_JSONL_MAX_BYTES")]
    jsonl_max_bytes: u64,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args = Args::parse();
    // One JSON object per line on stderr, so stdout stays free.
    tracing_subscriber::fmt()
        .json()
        .with_writer(std::io::stderr)
        .init();

    let running = otelmini::start(Config {
        bind: args.bind,
        grpc_port: args.grpc_port,
        http_port: args.http_port,
        api_port: args.api_port,
        max_records: args.max_records,
        max_age: args.max_age,
        jsonl_dir: args.jsonl_dir,
        jsonl_max_bytes: args.jsonl_max_bytes,
        limits: Limits {
            max_body_bytes: args.max_body_bytes,
            max_decompressed_bytes: args.max_decompressed_bytes,
        },
    })
    .await?;
    tracing::info!(
        grpc = %running.grpc,
        http = %running.http,
        api = %running.api,
        "listening"
    );
    stop_signal().await?;
    tracing::info!("shutting down");
    if !running.shutdown(SHUTDOWN_GRACE).await {
        tracing::warn!("some requests were still in flight");
    }
    Ok(())
}

/// How long requests in flight get to finish after a stop signal.
const SHUTDOWN_GRACE: Duration = Duration::from_secs(5);

/// Ctrl-C anywhere, and SIGTERM where it exists, which is what
/// `docker stop` and service managers send.
async fn stop_signal() -> std::io::Result<()> {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut term = signal(SignalKind::terminate())?;
        tokio::select! {
            r = tokio::signal::ctrl_c() => r,
            _ = term.recv() => Ok(()),
        }
    }
    #[cfg(not(unix))]
    tokio::signal::ctrl_c().await
}
