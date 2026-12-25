//! An OTLP collector for development and test environments. It keeps
//! what it receives in memory and answers questions about it over a JSON
//! API.

pub mod api;
pub mod convert;
pub mod fault;
pub mod hooks;
pub mod ingest;
pub mod jsonl;
pub mod model;
pub mod otlp_grpc;
pub mod otlp_http;
pub mod query;
pub mod serve;
pub mod status;
pub mod store;

use anyhow::Context;
use fault::{FaultLayer, Faults};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;
use store::Store;
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::task::JoinHandle;

#[derive(Debug, Clone)]
pub struct Config {
    pub bind: IpAddr,
    /// Port 0 picks a free port, which `Running` then reports.
    pub grpc_port: u16,
    pub http_port: u16,
    pub api_port: u16,
    /// Records kept per signal before the oldest is dropped.
    pub max_records: usize,
    pub max_age: Option<Duration>,
    pub limits: Limits,
    /// Also write everything received to JSON Lines files in this
    /// directory.
    pub jsonl_dir: Option<PathBuf>,
    /// Size at which a JSON Lines file is rotated.
    pub jsonl_max_bytes: u64,
}

#[derive(Debug, Clone, Copy)]
pub struct Limits {
    /// Largest request body as sent, before decompression.
    pub max_body_bytes: usize,
    pub max_decompressed_bytes: usize,
}

impl Default for Config {
    fn default() -> Self {
        Config {
            bind: IpAddr::V4(Ipv4Addr::LOCALHOST),
            grpc_port: 4317,
            http_port: 4318,
            api_port: 4319,
            max_records: 100_000,
            max_age: None,
            jsonl_dir: None,
            jsonl_max_bytes: 64 << 20,
            limits: Limits {
                max_body_bytes: 16 << 20,
                max_decompressed_bytes: 64 << 20,
            },
        }
    }
}

pub struct App {
    pub store: Store,
    pub faults: Arc<Faults>,
    pub limits: Limits,
    /// Whether the OTLP/gRPC and OTLP/HTTP ports are accepting.
    pub grpc_ready: Arc<AtomicBool>,
    pub http_ready: Arc<AtomicBool>,
}

/// The running listeners. Dropping it stops them.
pub struct Running {
    pub grpc: SocketAddr,
    pub http: SocketAddr,
    pub api: SocketAddr,
    pub app: Arc<App>,
    stop: watch::Sender<bool>,
    /// The two OTLP listeners first, then the admin listener.
    tasks: Vec<JoinHandle<()>>,
}

impl Running {
    /// Stops accepting OTLP connections and waits up to `grace` for the
    /// requests in flight to be answered, then stops everything. Returns
    /// whether they all finished in time.
    pub async fn shutdown(mut self, grace: Duration) -> bool {
        self.stop.send_replace(true);
        let mut tasks = std::mem::take(&mut self.tasks);
        let admin = tasks.pop();
        let drained = tokio::time::timeout(grace, async {
            for t in &mut tasks {
                let _ = t.await;
            }
        })
        .await
        .is_ok();
        for t in tasks.iter().chain(&admin) {
            t.abort();
        }
        drained
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        for t in &self.tasks {
            t.abort();
        }
    }
}

pub async fn start(cfg: Config) -> anyhow::Result<Running> {
    let bind = |port: u16, what: &'static str| async move {
        let addr = SocketAddr::new(cfg.bind, port);
        TcpListener::bind(addr)
            .await
            .with_context(|| format!("cannot listen on {addr} for {what}"))
    };
    let grpc = bind(cfg.grpc_port, "OTLP/gRPC").await?;
    let http = bind(cfg.http_port, "OTLP/HTTP").await?;
    let api = bind(cfg.api_port, "the admin API").await?;

    let jsonl = match &cfg.jsonl_dir {
        Some(dir) => Some(
            jsonl::Jsonl::open(dir, cfg.jsonl_max_bytes)
                .with_context(|| format!("cannot open jsonl files in {}", dir.display()))?,
        ),
        None => None,
    };
    let app = Arc::new(App {
        store: Store::new(cfg.max_records, cfg.max_age, jsonl),
        faults: Arc::new(Faults::new()),
        limits: cfg.limits,
        // Both ports are bound by now, so a connect already succeeds.
        grpc_ready: Arc::new(AtomicBool::new(true)),
        http_ready: Arc::new(AtomicBool::new(true)),
    });
    let faulty = |router: axum::Router, grpc: bool| {
        router.layer(axum::middleware::from_fn_with_state(
            FaultLayer {
                faults: app.faults.clone(),
                grpc,
                limits: app.limits,
            },
            fault::inject,
        ))
    };
    let grpc_router = faulty(otlp_grpc::router(app.clone()), true);
    let http_router = faulty(otlp_http::router(app.clone()), false);
    let api_router = api::router(app.clone()).merge(hooks::router(app.clone()));

    let (grpc_addr, http_addr, api_addr) =
        (grpc.local_addr()?, http.local_addr()?, api.local_addr()?);
    let (stop, stopped) = watch::channel(false);
    let tasks = vec![
        tokio::spawn(serve::serve(
            grpc,
            grpc_router,
            app.faults.clone(),
            stopped.clone(),
            app.grpc_ready.clone(),
        )),
        tokio::spawn(serve::serve(
            http,
            http_router,
            app.faults.clone(),
            stopped,
            app.http_ready.clone(),
        )),
        tokio::spawn(async move {
            if let Err(e) = axum::serve(api, api_router).await {
                tracing::error!(error = %e, "admin listener stopped");
            }
        }),
    ];
    Ok(Running {
        grpc: grpc_addr,
        http: http_addr,
        api: api_addr,
        app,
        stop,
        tasks,
    })
}
