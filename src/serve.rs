//! Accept loop for the OTLP listeners. It owns the listening socket so
//! the `refuse` fault can close and reopen it, and it drops every open
//! connection when the fault mode changes so a new mode applies at once
//! instead of after the sender's keep-alive connection ends.

use crate::fault::Faults;
use axum::Router;
use hyper::body::Incoming;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinSet;
use tower::ServiceExt;

/// The remote address, attached to every request as an extension.
#[derive(Debug, Clone, Copy)]
pub struct Peer(pub SocketAddr);

impl Peer {
    /// Counters are kept per address, without the port, which changes
    /// with every connection.
    pub fn sender(&self) -> String {
        self.0.ip().to_string()
    }
}

async fn connection(stream: TcpStream, peer: SocketAddr, router: Router) {
    if let Err(e) = stream.set_nodelay(true) {
        tracing::debug!(%peer, error = %e, "set_nodelay failed");
    }
    let service = hyper::service::service_fn(move |mut req: hyper::Request<Incoming>| {
        req.extensions_mut().insert(Peer(peer));
        router.clone().oneshot(req)
    });
    // Accepts HTTP/1.1 and prior-knowledge HTTP/2, which is what plain
    // text gRPC uses.
    let result = auto::Builder::new(TokioExecutor::new())
        .serve_connection(TokioIo::new(stream), service)
        .await;
    if let Err(e) = result {
        tracing::debug!(%peer, error = %e, "connection ended with an error");
    }
}

async fn rebind(addr: SocketAddr) -> std::io::Result<TcpListener> {
    let mut last = None;
    for _ in 0..50 {
        match TcpListener::bind(addr).await {
            Ok(l) => return Ok(l),
            Err(e) => last = Some(e),
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    Err(last.unwrap_or_else(|| std::io::Error::other("rebind failed")))
}

pub async fn serve(listener: TcpListener, router: Router, faults: Arc<Faults>) {
    if let Err(e) = run(listener, router, faults).await {
        tracing::error!(error = %e, "listener stopped");
    }
}

async fn run(
    mut listener: TcpListener,
    router: Router,
    faults: Arc<Faults>,
) -> std::io::Result<()> {
    let addr = listener.local_addr()?;
    let mut changed = faults.subscribe();
    let mut conns = JoinSet::new();
    loop {
        if faults.refusing() {
            drop(listener);
            conns.shutdown().await;
            while faults.refusing() {
                if changed.changed().await.is_err() {
                    return Ok(());
                }
            }
            listener = rebind(addr).await?;
            continue;
        }
        tokio::select! {
            r = changed.changed() => {
                if r.is_err() {
                    return Ok(());
                }
                conns.shutdown().await;
            }
            accepted = listener.accept() => match accepted {
                Ok((stream, peer)) => {
                    conns.spawn(connection(stream, peer, router.clone()));
                }
                Err(e) => {
                    tracing::warn!(%addr, error = %e, "accept failed");
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            },
            Some(_) = conns.join_next(), if !conns.is_empty() => {}
        }
    }
}
