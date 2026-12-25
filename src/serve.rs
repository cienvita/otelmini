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
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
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

/// Resolves when the collector is shutting down. The guard `wait_for`
/// returns is dropped here, which keeps the callers `Send`.
async fn stopped(stop: &mut watch::Receiver<bool>) {
    let _ = stop.wait_for(|s| *s).await;
}

async fn connection(
    stream: TcpStream,
    peer: SocketAddr,
    router: Router,
    mut stop: watch::Receiver<bool>,
) {
    if let Err(e) = stream.set_nodelay(true) {
        tracing::debug!(%peer, error = %e, "set_nodelay failed");
    }
    let service = hyper::service::service_fn(move |mut req: hyper::Request<Incoming>| {
        req.extensions_mut().insert(Peer(peer));
        router.clone().oneshot(req)
    });
    // Accepts HTTP/1.1 and prior-knowledge HTTP/2, which is what plain
    // text gRPC uses.
    let builder = auto::Builder::new(TokioExecutor::new());
    let conn = builder.serve_connection(TokioIo::new(stream), service);
    tokio::pin!(conn);
    let result = tokio::select! {
        r = conn.as_mut() => r,
        _ = stopped(&mut stop) => {
            // Finish the requests in flight, take no new ones.
            conn.as_mut().graceful_shutdown();
            conn.await
        }
    };
    if let Err(e) = result {
        tracing::debug!(%peer, error = %e, "connection ended with an error");
    }
}

/// Binds the port again after a `refuse` fault. The port was free while
/// refusing, so something else may hold it for a while; this keeps
/// trying, since giving up would leave the listener gone for good.
async fn rebind(addr: SocketAddr) -> TcpListener {
    let mut tries = 0u32;
    loop {
        match TcpListener::bind(addr).await {
            Ok(l) => return l,
            Err(e) => {
                if tries.is_multiple_of(50) {
                    tracing::warn!(%addr, error = %e, "cannot bind the listener again, retrying");
                }
                tries = tries.wrapping_add(1);
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Serves until `stop` turns true, then closes the socket and returns
/// once the open connections have finished their requests.
pub async fn serve(
    listener: TcpListener,
    router: Router,
    faults: Arc<Faults>,
    stop: watch::Receiver<bool>,
    ready: Arc<AtomicBool>,
) {
    let result = run(listener, router, faults, stop, &ready).await;
    ready.store(false, Ordering::Relaxed);
    if let Err(e) = result {
        tracing::error!(error = %e, "listener stopped");
    }
}

async fn run(
    mut listener: TcpListener,
    router: Router,
    faults: Arc<Faults>,
    mut stop: watch::Receiver<bool>,
    ready: &AtomicBool,
) -> std::io::Result<()> {
    let addr = listener.local_addr()?;
    let mut changed = faults.subscribe();
    let mut conns = JoinSet::new();
    loop {
        let refusing = faults.refusing();
        ready.store(!refusing, Ordering::Relaxed);
        if refusing {
            drop(listener);
            conns.shutdown().await;
            while faults.refusing() {
                tokio::select! {
                    r = changed.changed() => {
                        if r.is_err() {
                            return Ok(());
                        }
                    }
                    _ = stopped(&mut stop) => return Ok(()),
                }
            }
            listener = rebind(addr).await;
            continue;
        }
        tokio::select! {
            _ = stopped(&mut stop) => {
                drop(listener);
                // Not accepting from here on, though requests drain.
                ready.store(false, Ordering::Relaxed);
                while conns.join_next().await.is_some() {}
                return Ok(());
            }
            r = changed.changed() => {
                if r.is_err() {
                    return Ok(());
                }
                conns.shutdown().await;
            }
            accepted = listener.accept() => match accepted {
                Ok((stream, peer)) => {
                    conns.spawn(connection(stream, peer, router.clone(), stop.clone()));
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
