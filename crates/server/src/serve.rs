//! The HTTP server: Axum's router on hyper, with limits that plain `axum::serve` does not set.
//!
//! * a request head must arrive within 10 s and may not be bigger than 16 KB;
//! * at most `max_connections` connections are open at once, more are closed at once;
//! * on stop, open connections get 5 s, then they are dropped, so a client that sends half a
//!   request cannot keep the service from stopping.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use axum::extract::ConnectInfo;
use axum::Router;
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use hyper_util::server::conn::auto::Builder;
use tokio::net::TcpListener;
use tokio::sync::Semaphore;
use tokio::task::JoinSet;
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;
use tracing::{debug, warn};

/// Limits of the server. The defaults are for the public demo.
#[derive(Debug, Clone, Copy)]
pub struct ServeConfig {
    pub header_read_timeout: Duration,
    pub max_head_bytes: usize,
    pub max_connections: usize,
    pub stop_grace: Duration,
}

impl Default for ServeConfig {
    fn default() -> Self {
        Self {
            header_read_timeout: Duration::from_secs(10),
            max_head_bytes: 16 * 1024,
            max_connections: 1_000,
            stop_grace: Duration::from_secs(5),
        }
    }
}

/// Serves `app` on `listener` until `cancel` fires.
pub async fn serve(
    listener: TcpListener,
    app: Router,
    cancel: CancellationToken,
    cfg: ServeConfig,
) -> std::io::Result<()> {
    let slots = Arc::new(Semaphore::new(cfg.max_connections));
    let mut connections: JoinSet<()> = JoinSet::new();
    loop {
        let (stream, peer) = tokio::select! {
            () = cancel.cancelled() => break,
            accepted = listener.accept() => match accepted {
                Ok(pair) => pair,
                Err(e) => {
                    warn!(error = %e, "accept failed");
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    continue;
                }
            },
        };
        let Ok(permit) = slots.clone().try_acquire_owned() else {
            debug!(%peer, "too many connections, closed");
            continue;
        };
        // Small messages (one candle update) must not wait for the next one.
        let _ = stream.set_nodelay(true);
        let app = app.clone();
        let cancel = cancel.clone();
        // Finished connections are collected as they end, so the set does not grow.
        while connections.try_join_next().is_some() {}
        connections.spawn(async move {
            let _permit = permit;
            handle(stream, peer, app, cancel, cfg).await;
        });
    }
    drop(listener);
    // Connections that are doing something get a little time to finish.
    let _ = timeout(cfg.stop_grace, async {
        while connections.join_next().await.is_some() {}
    })
    .await;
    connections.abort_all();
    Ok(())
}

async fn handle(
    stream: tokio::net::TcpStream,
    peer: SocketAddr,
    app: Router,
    cancel: CancellationToken,
    cfg: ServeConfig,
) {
    let service =
        hyper::service::service_fn(move |request: hyper::Request<hyper::body::Incoming>| {
            let mut request = request.map(axum::body::Body::new);
            request.extensions_mut().insert(ConnectInfo(peer));
            app.clone().oneshot(request)
        });
    let mut builder = Builder::new(TokioExecutor::new());
    builder
        .http1()
        .timer(TokioTimer::new())
        .header_read_timeout(cfg.header_read_timeout)
        .max_buf_size(cfg.max_head_bytes);
    let connection = builder.serve_connection_with_upgrades(TokioIo::new(stream), service);
    tokio::pin!(connection);
    tokio::select! {
        result = connection.as_mut() => {
            if let Err(e) = result {
                debug!(%peer, error = %e, "connection ended with an error");
            }
        }
        () = cancel.cancelled() => {
            // Finish what is running, take no more requests on this connection.
            connection.as_mut().graceful_shutdown();
            let _ = timeout(cfg.stop_grace, connection.as_mut()).await;
        }
    }
}
