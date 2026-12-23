//! The HTTP server: Axum's router on hyper, with limits that plain `axum::serve` does not set.
//!
//! * a request head must arrive within 10 s and may not be bigger than 16 KB;
//! * a client that does not read its answers is dropped after 20 s without progress;
//! * at most `max_connections` connections are open, and `max_per_address` from one address (a
//!   trusted proxy carries many visitors and is not counted); more are closed at once;
//! * only HTTP/1.1 is spoken: a proxy in front may offer HTTP/2 to browsers;
//! * on stop, open connections get 5 s, then they are dropped, so a client that sends half a
//!   request cannot keep the service from stopping.

use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use axum::extract::ConnectInfo;
use axum::Router;
use hyper::server::conn::http1;
use hyper_util::rt::{TokioIo, TokioTimer};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;
use tokio::task::JoinSet;
use tokio::time::{sleep, timeout, Sleep};
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;
use tracing::{debug, warn};

use crate::api::limit_key;
use crate::config::Cidr;
use crate::limits::AddressCounter;

/// Limits of the server. The defaults are for the public demo.
#[derive(Debug, Clone)]
pub struct ServeConfig {
    pub header_read_timeout: Duration,
    /// A write that makes no progress for this long ends the connection.
    pub write_stall: Duration,
    pub max_head_bytes: usize,
    pub max_connections: usize,
    pub max_per_address: usize,
    /// Addresses that `max_per_address` does not apply to.
    pub trusted_proxies: Arc<Vec<Cidr>>,
    pub stop_grace: Duration,
}

impl Default for ServeConfig {
    fn default() -> Self {
        Self {
            header_read_timeout: Duration::from_secs(10),
            write_stall: Duration::from_secs(20),
            max_head_bytes: 16 * 1024,
            max_connections: 1_000,
            max_per_address: 100,
            trusted_proxies: Arc::default(),
            stop_grace: Duration::from_secs(5),
        }
    }
}

/// A connection on which every write must make progress. Without it a client that sends requests and
/// never reads the answers would keep its place for ever.
struct Steady {
    stream: TcpStream,
    limit: Duration,
    stalled: Option<Pin<Box<Sleep>>>,
}

impl Steady {
    fn watch<T>(
        &mut self,
        cx: &mut Context<'_>,
        write: Poll<io::Result<T>>,
    ) -> Poll<io::Result<T>> {
        if write.is_ready() {
            self.stalled = None;
            return write;
        }
        let limit = self.limit;
        let timer = self.stalled.get_or_insert_with(|| Box::pin(sleep(limit)));
        match timer.as_mut().poll(cx) {
            Poll::Ready(()) => Poll::Ready(Err(io::ErrorKind::TimedOut.into())),
            Poll::Pending => Poll::Pending,
        }
    }
}

impl AsyncRead for Steady {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_read(cx, buf)
    }
}

impl AsyncWrite for Steady {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let write = Pin::new(&mut self.stream).poll_write(cx, buf);
        self.watch(cx, write)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let write = Pin::new(&mut self.stream).poll_write_vectored(cx, bufs);
        self.watch(cx, write)
    }

    fn is_write_vectored(&self) -> bool {
        self.stream.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(cx)
    }
}

/// Serves `app` on `listener` until `cancel` fires.
pub async fn serve(
    listener: TcpListener,
    app: Router,
    cancel: CancellationToken,
    cfg: ServeConfig,
) -> io::Result<()> {
    let slots = Arc::new(Semaphore::new(cfg.max_connections));
    let addresses = Arc::new(AddressCounter::default());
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
        let is_proxy = cfg.trusted_proxies.iter().any(|c| c.contains(peer.ip()));
        let place = addresses.take(limit_key(peer.ip()), cfg.max_per_address);
        if place.is_none() && !is_proxy {
            debug!(%peer, "too many connections from this address, closed");
            continue;
        }
        // Small messages (one candle update) must not wait for the next one.
        let _ = stream.set_nodelay(true);
        let app = app.clone();
        let cancel = cancel.clone();
        let cfg = cfg.clone();
        // Finished connections are collected as they end, so the set does not grow.
        while connections.try_join_next().is_some() {}
        connections.spawn(async move {
            let _held = (permit, place);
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
    stream: TcpStream,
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
    let stream = Steady {
        stream,
        limit: cfg.write_stall,
        stalled: None,
    };
    let connection = http1::Builder::new()
        .timer(TokioTimer::new())
        .header_read_timeout(cfg.header_read_timeout)
        .max_buf_size(cfg.max_head_bytes)
        .serve_connection(TokioIo::new(stream), service)
        .with_upgrades();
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
