#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

//! The limits of the HTTP server against clients that hold connections without using them.

use std::net::SocketAddr;
use std::str::FromStr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::routing::get;
use axum::Router;
use candlewire_server::config::Cidr;
use candlewire_server::serve::{serve, ServeConfig};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_util::sync::CancellationToken;

fn strict() -> ServeConfig {
    ServeConfig {
        header_read_timeout: Duration::from_secs(1),
        write_stall: Duration::from_secs(1),
        max_connections: 3,
        ..ServeConfig::default()
    }
}

async fn start(cfg: ServeConfig) -> SocketAddr {
    let app = Router::new()
        .route("/small", get(|| async { "ok" }))
        .route("/big", get(|| async { vec![b'x'; 200_000] }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(serve(listener, app, CancellationToken::new(), cfg));
    addr
}

/// One request on a connection of its own. False when the server closed it without an answer.
async fn answers(addr: SocketAddr) -> bool {
    let Ok(mut stream) = TcpStream::connect(addr).await else {
        return false;
    };
    let request = b"GET /small HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n";
    let mut text = String::new();
    let done = async {
        stream.write_all(request).await.ok()?;
        stream.read_to_string(&mut text).await.ok()
    };
    let done = tokio::time::timeout(Duration::from_secs(5), done).await;
    matches!(done, Ok(Some(_))) && text.starts_with("HTTP/1.1 200")
}

async fn answers_within(addr: SocketAddr, limit: Duration) -> bool {
    let started = Instant::now();
    while started.elapsed() < limit {
        if answers(addr).await {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    false
}

/// Fills every place with connections that send `bytes` and then do nothing.
async fn fill(addr: SocketAddr, bytes: &[u8]) -> Vec<TcpStream> {
    let mut held = Vec::new();
    for _ in 0..3 {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        stream.write_all(bytes).await.unwrap();
        held.push(stream);
    }
    held
}

#[tokio::test]
async fn silent_clients_lose_their_places() {
    // Nothing at all, the opening of HTTP/2 with empty settings, and a request that is done.
    let http2 = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n\0\0\0\x04\0\0\0\0\0";
    let idle = b"GET /small HTTP/1.1\r\nHost: x\r\n\r\n";
    for bytes in [&b""[..], &http2[..], &idle[..]] {
        let addr = start(strict()).await;
        let held = fill(addr, bytes).await;
        assert!(
            answers_within(addr, Duration::from_secs(8)).await,
            "still full after {:?}",
            String::from_utf8_lossy(bytes)
        );
        drop(held);
    }
}

#[tokio::test]
async fn clients_that_never_read_their_answers_lose_their_places() {
    let addr = start(strict()).await;
    // 60 answers of 200 KB each do not fit into the buffers of the system.
    let requests = b"GET /big HTTP/1.1\r\nHost: x\r\n\r\n".repeat(60);
    let held = fill(addr, &requests).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(!answers(addr).await, "the places are taken");
    assert!(answers_within(addr, Duration::from_secs(10)).await);
    drop(held);
}

#[tokio::test]
async fn one_address_cannot_take_every_connection() {
    let two = ServeConfig {
        max_connections: 100,
        max_per_address: 2,
        ..ServeConfig::default()
    };
    let addr = start(two.clone()).await;
    let first = TcpStream::connect(addr).await.unwrap();
    let second = TcpStream::connect(addr).await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!answers(addr).await, "a third connection is closed");
    drop(first);
    assert!(answers_within(addr, Duration::from_secs(5)).await);
    drop(second);

    // A proxy carries the connections of many visitors.
    let addr = start(ServeConfig {
        trusted_proxies: Arc::new(vec![Cidr::from_str("127.0.0.0/8").unwrap()]),
        ..two
    })
    .await;
    let mut held = Vec::new();
    for _ in 0..5 {
        held.push(TcpStream::connect(addr).await.unwrap());
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(answers(addr).await);
}
