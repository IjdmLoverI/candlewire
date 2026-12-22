#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

//! A fake exchange on localhost: drops connections, goes silent and sends garbage.

use std::sync::Arc;
use std::time::Duration;

use candlewire_server::exchange::{Coinbase, Kraken};
use candlewire_server::feed::{run_feed, FeedConfig, FeedEvent};
use futures_util::{SinkExt, StreamExt};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message as Ws;
use tokio_util::sync::CancellationToken;

#[derive(Clone, Copy)]
enum Behaviour {
    /// Send these frames, then close the connection.
    FramesThenClose(&'static [&'static str]),
    /// Send one frame, then say nothing and keep the socket open.
    FrameThenSilence(&'static str),
    /// Send `n` unreadable frames.
    Garbage(usize),
}

const T1: &str = r#"{"channel":"trade","type":"update","data":[{"symbol":"BTC/USD","side":"buy","price":100.5,"qty":1.0,"ord_type":"limit","trade_id":1,"timestamp":"2025-01-01T00:00:01.000000Z"}]}"#;
const T2: &str = r#"{"channel":"trade","type":"update","data":[{"symbol":"BTC/USD","side":"sell","price":100.25,"qty":2.0,"ord_type":"limit","trade_id":2,"timestamp":"2025-01-01T00:00:02.000000Z"}]}"#;

/// Serves connection number `i` with `script[i % script.len()]`. Returns the address.
async fn fake_exchange(script: Vec<Behaviour>) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let mut n = 0usize;
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                return;
            };
            let behaviour = script[n % script.len()];
            n += 1;
            tokio::spawn(async move {
                let Ok(mut ws) = tokio_tungstenite::accept_async(stream).await else {
                    return;
                };
                // The client must subscribe first.
                let Some(Ok(Ws::Text(sub))) = ws.next().await else {
                    return;
                };
                assert!(sub.contains("subscribe"));
                match behaviour {
                    Behaviour::FramesThenClose(frames) => {
                        for f in frames {
                            ws.send(Ws::text(*f)).await.unwrap();
                        }
                        let _ = ws.close(None).await;
                    }
                    Behaviour::FrameThenSilence(f) => {
                        ws.send(Ws::text(f)).await.unwrap();
                        tokio::time::sleep(Duration::from_secs(30)).await;
                    }
                    Behaviour::Garbage(count) => {
                        for i in 0..count {
                            if ws.send(Ws::text(format!("garbage {i} {{"))).await.is_err() {
                                return;
                            }
                        }
                        tokio::time::sleep(Duration::from_secs(30)).await;
                    }
                }
            });
        }
    });
    format!("ws://{addr}")
}

fn config(url: String) -> FeedConfig {
    let mut c = FeedConfig::new(url, vec!["BTC/USD".into()]);
    c.silence = Duration::from_millis(400);
    c.backoff_min = Duration::from_millis(40);
    c.backoff_max = Duration::from_millis(200);
    c.connect_timeout = Duration::from_secs(2);
    c.max_bad_frames = 5;
    c
}

async fn collect_until(
    rx: &mut mpsc::Receiver<FeedEvent>,
    mut done: impl FnMut(&[FeedEvent]) -> bool,
) -> Vec<FeedEvent> {
    let mut seen = Vec::new();
    timeout(Duration::from_secs(10), async {
        while let Some(e) = rx.recv().await {
            seen.push(e);
            if done(&seen) {
                break;
            }
        }
    })
    .await
    .expect("timed out waiting for feed events");
    seen
}

fn trade_ids(events: &[FeedEvent]) -> Vec<String> {
    events
        .iter()
        .filter_map(|e| {
            if let FeedEvent::Trade { trade, .. } = e {
                Some(trade.id.clone())
            } else {
                None
            }
        })
        .collect()
}

#[tokio::test]
async fn a_dropped_connection_reconnects_and_reports_an_honest_gap() {
    let url = fake_exchange(vec![
        Behaviour::FramesThenClose(&[T1]),
        Behaviour::FramesThenClose(&[T2]),
    ])
    .await;
    let (tx, mut rx) = mpsc::channel(100);
    let cancel = CancellationToken::new();
    let task = tokio::spawn(run_feed(Arc::new(Kraken), config(url), tx, cancel.clone()));
    let events = collect_until(&mut rx, |e| trade_ids(e).len() >= 2).await;
    cancel.cancel();
    task.await.unwrap();

    assert_eq!(trade_ids(&events), ["1", "2"]);
    let kinds: Vec<&str> = events
        .iter()
        .map(|e| match e {
            FeedEvent::Trade { .. } => "trade",
            FeedEvent::Connected { .. } => "connected",
            FeedEvent::Disconnected { .. } => "disconnected",
            _ => "other",
        })
        .collect();
    assert_eq!(
        kinds,
        ["connected", "trade", "disconnected", "connected", "trade"]
    );
    // The outage starts when the last frame arrived and names the symbols it hides.
    let FeedEvent::Disconnected { at_ms, symbols, .. } = &events[2] else {
        panic!("no disconnect")
    };
    let FeedEvent::Connected { at_ms: back, .. } = &events[3] else {
        panic!("no reconnect")
    };
    assert!(at_ms < back);
    assert_eq!(symbols, &["BTC/USD".to_owned()]);
}

#[tokio::test]
async fn a_silent_stream_is_dropped_and_reconnected() {
    let url = fake_exchange(vec![
        Behaviour::FrameThenSilence(T1),
        Behaviour::FramesThenClose(&[T2]),
    ])
    .await;
    let (tx, mut rx) = mpsc::channel(100);
    let cancel = CancellationToken::new();
    let task = tokio::spawn(run_feed(Arc::new(Kraken), config(url), tx, cancel.clone()));
    let events = collect_until(&mut rx, |e| trade_ids(e).len() >= 2).await;
    cancel.cancel();
    task.await.unwrap();

    assert_eq!(trade_ids(&events), ["1", "2"]);
    let reason = events
        .iter()
        .find_map(|e| {
            if let FeedEvent::Disconnected { reason, .. } = e {
                Some(reason.clone())
            } else {
                None
            }
        })
        .unwrap();
    assert!(reason.contains("silent"), "{reason}");
    // No trade was invented for the quiet time.
    assert_eq!(trade_ids(&events).len(), 2);
}

#[tokio::test]
async fn garbage_frames_are_counted_and_too_many_drop_the_connection() {
    let before = candlewire_server::metrics::get().parse_errors.get();
    let url = fake_exchange(vec![
        Behaviour::Garbage(8),
        Behaviour::FramesThenClose(&[T1]),
    ])
    .await;
    let (tx, mut rx) = mpsc::channel(100);
    let cancel = CancellationToken::new();
    let task = tokio::spawn(run_feed(Arc::new(Kraken), config(url), tx, cancel.clone()));
    let events = collect_until(&mut rx, |e| !trade_ids(e).is_empty()).await;
    cancel.cancel();
    task.await.unwrap();

    assert_eq!(trade_ids(&events), ["1"]);
    let reason = events
        .iter()
        .find_map(|e| {
            if let FeedEvent::Disconnected { reason, .. } = e {
                Some(reason.clone())
            } else {
                None
            }
        })
        .unwrap();
    assert!(reason.contains("unreadable"), "{reason}");
    assert!(candlewire_server::metrics::get().parse_errors.get() >= before + 5);
}

#[tokio::test]
async fn cancelling_stops_the_feed_even_while_connecting() {
    // Nothing listens on this port, so every attempt fails and the feed sits in its backoff.
    let (tx, _rx) = mpsc::channel(10);
    let cancel = CancellationToken::new();
    let task = tokio::spawn(run_feed(
        Arc::new(Kraken),
        config("ws://127.0.0.1:9".into()),
        tx,
        cancel.clone(),
    ));
    tokio::time::sleep(Duration::from_millis(300)).await;
    cancel.cancel();
    timeout(Duration::from_secs(2), task)
        .await
        .expect("feed did not stop")
        .unwrap();
}

const CB_M1: &str = r#"{"type":"match","trade_id":1,"time":"2025-01-01T00:00:01.000000Z","product_id":"BTC-USD","size":"1","price":"100","side":"sell"}"#;
const CB_M2: &str = r#"{"type":"match","trade_id":2,"time":"2025-01-01T00:00:02.000000Z","product_id":"BTC-USD","size":"1","price":"101","side":"sell"}"#;
const CB_HB_OK: &str = r#"{"type":"heartbeat","sequence":9,"last_trade_id":2,"product_id":"BTC-USD","time":"2025-01-01T00:00:03.000000Z"}"#;
const CB_HB_SKIP: &str = r#"{"type":"heartbeat","sequence":10,"last_trade_id":6,"product_id":"BTC-USD","time":"2025-01-01T00:00:04.000000Z"}"#;
const KR_ACK: &str = r#"{"method":"subscribe","result":{"channel":"trade","snapshot":true,"symbol":"BTC/USD"},"success":true}"#;
const KR_ERR: &str =
    r#"{"error":"Currency pair not supported XXX/USD","method":"subscribe","success":false}"#;

#[tokio::test]
async fn a_heartbeat_with_a_higher_trade_id_reports_missed_trades() {
    let url = fake_exchange(vec![Behaviour::FramesThenClose(&[
        CB_M1, CB_M2, CB_HB_OK, CB_HB_SKIP,
    ])])
    .await;
    let (tx, mut rx) = mpsc::channel(100);
    let cancel = CancellationToken::new();
    let task = tokio::spawn(run_feed(
        Arc::new(Coinbase),
        config(url),
        tx,
        cancel.clone(),
    ));
    let events = collect_until(&mut rx, |e| {
        e.iter().any(|x| matches!(x, FeedEvent::Missed { .. }))
    })
    .await;
    cancel.cancel();
    task.await.unwrap();
    let missed: Vec<_> = events
        .iter()
        .filter_map(|e| {
            if let FeedEvent::Missed { count, symbol, .. } = e {
                Some((*count, symbol.clone()))
            } else {
                None
            }
        })
        .collect();
    assert_eq!(
        missed,
        [(4, "BTC/USD".to_owned())],
        "ids 3 to 6 are missing; the heartbeat with id 2 is fine"
    );
}

#[tokio::test]
async fn acknowledgements_and_exchange_errors_become_events() {
    let url = fake_exchange(vec![Behaviour::FramesThenClose(&[KR_ACK, KR_ERR])]).await;
    let (tx, mut rx) = mpsc::channel(100);
    let cancel = CancellationToken::new();
    let task = tokio::spawn(run_feed(Arc::new(Kraken), config(url), tx, cancel.clone()));
    let events = collect_until(&mut rx, |e| {
        e.iter().any(|x| matches!(x, FeedEvent::SourceError { .. }))
    })
    .await;
    cancel.cancel();
    task.await.unwrap();
    assert!(events
        .iter()
        .any(|e| matches!(e, FeedEvent::Subscribed { symbol, .. } if symbol == "BTC/USD")));
    assert!(events.iter().any(
        |e| matches!(e, FeedEvent::SourceError { text, .. } if text.contains("not supported"))
    ));
}
