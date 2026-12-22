#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

//! The HTTP API and the live WebSocket, against a real PostgreSQL. Run with `DATABASE_URL=... cargo test -- --ignored`.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use candlewire_core::{BuilderConfig, Candle, Interval};
use candlewire_server::alerts::{AlertService, Delivery};
use candlewire_server::api::{self, AppState, IpLimiter, SymbolInfo, MAX_WS_CLIENTS};
use candlewire_server::engine::{Engine, ExCandle};
use candlewire_server::feed::FeedEvent;
use candlewire_server::replay::generate_trades;
use candlewire_server::status::Status;
use candlewire_server::store::Store;
use futures_util::StreamExt;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde_json::{json, Value};
use tokio::sync::{broadcast, Semaphore};

const T0: i64 = 1_700_000_040_000;

struct App {
    base: String,
    addr: SocketAddr,
    store: Store,
    live: broadcast::Sender<ExCandle>,
    alerts: Arc<AlertService>,
    http: reqwest::Client,
    status: Arc<Status>,
}

async fn app(exchange: &str) -> App {
    app_with(exchange, 10).await
}

async fn app_with(exchange: &str, ws_per_ip: usize) -> App {
    let url = std::env::var("DATABASE_URL").expect("set DATABASE_URL to run the database tests");
    let store = Store::connect(&url).await.unwrap();
    store.migrate().await.unwrap();
    let alerts = Arc::new(
        AlertService::load(store.clone(), Delivery::default())
            .await
            .unwrap(),
    );
    let (live, _) = broadcast::channel(4096);
    let status = Arc::new(Status::default());
    let state = AppState {
        store: Arc::new(store.clone()),
        live: live.clone(),
        symbols: Arc::new(vec![SymbolInfo {
            exchange: exchange.into(),
            symbol: "BTC/USD".into(),
            source: "replay",
        }]),
        alerts: alerts.clone(),
        status: status.clone(),
        ws_slots: Arc::new(Semaphore::new(MAX_WS_CLIENTS)),
        limiter: Arc::new(IpLimiter::default()),
        trusted_proxies: Arc::new(Vec::new()),
        ws_per_ip,
        alerts_per_min: 10,
        ws_ips: Arc::new(std::sync::Mutex::new(HashMap::new())),
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let app = api::router(state).into_make_service_with_connect_info::<SocketAddr>();
        axum::serve(listener, app).await.unwrap();
    });
    App {
        base: format!("http://{addr}"),
        addr,
        store,
        live,
        alerts,
        http: reqwest::Client::new(),
        status,
    }
}

fn client_id(n: u32) -> String {
    format!("test-client-{n:04}-{}", uuid::Uuid::new_v4())
}

#[tokio::test]
#[ignore = "needs DATABASE_URL"]
async fn config_symbols_health_and_metrics() {
    let a = app("t_api_basic").await;
    let cfg: Value = a
        .http
        .get(format!("{}/api/config", a.base))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(cfg["replay"], true);
    assert_eq!(cfg["alerts"]["webhook"], false);
    let symbols: Value = a
        .http
        .get(format!("{}/api/symbols", a.base))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(symbols[0]["source"], "replay");
    let health = a
        .http
        .get(format!("{}/healthz", a.base))
        .send()
        .await
        .unwrap();
    assert_eq!(health.status(), 200);
    assert_eq!(health.json::<Value>().await.unwrap()["database"], true);
    let metrics = a
        .http
        .get(format!("{}/metrics", a.base))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(metrics.contains("candlewire_trades_total"));
    let page = a.http.get(format!("{}/", a.base)).send().await.unwrap();
    assert!(page.headers()["content-security-policy"]
        .to_str()
        .unwrap()
        .contains("default-src 'self'"));
    assert!(page.text().await.unwrap().contains("Candlewire"));
}

#[tokio::test]
#[ignore = "needs DATABASE_URL"]
async fn candle_history_pages_and_checks_its_input() {
    let ex = "t_api_candles";
    let a = app(ex).await;
    let mut e = Engine::new(BuilderConfig::default(), HashMap::new(), None);
    for trade in generate_trades(5, "BTC/USD", T0, 100, 1000) {
        e.on_event_at(
            FeedEvent::Trade {
                exchange: ex.into(),
                trade,
            },
            T0 + 100_000,
        );
    }
    e.tick(T0 + 200_000);
    a.store.write_batch(&e.take_batch()).await.unwrap();

    let get = |q: &str| {
        let url = format!("{}/api/candles?exchange={ex}&symbol=BTC%2FUSD&{q}", a.base);
        let http = a.http.clone();
        async move { http.get(url).send().await.unwrap() }
    };
    let first: Value = get("interval=1s&limit=40").await.json().await.unwrap();
    let list = first["candles"].as_array().unwrap();
    assert_eq!(list.len(), 40);
    assert!(
        list.windows(2)
            .all(|w| w[0]["open_ms"].as_i64() < w[1]["open_ms"].as_i64()),
        "oldest first inside a page"
    );
    assert!(list[0]["open"].as_str().is_some(), "decimals are strings");
    let before = first["next_before"].as_i64().unwrap();
    let second: Value = get(&format!("interval=1s&limit=40&before={before}"))
        .await
        .json()
        .await
        .unwrap();
    assert_eq!(
        second["candles"].as_array().unwrap().last().unwrap()["open_ms"]
            .as_i64()
            .unwrap(),
        before - 1000
    );
    let last: Value = get(&format!(
        "interval=1s&limit=40&before={}",
        second["next_before"]
    ))
    .await
    .json()
    .await
    .unwrap();
    assert_eq!(last["candles"].as_array().unwrap().len(), 20);
    assert!(last["next_before"].is_null());

    for bad in [
        "interval=2s",
        "interval=1s&limit=0",
        "interval=1s&limit=5000",
    ] {
        assert_eq!(get(bad).await.status(), 400, "{bad}");
    }
    let unknown = a
        .http
        .get(format!(
            "{}/api/candles?exchange=nope&symbol=BTC%2FUSD&interval=1s",
            a.base
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(unknown.status(), 400);
}

#[tokio::test]
#[ignore = "needs DATABASE_URL"]
async fn alerts_belong_to_one_browser_fire_once_and_land_in_the_outbox() {
    let ex = "replay"; // the replay label is added for this exchange name
    let a = app(ex).await;
    let me = client_id(1);
    let other = client_id(2);
    let post = |client: &str, body: Value| {
        let req = a
            .http
            .post(format!("{}/api/alerts", a.base))
            .header("x-client-id", client)
            .json(&body);
        async move { req.send().await.unwrap() }
    };
    let ok = post(
        &me,
        json!({"exchange": ex, "symbol": "BTC/USD", "direction": "above", "price": "100.5"}),
    )
    .await;
    assert_eq!(ok.status(), 201);
    let alert: Value = ok.json().await.unwrap();
    let id = alert["id"].as_str().unwrap().to_owned();

    // Input checks.
    assert_eq!(
        post(
            &me,
            json!({"exchange": ex, "symbol": "BTC/USD", "direction": "above", "price": "0"})
        )
        .await
        .status(),
        400
    );
    assert_eq!(
        post(
            &me,
            json!({"exchange": "nope", "symbol": "BTC/USD", "direction": "above", "price": "1"})
        )
        .await
        .status(),
        400
    );
    assert_eq!(
        post(
            &me,
            json!({"exchange": ex, "symbol": "BTC/USD", "direction": "sideways", "price": "1"})
        )
        .await
        .status(),
        422
    );
    let webhook = post(&me, json!({"exchange": ex, "symbol": "BTC/USD", "direction": "above", "price": "1", "target": {"kind": "webhook", "url": "http://127.0.0.1/x"}})).await;
    assert_eq!(webhook.status(), 400, "webhooks are off on this server");
    let no_id = a
        .http
        .post(format!("{}/api/alerts", a.base))
        .json(&json!({"exchange": ex, "symbol": "BTC/USD", "direction": "above", "price": "1"}))
        .send()
        .await
        .unwrap();
    assert_eq!(no_id.status(), 400);

    // Ownership.
    let mine: Value = a
        .http
        .get(format!("{}/api/alerts", a.base))
        .header("x-client-id", &me)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(mine.as_array().unwrap().len(), 1);
    let theirs: Value = a
        .http
        .get(format!("{}/api/alerts", a.base))
        .header("x-client-id", &other)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(theirs.as_array().unwrap().is_empty());
    let steal = a
        .http
        .delete(format!("{}/api/alerts/{id}", a.base))
        .header("x-client-id", &other)
        .send()
        .await
        .unwrap();
    assert_eq!(steal.status(), 404);

    // The limit per browser.
    for i in 0..4 {
        let r = post(&me, json!({"exchange": ex, "symbol": "BTC/USD", "direction": "below", "price": format!("{}", 1 + i)})).await;
        assert_eq!(r.status(), 201);
    }
    assert_eq!(
        post(
            &me,
            json!({"exchange": ex, "symbol": "BTC/USD", "direction": "below", "price": "9"})
        )
        .await
        .status(),
        429
    );

    // Fire: a price of 100.4 does nothing to "above 100.5"; 100.6 fires it once; a second 100.6 does not repeat.
    let next_second = candlewire_server::now_ms() + 2_000;
    a.alerts
        .on_candle(
            ex,
            "BTC/USD",
            next_second,
            dec!(100.4),
            dec!(100.0),
            dec!(100.4),
        )
        .await;
    assert!(outbox(&a, &me).await.is_empty());
    a.alerts
        .on_candle(
            ex,
            "BTC/USD",
            next_second,
            dec!(100.6),
            dec!(100.0),
            dec!(100.4),
        )
        .await; // a spike: the high crossed, the close did not
    a.alerts
        .on_candle(
            ex,
            "BTC/USD",
            next_second + 1_000,
            dec!(100.7),
            dec!(100.7),
            dec!(100.7),
        )
        .await;
    // A candle from before the alert was made cannot fire it.
    let fresh = post(
        &me,
        json!({"exchange": ex, "symbol": "BTC/USD", "direction": "above", "price": "50"}),
    )
    .await;
    assert_eq!(fresh.status(), 201);
    a.alerts
        .on_candle(
            ex,
            "BTC/USD",
            candlewire_server::now_ms() - 5_000,
            dec!(100),
            dec!(100),
            dec!(100),
        )
        .await;
    let box_: Vec<Value> = outbox(&a, &me).await;
    assert_eq!(box_.len(), 1, "the old candle did not fire the new alert");
    assert!(box_[0]["text"].as_str().unwrap().contains("above 100.5"));
    assert!(
        box_[0]["text"].as_str().unwrap().contains("replay"),
        "replay prices are labelled"
    );
    assert!(outbox(&a, &other).await.is_empty());

    // A fired alert is kept in the list and marked.
    let list: Value = a
        .http
        .get(format!("{}/api/alerts", a.base))
        .header("x-client-id", &me)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(list
        .as_array()
        .unwrap()
        .iter()
        .any(|x| x["id"] == id && !x["fired_ms"].is_null()));
    let del = a
        .http
        .delete(format!("{}/api/alerts/{id}", a.base))
        .header("x-client-id", &me)
        .send()
        .await
        .unwrap();
    assert_eq!(del.status(), 204);
}

async fn outbox(a: &App, client: &str) -> Vec<Value> {
    a.http
        .get(format!("{}/api/outbox", a.base))
        .header("x-client-id", client)
        .send()
        .await
        .unwrap()
        .json::<Vec<Value>>()
        .await
        .unwrap()
}

fn candle(ts: i64, close: i64) -> ExCandle {
    ExCandle::new(
        "t_ws",
        Candle {
            symbol: "BTC/USD".into(),
            interval: Interval::Second,
            open_ms: ts,
            open: Decimal::new(close, 2),
            high: Decimal::new(close, 2),
            low: Decimal::new(close, 2),
            close: Decimal::new(close, 2),
            volume: Decimal::ONE,
            trades: 1,
            first_ts_ms: ts,
            last_ts_ms: ts,
        },
        false,
    )
}

async fn ws(
    a: &App,
    exchange: &str,
    interval: &str,
) -> tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>> {
    let url = format!(
        "ws://{}/ws?exchange={exchange}&symbol=BTC%2FUSD&interval={interval}",
        a.addr
    );
    tokio_tungstenite::connect_async(url).await.unwrap().0
}

#[tokio::test]
#[ignore = "needs DATABASE_URL"]
async fn a_websocket_gets_only_its_own_series_and_a_bad_request_is_refused() {
    let a = app("t_ws").await;
    let mut sock = ws(&a, "t_ws", "1s").await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    let mut minute = candle(T0, 500);
    minute.candle.interval = Interval::Minute;
    a.live.send(minute).unwrap();
    a.live.send(candle(T0, 123)).unwrap();
    // The first message may be the feed status; the next candle is the one asked for.
    let v: Value = loop {
        let msg = tokio::time::timeout(Duration::from_secs(5), sock.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
        if v["type"] != "status" {
            break v;
        }
    };
    assert_eq!(
        (
            v["interval"].as_str().unwrap(),
            v["close"].as_str().unwrap()
        ),
        ("1s", "1.23")
    );
    let refused = tokio_tungstenite::connect_async(format!(
        "ws://{}/ws?exchange=zzz&symbol=BTC%2FUSD&interval=1s",
        a.addr
    ))
    .await;
    assert!(refused.is_err());
}

#[tokio::test]
#[ignore = "needs DATABASE_URL"]
async fn a_slow_browser_does_not_slow_the_others_and_costs_no_extra_memory() {
    let a = app("t_ws").await;
    let _stalled = ws(&a, "t_ws", "1s").await; // connects and never reads again
    let mut fast = ws(&a, "t_ws", "1s").await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    let lagged_before = candlewire_server::metrics::get().ws_lagged.get();

    let total: i64 = 60_000;
    let sender = {
        let live = a.live.clone();
        tokio::spawn(async move {
            for i in 0..total {
                let _ = live.send(candle(T0 + i, 100 + i));
                if i % 500 == 0 {
                    tokio::task::yield_now().await;
                }
            }
        })
    };
    // The fast browser must see the very last candle, quickly, whatever the stalled one does.
    let started = Instant::now();
    let mut last_close = String::new();
    let mut got = 0u64;
    while let Ok(Some(Ok(m))) = tokio::time::timeout(Duration::from_secs(5), fast.next()).await {
        let v: Value = serde_json::from_str(m.to_text().unwrap()).unwrap();
        if let Some(c) = v["close"].as_str() {
            last_close = c.to_owned();
            got += 1;
            if c == Decimal::new(100 + total - 1, 2).to_string() {
                break;
            }
        }
    }
    sender.await.unwrap();
    assert_eq!(
        last_close,
        Decimal::new(100 + total - 1, 2).to_string(),
        "the fast browser reached the last candle (got {got})"
    );
    assert!(started.elapsed() < Duration::from_secs(5));
    // The shared ring is fixed in size: its length can never pass the capacity, however many messages were sent.
    assert!(a.live.len() <= 4096);
    // The stalled browser either lost updates (told so) or was closed after a stalled write; both are counted.
    tokio::time::sleep(Duration::from_secs(6)).await;
    let m = candlewire_server::metrics::get();
    assert!(
        m.ws_lagged.get() > lagged_before || m.ws_closed_slow.get() > 0,
        "the stalled browser was neither told nor closed"
    );
}

#[tokio::test]
#[ignore = "needs DATABASE_URL"]
async fn healthz_turns_bad_when_a_feed_delivers_trades_but_none_is_used() {
    let a = app("t_api_health").await;
    let ok = a
        .http
        .get(format!("{}/healthz", a.base))
        .send()
        .await
        .unwrap();
    assert_eq!(ok.status(), 200);
    for _ in 0..25 {
        a.status.refused("kraken");
    }
    let bad = a
        .http
        .get(format!("{}/healthz", a.base))
        .send()
        .await
        .unwrap();
    assert_eq!(bad.status(), 503);
    let body: Value = bad.json().await.unwrap();
    assert!(body["problems"][0].as_str().unwrap().contains("refused"));
    a.status.used("kraken", candlewire_server::now_ms());
    assert_eq!(
        a.http
            .get(format!("{}/healthz", a.base))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    // A stale engine heartbeat is a problem too.
    a.status.beat(candlewire_server::now_ms() - 60_000);
    assert_eq!(
        a.http
            .get(format!("{}/healthz", a.base))
            .send()
            .await
            .unwrap()
            .status(),
        503
    );
}

#[tokio::test]
#[ignore = "needs DATABASE_URL"]
async fn a_websocket_tells_the_page_about_the_feed() {
    let a = app("t_ws").await;
    a.status.connected("t_ws", candlewire_server::now_ms());
    a.status.trade("t_ws", candlewire_server::now_ms() - 3_000);
    a.status
        .error("t_ws", "Currency pair not supported XXX/USD");
    let mut sock = ws(&a, "t_ws", "1s").await;
    let msg = tokio::time::timeout(Duration::from_secs(5), sock.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
    assert_eq!(v["type"], "status");
    assert_eq!(v["connected"], true);
    assert!(v["last_trade_ms"].is_i64());
    assert!(v["error"].as_str().unwrap().contains("not supported"));
}

#[tokio::test]
#[ignore = "needs DATABASE_URL"]
async fn a_big_message_from_a_browser_closes_its_socket_and_costs_nothing() {
    use futures_util::SinkExt;
    let a = app("t_ws").await;
    let mut sock = ws(&a, "t_ws", "1s").await;
    // 100 KB is far over the 1 KB limit. The server closes the socket instead of buffering it.
    let big = "x".repeat(100_000);
    let _ = sock
        .send(tokio_tungstenite::tungstenite::Message::text(big))
        .await;
    let mut closed = false;
    for _ in 0..20 {
        match tokio::time::timeout(Duration::from_secs(3), sock.next()).await {
            Ok(None | Some(Err(_))) => {
                closed = true;
                break;
            }
            Ok(Some(Ok(m))) if m.is_close() => {
                closed = true;
                break;
            }
            Ok(Some(Ok(_))) => {}
            Err(_) => break,
        }
    }
    assert!(closed, "the socket was not closed");
    // Any data message at all, even a small one, ends the connection.
    let mut small = ws(&a, "t_ws", "1s").await;
    let _ = small
        .send(tokio_tungstenite::tungstenite::Message::text("hi"))
        .await;
    let mut closed = false;
    for _ in 0..20 {
        match tokio::time::timeout(Duration::from_secs(3), small.next()).await {
            Ok(None | Some(Err(_))) => {
                closed = true;
                break;
            }
            Ok(Some(Ok(m))) if m.is_close() => {
                closed = true;
                break;
            }
            Ok(Some(Ok(_))) => {}
            Err(_) => break,
        }
    }
    assert!(closed);
    // The server still answers.
    assert_eq!(
        a.http
            .get(format!("{}/healthz", a.base))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
}

#[tokio::test]
#[ignore = "needs DATABASE_URL"]
async fn one_address_cannot_hold_more_sockets_than_its_limit() {
    let a = app_with("t_ws", 3).await;
    let mut held = Vec::new();
    for _ in 0..3 {
        held.push(ws(&a, "t_ws", "1s").await);
    }
    let url = format!(
        "ws://{}/ws?exchange=t_ws&symbol=BTC%2FUSD&interval=1s",
        a.addr
    );
    assert!(
        tokio_tungstenite::connect_async(url.clone()).await.is_err(),
        "the fourth socket is refused"
    );
    drop(held.pop());
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(
        tokio_tungstenite::connect_async(url).await.is_ok(),
        "a place was given back when a socket closed"
    );
}

#[test]
fn x_forwarded_for_counts_only_from_a_trusted_proxy_and_the_last_hop_wins() {
    use axum::http::HeaderMap;
    use std::net::IpAddr;
    let ip = |s: &str| -> IpAddr { s.parse().unwrap() };
    let mut h = HeaderMap::new();
    h.insert(
        "x-forwarded-for",
        "6.6.6.6, 203.0.113.9, 10.0.0.2".parse().unwrap(),
    );
    // Nobody is trusted: the client cannot choose its address.
    assert_eq!(
        api::client_ip(&h, ip("198.51.100.1"), &[]),
        ip("198.51.100.1")
    );
    // A request not from the proxy is not believed either.
    assert_eq!(
        api::client_ip(&h, ip("198.51.100.1"), &[ip("10.0.0.2")]),
        ip("198.51.100.1")
    );
    // From the proxy: the last address that is not a proxy (the first, 6.6.6.6, was written by the client).
    assert_eq!(
        api::client_ip(&h, ip("10.0.0.2"), &[ip("10.0.0.2")]),
        ip("203.0.113.9")
    );
}

#[tokio::test]
#[ignore = "needs DATABASE_URL"]
async fn alerts_older_than_a_week_do_not_count_against_the_limit_any_more() {
    let a = app("replay").await;
    let me = client_id(7);
    let post = |price: u32| {
        let req = a
            .http
            .post(format!("{}/api/alerts", a.base))
            .header("x-client-id", &me)
            .json(&json!({"exchange": "replay", "symbol": "BTC/USD", "direction": "below", "price": price.to_string()}));
        async move { req.send().await.unwrap().status() }
    };
    for i in 1..=5 {
        assert_eq!(post(i).await, 201);
    }
    assert_eq!(post(6).await, 429, "the sixth is refused");
    // A week and a day later the memory list forgets them, as the table does, so the visitor can add again.
    a.alerts
        .expire(candlewire_server::now_ms() + 8 * 86_400_000);
    assert_eq!(post(6).await, 201);
}
