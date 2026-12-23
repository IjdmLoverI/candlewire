#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

//! The HTTP API and the live WebSocket, against a real PostgreSQL. Run with `DATABASE_URL=... cargo test -- --ignored`.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::str::FromStr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use candlewire_core::{BuilderConfig, Candle, Interval};
use candlewire_server::alerts::{AlertService, Delivery};
use candlewire_server::api::{self, AppState, IpLimiter, SymbolInfo, MAX_WS_CLIENTS};
use candlewire_server::config::Cidr;
use candlewire_server::engine::{Batch, Engine, ExCandle, GapRow};
use candlewire_server::feed::FeedEvent;
use candlewire_server::replay::generate_trades;
use candlewire_server::serve::{serve, ServeConfig};
use candlewire_server::status::Status;
use candlewire_server::store::Store;
use futures_util::{SinkExt, StreamExt};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde_json::{json, Value};
use tokio::sync::{broadcast, Semaphore};
use tokio_util::sync::CancellationToken;

const T0: i64 = 1_700_000_040_000;

struct App {
    base: String,
    addr: SocketAddr,
    store: Store,
    live: broadcast::Sender<ExCandle>,
    alerts: Arc<AlertService>,
    http: reqwest::Client,
    status: Arc<Status>,
    cancel: CancellationToken,
    server: Option<tokio::task::JoinHandle<()>>,
}

struct Options {
    exchange: &'static str,
    ws_per_ip: usize,
    per_address: usize,
    trusted: Vec<Cidr>,
    /// A one-connection pool that waits 400 ms: holding its connection makes the database look away.
    tiny_pool: bool,
}

impl Options {
    fn new(exchange: &'static str) -> Self {
        Self {
            exchange,
            ws_per_ip: 10,
            per_address: 10_000,
            trusted: Vec::new(),
            tiny_pool: false,
        }
    }
}

async fn app(exchange: &'static str) -> App {
    app_with(Options::new(exchange)).await
}

fn database_url() -> String {
    std::env::var("DATABASE_URL").expect("set DATABASE_URL to run the database tests")
}

async fn app_with(o: Options) -> App {
    let url = database_url();
    let store = if o.tiny_pool {
        Store::connect_with(&url, 1, Duration::from_millis(400))
            .await
            .unwrap()
    } else {
        Store::connect(&url).await.unwrap()
    };
    store.migrate().await.unwrap();
    let alerts = Arc::new(
        AlertService::load(
            store.clone(),
            Delivery {
                per_address: o.per_address,
                ..Delivery::default()
            },
        )
        .await
        .unwrap(),
    );
    let cancel = CancellationToken::new();
    tokio::spawn(alerts.clone().run_worker(cancel.clone()));
    let (live, _) = broadcast::channel(4096);
    let status = Arc::new(Status::default());
    let state = AppState {
        store: Arc::new(store.clone()),
        live: live.clone(),
        symbols: Arc::new(vec![SymbolInfo {
            exchange: o.exchange.into(),
            symbol: "BTC/USD".into(),
            source: "replay",
        }]),
        alerts: alerts.clone(),
        status: status.clone(),
        ws_slots: Arc::new(Semaphore::new(MAX_WS_CLIENTS)),
        limiter: Arc::new(IpLimiter::default()),
        trusted_proxies: Arc::new(o.trusted),
        ws_per_ip: o.ws_per_ip,
        alerts_per_min: 1000,
        ws_ips: Arc::default(),
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let stop = cancel.clone();
    let server = tokio::spawn(async move {
        serve(listener, api::router(state), stop, ServeConfig::default())
            .await
            .unwrap();
    });
    App {
        base: format!("http://{addr}"),
        addr,
        store,
        live,
        alerts,
        http: reqwest::Client::new(),
        status,
        cancel,
        server: Some(server),
    }
}

impl Drop for App {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

fn client_id(n: u32) -> String {
    format!("test-client-{n:04}-{}", uuid::Uuid::new_v4())
}

async fn get_json(a: &App, path: &str) -> Value {
    a.http
        .get(format!("{}{path}", a.base))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap()
}

async fn status_of(a: &App, path: &str) -> u16 {
    a.http
        .get(format!("{}{path}", a.base))
        .send()
        .await
        .unwrap()
        .status()
        .as_u16()
}

#[tokio::test]
#[ignore = "needs DATABASE_URL"]
async fn config_symbols_health_and_metrics() {
    let a = app("t_api_basic").await;
    let cfg = get_json(&a, "/api/config").await;
    assert_eq!(cfg["replay"], true);
    assert_eq!(cfg["alerts"]["webhook"], false);
    let symbols = get_json(&a, "/api/symbols").await;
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
    let csp = page.headers()["content-security-policy"]
        .to_str()
        .unwrap()
        .to_owned();
    assert!(csp.contains("default-src 'self'"));
    assert!(
        !csp.contains("ws:") && !csp.contains("wss:"),
        "the page may connect only to its own host: {csp}"
    );
    assert!(csp.contains("form-action 'self'"));
    assert!(page.text().await.unwrap().contains("Candlewire"));
}

async fn fill_candles(a: &App, ex: &str) {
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
}

#[tokio::test]
#[ignore = "needs DATABASE_URL"]
async fn candle_history_pages_checks_its_input_and_answers_errors_in_json() {
    let ex = "t_api_candles";
    let a = app(ex).await;
    fill_candles(&a, ex).await;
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
    // Exactly as many rows as asked for, and nothing older: this is the last page too.
    let exact: Value = get(&format!(
        "interval=1s&limit=20&before={}",
        second["next_before"]
    ))
    .await
    .json()
    .await
    .unwrap();
    assert_eq!(exact["candles"].as_array().unwrap().len(), 20);
    assert!(exact["next_before"].is_null());

    for bad in [
        "interval=2s",
        "interval=1s&limit=0",
        "interval=1s&limit=5000",
    ] {
        assert_eq!(get(bad).await.status(), 400, "{bad}");
    }
    assert_eq!(
        status_of(
            &a,
            "/api/candles?exchange=nope&symbol=BTC%2FUSD&interval=1s"
        )
        .await,
        400
    );

    // Every error is JSON with an "error" text, also the ones the framework finds first.
    let missing = a
        .http
        .get(format!("{}/api/candles?exchange={ex}", a.base))
        .send()
        .await
        .unwrap();
    assert_eq!(missing.status(), 400);
    assert!(missing.headers()["content-type"]
        .to_str()
        .unwrap()
        .starts_with("application/json"));
    assert!(missing.json::<Value>().await.unwrap()["error"].is_string());
    let cid = client_id(1);
    let huge = a
        .http
        .post(format!("{}/api/alerts", a.base))
        .header("x-client-id", &cid)
        .json(&json!({"exchange": ex, "symbol": "BTC/USD", "direction": "above", "price": "123456789012345678901234567890"}))
        .send()
        .await
        .unwrap();
    assert!(huge.status().is_client_error());
    assert!(huge.headers()["content-type"]
        .to_str()
        .unwrap()
        .starts_with("application/json"));
    assert!(huge.json::<Value>().await.unwrap()["error"].is_string());
}

#[tokio::test]
#[ignore = "needs DATABASE_URL"]
async fn a_page_of_candles_carries_only_the_gaps_of_its_own_time() {
    let ex = "t_api_gaps";
    let a = app(ex).await;
    fill_candles(&a, ex).await;
    let gap = |from: i64, to: i64| GapRow {
        exchange: ex.into(),
        symbol: "BTC/USD".into(),
        from_ms: from,
        to_ms: to,
        reason: "disconnected".into(),
    };
    a.store
        .write_batch(&Batch {
            gaps: vec![gap(T0 + 10_000, T0 + 12_000), gap(T0 + 80_000, T0 + 82_000)],
            ..Batch::default()
        })
        .await
        .unwrap();
    // The newest 30 seconds (T0+70..T0+99) hold the late gap; the page before it holds the early one.
    let newest = get_json(
        &a,
        &format!("/api/candles?exchange={ex}&symbol=BTC%2FUSD&interval=1s&limit=30"),
    )
    .await;
    let gaps: Vec<i64> = newest["gaps"]
        .as_array()
        .unwrap()
        .iter()
        .map(|g| g["from_ms"].as_i64().unwrap())
        .collect();
    assert_eq!(gaps, vec![T0 + 80_000]);
    let before = newest["next_before"].as_i64().unwrap();
    let older = get_json(
        &a,
        &format!(
            "/api/candles?exchange={ex}&symbol=BTC%2FUSD&interval=1s&limit=30&before={before}"
        ),
    )
    .await;
    assert!(
        older["gaps"]
            .as_array()
            .unwrap()
            .iter()
            .all(|g| g["from_ms"].as_i64().unwrap() < before),
        "no gap of a newer page"
    );
    let oldest = get_json(
        &a,
        &format!(
            "/api/candles?exchange={ex}&symbol=BTC%2FUSD&interval=1s&limit=30&before={}",
            T0 + 40_000
        ),
    )
    .await;
    let early: Vec<i64> = oldest["gaps"]
        .as_array()
        .unwrap()
        .iter()
        .map(|g| g["from_ms"].as_i64().unwrap())
        .collect();
    assert_eq!(
        early,
        vec![T0 + 10_000],
        "the old page has its own gap and not the newer one"
    );
}

async fn post_alert(a: &App, client: &str, body: Value) -> reqwest::Response {
    a.http
        .post(format!("{}/api/alerts", a.base))
        .header("x-client-id", client)
        .json(&body)
        .send()
        .await
        .unwrap()
}

fn above(ex: &str, price: &str) -> Value {
    json!({"exchange": ex, "symbol": "BTC/USD", "direction": "above", "price": price})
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

/// Waits (at most 10 s) until the client has `n` outbox lines.
async fn wait_outbox(a: &App, client: &str, n: usize) -> Vec<Value> {
    let until = Instant::now() + Duration::from_secs(10);
    loop {
        let lines = outbox(a, client).await;
        if lines.len() >= n || Instant::now() > until {
            return lines;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[tokio::test]
#[ignore = "needs DATABASE_URL"]
async fn alerts_belong_to_one_browser_fire_once_and_land_in_the_outbox() {
    let ex = "replay"; // the replay label is added for this exchange name
    let a = app("replay").await;
    let me = client_id(1);
    let other = client_id(2);
    let ok = post_alert(&a, &me, above(ex, "100.5")).await;
    assert_eq!(ok.status(), 201);
    let alert: Value = ok.json().await.unwrap();
    assert!(
        alert.get("client").is_none() && alert.get("owner").is_none(),
        "the browser id and the address key stay on the server"
    );
    let id = alert["id"].as_str().unwrap().to_owned();

    assert_eq!(post_alert(&a, &me, above(ex, "0")).await.status(), 400);
    assert_eq!(
        post_alert(
            &a,
            &me,
            json!({"exchange": "nope", "symbol": "BTC/USD", "direction": "above", "price": "1"})
        )
        .await
        .status(),
        400
    );
    assert_eq!(
        post_alert(
            &a,
            &me,
            json!({"exchange": ex, "symbol": "BTC/USD", "direction": "sideways", "price": "1"})
        )
        .await
        .status(),
        422
    );
    let webhook = post_alert(&a, &me, json!({"exchange": ex, "symbol": "BTC/USD", "direction": "above", "price": "1", "target": {"kind": "webhook", "url": "http://127.0.0.1/x"}})).await;
    assert_eq!(webhook.status(), 400, "webhooks are off on this server");
    let no_id = a
        .http
        .post(format!("{}/api/alerts", a.base))
        .json(&above(ex, "1"))
        .send()
        .await
        .unwrap();
    assert_eq!(no_id.status(), 400);

    let mine = get_alerts(&a, &me).await;
    assert_eq!(mine.len(), 1);
    assert!(get_alerts(&a, &other).await.is_empty());
    let steal = a
        .http
        .delete(format!("{}/api/alerts/{id}", a.base))
        .header("x-client-id", &other)
        .send()
        .await
        .unwrap();
    assert_eq!(steal.status(), 404);

    for i in 0..4 {
        let r = post_alert(&a, &me, json!({"exchange": ex, "symbol": "BTC/USD", "direction": "below", "price": format!("{}", 1 + i)})).await;
        assert_eq!(r.status(), 201);
    }
    assert_eq!(
        post_alert(
            &a,
            &me,
            json!({"exchange": ex, "symbol": "BTC/USD", "direction": "below", "price": "9"})
        )
        .await
        .status(),
        429
    );

    // A price of 100.4 does not cross "above 100.5". A spike (the high) does; the close need not.
    let next_second = candlewire_server::now_ms() + 2_000;
    a.alerts.on_candle(
        ex,
        "BTC/USD",
        next_second,
        dec!(100.4),
        dec!(100.0),
        dec!(100.4),
    );
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(outbox(&a, &me).await.is_empty());
    a.alerts.on_candle(
        ex,
        "BTC/USD",
        next_second,
        dec!(100.6),
        dec!(100.0),
        dec!(100.4),
    );
    a.alerts.on_candle(
        ex,
        "BTC/USD",
        next_second + 1_000,
        dec!(100.7),
        dec!(100.7),
        dec!(100.7),
    );
    let lines = wait_outbox(&a, &me, 1).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    let lines_later = outbox(&a, &me).await;
    assert_eq!(lines.len(), 1);
    assert_eq!(lines_later.len(), 1, "an alert fires once");
    let text = lines[0]["text"].as_str().unwrap();
    assert!(
        text.contains("above 100.5") && text.contains("replay data"),
        "{text}"
    );
    let data = &lines[0]["data"];
    assert_eq!(
        (
            data["symbol"].as_str(),
            data["direction"].as_str(),
            data["replay"].as_bool()
        ),
        (Some("BTC/USD"), Some("above"), Some(true)),
        "the page writes the line from these fields"
    );
    assert!(outbox(&a, &other).await.is_empty());

    // A candle from before the alert was made cannot fire a new alert.
    let fresh = post_alert(&a, &other, above(ex, "50")).await;
    assert_eq!(fresh.status(), 201);
    a.alerts.on_candle(
        ex,
        "BTC/USD",
        candlewire_server::now_ms() - 5_000,
        dec!(100),
        dec!(100),
        dec!(100),
    );
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        outbox(&a, &other).await.is_empty(),
        "the old candle did not fire the new alert"
    );

    let list = get_alerts(&a, &me).await;
    assert!(list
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

async fn get_alerts(a: &App, client: &str) -> Vec<Value> {
    a.http
        .get(format!("{}/api/alerts", a.base))
        .header("x-client-id", client)
        .send()
        .await
        .unwrap()
        .json::<Vec<Value>>()
        .await
        .unwrap()
}

#[tokio::test]
#[ignore = "needs DATABASE_URL"]
async fn the_list_shows_waiting_alerts_first_whatever_the_number_of_fired_ones() {
    let a = app("t_list").await;
    let me = client_id(3);
    let waiting: Value = post_alert(&a, &me, above("t_list", "99999"))
        .await
        .json()
        .await
        .unwrap();
    for i in 0..55 {
        sqlx::query("INSERT INTO alerts (id, client, owner, exchange, symbol, direction, price, target, created_ms, fired_ms) VALUES ($1,$2,'x','replay','BTC/USD','above',1,'{\"kind\":\"outbox\"}'::jsonb,$3,$3)")
            .bind(format!("fired-{i}-{me}"))
            .bind(&me)
            .bind(candlewire_server::now_ms() + 10_000 + i)
            .execute(a.store.pool())
            .await
            .unwrap();
    }
    let list = get_alerts(&a, &me).await;
    assert_eq!(list.len(), 50);
    assert_eq!(
        list[0]["id"], waiting["id"],
        "the waiting alert is first, so it can still be removed"
    );
}

#[tokio::test]
#[ignore = "needs DATABASE_URL"]
async fn a_delete_that_fails_leaves_the_alert_working_and_says_so() {
    let ex = "t_delete";
    let a = app_with(Options {
        tiny_pool: true,
        ..Options::new("t_delete")
    })
    .await;
    let me = client_id(4);
    assert_eq!(post_alert(&a, &me, above(ex, "100.5")).await.status(), 201);
    let id = get_alerts(&a, &me).await[0]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    // The database "goes away": the only connection of the pool is held.
    let held = a.store.pool().acquire().await.unwrap();
    let del = a
        .http
        .delete(format!("{}/api/alerts/{id}", a.base))
        .header("x-client-id", &me)
        .send()
        .await
        .unwrap();
    assert_eq!(del.status(), 500, "the page can tell the visitor it failed");
    drop(held);
    // The alert was not taken out of memory, so it still fires.
    a.alerts.on_candle(
        ex,
        "BTC/USD",
        candlewire_server::now_ms() + 2_000,
        dec!(101),
        dec!(101),
        dec!(101),
    );
    assert_eq!(wait_outbox(&a, &me, 1).await.len(), 1);
}

#[tokio::test]
#[ignore = "needs DATABASE_URL"]
async fn a_spike_during_a_database_outage_is_not_lost_and_does_not_stop_the_price_loop() {
    let ex = "t_spike";
    let a = app_with(Options {
        tiny_pool: true,
        ..Options::new("t_spike")
    })
    .await;
    let me = client_id(5);
    assert_eq!(post_alert(&a, &me, above(ex, "100.5")).await.status(), 201);
    let held = a.store.pool().acquire().await.unwrap();
    let started = Instant::now();
    a.alerts.on_candle(
        ex,
        "BTC/USD",
        candlewire_server::now_ms() + 2_000,
        dec!(101),
        dec!(101),
        dec!(101),
    ); // the spike
    for i in 0..1000 {
        a.alerts.on_candle(
            ex,
            "BTC/USD",
            candlewire_server::now_ms() + 3_000 + i,
            dec!(99),
            dec!(99),
            dec!(99),
        ); // back below
    }
    assert!(
        started.elapsed() < Duration::from_millis(500),
        "the price loop did not wait for the database"
    );
    assert_eq!(a.alerts.queued(), 1, "the crossed alert waits in the queue");
    tokio::time::sleep(Duration::from_millis(1200)).await; // the worker tries and fails
    drop(held);
    assert_eq!(
        wait_outbox(&a, &me, 1).await.len(),
        1,
        "written as soon as the database is back"
    );
    assert_eq!(a.alerts.queued(), 0);
}

#[tokio::test]
#[ignore = "needs DATABASE_URL"]
async fn one_address_cannot_use_up_the_room_of_the_others() {
    // Proxies are trusted from 127.0.0.1, so the test can say which address it is.
    let a = app_with(Options {
        per_address: 3,
        trusted: vec![Cidr::from_str("127.0.0.1").unwrap()],
        ..Options::new("t_room")
    })
    .await;
    let post_from = |ip: &'static str, client: String| {
        let req = a
            .http
            .post(format!("{}/api/alerts", a.base))
            .header("x-client-id", client)
            .header("x-forwarded-for", ip)
            .json(&above("t_room", "99999"));
        async move { req.send().await.unwrap().status().as_u16() }
    };
    // One address makes new browser ids, as a script would. It is stopped at its own limit.
    for _ in 0..3 {
        assert_eq!(post_from("198.51.100.7", client_id(10)).await, 201);
    }
    assert_eq!(post_from("198.51.100.7", client_id(10)).await, 429);
    // Another address still has room.
    assert_eq!(post_from("198.51.100.8", client_id(11)).await, 201);
    // Inside one IPv6 /64 the budget is shared: rotating the low bits gains nothing.
    for last in ["1", "2", "3"] {
        let ip: &'static str = Box::leak(format!("2001:db8:0:5::{last}").into_boxed_str());
        assert_eq!(post_from(ip, client_id(12)).await, 201);
    }
    assert_eq!(post_from("2001:db8:0:5::ffff", client_id(12)).await, 429);
    assert_eq!(
        post_from("2001:db8:0:6::1", client_id(12)).await,
        201,
        "another /64"
    );
}

#[test]
fn x_forwarded_for_counts_only_from_a_trusted_proxy_and_the_last_hop_wins() {
    use axum::http::HeaderMap;
    use std::net::IpAddr;
    let ip = |s: &str| -> IpAddr { s.parse().unwrap() };
    let proxy = [Cidr::from_str("10.0.0.2").unwrap()];
    let mut one_line = HeaderMap::new();
    one_line.insert(
        "x-forwarded-for",
        "6.6.6.6, 203.0.113.9, 10.0.0.2".parse().unwrap(),
    );
    assert_eq!(
        api::client_ip(&one_line, ip("198.51.100.1"), &[]),
        ip("198.51.100.1"),
        "nobody trusted"
    );
    assert_eq!(
        api::client_ip(&one_line, ip("198.51.100.1"), &proxy),
        ip("198.51.100.1"),
        "not from the proxy"
    );
    assert_eq!(
        api::client_ip(&one_line, ip("10.0.0.2"), &proxy),
        ip("203.0.113.9"),
        "the first address was written by the client"
    );

    // A proxy that adds its own header line: all lines count, in order.
    let mut two_lines = HeaderMap::new();
    two_lines.append("x-forwarded-for", "6.6.6.6".parse().unwrap());
    two_lines.append("x-forwarded-for", "203.0.113.9".parse().unwrap());
    assert_eq!(
        api::client_ip(&two_lines, ip("10.0.0.2"), &proxy),
        ip("203.0.113.9")
    );

    // An address with a port is read, not skipped.
    let mut port = HeaderMap::new();
    port.insert(
        "x-forwarded-for",
        "6.6.6.6, 203.0.113.9:4711".parse().unwrap(),
    );
    assert_eq!(
        api::client_ip(&port, ip("10.0.0.2"), &proxy),
        ip("203.0.113.9")
    );
    let mut v6port = HeaderMap::new();
    v6port.insert(
        "x-forwarded-for",
        "6.6.6.6, [2001:db8::9]:4711".parse().unwrap(),
    );
    assert_eq!(
        api::client_ip(&v6port, ip("10.0.0.2"), &proxy),
        ip("2001:db8::9")
    );

    // A last hop that cannot be read is not skipped: the peer is used, never the client's own entry.
    let mut junk = HeaderMap::new();
    junk.insert(
        "x-forwarded-for",
        "6.6.6.6, not-an-address".parse().unwrap(),
    );
    assert_eq!(
        api::client_ip(&junk, ip("10.0.0.2"), &proxy),
        ip("10.0.0.2")
    );

    // A peer that is the proxy in IPv4-mapped form (a server listening on [::]) is still the proxy.
    assert_eq!(
        api::client_ip(&one_line, ip("::ffff:10.0.0.2"), &proxy),
        ip("203.0.113.9")
    );

    // A range works as well as an address.
    let range = [Cidr::from_str("172.18.0.0/16").unwrap()];
    let mut h = HeaderMap::new();
    h.insert(
        "x-forwarded-for",
        "6.6.6.6, 203.0.113.9, 172.18.0.5".parse().unwrap(),
    );
    assert_eq!(
        api::client_ip(&h, ip("172.18.0.2"), &range),
        ip("203.0.113.9")
    );
}

#[test]
fn the_limit_key_is_the_ipv4_address_or_the_ipv6_64() {
    use std::net::IpAddr;
    let ip = |s: &str| -> IpAddr { s.parse().unwrap() };
    assert_eq!(api::limit_key(ip("203.0.113.9")), ip("203.0.113.9"));
    assert_eq!(
        api::limit_key(ip("2001:db8:0:5::1")),
        api::limit_key(ip("2001:db8:0:5:aaaa:bbbb:cccc:dddd"))
    );
    assert_ne!(
        api::limit_key(ip("2001:db8:0:5::1")),
        api::limit_key(ip("2001:db8:0:6::1"))
    );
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

type Sock =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

async fn ws(a: &App, exchange: &str, interval: &str) -> Sock {
    tokio_tungstenite::connect_async(format!(
        "ws://{}/ws?exchange={exchange}&symbol=BTC%2FUSD&interval={interval}",
        a.addr
    ))
    .await
    .unwrap()
    .0
}

async fn next_json(sock: &mut Sock) -> Value {
    let msg = tokio::time::timeout(Duration::from_secs(5), sock.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    serde_json::from_str(msg.to_text().unwrap()).unwrap()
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
    let v = loop {
        let v = next_json(&mut sock).await;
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
    assert!(a.live.len() <= 4096);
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
    assert_eq!(status_of(&a, "/healthz").await, 200);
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
    a.status
        .used("kraken", "BTC/USD", 1, candlewire_server::now_ms());
    assert_eq!(status_of(&a, "/healthz").await, 200);
    a.status.beat(candlewire_server::now_ms() - 60_000);
    assert_eq!(status_of(&a, "/healthz").await, 503);
}

#[tokio::test]
#[ignore = "needs DATABASE_URL"]
async fn the_feed_status_belongs_to_the_symbol_of_the_socket() {
    let a = app("t_ws").await;
    let now = candlewire_server::now_ms();
    a.status.connected("t_ws", now - 5_000);
    a.status.subscribed("t_ws", "BTC/USD");
    a.status.used("t_ws", "BTC/USD", now - 3_000, now);
    a.status.error(
        "t_ws",
        Some("FOO/USD"),
        "Currency pair not supported FOO/USD",
    );
    // BTC/USD is fine: its own last trade, no error, even though FOO/USD was refused on the same exchange.
    let mut sock = ws(&a, "t_ws", "1s").await;
    let v = next_json(&mut sock).await;
    assert_eq!(v["type"], "status");
    assert_eq!(v["connected"], true);
    assert_eq!(v["subscribed"], true);
    assert!(
        v["error"].is_null(),
        "the error of another symbol is not shown here"
    );
    assert!((v["last_trade_ms"].as_i64().unwrap() - (now - 3_000)).abs() < 5);
    assert!(v["last_change_ms"].is_i64());
    // An exchange that has not said anything yet has no "since" time: the page must not invent 1970.
    let b = app("t_ws").await;
    let mut sock = ws(&b, "t_ws", "1s").await;
    let v = next_json(&mut sock).await;
    assert_eq!(v["connected"], false);
    assert!(v["last_change_ms"].is_null());
    assert!(v["last_trade_ms"].is_null());
}

#[tokio::test]
#[ignore = "needs DATABASE_URL"]
async fn a_big_message_from_a_browser_closes_its_socket_and_costs_nothing() {
    let a = app("t_ws").await;
    let mut sock = ws(&a, "t_ws", "1s").await;
    let big = "x".repeat(100_000);
    let _ = sock
        .send(tokio_tungstenite::tungstenite::Message::text(big))
        .await;
    assert!(is_closed(&mut sock).await, "the socket was not closed");
    let mut small = ws(&a, "t_ws", "1s").await;
    let _ = small
        .send(tokio_tungstenite::tungstenite::Message::text("hi"))
        .await;
    assert!(is_closed(&mut small).await);
    assert_eq!(status_of(&a, "/healthz").await, 200);
}

async fn is_closed(sock: &mut Sock) -> bool {
    for _ in 0..20 {
        match tokio::time::timeout(Duration::from_secs(3), sock.next()).await {
            Ok(None | Some(Err(_))) => return true,
            Ok(Some(Ok(m))) if m.is_close() => return true,
            Ok(Some(Ok(_))) => {}
            Err(_) => return false,
        }
    }
    false
}

#[tokio::test]
#[ignore = "needs DATABASE_URL"]
async fn one_address_cannot_hold_more_sockets_than_its_limit() {
    let a = app_with(Options {
        ws_per_ip: 3,
        ..Options::new("t_ws")
    })
    .await;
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

#[tokio::test]
#[ignore = "needs DATABASE_URL"]
async fn alerts_older_than_a_week_do_not_count_against_the_limit_any_more() {
    let a = app("t_week").await;
    let me = client_id(7);
    for i in 1..=5 {
        assert_eq!(post_alert(&a, &me, json!({"exchange": "t_week", "symbol": "BTC/USD", "direction": "below", "price": i.to_string()})).await.status(), 201);
    }
    assert_eq!(
        post_alert(
            &a,
            &me,
            json!({"exchange": "t_week", "symbol": "BTC/USD", "direction": "below", "price": "6"})
        )
        .await
        .status(),
        429
    );
    a.alerts
        .expire(candlewire_server::now_ms() + 8 * 86_400_000);
    assert_eq!(
        post_alert(
            &a,
            &me,
            json!({"exchange": "t_week", "symbol": "BTC/USD", "direction": "below", "price": "6"})
        )
        .await
        .status(),
        201
    );
}

#[tokio::test]
#[ignore = "needs DATABASE_URL"]
async fn a_half_sent_request_does_not_hold_the_server_up_when_it_stops() {
    use tokio::io::AsyncWriteExt;
    let mut a = app("t_api_stop").await;
    let mut slow = tokio::net::TcpStream::connect(a.addr).await.unwrap();
    // The head of a POST with a body that never comes.
    slow.write_all(b"POST /api/alerts HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\nContent-Length: 100\r\nx-client-id: abcdefgh12345\r\n\r\n").await.unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    let started = Instant::now();
    a.cancel.cancel(); // the stop signal
                       // The server returns within the grace time (5 s), not when the client decides.
    let server = a.server.take().unwrap();
    let done = tokio::time::timeout(Duration::from_secs(9), server).await;
    assert!(
        done.is_ok(),
        "the server was still running {:?} after the stop",
        started.elapsed()
    );
    drop(slow);
}

#[tokio::test]
#[ignore = "needs DATABASE_URL"]
async fn a_client_that_never_finishes_its_request_is_cut_off() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let a = app("t_api_slow").await;
    let mut slow = tokio::net::TcpStream::connect(a.addr).await.unwrap();
    slow.write_all(b"GET /healthz HTTP/1.1\r\nHost: x\r\n")
        .await
        .unwrap(); // the head is never finished
    let started = Instant::now();
    let mut buf = [0u8; 256];
    let read = tokio::time::timeout(Duration::from_secs(15), slow.read(&mut buf)).await;
    assert!(
        read.is_ok(),
        "the connection was still open after {:?}",
        started.elapsed()
    );
    assert!(
        started.elapsed() < Duration::from_secs(14),
        "cut off after {:?}",
        started.elapsed()
    );
}

#[tokio::test]
#[ignore = "needs DATABASE_URL"]
async fn an_alert_becomes_active_even_if_the_browser_goes_away_while_it_is_saved() {
    let ex = "t_gone";
    let a = app(ex).await;
    let me = client_id(31);
    // The table is locked, so the request hangs in the middle of saving.
    let mut lock = a.store.pool().begin().await.unwrap();
    sqlx::query("LOCK TABLE alerts IN EXCLUSIVE MODE")
        .execute(&mut *lock)
        .await
        .unwrap();
    let gone = tokio::time::timeout(
        Duration::from_millis(300),
        post_alert(&a, &me, above(ex, "100")),
    )
    .await;
    assert!(gone.is_err(), "the browser gave up");
    lock.rollback().await.unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await;
    let later = candlewire_server::now_ms() + 2_000;
    a.alerts
        .on_candle(ex, "BTC/USD", later, dec!(101), dec!(101), dec!(101));
    assert_eq!(wait_outbox(&a, &me, 1).await.len(), 1);
}

#[tokio::test]
#[ignore = "needs DATABASE_URL"]
async fn a_file_that_the_browser_has_is_not_sent_again() {
    let a = app("t_etag").await;
    for path in ["/", "/app.js", "/vendor/lightweight-charts.js"] {
        let url = format!("{}{path}", a.base);
        let first = a.http.get(&url).send().await.unwrap();
        assert_eq!(first.status(), 200);
        let etag = first.headers()["etag"].to_str().unwrap().to_owned();
        assert!(!first.bytes().await.unwrap().is_empty());
        for (tag, status) in [
            (etag.clone(), 304),
            (format!("\"other\", W/{etag}"), 304),
            ("\"other\"".to_owned(), 200),
        ] {
            let again = a.http.get(&url).header("if-none-match", tag);
            assert_eq!(again.send().await.unwrap().status(), status);
        }
    }
}
