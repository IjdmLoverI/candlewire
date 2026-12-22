//! The HTTP API, the live WebSocket and the static page.

use std::collections::{HashMap, VecDeque};
use std::net::{IpAddr, SocketAddr};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::extract::rejection::{JsonRejection, QueryRejection};
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{ConnectInfo, DefaultBodyLimit, Path, Query, State};
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get};
use axum::{middleware, Json, Router};
use candlewire_core::Interval;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use tokio::sync::{broadcast, OwnedSemaphorePermit, Semaphore};
use tokio::time::timeout;

use crate::alerts::{Alert, AlertError, AlertService, Direction, OutboxEntry, Target};
use crate::config::Cidr;
use crate::engine::{ExCandle, GapRow};
use crate::metrics;
use crate::now_ms;
use crate::replay;
use crate::status::Status;
use crate::store::Store;

#[derive(Debug, Clone, Serialize)]
pub struct SymbolInfo {
    pub exchange: String,
    pub symbol: String,
    /// `live` for a real exchange, `replay` for generated or recorded trades.
    pub source: &'static str,
}

/// Per-address limit for the endpoints that write.
#[derive(Default)]
pub struct IpLimiter {
    hits: Mutex<HashMap<String, VecDeque<Instant>>>,
}

impl IpLimiter {
    pub fn allow(&self, key: &str, limit: usize, window: Duration) -> bool {
        let mut hits = self
            .hits
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let now = Instant::now();
        let q = hits.entry(key.to_owned()).or_default();
        while q.front().is_some_and(|t| now.duration_since(*t) > window) {
            q.pop_front();
        }
        if q.len() >= limit {
            return false;
        }
        q.push_back(now);
        if hits.len() > 10_000 {
            hits.retain(|_, q| q.back().is_some_and(|t| now.duration_since(*t) <= window));
        }
        true
    }
}

#[derive(Clone)]
pub struct AppState {
    pub store: Arc<Store>,
    pub live: broadcast::Sender<ExCandle>,
    pub symbols: Arc<Vec<SymbolInfo>>,
    pub alerts: Arc<AlertService>,
    pub status: Arc<Status>,
    pub ws_slots: Arc<Semaphore>,
    pub limiter: Arc<IpLimiter>,
    /// Proxies whose `X-Forwarded-For` is believed. Empty means nobody: the peer address is used.
    pub trusted_proxies: Arc<Vec<Cidr>>,
    /// How many live sockets one address may hold.
    pub ws_per_ip: usize,
    /// New alerts one address may create in a minute.
    pub alerts_per_min: usize,
    pub ws_ips: Arc<Mutex<HashMap<IpAddr, usize>>>,
}

/// The address of the caller. `X-Forwarded-For` counts only when the direct peer is a trusted proxy
/// (an address or a range). Then all header lines are read in order and the last address that is not
/// itself a trusted proxy is used: earlier ones are written by the client. A hop that cannot be read
/// (not an address, or a line that is not text) is not skipped: the peer is used instead.
pub fn client_ip(headers: &HeaderMap, peer: IpAddr, trusted: &[Cidr]) -> IpAddr {
    let peer = peer.to_canonical();
    let is_proxy = |ip: IpAddr| trusted.iter().any(|c| c.contains(ip));
    if !is_proxy(peer) {
        return peer;
    }
    let mut hops: Vec<&str> = Vec::new();
    for line in headers.get_all("x-forwarded-for") {
        match line.to_str() {
            Ok(text) => hops.extend(text.split(',')),
            Err(_) => return peer,
        }
    }
    for hop in hops.iter().rev() {
        let hop = hop.trim();
        // An address, or an address with a port ("203.0.113.9:51820", "[2001:db8::1]:443").
        let ip = hop
            .parse::<IpAddr>()
            .ok()
            .or_else(|| hop.parse::<SocketAddr>().ok().map(|a| a.ip()));
        match ip.map(|i| i.to_canonical()) {
            Some(ip) if !is_proxy(ip) => return ip,
            Some(_) => {}
            None => return peer,
        }
    }
    peer
}

/// What the per-address limits count: the address itself for IPv4, the /64 for IPv6 (one customer
/// holds at least that much, so cheap rotation inside it must not give a fresh budget).
pub fn limit_key(ip: IpAddr) -> IpAddr {
    match ip.to_canonical() {
        IpAddr::V4(v4) => IpAddr::V4(v4),
        IpAddr::V6(v6) => IpAddr::V6((u128::from(v6) & (u128::MAX << 64)).into()),
    }
}

/// Counts a socket for its address and gives the place back when dropped.
struct WsIpGuard {
    ips: Arc<Mutex<HashMap<IpAddr, usize>>>,
    ip: IpAddr,
}

impl Drop for WsIpGuard {
    fn drop(&mut self) {
        let mut map = self
            .ips
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(n) = map.get_mut(&self.ip) {
            *n = n.saturating_sub(1);
            if *n == 0 {
                map.remove(&self.ip);
            }
        }
    }
}

pub const MAX_WS_CLIENTS: usize = 200;
const WS_SEND_TIMEOUT: Duration = Duration::from_secs(5);

struct ApiError(StatusCode, String);

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (self.0, Json(serde_json::json!({ "error": self.1 }))).into_response()
    }
}

fn bad(msg: impl Into<String>) -> ApiError {
    ApiError(StatusCode::BAD_REQUEST, msg.into())
}

fn server_error<E: std::fmt::Display>(e: E) -> ApiError {
    tracing::error!(error = %e, "request failed");
    ApiError(
        StatusCode::INTERNAL_SERVER_ERROR,
        "something went wrong".into(),
    )
}

impl From<AlertError> for ApiError {
    fn from(e: AlertError) -> Self {
        match e {
            AlertError::Storage => server_error(e),
            AlertError::TooManyForClient(_)
            | AlertError::TooManyForAddress(_)
            | AlertError::Full => ApiError(StatusCode::TOO_MANY_REQUESTS, e.to_string()),
            other => bad(other.to_string()),
        }
    }
}

pub fn router(state: AppState) -> Router {
    Router::new()
        .route(
            "/",
            get(|| async {
                asset(
                    "text/html; charset=utf-8",
                    include_str!("../web/index.html").as_bytes(),
                )
            }),
        )
        .route(
            "/app.js",
            get(|| async {
                asset(
                    "text/javascript; charset=utf-8",
                    include_str!("../web/app.js").as_bytes(),
                )
            }),
        )
        .route(
            "/style.css",
            get(|| async {
                asset(
                    "text/css; charset=utf-8",
                    include_str!("../web/style.css").as_bytes(),
                )
            }),
        )
        .route(
            "/vendor/lightweight-charts.js",
            get(|| async {
                asset(
                    "text/javascript; charset=utf-8",
                    include_bytes!("../web/vendor/lightweight-charts.js"),
                )
            }),
        )
        .route(
            "/vendor/LICENSE-lightweight-charts.txt",
            get(|| async {
                asset(
                    "text/plain; charset=utf-8",
                    include_str!("../web/vendor/LICENSE-lightweight-charts.txt").as_bytes(),
                )
            }),
        )
        .route(
            "/vendor/NOTICE-lightweight-charts.txt",
            get(|| async {
                asset(
                    "text/plain; charset=utf-8",
                    include_str!("../web/vendor/NOTICE-lightweight-charts.txt").as_bytes(),
                )
            }),
        )
        .route("/favicon.ico", get(|| async { StatusCode::NO_CONTENT }))
        .route("/healthz", get(healthz))
        .route(
            "/metrics",
            get(|| async {
                (
                    [(header::CONTENT_TYPE, "text/plain; version=0.0.4")],
                    metrics::render(),
                )
            }),
        )
        .route("/api/config", get(config))
        .route("/api/symbols", get(symbols))
        .route("/api/candles", get(candles))
        .route("/api/alerts", get(list_alerts).post(create_alert))
        .route("/api/alerts/{id}", delete(delete_alert))
        .route("/api/outbox", get(outbox))
        .route("/ws", get(ws_upgrade))
        .layer(DefaultBodyLimit::max(8 * 1024))
        .layer(middleware::from_fn(request_timeout))
        .layer(middleware::map_response(security_headers))
        .with_state(state)
}

/// Every request except the live socket gets 15 s in all. A client that sends half a request and stops
/// would otherwise hold its connection, and a stop of the service, for ever.
async fn request_timeout(request: axum::extract::Request, next: middleware::Next) -> Response {
    if request.uri().path() == "/ws" {
        return next.run(request).await;
    }
    match timeout(Duration::from_secs(15), next.run(request)).await {
        Ok(response) => response,
        Err(_) => ApiError(
            StatusCode::REQUEST_TIMEOUT,
            "the request took too long".into(),
        )
        .into_response(),
    }
}

fn asset(content_type: &'static str, body: &[u8]) -> Response {
    (
        [
            (header::CONTENT_TYPE, content_type),
            (header::CACHE_CONTROL, "no-cache"),
        ],
        body.to_vec(),
    )
        .into_response()
}

async fn security_headers(mut response: Response) -> Response {
    let h = response.headers_mut();
    h.insert(header::CONTENT_SECURITY_POLICY, HeaderValue::from_static("default-src 'self'; style-src 'self' 'sha256-3pRED1tOXas1FXFoPb9TGCjmYe9XQsmO9OV23khV2nY='; script-src 'self'; connect-src 'self'; form-action 'self'; img-src 'self' data:; base-uri 'none'; frame-ancestors 'none'"));
    h.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    h.insert(
        header::REFERRER_POLICY,
        HeaderValue::from_static("no-referrer"),
    );
    response
}

async fn healthz(State(st): State<AppState>) -> Response {
    let database = sqlx::query("SELECT 1")
        .execute(st.store.pool())
        .await
        .is_ok();
    let sources = st.status.snapshot();
    let mut problems: Vec<String> = Vec::new();
    if !database {
        problems.push("the database does not answer".into());
    }
    // A feed that delivers trades but none is used (every one refused) is not healthy, whatever its socket says.
    for (name, info) in &sources {
        if info.refused_since_used >= 20 {
            problems.push(format!(
                "{name}: {} trades in a row were refused, none used (check the host clock)",
                info.refused_since_used
            ));
        }
    }
    let beat = st.status.engine_beat_ms();
    let beat_age = if beat > 0 { now_ms() - beat } else { 0 };
    if beat > 0 && beat_age > 10_000 {
        problems.push(format!(
            "the engine has not reported for {} s",
            beat_age / 1000
        ));
    }
    let ok = problems.is_empty();
    let body = serde_json::json!({ "ok": ok, "database": database, "problems": problems, "engine_beat_age_ms": beat_age, "sources": sources, "version": env!("CARGO_PKG_VERSION") });
    (
        if ok {
            StatusCode::OK
        } else {
            StatusCode::SERVICE_UNAVAILABLE
        },
        Json(body),
    )
        .into_response()
}

async fn config(State(st): State<AppState>) -> Json<serde_json::Value> {
    let replay_only = st.symbols.iter().all(|s| s.source == "replay");
    Json(serde_json::json!({
        "replay": st.symbols.iter().any(|s| s.source == "replay"),
        "replay_only": replay_only,
        "alerts": { "outbox": true, "webhook": st.alerts.webhooks_enabled(), "telegram": st.alerts.telegram_enabled() },
        "max_alerts_per_browser": crate::alerts::MAX_PER_CLIENT,
    }))
}

async fn symbols(State(st): State<AppState>) -> Json<Vec<SymbolInfo>> {
    Json(st.symbols.as_ref().clone())
}

#[derive(Deserialize)]
struct CandleQuery {
    exchange: String,
    symbol: String,
    interval: String,
    limit: Option<i64>,
    before: Option<i64>,
}

#[derive(Serialize)]
struct CandlePage {
    candles: Vec<ExCandle>,
    /// Pass as `before` to get the next older page; null when this was the last one.
    next_before: Option<i64>,
    gaps: Vec<GapRow>,
}

fn known(st: &AppState, exchange: &str, symbol: &str) -> bool {
    st.symbols
        .iter()
        .any(|s| s.exchange == exchange && s.symbol == symbol)
}

fn query_error(_: QueryRejection) -> ApiError {
    bad("a parameter is missing or not valid")
}

fn json_error(e: JsonRejection) -> ApiError {
    // The framework's own text repeats the parser's words; a short fixed text is enough.
    ApiError(e.status(), "the request body is not valid".into())
}

async fn candles(
    State(st): State<AppState>,
    q: Result<Query<CandleQuery>, QueryRejection>,
) -> Result<Json<CandlePage>, ApiError> {
    let Query(q) = q.map_err(query_error)?;
    let interval = Interval::parse(&q.interval).ok_or_else(|| bad("interval must be 1s or 1m"))?;
    if !known(&st, &q.exchange, &q.symbol) {
        return Err(bad("unknown exchange or symbol"));
    }
    let limit = q.limit.unwrap_or(300);
    if !(1..=1000).contains(&limit) {
        return Err(bad("limit must be between 1 and 1000"));
    }
    let rows = st
        .store
        .candles(&q.exchange, &q.symbol, interval, q.before, limit)
        .await
        .map_err(server_error)?;
    let next_before = if i64::try_from(rows.len()).unwrap_or(0) == limit {
        rows.last().map(|c| c.candle.open_ms)
    } else {
        None
    };
    let mut out = rows;
    out.reverse();
    // The gaps of this page only: from its first candle to where the next page starts.
    // An empty page has no first candle; then the newest gaps are the only explanation there is.
    let since = out.first().map_or(0, |c| c.candle.open_ms);
    let gaps = st
        .store
        .gaps(&q.exchange, &q.symbol, since, q.before, 100)
        .await
        .map_err(server_error)?;
    Ok(Json(CandlePage {
        candles: out,
        next_before,
        gaps,
    }))
}

fn client_id(headers: &HeaderMap) -> Result<String, ApiError> {
    let id = headers
        .get("x-client-id")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if (8..=64).contains(&id.len()) && id.chars().all(|c| c.is_ascii_alphanumeric() || c == '-') {
        Ok(id.to_owned())
    } else {
        Err(bad("missing or bad X-Client-Id header"))
    }
}

#[derive(Deserialize)]
struct NewAlert {
    exchange: String,
    symbol: String,
    direction: Direction,
    price: Decimal,
    #[serde(default = "default_target")]
    target: Target,
}

fn default_target() -> Target {
    Target::Outbox
}

async fn create_alert(
    State(st): State<AppState>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    body: Result<Json<NewAlert>, JsonRejection>,
) -> Result<(StatusCode, Json<Alert>), ApiError> {
    let client = client_id(&headers)?;
    let Json(body) = body.map_err(json_error)?;
    let ip = limit_key(client_ip(&headers, addr.ip(), &st.trusted_proxies));
    if !st
        .limiter
        .allow(&ip.to_string(), st.alerts_per_min, Duration::from_secs(60))
    {
        return Err(ApiError(
            StatusCode::TOO_MANY_REQUESTS,
            "too many requests, wait a minute".into(),
        ));
    }
    if !known(&st, &body.exchange, &body.symbol) {
        return Err(bad("unknown exchange or symbol"));
    }
    let owner = st.alerts.owner(ip);
    let alert = st
        .alerts
        .create(
            &client,
            &owner,
            &body.exchange,
            &body.symbol,
            body.direction,
            body.price,
            body.target,
        )
        .await?;
    Ok((StatusCode::CREATED, Json(alert)))
}

async fn list_alerts(
    State(st): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<Vec<Alert>>, ApiError> {
    let client = client_id(&headers)?;
    Ok(Json(st.alerts.list(&client).await.map_err(server_error)?))
}

async fn delete_alert(
    State(st): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<StatusCode, ApiError> {
    let client = client_id(&headers)?;
    if st.alerts.delete(&client, &id).await.map_err(server_error)? {
        Ok(StatusCode::NO_CONTENT)
    } else {
        Err(ApiError(StatusCode::NOT_FOUND, "no such alert".into()))
    }
}

async fn outbox(
    State(st): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<Vec<OutboxEntry>>, ApiError> {
    let client = client_id(&headers)?;
    Ok(Json(st.alerts.outbox(&client).await.map_err(server_error)?))
}

#[derive(Deserialize)]
struct WsQuery {
    exchange: String,
    symbol: String,
    interval: String,
}

async fn ws_upgrade(
    State(st): State<AppState>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    q: Result<Query<WsQuery>, QueryRejection>,
    ws: WebSocketUpgrade,
) -> Result<Response, ApiError> {
    let Query(q) = q.map_err(query_error)?;
    let interval = Interval::parse(&q.interval).ok_or_else(|| bad("interval must be 1s or 1m"))?;
    if !known(&st, &q.exchange, &q.symbol) {
        return Err(bad("unknown exchange or symbol"));
    }
    let ip = limit_key(client_ip(&headers, addr.ip(), &st.trusted_proxies));
    let ip_guard = {
        let mut map = st
            .ws_ips
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let n = map.entry(ip).or_insert(0);
        if *n >= st.ws_per_ip {
            return Err(ApiError(
                StatusCode::TOO_MANY_REQUESTS,
                "too many live connections from this address".into(),
            ));
        }
        *n += 1;
        WsIpGuard {
            ips: st.ws_ips.clone(),
            ip,
        }
    };
    let permit = st.ws_slots.clone().try_acquire_owned().map_err(|_| {
        ApiError(
            StatusCode::SERVICE_UNAVAILABLE,
            "too many live connections".into(),
        )
    })?;
    let rx = st.live.subscribe();
    let status = st.status.clone();
    // The server never needs anything from the browser, so no message may be bigger than a ping.
    Ok(ws
        .max_message_size(1024)
        .max_frame_size(1024)
        .on_upgrade(move |socket| {
            client_loop(
                socket, rx, status, q.exchange, q.symbol, interval, permit, ip_guard,
            )
        }))
}

/// The state of one symbol on one exchange feed, as the page needs it: is the feed connected, has the
/// exchange accepted this symbol, when was its last trade. Everything is about this symbol, so a quiet
/// or refused symbol does not borrow the state of a busy one.
fn status_message(status: &Status, exchange: &str, symbol: &str) -> String {
    let source = status.snapshot().remove(exchange).unwrap_or_default();
    let sym = source.symbols.get(symbol).cloned().unwrap_or_default();
    // An error that names the symbol is shown. One that names none is shown only while this symbol is
    // not subscribed (a refused subscribe message), not on symbols that work.
    let error = sym.error.clone().or_else(|| {
        if sym.subscribed {
            None
        } else {
            source.error.clone()
        }
    });
    serde_json::json!({
        "type": "status",
        "connected": source.connected,
        "subscribed": sym.subscribed,
        "last_trade_ms": sym.last_trade_ms,
        "stuck": source.refused_since_used >= 20,
        "error": error,
        "last_change_ms": (source.last_change_ms > 0).then_some(source.last_change_ms),
        "now_ms": now_ms(),
    })
    .to_string()
}

/// Sends the matching live candles to one browser, and the state of the feed every two seconds.
///
/// The channel is a fixed-size ring shared by everyone, so a slow browser costs no memory: when it falls
/// behind it loses the oldest candles and is told how many (`lagged`). A write that blocks for 5 seconds
/// closes the connection. Other browsers are never waiting for this one. Anything the browser sends
/// other than a ping or a close ends the connection.
#[allow(clippy::too_many_arguments)]
async fn client_loop(
    mut socket: WebSocket,
    mut rx: broadcast::Receiver<ExCandle>,
    status: Arc<Status>,
    exchange: String,
    symbol: String,
    interval: Interval,
    _permit: OwnedSemaphorePermit,
    _ip_guard: WsIpGuard,
) {
    let mut status_tick = tokio::time::interval(Duration::from_secs(2));
    loop {
        tokio::select! {
            received = rx.recv() => {
                let text = match received {
                    Ok(c) if c.exchange == exchange && c.candle.symbol == symbol && c.candle.interval == interval => match serde_json::to_string(&c) {
                        Ok(t) => t,
                        Err(_) => continue,
                    },
                    Ok(_) => continue,
                    Err(broadcast::error::RecvError::Lagged(n)) => {
                        metrics::get().ws_lagged.add(n);
                        serde_json::json!({ "type": "lagged", "skipped": n }).to_string()
                    }
                    Err(broadcast::error::RecvError::Closed) => break,
                };
                match timeout(WS_SEND_TIMEOUT, socket.send(Message::Text(text.into()))).await {
                    Ok(Ok(())) => {}
                    _ => {
                        metrics::get().ws_closed_slow.inc();
                        break;
                    }
                }
            }
            _ = status_tick.tick() => {
                let text = status_message(&status, &exchange, &symbol);
                if !matches!(timeout(WS_SEND_TIMEOUT, socket.send(Message::Text(text.into()))).await, Ok(Ok(()))) {
                    metrics::get().ws_closed_slow.inc();
                    break;
                }
            }
            incoming = socket.recv() => match incoming {
                Some(Ok(Message::Ping(_) | Message::Pong(_))) => {}
                _ => break,
            },
        }
    }
}

/// Feeds alert checks from the live stream: every 1-second candle that is still open (a candle sent
/// again when it closes is old news and is skipped). Also forgets week-old alerts once a minute.
/// It never waits for the database: triggered alerts go to a queue that a worker writes down.
pub async fn run_alert_checks(
    alerts: Arc<AlertService>,
    mut rx: broadcast::Receiver<ExCandle>,
    cancel: tokio_util::sync::CancellationToken,
) {
    let mut minute = tokio::time::interval(Duration::from_secs(60));
    loop {
        tokio::select! {
            () = cancel.cancelled() => return,
            _ = minute.tick() => alerts.expire(now_ms()),
            received = rx.recv() => match received {
                Ok(c) if c.candle.interval == Interval::Second && !c.closed => {
                    alerts.on_candle(&c.exchange, &c.candle.symbol, c.candle.open_ms, c.candle.high, c.candle.low, c.candle.close);
                }
                Ok(_) => {}
                Err(broadcast::error::RecvError::Lagged(n)) => {
                    // Candles were skipped. The high and low of the next candle of a series still
                    // cover what happened inside its second, but a whole skipped second is not seen.
                    metrics::get().alert_checks_lagged.add(n);
                }
                Err(broadcast::error::RecvError::Closed) => return,
            },
        }
    }
}

/// The symbols the server knows, from its sources.
pub fn symbol_list(sources: &[String], symbols: &[String]) -> Vec<SymbolInfo> {
    let mut out = Vec::new();
    for source in sources {
        for symbol in symbols {
            let is_replay = source == replay::EXCHANGE;
            out.push(SymbolInfo {
                exchange: source.clone(),
                symbol: symbol.clone(),
                source: if is_replay { "replay" } else { "live" },
            });
        }
    }
    out
}
