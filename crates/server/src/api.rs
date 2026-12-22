//! The HTTP API, the live WebSocket and the static page.

use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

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
            AlertError::TooManyForClient(_) | AlertError::Full => {
                ApiError(StatusCode::TOO_MANY_REQUESTS, e.to_string())
            }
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
        .layer(middleware::map_response(security_headers))
        .with_state(state)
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
    h.insert(header::CONTENT_SECURITY_POLICY, HeaderValue::from_static("default-src 'self'; style-src 'self'; script-src 'self'; connect-src 'self' ws: wss:; img-src 'self' data:; base-uri 'none'; frame-ancestors 'none'"));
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
    let body = serde_json::json!({ "ok": database, "database": database, "sources": st.status.snapshot(), "version": env!("CARGO_PKG_VERSION") });
    (
        if database {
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

async fn candles(
    State(st): State<AppState>,
    Query(q): Query<CandleQuery>,
) -> Result<Json<CandlePage>, ApiError> {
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
    let since = out.first().map_or(0, |c| c.candle.open_ms);
    let gaps = st
        .store
        .gaps(&q.exchange, &q.symbol, since)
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
    Json(body): Json<NewAlert>,
) -> Result<(StatusCode, Json<Alert>), ApiError> {
    let client = client_id(&headers)?;
    let ip = forwarded_ip(&headers).unwrap_or_else(|| addr.ip().to_string());
    if !st.limiter.allow(&ip, 10, Duration::from_secs(60)) {
        return Err(ApiError(
            StatusCode::TOO_MANY_REQUESTS,
            "too many requests, wait a minute".into(),
        ));
    }
    if !known(&st, &body.exchange, &body.symbol) {
        return Err(bad("unknown exchange or symbol"));
    }
    let alert = st
        .alerts
        .create(
            &client,
            &body.exchange,
            &body.symbol,
            body.direction,
            body.price,
            body.target,
        )
        .await?;
    Ok((StatusCode::CREATED, Json(alert)))
}

/// The first address a reverse proxy reports, if any.
fn forwarded_ip(headers: &HeaderMap) -> Option<String> {
    let v = headers.get("x-forwarded-for")?.to_str().ok()?;
    let first = v.split(',').next()?.trim();
    (!first.is_empty() && first.len() <= 45).then(|| first.to_owned())
}

async fn list_alerts(
    State(st): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<Vec<Alert>>, ApiError> {
    let client = client_id(&headers)?;
    let mut alerts = st.alerts.list(&client).await.map_err(server_error)?;
    // The webhook address and chat id belong to the owner only; the list is only ever the owner's own.
    alerts.iter_mut().for_each(|a| a.client.clear());
    Ok(Json(alerts))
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
    Query(q): Query<WsQuery>,
    ws: WebSocketUpgrade,
) -> Result<Response, ApiError> {
    let interval = Interval::parse(&q.interval).ok_or_else(|| bad("interval must be 1s or 1m"))?;
    if !known(&st, &q.exchange, &q.symbol) {
        return Err(bad("unknown exchange or symbol"));
    }
    let permit = st.ws_slots.clone().try_acquire_owned().map_err(|_| {
        ApiError(
            StatusCode::SERVICE_UNAVAILABLE,
            "too many live connections".into(),
        )
    })?;
    let rx = st.live.subscribe();
    Ok(
        ws.on_upgrade(move |socket| {
            client_loop(socket, rx, q.exchange, q.symbol, interval, permit)
        }),
    )
}

/// Sends the matching live candles to one browser.
///
/// The channel is a fixed-size ring shared by everyone, so a slow browser costs no memory: when it falls
/// behind it loses the oldest candles and is told how many (`lagged`). A write that blocks for 5 seconds
/// closes the connection. Other browsers are never waiting for this one.
async fn client_loop(
    mut socket: WebSocket,
    mut rx: broadcast::Receiver<ExCandle>,
    exchange: String,
    symbol: String,
    interval: Interval,
    _permit: OwnedSemaphorePermit,
) {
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
            incoming = socket.recv() => match incoming {
                None | Some(Err(_) | Ok(Message::Close(_))) => break,
                Some(Ok(_)) => {}
            },
        }
    }
}

/// Feeds alert checks from the live stream: the close of each 1-second candle is the latest price.
pub async fn run_alert_checks(
    alerts: Arc<AlertService>,
    mut rx: broadcast::Receiver<ExCandle>,
    cancel: tokio_util::sync::CancellationToken,
) {
    loop {
        tokio::select! {
            () = cancel.cancelled() => return,
            received = rx.recv() => match received {
                Ok(c) if c.candle.interval == Interval::Second => alerts.on_price(&c.exchange, &c.candle.symbol, c.candle.close).await,
                Ok(_) | Err(broadcast::error::RecvError::Lagged(_)) => {}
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

/// Time of the newest data, for tests that wait for the first candle.
pub fn unix_ms() -> i64 {
    now_ms()
}
