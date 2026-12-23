//! Price alerts: "tell me when X goes above or below Y".
//!
//! No accounts. An alert belongs to a random client id that the browser keeps, and to a keyed hash
//! of the address that made it (only to limit how many alerts one address can hold). Delivery goes to
//! the outbox page, and optionally to a Telegram chat (when a bot token is set) or a webhook (when
//! allowed). A webhook may never reach a private address: the host is resolved, every address is
//! checked, and the request is pinned to the checked address, with no redirects and no proxy.

use std::collections::VecDeque;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::Row;
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};
use url::{Host, Url};

use crate::now_ms;
use crate::store::{Store, StoreError};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Direction {
    Above,
    Below,
}

impl Direction {
    fn as_str(self) -> &'static str {
        match self {
            Direction::Above => "above",
            Direction::Below => "below",
        }
    }
}

/// What a visitor asks for.
#[derive(Debug, Clone, Deserialize)]
pub struct NewAlert {
    pub exchange: String,
    pub symbol: String,
    pub direction: Direction,
    pub price: Decimal,
    #[serde(default = "default_target")]
    pub target: Target,
}

fn default_target() -> Target {
    Target::Outbox
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "lowercase")]
pub enum Target {
    Outbox,
    Webhook { url: String },
    Telegram { chat_id: String },
}

/// What the owner sees: the id of the browser and the hashed address never leave the server.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Alert {
    pub id: String,
    #[serde(skip_serializing)]
    pub client: String,
    #[serde(skip_serializing)]
    pub owner: String,
    pub exchange: String,
    pub symbol: String,
    pub direction: Direction,
    pub price: Decimal,
    pub target: Target,
    pub created_ms: i64,
    pub fired_ms: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct OutboxEntry {
    pub id: i64,
    pub alert_id: String,
    /// The message as sent to Telegram or a webhook (English), and then how the sending went.
    pub text: String,
    /// The same facts as fields, so the page can write the message in its own language:
    /// exchange, symbol, direction, threshold, price, replay (bool), delivery (null, or a code).
    pub data: serde_json::Value,
    pub created_ms: i64,
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum AlertError {
    #[error("price must be above zero")]
    BadPrice,
    #[error("too many active alerts for this browser (limit {0})")]
    TooManyForClient(usize),
    #[error("too many active alerts from this address (limit {0})")]
    TooManyForAddress(usize),
    #[error("the alert list is full, try again later")]
    Full,
    #[error("webhooks are not enabled on this server")]
    WebhooksOff,
    #[error("Telegram is not set up on this server")]
    TelegramOff,
    #[error("bad webhook address: {0}")]
    BadUrl(String),
    #[error("storage error")]
    Storage,
}

pub const MAX_PER_CLIENT: usize = 5;
const MAX_ACTIVE: usize = 500;
const MAX_URL: usize = 300;

/// What the server allows for delivery and for how many alerts one address may hold.
#[derive(Debug, Clone)]
pub struct Delivery {
    pub allow_webhooks: bool,
    pub telegram_token: Option<String>,
    /// Active alerts one address may hold.
    pub per_address: usize,
}

impl Default for Delivery {
    fn default() -> Self {
        Self {
            allow_webhooks: false,
            telegram_token: None,
            per_address: 20,
        }
    }
}

/// True for addresses a webhook may reach. For IPv6 only global unicast space (2000::/3) is allowed,
/// minus the special ranges inside it; for IPv4 everything private, loopback, link-local, multicast,
/// documentation, carrier-grade NAT, benchmarking, broadcast, reserved or unspecified is refused.
pub fn is_public_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => public_v4(v4),
        IpAddr::V6(v6) => {
            if let Some(mapped) = v6.to_ipv4_mapped() {
                return public_v4(mapped);
            }
            public_v6(v6)
        }
    }
}

fn public_v4(ip: Ipv4Addr) -> bool {
    let o = ip.octets();
    !(ip.is_unspecified()
        || ip.is_loopback()
        || ip.is_private()
        || ip.is_link_local()
        || ip.is_broadcast()
        || ip.is_multicast()
        || ip.is_documentation()
        || o[0] == 0
        || (o[0] == 100 && (o[1] & 0b1100_0000) == 64) // 100.64.0.0/10 carrier-grade NAT
        || (o[0] == 192 && o[1] == 0 && o[2] == 0) // 192.0.0.0/24 protocol assignments
        || (o[0] == 198 && (o[1] == 18 || o[1] == 19)) // 198.18.0.0/15 benchmarking
        || o[0] >= 240) // reserved
}

fn public_v6(ip: Ipv6Addr) -> bool {
    let s = ip.segments();
    // Only 2000::/3 is global unicast. Everything else (::, ::1, ::a.b.c.d, fc00::/7, fe80::/10,
    // fec0::/10, ff00::/8, 64:ff9b::/96, 100::/64 ...) is refused.
    if (s[0] & 0xe000) != 0x2000 {
        return false;
    }
    !((s[0] == 0x2001 && s[1] < 0x0200) // 2001::/23: Teredo, benchmarking, ORCHID and other special use
        || (s[0] == 0x2001 && s[1] == 0x0db8) // documentation 2001:db8::/32
        || s[0] == 0x2002 // 6to4
        || (s[0] == 0x3fff && s[1] < 0x1000)) // documentation 3fff::/20
}

/// Checks the shape of a webhook address (no network). Returns the parsed URL.
pub fn check_webhook_shape(text: &str) -> Result<Url, AlertError> {
    if text.len() > MAX_URL {
        return Err(AlertError::BadUrl("too long".into()));
    }
    let url = Url::parse(text).map_err(|_| AlertError::BadUrl("not a valid address".into()))?;
    if url.scheme() != "https" && url.scheme() != "http" {
        return Err(AlertError::BadUrl("only http and https".into()));
    }
    if !url.username().is_empty() || url.password().is_some() {
        return Err(AlertError::BadUrl(
            "no user name or password in the address".into(),
        ));
    }
    match url
        .host()
        .ok_or_else(|| AlertError::BadUrl("no host".into()))?
    {
        Host::Domain(host) => {
            let host = host.trim_end_matches('.').to_ascii_lowercase();
            if host == "localhost"
                || host.ends_with(".localhost")
                || host.ends_with(".internal")
                || host.ends_with(".local")
            {
                return Err(AlertError::BadUrl("this host is not allowed".into()));
            }
        }
        Host::Ipv4(ip) => {
            if !is_public_ip(IpAddr::V4(ip)) {
                return Err(AlertError::BadUrl(
                    "private addresses are not allowed".into(),
                ));
            }
        }
        Host::Ipv6(ip) => {
            if !is_public_ip(IpAddr::V6(ip)) {
                return Err(AlertError::BadUrl(
                    "private addresses are not allowed".into(),
                ));
            }
        }
    }
    Ok(url)
}

/// The client for one webhook call: `host` is pinned to the address that was checked.
pub fn webhook_client(host: Option<&str>, addr: SocketAddr) -> reqwest::Result<reqwest::Client> {
    let mut builder = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .redirect(reqwest::redirect::Policy::none())
        // An environment proxy would resolve the name itself and skip the pinned address.
        .no_proxy();
    if let Some(host) = host {
        builder = builder.resolve(host, addr);
    }
    builder.build()
}

/// Resolves the host and returns an address that is allowed. Every resolved address must be public.
pub async fn resolve_public(url: &Url) -> Result<SocketAddr, AlertError> {
    let port = url.port_or_known_default().unwrap_or(443);
    let addrs: Vec<SocketAddr> = match url
        .host()
        .ok_or_else(|| AlertError::BadUrl("no host".into()))?
    {
        Host::Ipv4(ip) => vec![SocketAddr::new(IpAddr::V4(ip), port)],
        Host::Ipv6(ip) => vec![SocketAddr::new(IpAddr::V6(ip), port)],
        Host::Domain(host) => tokio::net::lookup_host((host, port))
            .await
            .map_err(|_| AlertError::BadUrl("the host cannot be found".into()))?
            .collect(),
    };
    if addrs.is_empty() || addrs.iter().any(|a| !is_public_ip(a.ip())) {
        return Err(AlertError::BadUrl(
            "private addresses are not allowed".into(),
        ));
    }
    Ok(addrs[0])
}

fn crossed(direction: Direction, threshold: Decimal, price: Decimal) -> bool {
    match direction {
        Direction::Above => price >= threshold,
        Direction::Below => price <= threshold,
    }
}

/// An alert whose price was crossed and that waits to be written down.
#[derive(Debug, Clone)]
struct Triggered {
    alert: Alert,
    price: Decimal,
}

/// The message of a fired alert, the same in the outbox, in Telegram and in a webhook.
fn alert_text(t: &Triggered) -> String {
    let alert = &t.alert;
    let mut text = format!(
        "{} {} is {} {} (now {})",
        alert.exchange,
        alert.symbol,
        alert.direction.as_str(),
        alert.price.normalize(),
        t.price.normalize()
    );
    if is_replay(alert) {
        text.push_str(" [replay data, not a real price]");
    }
    text
}

fn is_replay(alert: &Alert) -> bool {
    alert.exchange == crate::replay::EXCHANGE
}

/// Takes one alert out of the queue by its id. Its owner may have removed it while it was being
/// written, so the head of the queue can already be another alert, which must stay.
fn take_out(queue: &mut VecDeque<Triggered>, id: &str) {
    queue.retain(|t| t.alert.id != id);
}

enum Fired {
    /// Saved. The outbox line has this id.
    Done(i64),
    /// The alert is gone (deleted by its owner, or already fired): nothing to write.
    Gone,
}

pub struct AlertService {
    store: Store,
    active: Mutex<Vec<Alert>>,
    /// Alerts whose price was crossed and that are not written yet. They are retried until the
    /// database takes them, so a spike during a database outage is not lost.
    queue: Mutex<VecDeque<Triggered>>,
    wake: tokio::sync::Notify,
    delivery: Delivery,
    salt: String,
    /// Creating is one at a time, so the limits cannot be passed by a race.
    create_lock: tokio::sync::Mutex<()>,
    /// At most this many deliveries (Telegram, webhook) run at once.
    delivery_slots: Arc<tokio::sync::Semaphore>,
}

/// The address, hashed with a secret kept in the database (and cut to the /64 for IPv6, which
/// is what one customer holds), so alerts can be counted per address without keeping the address.
pub fn owner_key(salt: &str, ip: IpAddr) -> String {
    let net = match ip.to_canonical() {
        IpAddr::V4(v4) => v4.to_string(),
        IpAddr::V6(v6) => {
            let s = v6.segments();
            format!("{:x}:{:x}:{:x}:{:x}::/64", s[0], s[1], s[2], s[3])
        }
    };
    let mut hasher = Sha256::new();
    hasher.update(salt.as_bytes());
    hasher.update(net.as_bytes());
    let digest = hasher.finalize();
    digest.iter().take(8).map(|b| format!("{b:02x}")).collect()
}

impl AlertService {
    pub async fn load(store: Store, delivery: Delivery) -> Result<Self, StoreError> {
        // Webhooks and Telegram use HTTPS, which needs the TLS provider chosen.
        crate::install_crypto();
        let salt = store.secret("owner_salt").await?;
        let rows = sqlx::query("SELECT id, client, owner, exchange, symbol, direction, price, target, created_ms FROM alerts WHERE fired_ms IS NULL")
            .fetch_all(store.pool())
            .await?;
        let mut active = Vec::new();
        for r in rows {
            active.push(alert_from_row(&r, false)?);
        }
        Ok(Self {
            store,
            active: Mutex::new(active),
            queue: Mutex::new(VecDeque::new()),
            wake: tokio::sync::Notify::new(),
            delivery,
            salt,
            create_lock: tokio::sync::Mutex::new(()),
            delivery_slots: Arc::new(tokio::sync::Semaphore::new(8)),
        })
    }

    /// The key to count alerts per address (see [`owner_key`]).
    pub fn owner(&self, ip: IpAddr) -> String {
        owner_key(&self.salt, ip)
    }

    pub fn telegram_enabled(&self) -> bool {
        self.delivery.telegram_token.is_some()
    }

    pub fn webhooks_enabled(&self) -> bool {
        self.delivery.allow_webhooks
    }

    fn active(&self) -> std::sync::MutexGuard<'_, Vec<Alert>> {
        self.active
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn queue(&self) -> std::sync::MutexGuard<'_, VecDeque<Triggered>> {
        self.queue
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Validates and stores a new alert.
    pub async fn create(
        self: &Arc<Self>,
        client: &str,
        owner: &str,
        new: NewAlert,
    ) -> Result<Alert, AlertError> {
        let NewAlert {
            exchange,
            symbol,
            direction,
            price,
            target,
        } = new;
        if price <= Decimal::ZERO {
            return Err(AlertError::BadPrice);
        }
        match &target {
            Target::Outbox => {}
            Target::Telegram { chat_id } => {
                if self.delivery.telegram_token.is_none() {
                    return Err(AlertError::TelegramOff);
                }
                if chat_id.is_empty()
                    || chat_id.len() > 40
                    || !chat_id
                        .chars()
                        .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '@' || c == '_')
                {
                    return Err(AlertError::BadUrl("bad chat id".into()));
                }
            }
            Target::Webhook { url } => {
                if !self.delivery.allow_webhooks {
                    return Err(AlertError::WebhooksOff);
                }
                let parsed = check_webhook_shape(url)?;
                resolve_public(&parsed).await?;
            }
        }
        let alert = Alert {
            id: uuid::Uuid::new_v4().to_string(),
            client: client.to_owned(),
            owner: owner.to_owned(),
            exchange,
            symbol,
            direction,
            price,
            target,
            created_ms: now_ms(),
            fired_ms: None,
        };
        // In a task of its own: when the browser goes away in the middle, this function is dropped, and an
        // alert that is saved but not active would wait for ever.
        let this = Arc::clone(self);
        tokio::spawn(async move { this.save_and_activate(alert).await })
            .await
            .map_err(|_| AlertError::Storage)?
    }

    async fn save_and_activate(&self, alert: Alert) -> Result<Alert, AlertError> {
        let _one_at_a_time = self.create_lock.lock().await;
        {
            // Alerts that wait to be written still count: they are not finished.
            let active = self.active();
            let queue = self.queue();
            let waiting = active.iter().chain(queue.iter().map(|t| &t.alert));
            let (mut mine, mut from_address, mut all) = (0usize, 0usize, 0usize);
            for a in waiting {
                all += 1;
                if a.client == alert.client {
                    mine += 1;
                }
                if a.owner == alert.owner {
                    from_address += 1;
                }
            }
            if mine >= MAX_PER_CLIENT {
                return Err(AlertError::TooManyForClient(MAX_PER_CLIENT));
            }
            if from_address >= self.delivery.per_address {
                return Err(AlertError::TooManyForAddress(self.delivery.per_address));
            }
            if all >= MAX_ACTIVE {
                return Err(AlertError::Full);
            }
        }
        // Saved first, then made active: an alert that fires can always be found in the table.
        let saved = sqlx::query("INSERT INTO alerts (id, client, owner, exchange, symbol, direction, price, target, created_ms) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)")
            .bind(&alert.id)
            .bind(&alert.client)
            .bind(&alert.owner)
            .bind(&alert.exchange)
            .bind(&alert.symbol)
            .bind(alert.direction.as_str())
            .bind(alert.price)
            .bind(serde_json::to_value(&alert.target).unwrap_or(serde_json::Value::Null))
            .bind(alert.created_ms)
            .execute(self.store.pool())
            .await;
        if saved.is_err() {
            return Err(AlertError::Storage);
        }
        self.active().push(alert.clone());
        Ok(alert)
    }

    /// The client's alerts: the ones still waiting first, then the newest fired ones.
    pub async fn list(&self, client: &str) -> Result<Vec<Alert>, StoreError> {
        let rows = sqlx::query("SELECT id, client, owner, exchange, symbol, direction, price, target, created_ms, fired_ms FROM alerts WHERE client = $1 ORDER BY (fired_ms IS NOT NULL), created_ms DESC LIMIT 50")
            .bind(client)
            .fetch_all(self.store.pool())
            .await?;
        rows.iter().map(|r| alert_from_row(r, true)).collect()
    }

    /// Removes an alert. The row goes first: only when the database has done it is the alert taken
    /// out of memory, so a failed delete leaves an alert that still works.
    pub async fn delete(&self, client: &str, id: &str) -> Result<bool, StoreError> {
        let r = sqlx::query("DELETE FROM alerts WHERE id = $1 AND client = $2")
            .bind(id)
            .bind(client)
            .execute(self.store.pool())
            .await?;
        self.active()
            .retain(|a| !(a.id == id && a.client == client));
        self.queue()
            .retain(|t| !(t.alert.id == id && t.alert.client == client));
        Ok(r.rows_affected() > 0)
    }

    pub async fn outbox(&self, client: &str) -> Result<Vec<OutboxEntry>, StoreError> {
        let rows = sqlx::query("SELECT id, alert_id, text, data, created_ms FROM outbox WHERE client = $1 ORDER BY id DESC LIMIT 50").bind(client).fetch_all(self.store.pool()).await?;
        rows.iter()
            .map(|r| {
                Ok(OutboxEntry {
                    id: r.try_get("id")?,
                    alert_id: r.try_get("alert_id")?,
                    text: r.try_get("text")?,
                    data: r.try_get("data")?,
                    created_ms: r.try_get("created_ms")?,
                })
            })
            .collect()
    }

    /// Forgets unfired alerts older than a week (the table drops them too), so they do not count for ever.
    pub fn expire(&self, now_ms: i64) {
        self.active()
            .retain(|a| now_ms - a.created_ms < 7 * 86_400_000);
    }

    /// Called with each live 1-second candle. An alert is triggered when the candle's high (for
    /// "above") or low (for "below") crosses its price, so a spike between two checks is not missed.
    /// Only candles that start after the alert was made count, so an old high cannot trigger a new
    /// alert. This only moves the alert to the queue; [`AlertService::run_worker`] writes it down.
    pub fn on_candle(
        &self,
        exchange: &str,
        symbol: &str,
        open_ms: i64,
        high: Decimal,
        low: Decimal,
        close: Decimal,
    ) {
        let mut hit: Vec<Triggered> = Vec::new();
        {
            let mut active = self.active();
            active.retain(|a| {
                let after_creation = open_ms >= a.created_ms.div_euclid(1000) * 1000 + 1000;
                let extreme = if a.direction == Direction::Above {
                    high
                } else {
                    low
                };
                if a.exchange == exchange
                    && a.symbol == symbol
                    && after_creation
                    && crossed(a.direction, a.price, extreme)
                {
                    hit.push(Triggered {
                        alert: a.clone(),
                        price: close,
                    });
                    false
                } else {
                    true
                }
            });
        }
        if !hit.is_empty() {
            self.queue().extend(hit);
            self.wake.notify_one();
        }
    }

    /// Alerts that are triggered and not yet written (for tests and the health check).
    pub fn queued(&self) -> usize {
        self.queue().len()
    }

    /// Writes triggered alerts down, one after the other, until `cancel` fires. An alert whose
    /// transaction fails stays at the head of the queue and is tried again after a pause, so nothing
    /// that was crossed is lost while the database is away, and the price loop never waits for it.
    pub async fn run_worker(self: Arc<Self>, cancel: CancellationToken) {
        loop {
            let next = self.queue().front().cloned();
            let Some(t) = next else {
                tokio::select! {
                    () = cancel.cancelled() => return,
                    () = self.wake.notified() => continue,
                }
            };
            let attempt = tokio::select! {
                () = cancel.cancelled() => return,
                r = timeout(Duration::from_secs(10), self.fire(&t)) => r,
            };
            match attempt {
                Ok(Ok(done)) => {
                    take_out(&mut self.queue(), &t.alert.id);
                    if let Fired::Done(outbox_id) = done {
                        self.deliver(t, outbox_id);
                    }
                }
                Ok(Err(e)) => {
                    warn!(error = %e, alert = %t.alert.id, "could not save a fired alert, trying again");
                    tokio::select! {
                        () = cancel.cancelled() => return,
                        () = tokio::time::sleep(Duration::from_secs(1)) => {}
                    }
                }
                Err(_) => {
                    warn!(alert = %t.alert.id, "saving a fired alert took too long, trying again");
                }
            }
        }
    }

    /// Marks the alert fired and writes its outbox line in one transaction. The alert is already
    /// out of the active list; if the database refuses, the worker calls this again.
    async fn fire(&self, t: &Triggered) -> Result<Fired, sqlx::Error> {
        let now = now_ms();
        let alert = &t.alert;
        let text = alert_text(t);
        let data = serde_json::json!({
            "exchange": alert.exchange,
            "symbol": alert.symbol,
            "direction": alert.direction.as_str(),
            "threshold": alert.price.normalize().to_string(),
            "price": t.price.normalize().to_string(),
            "replay": is_replay(alert),
            "delivery": serde_json::Value::Null,
        });
        let mut tx = self.store.pool().begin().await?;
        let done =
            sqlx::query("UPDATE alerts SET fired_ms = $2 WHERE id = $1 AND fired_ms IS NULL")
                .bind(&alert.id)
                .bind(now)
                .execute(&mut *tx)
                .await?;
        if done.rows_affected() == 0 {
            return Ok(Fired::Gone);
        }
        let id: i64 = sqlx::query_scalar("INSERT INTO outbox (client, alert_id, text, data, created_ms) VALUES ($1,$2,$3,$4,$5) RETURNING id")
            .bind(&alert.client)
            .bind(&alert.id)
            .bind(&text)
            .bind(data)
            .bind(now)
            .fetch_one(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(Fired::Done(id))
    }

    /// Sends to Telegram or a webhook from a task of its own, at most 8 at a time. Delivery happens at
    /// most once: if the process stops between the commit and the send, the message is not sent again.
    fn deliver(self: &Arc<Self>, t: Triggered, outbox_id: i64) {
        info!(alert = %t.alert.id, "alert fired");
        if t.alert.target == Target::Outbox {
            return;
        }
        let this = Arc::clone(self);
        tokio::spawn(async move {
            let Ok(_slot) = this.delivery_slots.clone().acquire_owned().await else {
                return;
            };
            let alert = &t.alert;
            let text = alert_text(&t);
            let (code, note) = match &alert.target {
                Target::Outbox => return,
                Target::Telegram { chat_id } => match this.send_telegram(chat_id, &text).await {
                    Ok(()) => ("telegram_sent", "sent to Telegram".to_owned()),
                    Err(e) => ("telegram_failed", format!("Telegram failed: {e}")),
                },
                Target::Webhook { url } => {
                    match this
                        .send_webhook(url, alert, &text, t.price, now_ms())
                        .await
                    {
                        Ok(()) => ("webhook_sent", "sent to the webhook".to_owned()),
                        Err(e) => ("webhook_failed", format!("webhook failed: {e}")),
                    }
                }
            };
            let _ = sqlx::query("UPDATE outbox SET text = text || $2, data = data || jsonb_build_object('delivery', $3::text) WHERE id = $1")
                .bind(outbox_id)
                .bind(format!(" - {note}"))
                .bind(code)
                .execute(this.store.pool())
                .await;
        });
    }

    async fn send_telegram(&self, chat_id: &str, text: &str) -> Result<(), String> {
        let token = self
            .delivery
            .telegram_token
            .as_deref()
            .ok_or("not set up")?;
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(5))
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|e| e.to_string())?;
        let r = client
            .post(format!("https://api.telegram.org/bot{token}/sendMessage"))
            .json(&serde_json::json!({ "chat_id": chat_id, "text": text }))
            .send()
            .await
            .map_err(|_| "network error".to_owned())?;
        if r.status().is_success() {
            Ok(())
        } else {
            Err(format!("status {}", r.status().as_u16()))
        }
    }

    async fn send_webhook(
        &self,
        url: &str,
        alert: &Alert,
        text: &str,
        price: Decimal,
        now: i64,
    ) -> Result<(), String> {
        let parsed = check_webhook_shape(url).map_err(|e| e.to_string())?;
        // Resolve again now and pin the connection to the address we checked (DNS can change).
        let addr = resolve_public(&parsed).await.map_err(|e| e.to_string())?;
        let client = webhook_client(parsed.host_str(), addr).map_err(|e| e.to_string())?;
        let r = client
            .post(parsed)
            .json(&serde_json::json!({
                "text": text, "replay": is_replay(alert), "exchange": alert.exchange, "symbol": alert.symbol,
                "direction": alert.direction, "threshold": alert.price, "price": price, "time_ms": now
            }))
            .send()
            .await
            .map_err(|_| "network error".to_owned())?;
        if r.status().is_success() {
            Ok(())
        } else {
            Err(format!("status {}", r.status().as_u16()))
        }
    }
}

fn alert_from_row(r: &sqlx::postgres::PgRow, with_fired: bool) -> Result<Alert, StoreError> {
    let direction: String = r.try_get("direction")?;
    let target: serde_json::Value = r.try_get("target")?;
    Ok(Alert {
        id: r.try_get("id")?,
        client: r.try_get("client")?,
        owner: r.try_get("owner")?,
        exchange: r.try_get("exchange")?,
        symbol: r.try_get("symbol")?,
        direction: match direction.as_str() {
            "above" => Direction::Above,
            "below" => Direction::Below,
            _ => return Err(StoreError::Data(format!("unknown direction {direction:?}"))),
        },
        price: r.try_get("price")?,
        target: serde_json::from_value(target).map_err(|e| StoreError::Data(e.to_string()))?,
        created_ms: r.try_get("created_ms")?,
        fired_ms: if with_fired {
            r.try_get("fired_ms")?
        } else {
            None
        },
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn triggered(id: &str) -> Triggered {
        Triggered {
            alert: Alert {
                id: id.into(),
                client: "c".into(),
                owner: "o".into(),
                exchange: "kraken".into(),
                symbol: "BTC/USD".into(),
                direction: Direction::Above,
                price: Decimal::ONE,
                target: Target::Outbox,
                created_ms: 0,
                fired_ms: None,
            },
            price: Decimal::ONE,
        }
    }

    #[test]
    fn every_message_about_generated_prices_says_so() {
        let mut t = triggered("a");
        assert_eq!(alert_text(&t), "kraken BTC/USD is above 1 (now 1)");
        t.alert.exchange = crate::replay::EXCHANGE.into();
        assert_eq!(
            alert_text(&t),
            "replay BTC/USD is above 1 (now 1) [replay data, not a real price]"
        );
    }

    #[test]
    fn an_alert_removed_while_it_is_written_does_not_take_the_next_one_along() {
        let mut queue: VecDeque<Triggered> = ["b", "c"].map(triggered).into();
        // "a" was at the head when its write began; its owner has removed it since.
        take_out(&mut queue, "a");
        assert_eq!(queue.len(), 2);
        take_out(&mut queue, "b");
        let left: Vec<&str> = queue.iter().map(|t| t.alert.id.as_str()).collect();
        assert_eq!(left, ["c"]);
    }
}
