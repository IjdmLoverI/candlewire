//! Price alerts: "tell me when X goes above or below Y".
//!
//! No accounts. An alert belongs to a random client id that the browser keeps. Delivery goes to the
//! outbox page, and optionally to a Telegram chat (when a bot token is set) or a webhook (when allowed).
//! A webhook may never reach a private address: the host is resolved, every address is checked, and the
//! request is pinned to the checked address, with no redirects.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use sqlx::Row;
use tracing::{info, warn};
use url::Url;

use crate::now_ms;
use crate::store::{Store, StoreError};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Direction {
    Above,
    Below,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "lowercase")]
pub enum Target {
    Outbox,
    Webhook { url: String },
    Telegram { chat_id: String },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Alert {
    pub id: String,
    pub client: String,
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
    pub text: String,
    pub created_ms: i64,
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum AlertError {
    #[error("price must be above zero")]
    BadPrice,
    #[error("too many active alerts for this browser (limit {0})")]
    TooManyForClient(usize),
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

/// What the server allows for delivery.
#[derive(Debug, Clone, Default)]
pub struct Delivery {
    pub allow_webhooks: bool,
    pub telegram_token: Option<String>,
}

/// True for addresses a webhook may reach: anything that is not private, loopback, link-local,
/// unique-local, multicast, documentation, carrier-grade NAT, broadcast or unspecified.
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
    !(ip.is_unspecified()
        || ip.is_loopback()
        || ip.is_multicast()
        || (s[0] & 0xfe00) == 0xfc00 // unique local fc00::/7
        || (s[0] & 0xffc0) == 0xfe80 // link local fe80::/10
        || (s[0] == 0x2001 && s[1] == 0x0db8) // documentation
        || (s[0] == 0x0064 && s[1] == 0xff9b) // NAT64: could point at private v4
        || s[0] == 0x2002) // 6to4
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
    let host = url
        .host_str()
        .ok_or_else(|| AlertError::BadUrl("no host".into()))?;
    if host.eq_ignore_ascii_case("localhost")
        || host.ends_with(".localhost")
        || host.ends_with(".internal")
        || host.ends_with(".local")
    {
        return Err(AlertError::BadUrl("this host is not allowed".into()));
    }
    if let Ok(ip) = host
        .trim_matches(|c| c == '[' || c == ']')
        .parse::<IpAddr>()
    {
        if !is_public_ip(ip) {
            return Err(AlertError::BadUrl(
                "private addresses are not allowed".into(),
            ));
        }
    }
    Ok(url)
}

/// Resolves the host and returns an address that is allowed. Every resolved address must be public.
pub async fn resolve_public(url: &Url) -> Result<SocketAddr, AlertError> {
    let host = url
        .host_str()
        .ok_or_else(|| AlertError::BadUrl("no host".into()))?
        .to_owned();
    let port = url.port_or_known_default().unwrap_or(443);
    let addrs: Vec<SocketAddr> = tokio::net::lookup_host((host.as_str(), port))
        .await
        .map_err(|_| AlertError::BadUrl("the host cannot be found".into()))?
        .collect();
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

pub struct AlertService {
    store: Store,
    active: Mutex<Vec<Alert>>,
    delivery: Delivery,
    /// Creating is one at a time, so the per-browser and total limits cannot be passed by a race.
    create_lock: tokio::sync::Mutex<()>,
    /// At most this many deliveries (Telegram, webhook) run at once.
    delivery_slots: Arc<tokio::sync::Semaphore>,
}

impl AlertService {
    pub async fn load(store: Store, delivery: Delivery) -> Result<Self, StoreError> {
        // Webhooks and Telegram use HTTPS, which needs the TLS provider chosen.
        crate::install_crypto();
        let rows = sqlx::query("SELECT id, client, exchange, symbol, direction, price, target, created_ms FROM alerts WHERE fired_ms IS NULL")
            .fetch_all(store.pool())
            .await?;
        let mut active = Vec::new();
        for r in rows {
            let direction: String = r.try_get("direction")?;
            let target: serde_json::Value = r.try_get("target")?;
            active.push(Alert {
                id: r.try_get("id")?,
                client: r.try_get("client")?,
                exchange: r.try_get("exchange")?,
                symbol: r.try_get("symbol")?,
                direction: if direction == "above" {
                    Direction::Above
                } else {
                    Direction::Below
                },
                price: r.try_get("price")?,
                target: serde_json::from_value(target)
                    .map_err(|e| StoreError::Data(e.to_string()))?,
                created_ms: r.try_get("created_ms")?,
                fired_ms: None,
            });
        }
        Ok(Self {
            store,
            active: Mutex::new(active),
            delivery,
            create_lock: tokio::sync::Mutex::new(()),
            delivery_slots: Arc::new(tokio::sync::Semaphore::new(8)),
        })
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

    /// Validates and stores a new alert.
    pub async fn create(
        &self,
        client: &str,
        exchange: &str,
        symbol: &str,
        direction: Direction,
        price: Decimal,
        target: Target,
    ) -> Result<Alert, AlertError> {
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
            exchange: exchange.to_owned(),
            symbol: symbol.to_owned(),
            direction,
            price,
            target,
            created_ms: now_ms(),
            fired_ms: None,
        };
        let _one_at_a_time = self.create_lock.lock().await;
        {
            let active = self.active();
            if active.iter().filter(|a| a.client == client).count() >= MAX_PER_CLIENT {
                return Err(AlertError::TooManyForClient(MAX_PER_CLIENT));
            }
            if active.len() >= MAX_ACTIVE {
                return Err(AlertError::Full);
            }
        }
        // Saved first, then made active: an alert that fires can always be found in the table.
        let saved = sqlx::query("INSERT INTO alerts (id, client, exchange, symbol, direction, price, target, created_ms) VALUES ($1,$2,$3,$4,$5,$6,$7,$8)")
            .bind(&alert.id)
            .bind(&alert.client)
            .bind(&alert.exchange)
            .bind(&alert.symbol)
            .bind(if alert.direction == Direction::Above { "above" } else { "below" })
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

    /// The client's alerts, active first, newest first.
    pub async fn list(&self, client: &str) -> Result<Vec<Alert>, StoreError> {
        let rows = sqlx::query("SELECT id, client, exchange, symbol, direction, price, target, created_ms, fired_ms FROM alerts WHERE client = $1 ORDER BY created_ms DESC LIMIT 50")
            .bind(client)
            .fetch_all(self.store.pool())
            .await?;
        let mut out = Vec::new();
        for r in rows {
            let direction: String = r.try_get("direction")?;
            let target: serde_json::Value = r.try_get("target")?;
            out.push(Alert {
                id: r.try_get("id")?,
                client: r.try_get("client")?,
                exchange: r.try_get("exchange")?,
                symbol: r.try_get("symbol")?,
                direction: if direction == "above" {
                    Direction::Above
                } else {
                    Direction::Below
                },
                price: r.try_get("price")?,
                target: serde_json::from_value(target)
                    .map_err(|e| StoreError::Data(e.to_string()))?,
                created_ms: r.try_get("created_ms")?,
                fired_ms: r.try_get("fired_ms")?,
            });
        }
        Ok(out)
    }

    pub async fn delete(&self, client: &str, id: &str) -> Result<bool, StoreError> {
        self.active()
            .retain(|a| !(a.id == id && a.client == client));
        let r = sqlx::query("DELETE FROM alerts WHERE id = $1 AND client = $2")
            .bind(id)
            .bind(client)
            .execute(self.store.pool())
            .await?;
        Ok(r.rows_affected() > 0)
    }

    pub async fn outbox(&self, client: &str) -> Result<Vec<OutboxEntry>, StoreError> {
        let rows = sqlx::query("SELECT id, alert_id, text, created_ms FROM outbox WHERE client = $1 ORDER BY id DESC LIMIT 50").bind(client).fetch_all(self.store.pool()).await?;
        rows.iter()
            .map(|r| {
                Ok(OutboxEntry {
                    id: r.try_get("id")?,
                    alert_id: r.try_get("alert_id")?,
                    text: r.try_get("text")?,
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

    /// Called with each live 1-second candle. An alert fires when the candle's high (for "above") or
    /// low (for "below") crosses its price, so a spike between two checks is not missed. Only candles that
    /// start after the alert was made count, so an old high cannot fire a new alert.
    pub async fn on_candle(
        self: &Arc<Self>,
        exchange: &str,
        symbol: &str,
        open_ms: i64,
        high: Decimal,
        low: Decimal,
        close: Decimal,
    ) {
        let fired: Vec<Alert> = {
            let mut active = self.active();
            let mut hit = Vec::new();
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
                    hit.push(a.clone());
                    false
                } else {
                    true
                }
            });
            hit
        };
        for alert in fired {
            self.fire(alert, close).await;
        }
    }

    /// Marks the alert fired and writes its outbox line in one transaction; only then is it delivered,
    /// from a task of its own, so a slow webhook never holds up the price loop. Delivery happens at most
    /// once: if the process stops between the commit and the send, the message is not sent again.
    /// If the database is away, the alert goes back to the active list and fires on a later candle.
    async fn fire(self: &Arc<Self>, alert: Alert, price: Decimal) {
        let now = now_ms();
        let word = if alert.direction == Direction::Above {
            "above"
        } else {
            "below"
        };
        let mut text = format!(
            "{} {} is {} {} (now {})",
            alert.exchange,
            alert.symbol,
            word,
            alert.price.normalize(),
            price.normalize()
        );
        if alert.exchange == crate::replay::EXCHANGE {
            text.push_str(" [replay data, not a real price]");
        }
        let saved: Result<Option<i64>, sqlx::Error> = async {
            let mut tx = self.store.pool().begin().await?;
            let done = sqlx::query("UPDATE alerts SET fired_ms = $2 WHERE id = $1 AND fired_ms IS NULL").bind(&alert.id).bind(now).execute(&mut *tx).await?;
            if done.rows_affected() == 0 {
                return Ok(None); // deleted by its owner, or already fired
            }
            let id: i64 = sqlx::query_scalar("INSERT INTO outbox (client, alert_id, text, created_ms) VALUES ($1,$2,$3,$4) RETURNING id")
                .bind(&alert.client)
                .bind(&alert.id)
                .bind(&text)
                .bind(now)
                .fetch_one(&mut *tx)
                .await?;
            tx.commit().await?;
            Ok(Some(id))
        }
        .await;
        match saved {
            Ok(Some(outbox_id)) => {
                info!(alert = %alert.id, "alert fired");
                if alert.target != Target::Outbox {
                    let this = Arc::clone(self);
                    tokio::spawn(async move {
                        let Ok(_slot) = this.delivery_slots.clone().acquire_owned().await else {
                            return;
                        };
                        let note = match &alert.target {
                            Target::Outbox => return,
                            Target::Telegram { chat_id } => {
                                match this.send_telegram(chat_id, &text).await {
                                    Ok(()) => "sent to Telegram".to_owned(),
                                    Err(e) => format!("Telegram failed: {e}"),
                                }
                            }
                            Target::Webhook { url } => {
                                match this.send_webhook(url, &alert, &text, price, now).await {
                                    Ok(()) => "sent to the webhook".to_owned(),
                                    Err(e) => format!("webhook failed: {e}"),
                                }
                            }
                        };
                        let _ = sqlx::query("UPDATE outbox SET text = text || $2 WHERE id = $1")
                            .bind(outbox_id)
                            .bind(format!(" - {note}"))
                            .execute(this.store.pool())
                            .await;
                    });
                }
            }
            Ok(None) => {}
            Err(e) => {
                warn!(error = %e, alert = %alert.id, "could not save a fired alert, it will be tried again");
                self.active().push(alert);
            }
        }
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
        let host = parsed.host_str().unwrap_or_default().to_owned();
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(5))
            .redirect(reqwest::redirect::Policy::none())
            .resolve(&host, addr)
            .build()
            .map_err(|e| e.to_string())?;
        let r = client
            .post(parsed)
            .json(&serde_json::json!({
                "text": text, "exchange": alert.exchange, "symbol": alert.symbol,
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
