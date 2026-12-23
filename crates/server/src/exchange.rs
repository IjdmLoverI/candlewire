//! Exchange adapters. Each exchange is one type behind the [`Exchange`] trait.
//!
//! Formats follow the public docs read on 22.12.2026:
//! * Kraken WebSocket v2, `trade` channel: <https://docs.kraken.com/api/docs/websocket-v2/trade>
//! * Coinbase Exchange market data feed, `matches` channel: <https://docs.cdp.coinbase.com/exchange/websocket-feed/channels>

use std::str::FromStr;

use candlewire_core::{Side, Trade};
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::value::RawValue;
use time::format_description::well_known::Rfc3339;
use time::OffsetDateTime;

/// What one text frame from an exchange means.
#[derive(Debug, Clone, PartialEq)]
pub enum Message {
    /// Trades, oldest first. May be several in one frame.
    Trades(Vec<Trade>),
    /// A status frame or other frame that shows the connection is alive.
    Alive,
    /// The exchange accepted the subscription for these symbols.
    Subscribed(Vec<String>),
    /// A heartbeat that carries the last trade id of a symbol, so missed trades can be seen.
    Heartbeat { symbol: String, last_trade_id: u64 },
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum ParseError {
    #[error("not valid JSON: {0}")]
    Json(String),
    #[error("bad number in field {0}")]
    Number(&'static str),
    #[error("bad time in field {0}")]
    Time(&'static str),
    #[error("exchange reported an error: {0}")]
    Exchange(String),
}

/// The symbol that an error text of an exchange names, as a whole word: "BTC/USD" is not named by
/// "BTC/USDX not supported". Coinbase writes BTC-USD for BTC/USD.
pub fn symbol_in<'a>(text: &str, symbols: &'a [String]) -> Option<&'a String> {
    let words: Vec<String> = text
        .split(|c: char| !(c.is_alphanumeric() || matches!(c, '/' | '-' | '.')))
        .map(|w| w.trim_matches(['.', '-', '/']).replace('-', "/"))
        .collect();
    symbols.iter().find(|s| words.contains(s))
}

pub trait Exchange: Send + Sync {
    /// Short stable name, used in the database and the API.
    fn name(&self) -> &'static str;
    /// Public WebSocket address.
    fn default_url(&self) -> &'static str;
    /// Frames to send right after connecting. Symbols use the common spelling, for example `BTC/USD`.
    fn subscribe_messages(&self, symbols: &[String]) -> Vec<String>;
    /// Reads one text frame.
    fn parse(&self, text: &str) -> Result<Message, ParseError>;
}

/// Exact decimal from a JSON number or string, without going through a float.
fn decimal(raw: &RawValue, field: &'static str) -> Result<Decimal, ParseError> {
    let text = raw.get().trim().trim_matches('"');
    Decimal::from_str(text)
        .or_else(|_| Decimal::from_scientific(text))
        .map_err(|_| ParseError::Number(field))
}

fn millis(text: &str, field: &'static str) -> Result<i64, ParseError> {
    let t = OffsetDateTime::parse(text, &Rfc3339).map_err(|_| ParseError::Time(field))?;
    i64::try_from(t.unix_timestamp_nanos() / 1_000_000).map_err(|_| ParseError::Time(field))
}

fn side(text: &str) -> Option<Side> {
    match text {
        "buy" => Some(Side::Buy),
        "sell" => Some(Side::Sell),
        _ => None,
    }
}

fn json_error(e: serde_json::Error) -> ParseError {
    ParseError::Json(e.to_string())
}

/// Kraken WebSocket v2. Subscribes with `snapshot: true`, so after a reconnect the last 50 trades
/// come again; the engine drops the ones it already has by trade id.
#[derive(Debug, Default, Clone, Copy)]
pub struct Kraken;

#[derive(Deserialize)]
struct KrakenFrame<'a> {
    channel: Option<&'a str>,
    method: Option<&'a str>,
    success: Option<bool>,
    error: Option<String>,
    result: Option<KrakenResult>,
    #[serde(borrow)]
    data: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct KrakenResult {
    symbol: Option<String>,
}

#[derive(Deserialize)]
struct KrakenTrade<'a> {
    symbol: String,
    side: Option<&'a str>,
    #[serde(borrow)]
    price: &'a RawValue,
    #[serde(borrow)]
    qty: &'a RawValue,
    trade_id: u64,
    timestamp: &'a str,
}

impl Exchange for Kraken {
    fn name(&self) -> &'static str {
        "kraken"
    }

    fn default_url(&self) -> &'static str {
        "wss://ws.kraken.com/v2"
    }

    fn subscribe_messages(&self, symbols: &[String]) -> Vec<String> {
        vec![serde_json::json!({
            "method": "subscribe",
            "params": { "channel": "trade", "symbol": symbols, "snapshot": true }
        })
        .to_string()]
    }

    fn parse(&self, text: &str) -> Result<Message, ParseError> {
        let frame: KrakenFrame<'_> = serde_json::from_str(text).map_err(json_error)?;
        if frame.success == Some(false) {
            return Err(ParseError::Exchange(
                frame.error.unwrap_or_else(|| "unknown".into()),
            ));
        }
        if frame.method == Some("subscribe") {
            return Ok(match frame.result.and_then(|r| r.symbol) {
                Some(symbol) => Message::Subscribed(vec![symbol]),
                None => Message::Alive,
            });
        }
        if frame.channel != Some("trade") || frame.method.is_some() {
            return Ok(Message::Alive);
        }
        let rows: Vec<KrakenTrade<'_>> = match frame.data {
            Some(raw) => serde_json::from_str(raw.get()).map_err(json_error)?,
            None => Vec::new(),
        };
        let mut trades = Vec::new();
        for t in rows {
            trades.push(Trade {
                symbol: t.symbol,
                id: t.trade_id.to_string(),
                ts_ms: millis(t.timestamp, "timestamp")?,
                price: decimal(t.price, "price")?,
                qty: decimal(t.qty, "qty")?,
                // Kraken reports the side of the taker order.
                side: t.side.and_then(side),
            });
        }
        trades.sort_by_key(|t| t.ts_ms);
        Ok(Message::Trades(trades))
    }
}

/// Coinbase Exchange public market data feed (no keys). Subscribes to `matches` and `heartbeat`.
#[derive(Debug, Default, Clone, Copy)]
pub struct Coinbase;

#[derive(Deserialize)]
struct CoinbaseChannel {
    name: String,
    #[serde(default)]
    product_ids: Vec<String>,
}

#[derive(Deserialize)]
struct CoinbaseFrame<'a> {
    #[serde(rename = "type")]
    kind: &'a str,
    message: Option<String>,
    reason: Option<String>,
    trade_id: Option<u64>,
    last_trade_id: Option<u64>,
    channels: Option<Vec<CoinbaseChannel>>,
    time: Option<&'a str>,
    product_id: Option<&'a str>,
    #[serde(borrow)]
    size: Option<&'a RawValue>,
    #[serde(borrow)]
    price: Option<&'a RawValue>,
    side: Option<&'a str>,
}

impl Exchange for Coinbase {
    fn name(&self) -> &'static str {
        "coinbase"
    }

    fn default_url(&self) -> &'static str {
        "wss://ws-feed.exchange.coinbase.com"
    }

    fn subscribe_messages(&self, symbols: &[String]) -> Vec<String> {
        let products: Vec<String> = symbols.iter().map(|s| s.replace('/', "-")).collect();
        vec![serde_json::json!({
            "type": "subscribe",
            "product_ids": products,
            "channels": ["matches", "heartbeat"]
        })
        .to_string()]
    }

    fn parse(&self, text: &str) -> Result<Message, ParseError> {
        let f: CoinbaseFrame<'_> = serde_json::from_str(text).map_err(json_error)?;
        match f.kind {
            "error" => Err(ParseError::Exchange(format!(
                "{} {}",
                f.message.unwrap_or_default(),
                f.reason.unwrap_or_default()
            ))),
            "match" | "last_match" => {
                let (Some(id), Some(time), Some(product), Some(size), Some(price)) =
                    (f.trade_id, f.time, f.product_id, f.size, f.price)
                else {
                    return Err(ParseError::Json("match without required fields".into()));
                };
                Ok(Message::Trades(vec![Trade {
                    symbol: product.replace('-', "/"),
                    id: id.to_string(),
                    ts_ms: millis(time, "time")?,
                    price: decimal(price, "price")?,
                    qty: decimal(size, "size")?,
                    // Coinbase reports the maker side; the taker went the other way.
                    side: f.side.and_then(side).map(|s| match s {
                        Side::Buy => Side::Sell,
                        Side::Sell => Side::Buy,
                    }),
                }]))
            }
            "subscriptions" => {
                let symbols: Vec<String> = f
                    .channels
                    .unwrap_or_default()
                    .into_iter()
                    .filter(|c| c.name == "matches")
                    .flat_map(|c| c.product_ids)
                    .map(|p| p.replace('-', "/"))
                    .collect();
                Ok(if symbols.is_empty() {
                    Message::Alive
                } else {
                    Message::Subscribed(symbols)
                })
            }
            "heartbeat" => Ok(match (f.product_id, f.last_trade_id) {
                (Some(product), Some(last_trade_id)) => Message::Heartbeat {
                    symbol: product.replace('-', "/"),
                    last_trade_id,
                },
                _ => Message::Alive,
            }),
            _ => Ok(Message::Alive),
        }
    }
}

/// Looks an adapter up by name.
pub fn by_name(name: &str) -> Option<std::sync::Arc<dyn Exchange>> {
    match name {
        "kraken" => Some(std::sync::Arc::new(Kraken)),
        "coinbase" => Some(std::sync::Arc::new(Coinbase)),
        _ => None,
    }
}
