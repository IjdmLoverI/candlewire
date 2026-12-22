//! Keeps one exchange connection alive and turns its frames into [`FeedEvent`]s.
//!
//! * Reconnects with growing pauses and jitter.
//! * Treats a stream with no frame at all for `silence` as dead and reconnects.
//! * Counts frames it cannot read; many in a row also make it reconnect.
//! * Reports every outage as a gap with the start and end times it saw. It never makes up trades.

use std::sync::Arc;
use std::time::Duration;

use candlewire_core::Trade;
use futures_util::{SinkExt, StreamExt};
use tokio::sync::mpsc;
use tokio::time::{sleep, timeout, Instant};
use tokio_tungstenite::tungstenite::Message as Ws;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use crate::exchange::{Exchange, Message};
use crate::now_ms;

/// What a feed tells the engine.
#[derive(Debug, Clone, PartialEq)]
pub enum FeedEvent {
    Trade {
        exchange: String,
        trade: Trade,
    },
    /// The first readable frame arrived on a new connection. The subscription is not answered yet:
    /// that is [`FeedEvent::Subscribed`] (Kraken sends a status frame first).
    Connected {
        exchange: String,
        at_ms: i64,
    },
    /// The exchange accepted the subscription for one symbol.
    Subscribed {
        exchange: String,
        symbol: String,
    },
    /// The exchange said something is wrong, for example a symbol it does not know. Retrying will not
    /// fix it. `symbol` is set when the text names one of the configured symbols.
    SourceError {
        exchange: String,
        symbol: Option<String>,
        text: String,
    },
    /// A heartbeat showed that trades were skipped: `count` ids between the last trade read and the heartbeat.
    Missed {
        exchange: String,
        symbol: String,
        count: u64,
        from_ms: i64,
        to_ms: i64,
    },
    /// The connection is gone. `at_ms` is when the last frame arrived, so it is when the data stopped.
    Disconnected {
        exchange: String,
        symbols: Vec<String>,
        at_ms: i64,
        reason: String,
    },
}

#[derive(Debug, Clone)]
pub struct FeedConfig {
    pub url: String,
    pub symbols: Vec<String>,
    /// No frame for this long means the stream is dead.
    pub silence: Duration,
    pub connect_timeout: Duration,
    pub backoff_min: Duration,
    pub backoff_max: Duration,
    /// A connection that lived this long resets the backoff.
    pub stable_after: Duration,
    /// This many unreadable frames in a row drop the connection.
    pub max_bad_frames: u32,
}

impl FeedConfig {
    pub fn new(url: impl Into<String>, symbols: Vec<String>) -> Self {
        Self {
            url: url.into(),
            symbols,
            silence: Duration::from_secs(30),
            connect_timeout: Duration::from_secs(10),
            backoff_min: Duration::from_secs(1),
            backoff_max: Duration::from_secs(60),
            stable_after: Duration::from_secs(30),
            max_bad_frames: 50,
        }
    }
}

/// Pause before reconnect attempt number `attempt` (0 is the first). Doubles each time up to `max`,
/// then keeps between half and all of it: `unit` in `[0, 1]` is the random part.
pub fn backoff_delay(min: Duration, max: Duration, attempt: u32, unit: f64) -> Duration {
    let grown = min
        .saturating_mul(2u32.saturating_pow(attempt.min(20)))
        .min(max);
    let unit = unit.clamp(0.0, 1.0);
    grown.mul_f64(0.5 + 0.5 * unit)
}

/// Small xorshift generator, enough for jitter. Seeded from the clock.
struct Jitter(u64);

impl Jitter {
    fn new() -> Self {
        Self((now_ms() as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1)
    }

    fn unit(&mut self) -> f64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 11) as f64 / (1u64 << 53) as f64
    }
}

enum End {
    Cancelled,
    Lost(String),
}

type Socket =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

/// Runs until `cancel` fires. Sends events to `tx`; stops if the receiver is gone.
pub async fn run_feed(
    exchange: Arc<dyn Exchange>,
    cfg: FeedConfig,
    tx: mpsc::Sender<FeedEvent>,
    cancel: CancellationToken,
) {
    let name = exchange.name().to_owned();
    let mut jitter = Jitter::new();
    let mut attempt: u32 = 0;
    // When data last stopped. Set when a connection ends, kept while reconnects keep failing.
    let mut lost_at: Option<i64> = None;

    loop {
        if cancel.is_cancelled() {
            return;
        }
        let started = Instant::now();
        let connect = timeout(
            cfg.connect_timeout,
            tokio_tungstenite::connect_async(cfg.url.as_str()),
        );
        let socket = tokio::select! {
            () = cancel.cancelled() => return,
            r = connect => r,
        };
        let end = match socket {
            Ok(Ok((mut socket, _))) => {
                let mut subscribed = true;
                for frame in exchange.subscribe_messages(&cfg.symbols) {
                    if socket.send(Ws::text(frame)).await.is_err() {
                        subscribed = false;
                        break;
                    }
                }
                if subscribed {
                    info!(exchange = %name, url = %cfg.url, "connected, waiting for the first frame");
                    let end = read_loop(
                        &*exchange,
                        &cfg,
                        &mut socket,
                        &tx,
                        &cancel,
                        &name,
                        &mut lost_at,
                    )
                    .await;
                    if started.elapsed() >= cfg.stable_after {
                        attempt = 0;
                    }
                    end
                } else {
                    End::Lost("subscribe failed".into())
                }
            }
            Ok(Err(e)) => End::Lost(format!("connect failed: {e}")),
            Err(_) => End::Lost("connect timed out".into()),
        };

        match end {
            End::Cancelled => return,
            End::Lost(reason) => {
                let at = *lost_at.get_or_insert_with(now_ms);
                warn!(exchange = %name, %reason, attempt, "connection lost");
                let event = FeedEvent::Disconnected {
                    exchange: name.clone(),
                    symbols: cfg.symbols.clone(),
                    at_ms: at,
                    reason,
                };
                if tx.send(event).await.is_err() {
                    return;
                }
                let pause = backoff_delay(cfg.backoff_min, cfg.backoff_max, attempt, jitter.unit());
                attempt = attempt.saturating_add(1);
                debug!(exchange = %name, ?pause, "waiting before reconnect");
                tokio::select! {
                    () = cancel.cancelled() => return,
                    () = sleep(pause) => {}
                }
            }
        }
    }
}

async fn read_loop(
    exchange: &dyn Exchange,
    cfg: &FeedConfig,
    socket: &mut Socket,
    tx: &mpsc::Sender<FeedEvent>,
    cancel: &CancellationToken,
    name: &str,
    lost_at: &mut Option<i64>,
) -> End {
    let mut bad_in_a_row: u32 = 0;
    let mut last_frame_ms = lost_at.unwrap_or_else(now_ms);
    let mut got_first = false;
    // Last trade id read per symbol with its time, to compare with exchange heartbeats.
    let mut last_ids: std::collections::HashMap<String, (u64, i64)> =
        std::collections::HashMap::new();
    loop {
        let next = tokio::select! {
            () = cancel.cancelled() => return End::Cancelled,
            r = timeout(cfg.silence, socket.next()) => r,
        };
        let frame = match next {
            Err(_) => {
                *lost_at = Some(last_frame_ms);
                return End::Lost(format!("silent for {:?}", cfg.silence));
            }
            Ok(None) => {
                *lost_at = Some(last_frame_ms);
                return End::Lost("closed by peer".into());
            }
            Ok(Some(Err(e))) => {
                *lost_at = Some(last_frame_ms);
                return End::Lost(format!("read error: {e}"));
            }
            Ok(Some(Ok(frame))) => frame,
        };
        match frame {
            Ws::Text(text) => match exchange.parse(text.as_str()) {
                Ok(message) => {
                    bad_in_a_row = 0;
                    let now = now_ms();
                    last_frame_ms = now;
                    if !got_first {
                        got_first = true;
                        *lost_at = None;
                        info!(exchange = %name, "first frame read, waiting for the subscription answer");
                        if tx
                            .send(FeedEvent::Connected {
                                exchange: name.to_owned(),
                                at_ms: now,
                            })
                            .await
                            .is_err()
                        {
                            return End::Cancelled;
                        }
                    }
                    let events: Vec<FeedEvent> = match message {
                        Message::Trades(trades) => {
                            for t in &trades {
                                if let Ok(id) = t.id.parse::<u64>() {
                                    let seen =
                                        last_ids.entry(t.symbol.clone()).or_insert((id, t.ts_ms));
                                    if id >= seen.0 {
                                        *seen = (id, t.ts_ms);
                                    }
                                }
                            }
                            trades
                                .into_iter()
                                .map(|trade| FeedEvent::Trade {
                                    exchange: name.to_owned(),
                                    trade,
                                })
                                .collect()
                        }
                        Message::Subscribed(symbols) => symbols
                            .into_iter()
                            .map(|symbol| FeedEvent::Subscribed {
                                exchange: name.to_owned(),
                                symbol,
                            })
                            .collect(),
                        Message::Heartbeat {
                            symbol,
                            last_trade_id,
                        } => match last_ids.get_mut(&symbol) {
                            Some(seen) if last_trade_id > seen.0 => {
                                let event = FeedEvent::Missed {
                                    exchange: name.to_owned(),
                                    symbol,
                                    count: last_trade_id - seen.0,
                                    from_ms: seen.1,
                                    to_ms: now,
                                };
                                *seen = (last_trade_id, now);
                                vec![event]
                            }
                            _ => Vec::new(),
                        },
                        Message::Alive => Vec::new(),
                    };
                    for event in events {
                        if tx.send(event).await.is_err() {
                            return End::Cancelled;
                        }
                    }
                }
                Err(e) => {
                    bad_in_a_row += 1;
                    crate::metrics::get().parse_errors.inc();
                    if let crate::exchange::ParseError::Exchange(text) = &e {
                        warn!(exchange = %name, error = %text, "the exchange reported an error");
                        // The exchange's text usually names the symbol it refused.
                        let symbol = cfg
                            .symbols
                            .iter()
                            .find(|s| text.contains(s.as_str()))
                            .cloned();
                        let event = FeedEvent::SourceError {
                            exchange: name.to_owned(),
                            symbol,
                            text: text.clone(),
                        };
                        if tx.send(event).await.is_err() {
                            return End::Cancelled;
                        }
                    } else {
                        debug!(exchange = %name, error = %e, "unreadable frame");
                    }
                    if bad_in_a_row >= cfg.max_bad_frames {
                        *lost_at = Some(last_frame_ms);
                        return End::Lost(format!("{bad_in_a_row} unreadable frames in a row"));
                    }
                }
            },
            Ws::Close(_) => {
                *lost_at = Some(last_frame_ms);
                return End::Lost("closed by peer".into());
            }
            _ => {}
        }
    }
}
