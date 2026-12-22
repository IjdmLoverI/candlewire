//! Replay mode: generated or recorded trades instead of a real exchange.
//!
//! Used for the offline demo and for repeatable tests. Everything it produces comes from the
//! exchange name `replay`, so the page can label it "replay data".

use std::time::Duration;

use candlewire_core::Trade;
use rust_decimal::Decimal;
use tokio::sync::mpsc;
use tokio::time::{interval, MissedTickBehavior};
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

use crate::feed::FeedEvent;
use crate::now_ms;

pub const EXCHANGE: &str = "replay";

/// Small deterministic generator (xorshift64*), so the same seed gives the same trades.
#[derive(Debug, Clone)]
pub struct Rng(u64);

impl Rng {
    pub fn new(seed: u64) -> Self {
        Self(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1)
    }

    pub fn next_u64(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    /// Uniform in `0..n` (`n` must be above 0).
    pub fn below(&mut self, n: u64) -> u64 {
        self.next_u64() % n.max(1)
    }
}

/// A starting price in cents that looks plausible for a symbol.
fn base_cents(symbol: &str) -> i64 {
    match symbol.split('/').next().unwrap_or("") {
        "BTC" => 6_500_000,
        "ETH" => 350_000,
        "SOL" => 15_000,
        _ => 100_000,
    }
}

/// A random walk of `count` trades, one every `step_ms`, from `start_ms`. Ids are `"1"`, `"2"`, ...
pub fn generate_trades(
    seed: u64,
    symbol: &str,
    start_ms: i64,
    count: usize,
    step_ms: i64,
) -> Vec<Trade> {
    let mut rng = Rng::new(seed);
    let mut cents = base_cents(symbol);
    let mut out = Vec::with_capacity(count);
    for i in 0..count {
        let step = i64::try_from(rng.below(41)).unwrap_or(0) - 20;
        cents = (cents + cents * step / 100_000).max(1);
        let qty = Decimal::new(i64::try_from(rng.below(500) + 1).unwrap_or(1), 3);
        out.push(Trade {
            symbol: symbol.to_owned(),
            id: (i + 1).to_string(),
            ts_ms: start_ms + i64::try_from(i).unwrap_or(0) * step_ms,
            price: Decimal::new(cents, 2),
            qty,
            side: None,
        });
    }
    out
}

/// One step of the generated price: a small random move and a gentle pull back to the base price,
/// inside a band of half to double the base. Without the pull the walk drifts to nothing in weeks.
pub fn next_price(rng: &mut Rng, cents: i64, base: i64) -> i64 {
    let step = i64::try_from(rng.below(41)).unwrap_or(0) - 20;
    let noise = cents * step / 20_000;
    let pull = (base - cents) / 2_000;
    (cents + noise + pull).clamp(base / 2, base.saturating_mul(2))
}

#[derive(Debug, Clone)]
pub struct ReplayConfig {
    pub symbols: Vec<String>,
    pub trades_per_sec: u32,
    pub file: Option<String>,
    pub seed: u64,
    /// With a file: play it once with its own times and ids, at `trades_per_sec`, then return.
    pub fixed: bool,
}

/// Sends replay trades with current timestamps until cancelled. Trade ids continue from the
/// current time, so a restart never reuses an id.
pub async fn run_replay(cfg: ReplayConfig, tx: mpsc::Sender<FeedEvent>, cancel: CancellationToken) {
    if tx
        .send(FeedEvent::Connected {
            exchange: EXCHANGE.into(),
            at_ms: now_ms(),
        })
        .await
        .is_err()
    {
        return;
    }
    for symbol in &cfg.symbols {
        let event = FeedEvent::Subscribed {
            exchange: EXCHANGE.into(),
            symbol: symbol.clone(),
        };
        if tx.send(event).await.is_err() {
            return;
        }
    }
    if let Some(path) = &cfg.file {
        match tokio::fs::read_to_string(path).await {
            Ok(text) if cfg.fixed => {
                return run_file_fixed(&text, cfg.trades_per_sec, tx, cancel).await
            }
            Ok(text) => return run_file(&text, tx, cancel).await,
            Err(e) => {
                warn!(%path, error = %e, "cannot read the replay file, using generated trades")
            }
        }
    }
    info!(symbols = ?cfg.symbols, rate = cfg.trades_per_sec, "replay: generated trades, not real prices");
    let mut rng = Rng::new(cfg.seed);
    let mut prices: Vec<i64> = cfg.symbols.iter().map(|s| base_cents(s)).collect();
    // Ids carry the start time of this run, so a restart never reuses an id.
    let run = now_ms();
    let mut next_id: u64 = 0;
    let mut tick = interval(Duration::from_millis(100));
    tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let per_tick = (cfg.trades_per_sec / 10).max(1);
    loop {
        tokio::select! {
            () = cancel.cancelled() => return,
            _ = tick.tick() => {}
        }
        let now = now_ms();
        for (i, symbol) in cfg.symbols.iter().enumerate() {
            for _ in 0..per_tick {
                let cents = next_price(&mut rng, prices[i], base_cents(symbol));
                prices[i] = cents;
                next_id += 1;
                let trade = Trade {
                    symbol: symbol.clone(),
                    id: format!("{run}-{next_id}"),
                    ts_ms: now,
                    price: Decimal::new(cents, 2),
                    qty: Decimal::new(i64::try_from(rng.below(500) + 1).unwrap_or(1), 3),
                    side: None,
                };
                if tx
                    .send(FeedEvent::Trade {
                        exchange: EXCHANGE.into(),
                        trade,
                    })
                    .await
                    .is_err()
                {
                    return;
                }
            }
        }
    }
}

/// Plays a recorded file (one JSON trade per line) again and again, shifted to the present, at real pace.
async fn run_file(text: &str, tx: mpsc::Sender<FeedEvent>, cancel: CancellationToken) {
    let mut trades: Vec<Trade> = text
        .lines()
        .filter_map(|l| serde_json::from_str(l).ok())
        .collect();
    trades.sort_by_key(|t| t.ts_ms);
    let (Some(first), Some(last)) = (
        trades.first().map(|t| t.ts_ms),
        trades.last().map(|t| t.ts_ms),
    ) else {
        warn!("the replay file has no readable trades");
        return;
    };
    let span = (last - first + 1_000).max(1);
    info!(
        trades = trades.len(),
        "replay: recorded trades, not real-time prices"
    );
    let run = now_ms();
    let mut round: i64 = 0;
    loop {
        let offset = now_ms() - first;
        for t in &trades {
            let due = t.ts_ms + offset;
            let wait = due - now_ms();
            if wait > 0 {
                tokio::select! {
                    () = cancel.cancelled() => return,
                    () = tokio::time::sleep(Duration::from_millis(u64::try_from(wait).unwrap_or(0))) => {}
                }
            }
            let mut trade = t.clone();
            trade.ts_ms = due;
            trade.id = format!("{run}-{round}-{}", t.id);
            if tx
                .send(FeedEvent::Trade {
                    exchange: EXCHANGE.into(),
                    trade,
                })
                .await
                .is_err()
            {
                return;
            }
        }
        round += 1;
        tokio::select! {
            () = cancel.cancelled() => return,
            () = tokio::time::sleep(Duration::from_millis(u64::try_from(span - (last - first)).unwrap_or(0))) => {}
        }
    }
}

/// Plays a recorded file once, with its own times and ids, at about `rate` trades per second.
async fn run_file_fixed(
    text: &str,
    rate: u32,
    tx: mpsc::Sender<FeedEvent>,
    cancel: CancellationToken,
) {
    let mut trades: Vec<Trade> = text
        .lines()
        .filter_map(|l| serde_json::from_str(l).ok())
        .collect();
    trades.sort_by_key(|t| t.ts_ms);
    info!(
        trades = trades.len(),
        rate, "replay: recorded trades with their own times"
    );
    let per_chunk = usize::try_from((rate / 20).max(1)).unwrap_or(1);
    for chunk in trades.chunks(per_chunk) {
        for trade in chunk {
            if tx
                .send(FeedEvent::Trade {
                    exchange: EXCHANGE.into(),
                    trade: trade.clone(),
                })
                .await
                .is_err()
            {
                return;
            }
        }
        tokio::select! {
            () = cancel.cancelled() => return,
            () = tokio::time::sleep(Duration::from_millis(50)) => {}
        }
    }
}
