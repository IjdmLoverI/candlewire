use std::collections::{BTreeMap, HashSet, VecDeque};

use rust_decimal::Decimal;

use crate::model::{Candle, Interval, Trade};

/// Tuning for [`CandleBuilder`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BuilderConfig {
    /// How long after its end a candle stays open for late trades.
    pub lateness_ms: i64,
    /// How many recent trade ids are remembered to drop repeats.
    pub dedupe_window: usize,
}

impl Default for BuilderConfig {
    fn default() -> Self {
        Self {
            lateness_ms: 2_000,
            dedupe_window: 10_000,
        }
    }
}

/// Why a trade was not used. The caller counts every rejection; nothing is silent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Rejected {
    /// The same trade id was already seen.
    Duplicate,
    /// Its candle is already closed (older than the lateness allowance).
    Late,
    /// Not newer than what a restored candle already holds, so it may be a repeat from before the restart.
    Replayed,
    /// Wrong symbol, zero or negative price, negative size, bad time, or a number too big to add.
    Invalid,
}

/// What one trade did.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Outcome {
    /// Candles this trade changed, in their new state. For live feeds.
    pub updated: Vec<Candle>,
    /// Candles that became final because time moved on. For storage.
    pub closed: Vec<Candle>,
    pub rejected: Option<Rejected>,
}

/// The open candles of one symbol, for a restart.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Snapshot {
    pub candles: Vec<Candle>,
}

#[derive(Debug, Clone)]
struct Open {
    candle: Candle,
    first_seq: u64,
    last_seq: u64,
}

/// Builds 1-second and 1-minute candles for one symbol.
///
/// Rules (also in `docs/design.md`):
/// * A candle belongs to the interval that holds the trade's exchange timestamp.
/// * Open is the earliest trade of the candle and close the latest, by (timestamp, arrival order).
///   Trades may arrive out of order inside the allowance and the result is the same.
/// * The clock is the newest trade time seen, or the time given to [`CandleBuilder::close_due`], whichever is later.
///   A candle closes when `end + lateness <= clock`. A trade for a closed candle is rejected as `Late`.
/// * A repeated trade id is rejected as `Duplicate` (the last `dedupe_window` ids are kept).
/// * No candle is made up for a quiet interval. A gap stays a gap.
/// * After a restore, trades not newer than the newest restored trade are rejected as `Replayed`.
#[derive(Debug, Clone)]
pub struct CandleBuilder {
    symbol: String,
    cfg: BuilderConfig,
    open: BTreeMap<(Interval, i64), Open>,
    seen: HashSet<String>,
    seen_order: VecDeque<String>,
    clock_ms: i64,
    seq: u64,
    floor_ms: i64,
}

impl CandleBuilder {
    pub fn new(symbol: impl Into<String>, cfg: BuilderConfig) -> Self {
        Self {
            symbol: symbol.into(),
            cfg,
            open: BTreeMap::new(),
            seen: HashSet::new(),
            seen_order: VecDeque::new(),
            clock_ms: i64::MIN,
            seq: 0,
            floor_ms: i64::MIN,
        }
    }

    /// Continues from candles saved at shutdown.
    pub fn restore(symbol: impl Into<String>, cfg: BuilderConfig, snapshot: Snapshot) -> Self {
        let mut builder = Self::new(symbol, cfg);
        for candle in snapshot.candles {
            if candle.symbol != builder.symbol {
                continue;
            }
            builder.floor_ms = builder.floor_ms.max(candle.last_ts_ms);
            builder.clock_ms = builder.clock_ms.max(candle.last_ts_ms);
            builder.open.insert(
                (candle.interval, candle.open_ms),
                Open {
                    candle,
                    first_seq: 0,
                    last_seq: 0,
                },
            );
        }
        builder
    }

    pub fn symbol(&self) -> &str {
        &self.symbol
    }

    /// The open candles now. Call at shutdown and save them.
    pub fn snapshot(&self) -> Snapshot {
        Snapshot {
            candles: self.open.values().map(|o| o.candle.clone()).collect(),
        }
    }

    pub fn on_trade(&mut self, trade: &Trade) -> Outcome {
        let mut out = Outcome::default();
        if trade.symbol != self.symbol
            || trade.ts_ms <= 0
            || trade.price <= Decimal::ZERO
            || trade.qty < Decimal::ZERO
        {
            out.rejected = Some(Rejected::Invalid);
            return out;
        }
        if trade.ts_ms <= self.floor_ms {
            out.rejected = Some(Rejected::Replayed);
            return out;
        }
        if self.seen.contains(&trade.id) {
            out.rejected = Some(Rejected::Duplicate);
            return out;
        }
        // Check every interval first, so a trade is used everywhere or nowhere.
        for interval in Interval::ALL {
            let start = interval.bucket_start(trade.ts_ms);
            if start + interval.millis() + self.cfg.lateness_ms <= self.clock_ms {
                out.rejected = Some(Rejected::Late);
                return out;
            }
            if let Some(open) = self.open.get(&(interval, start)) {
                if open.candle.volume.checked_add(trade.qty).is_none() {
                    out.rejected = Some(Rejected::Invalid);
                    return out;
                }
            }
        }

        self.remember(&trade.id);
        self.seq += 1;
        let seq = self.seq;
        for interval in Interval::ALL {
            let start = interval.bucket_start(trade.ts_ms);
            let symbol = &self.symbol;
            let entry = self.open.entry((interval, start)).or_insert_with(|| Open {
                candle: Candle {
                    symbol: symbol.clone(),
                    interval,
                    open_ms: start,
                    open: trade.price,
                    high: trade.price,
                    low: trade.price,
                    close: trade.price,
                    volume: Decimal::ZERO,
                    trades: 0,
                    first_ts_ms: trade.ts_ms,
                    last_ts_ms: trade.ts_ms,
                },
                first_seq: seq,
                last_seq: seq,
            });
            let c = &mut entry.candle;
            if (trade.ts_ms, seq) < (c.first_ts_ms, entry.first_seq) {
                c.open = trade.price;
                c.first_ts_ms = trade.ts_ms;
                entry.first_seq = seq;
            }
            if (trade.ts_ms, seq) >= (c.last_ts_ms, entry.last_seq) {
                c.close = trade.price;
                c.last_ts_ms = trade.ts_ms;
                entry.last_seq = seq;
            }
            c.high = c.high.max(trade.price);
            c.low = c.low.min(trade.price);
            c.volume = c.volume.checked_add(trade.qty).unwrap_or(c.volume);
            c.trades = c.trades.saturating_add(1);
            out.updated.push(c.clone());
        }
        self.clock_ms = self.clock_ms.max(trade.ts_ms);
        out.closed = self.take_closed();
        out
    }

    /// Moves the clock forward without a trade, so quiet candles close. `now_ms` is Unix milliseconds.
    pub fn close_due(&mut self, now_ms: i64) -> Vec<Candle> {
        self.clock_ms = self.clock_ms.max(now_ms);
        self.take_closed()
    }

    fn take_closed(&mut self) -> Vec<Candle> {
        let lateness = self.cfg.lateness_ms;
        let clock = self.clock_ms;
        let due: Vec<(Interval, i64)> = self
            .open
            .keys()
            .filter(|(interval, start)| start + interval.millis() + lateness <= clock)
            .copied()
            .collect();
        let mut closed: Vec<Candle> = due
            .into_iter()
            .filter_map(|key| self.open.remove(&key))
            .map(|o| o.candle)
            .collect();
        closed.sort_by_key(|c| (c.open_ms, c.interval));
        closed
    }

    fn remember(&mut self, id: &str) {
        if self.cfg.dedupe_window == 0 {
            return;
        }
        if self.seen.insert(id.to_owned()) {
            self.seen_order.push_back(id.to_owned());
        }
        while self.seen_order.len() > self.cfg.dedupe_window {
            if let Some(old) = self.seen_order.pop_front() {
                self.seen.remove(&old);
            }
        }
    }
}
