use std::collections::{BTreeMap, HashSet, VecDeque};

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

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
            dedupe_window: 1_000,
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
    /// Candles (interval, start) that a trade belonged to but could not be added to because they were
    /// already closed. Their stored rows are incomplete. Also set when the whole trade is `Late`.
    pub lost: Vec<(Interval, i64)>,
}

/// Everything a restart needs for one symbol: the open candles, the recent trade ids
/// (oldest first) and the clock. Save it in the same transaction as the candles.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct Snapshot {
    pub candles: Vec<Candle>,
    pub recent_ids: Vec<String>,
    /// The builder clock. Candles older than this (plus the allowance) are closed and stay closed.
    pub clock_ms: Option<i64>,
    /// For each candle length, the start of the newest candle that was closed. A closed candle is never
    /// opened again, even if the clock is pulled back.
    #[serde(default)]
    pub closed_through: Vec<(Interval, i64)>,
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
/// * Lateness is judged per candle length. A trade too late for its 1-second candle still goes into its
///   1-minute candle if that is open; the missing second is reported in `Outcome::lost`.
/// * The clock is the newest trade time seen, or the time given to [`CandleBuilder::close_due`], whichever is later.
///   A candle closes when `end + lateness <= clock`. A trade for a closed candle is rejected as `Late`.
/// * A repeated trade id is rejected as `Duplicate` (the last `dedupe_window` ids are kept).
/// * No candle is made up for a quiet interval. A gap stays a gap.
/// * A snapshot holds the open candles, the recent trade ids and the clock. After a restore the same
///   rules apply as if the process never stopped: a repeat is a `Duplicate`, an older trade inside the
///   allowance is merged, a trade for an already closed candle is `Late`.
#[derive(Debug, Clone)]
pub struct CandleBuilder {
    symbol: String,
    cfg: BuilderConfig,
    open: BTreeMap<(Interval, i64), Open>,
    seen: HashSet<String>,
    seen_order: VecDeque<String>,
    clock_ms: i64,
    seq: u64,
    closed_through: BTreeMap<Interval, i64>,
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
            closed_through: BTreeMap::new(),
        }
    }

    /// Continues from candles saved at shutdown.
    pub fn restore(symbol: impl Into<String>, cfg: BuilderConfig, snapshot: Snapshot) -> Self {
        let mut builder = Self::new(symbol, cfg);
        for candle in snapshot.candles.iter().cloned() {
            if candle.symbol != builder.symbol {
                continue;
            }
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
        if let Some(clock) = snapshot.clock_ms {
            builder.clock_ms = builder.clock_ms.max(clock);
        }
        for id in &snapshot.recent_ids {
            builder.remember(id);
        }
        for (interval, start) in &snapshot.closed_through {
            builder.closed_through.insert(*interval, *start);
        }
        builder
    }

    /// Never let the clock be ahead of `max_ms`. Used after a restore, so a saved clock that was too
    /// far ahead cannot make every new trade late.
    pub fn clamp_clock(&mut self, max_ms: i64) {
        if self.clock_ms != i64::MIN {
            self.clock_ms = self.clock_ms.min(max_ms);
        }
    }

    /// Moves the clock back to `to_ms` if it is ahead of it. Used when the feed turned out to be behind
    /// the clock (the clock ran ahead of the trades). Candles that were already closed stay closed:
    /// trades for them are lost, not written over the stored candle.
    pub fn pull_clock_back(&mut self, to_ms: i64) {
        if self.clock_ms > to_ms {
            self.clock_ms = to_ms;
        }
    }

    pub fn symbol(&self) -> &str {
        &self.symbol
    }

    /// The open candles now. Call at shutdown and save them.
    pub fn snapshot(&self) -> Snapshot {
        Snapshot {
            candles: self.open.values().map(|o| o.candle.clone()).collect(),
            recent_ids: self.seen_order.iter().cloned().collect(),
            clock_ms: (self.clock_ms != i64::MIN).then_some(self.clock_ms),
            closed_through: self.closed_through.iter().map(|(i, s)| (*i, *s)).collect(),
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
        if self.seen.contains(&trade.id) {
            out.rejected = Some(Rejected::Duplicate);
            return out;
        }
        // Lateness is judged for each candle length on its own: a trade that is too late for its
        // 1-second candle can still belong in the 1-minute candle that is still open.
        let mut usable: Vec<Interval> = Vec::new();
        for interval in Interval::ALL {
            let start = interval.bucket_start(trade.ts_ms);
            let already_closed = self
                .closed_through
                .get(&interval)
                .is_some_and(|c| start <= *c);
            if already_closed || start + interval.millis() + self.cfg.lateness_ms <= self.clock_ms {
                out.lost.push((interval, start));
                continue;
            }
            if let Some(open) = self.open.get(&(interval, start)) {
                if open.candle.volume.checked_add(trade.qty).is_none() {
                    out.rejected = Some(Rejected::Invalid);
                    out.lost.clear();
                    return out;
                }
            }
            usable.push(interval);
        }
        if usable.is_empty() {
            out.rejected = Some(Rejected::Late);
            return out;
        }

        self.remember(&trade.id);
        self.seq += 1;
        let seq = self.seq;
        for interval in usable {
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
        for c in &closed {
            let slot = self.closed_through.entry(c.interval).or_insert(c.open_ms);
            *slot = (*slot).max(c.open_ms);
        }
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
