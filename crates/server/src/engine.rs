//! The engine turns feed events into candles. It owns one [`CandleBuilder`] per (exchange, symbol),
//! collects what must be saved, and hands it out in batches.
//!
//! [`Engine`] itself is plain synchronous code, so tests drive it with fake time.
//! [`run_engine`] wraps it in a Tokio task. The database is written by a separate task
//! ([`run_writer`]), so a slow or dead database never stops the engine from reading trades.

use std::collections::{HashMap, HashSet, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use candlewire_core::{BuilderConfig, Candle, CandleBuilder, Interval, Rejected, Snapshot};
use serde::Serialize;
use tokio::sync::{broadcast, mpsc};
use tokio::time::{interval, timeout, MissedTickBehavior};
use tracing::{error, info, warn};

use crate::feed::FeedEvent;
use crate::metrics;
use crate::now_ms;
use crate::status::Status;
use crate::store::Store;

/// A candle together with the exchange it came from.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct ExCandle {
    pub exchange: String,
    #[serde(flatten)]
    pub candle: Candle,
    /// `false` while the candle can still change.
    pub closed: bool,
    /// `true` when a trade for this candle arrived too late and is missing from it.
    pub incomplete: bool,
}

impl ExCandle {
    pub fn new(exchange: impl Into<String>, candle: Candle, closed: bool) -> Self {
        Self {
            exchange: exchange.into(),
            candle,
            closed,
            incomplete: false,
        }
    }
}

/// A period with no data, kept so the API can say "nothing here" instead of showing a flat line.
/// While an outage lasts the row is written again and again with a later `to_ms`.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct GapRow {
    pub exchange: String,
    pub symbol: String,
    pub from_ms: i64,
    pub to_ms: i64,
    pub reason: String,
}

type SeriesKey = (String, String);
type CandleKey = (String, String, Interval, i64);

/// Everything to write in one database transaction.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Batch {
    pub candles: Vec<ExCandle>,
    pub gaps: Vec<GapRow>,
    pub states: Vec<(String, String, Snapshot)>,
    /// When each exchange feed was last known to be alive.
    pub alive: Vec<(String, i64)>,
    /// Candles that lost a late trade.
    pub incomplete: Vec<CandleKey>,
    /// True only for the last batch of a clean stop. A start that finds no clean stop knows it was a crash.
    pub clean_stop: bool,
}

impl Batch {
    /// Cuts the batch into batches of one row each (used to find the row the database refuses).
    pub fn into_singles(self) -> Vec<Batch> {
        let mut out = Vec::new();
        for c in self.candles {
            out.push(Batch {
                candles: vec![c],
                ..Batch::default()
            });
        }
        for g in self.gaps {
            out.push(Batch {
                gaps: vec![g],
                ..Batch::default()
            });
        }
        for s in self.states {
            out.push(Batch {
                states: vec![s],
                ..Batch::default()
            });
        }
        for a in self.alive {
            out.push(Batch {
                alive: vec![a],
                ..Batch::default()
            });
        }
        for i in self.incomplete {
            out.push(Batch {
                incomplete: vec![i],
                ..Batch::default()
            });
        }
        out
    }

    pub fn is_empty(&self) -> bool {
        self.candles.is_empty()
            && self.gaps.is_empty()
            && self.states.is_empty()
            && self.alive.is_empty()
            && self.incomplete.is_empty()
    }

    /// Puts `newer` on top of `self`: the newest version of each candle, gap, state and time wins.
    pub fn merge(&mut self, newer: Batch) {
        let mut candles: HashMap<CandleKey, ExCandle> = HashMap::new();
        for c in self.candles.drain(..).chain(newer.candles) {
            candles.insert(
                (
                    c.exchange.clone(),
                    c.candle.symbol.clone(),
                    c.candle.interval,
                    c.candle.open_ms,
                ),
                c,
            );
        }
        self.candles = candles.into_values().collect();
        let mut gaps: HashMap<(String, String, i64), GapRow> = HashMap::new();
        for g in self.gaps.drain(..).chain(newer.gaps) {
            gaps.insert((g.exchange.clone(), g.symbol.clone(), g.from_ms), g);
        }
        self.gaps = gaps.into_values().collect();
        let mut states: HashMap<SeriesKey, Snapshot> = HashMap::new();
        for (e, s, snap) in self.states.drain(..).chain(newer.states) {
            states.insert((e, s), snap);
        }
        self.states = states
            .into_iter()
            .map(|((e, s), snap)| (e, s, snap))
            .collect();
        let alive: HashMap<String, i64> = self.alive.drain(..).chain(newer.alive).collect();
        self.alive = alive.into_iter().collect();
        self.clean_stop = newer.clean_stop;
        let marks: HashSet<CandleKey> = self.incomplete.drain(..).chain(newer.incomplete).collect();
        self.incomplete = marks.into_iter().collect();
    }

    /// Keeps at most about `max` candles when the database has been away for long: all open candles
    /// first, then the newest closed ones. The oldest closed candles are dropped, and a gap row per
    /// series says which time is missing, so it cannot be mistaken for a quiet market.
    pub fn trim(&mut self, max: usize) {
        if self.candles.len() <= max {
            return;
        }
        let (open, mut closed): (Vec<ExCandle>, Vec<ExCandle>) =
            self.candles.drain(..).partition(|c| !c.closed);
        closed.sort_by_key(|c| std::cmp::Reverse(c.candle.open_ms));
        let keep = max.saturating_sub(open.len()).min(closed.len());
        let dropped = closed.split_off(keep);
        let mut spans: HashMap<SeriesKey, (i64, i64)> = HashMap::new();
        for c in &dropped {
            let end = c.candle.open_ms + c.candle.interval.millis();
            let span = spans
                .entry((c.exchange.clone(), c.candle.symbol.clone()))
                .or_insert((c.candle.open_ms, end));
            span.0 = span.0.min(c.candle.open_ms);
            span.1 = span.1.max(end);
        }
        for ((exchange, symbol), (from_ms, to_ms)) in spans {
            self.gaps.push(GapRow {
                exchange,
                symbol,
                from_ms,
                to_ms,
                reason: "candles dropped: the database was away for too long".into(),
            });
        }
        error!(dropped = dropped.len(), "the database is away for too long; the oldest closed candles were dropped and marked as gaps");
        self.candles = open;
        self.candles.extend(closed);
    }
}

/// Engine settings beyond the candle rules.
#[derive(Debug, Clone, Copy)]
pub struct EngineConfig {
    pub builder: BuilderConfig,
    /// Trades stamped further ahead than this (against the exchange clock estimate) are refused.
    pub max_future_ms: i64,
    /// After a (re)connect, quiet candles are not closed by the wall clock for this long, so the
    /// trades the exchange repeats on subscribe can still be read.
    pub settle_ms: i64,
    /// Close quiet candles by the wall clock. Turn off when replaying recorded history, where only
    /// the times of the trades may move the clock.
    pub wall_clock: bool,
}

impl Default for EngineConfig {
    fn default() -> Self {
        Self {
            builder: BuilderConfig::default(),
            max_future_ms: 10_000,
            settle_ms: 3_000,
            wall_clock: true,
        }
    }
}

/// Estimates how far the host clock is ahead of the exchange clock: the median of the last
/// (arrival time - trade time) of trades that were new and read outside the settling window after a
/// connect. A median is not moved by one odd trade. Used only to close quiet candles on time and to
/// pull a saved clock back; it never decides whether a trade is refused.
#[derive(Debug, Default)]
struct Offset {
    samples: VecDeque<i64>,
}

impl Offset {
    fn sample(&mut self, latency_ms: i64, max_future_ms: i64) {
        if (-max_future_ms..=600_000).contains(&latency_ms) {
            self.samples.push_back(latency_ms);
            if self.samples.len() > 31 {
                self.samples.pop_front();
            }
        }
    }

    fn get(&self) -> Option<i64> {
        if self.samples.len() < 2 {
            return None;
        }
        let mut sorted: Vec<i64> = self.samples.iter().copied().collect();
        sorted.sort_unstable();
        Some(sorted[sorted.len() / 2])
    }
}

#[derive(Debug, Default)]
struct Link {
    connected: bool,
    settle_until_ms: i64,
}

pub struct Engine {
    cfg: EngineConfig,
    builders: HashMap<SeriesKey, CandleBuilder>,
    restored: HashMap<SeriesKey, Snapshot>,
    dirty_series: HashSet<SeriesKey>,
    pending: HashMap<CandleKey, ExCandle>,
    incomplete: HashSet<CandleKey>,
    gaps: Vec<GapRow>,
    /// Outages that have not ended: (exchange, symbol) -> start.
    open_gaps: HashMap<SeriesKey, (i64, String)>,
    links: HashMap<String, Link>,
    offsets: HashMap<String, Offset>,
    alive: HashMap<String, i64>,
    live: Option<broadcast::Sender<ExCandle>>,
    status: Option<Arc<Status>>,
    window: (u64, u64, i64),
}

impl Engine {
    /// `restored` are the saved snapshots from the database, if any.
    pub fn new(
        builder: BuilderConfig,
        restored: HashMap<SeriesKey, Snapshot>,
        live: Option<broadcast::Sender<ExCandle>>,
    ) -> Self {
        Self::with_config(
            EngineConfig {
                builder,
                ..EngineConfig::default()
            },
            restored,
            live,
        )
    }

    pub fn with_config(
        cfg: EngineConfig,
        restored: HashMap<SeriesKey, Snapshot>,
        live: Option<broadcast::Sender<ExCandle>>,
    ) -> Self {
        Self {
            cfg,
            builders: HashMap::new(),
            restored,
            dirty_series: HashSet::new(),
            pending: HashMap::new(),
            incomplete: HashSet::new(),
            gaps: Vec::new(),
            open_gaps: HashMap::new(),
            links: HashMap::new(),
            offsets: HashMap::new(),
            alive: HashMap::new(),
            live,
            status: None,
            window: (0, 0, 0),
        }
    }

    /// Reports connection state and last trade time to `status`.
    pub fn with_status(mut self, status: Arc<Status>) -> Self {
        self.status = Some(status);
        self
    }

    /// Call once at start with the saved "last alive" times. If a feed was away for longer than the
    /// lateness allowance, an outage starts now for all its symbols and lasts until the feed answers again.
    pub fn resume(&mut self, alive: HashMap<String, (i64, bool)>, now_ms: i64) {
        let threshold = self.cfg.builder.lateness_ms;
        for (exchange, (at, clean)) in &alive {
            // After a crash there is always a gap, however fast the restart was: up to a second of
            // trades after the last write is gone. After a clean stop only a long stop is a gap.
            let reason = if !clean {
                Some("restart after a crash")
            } else if now_ms - at > threshold {
                Some("restart")
            } else {
                None
            };
            if let Some(reason) = reason {
                let symbols: Vec<String> = self
                    .restored
                    .keys()
                    .filter(|(e, _)| e == exchange)
                    .map(|(_, s)| s.clone())
                    .collect();
                for symbol in symbols {
                    self.begin_gap(exchange, &symbol, *at, reason);
                }
            }
            self.links.entry(exchange.clone()).or_default().connected = false;
        }
        self.alive = alive.into_iter().map(|(e, (t, _))| (e, t)).collect();
    }

    fn begin_gap(&mut self, exchange: &str, symbol: &str, from_ms: i64, reason: &str) {
        let key = (exchange.to_owned(), symbol.to_owned());
        if self.open_gaps.contains_key(&key) {
            return;
        }
        metrics::get().gaps.inc();
        self.open_gaps.insert(key, (from_ms, reason.to_owned()));
        self.gaps.push(GapRow {
            exchange: exchange.to_owned(),
            symbol: symbol.to_owned(),
            from_ms,
            to_ms: from_ms,
            reason: reason.to_owned(),
        });
    }

    /// Ends the outage of one symbol: its subscription was acknowledged, or a trade arrived.
    fn end_gap(&mut self, exchange: &str, symbol: &str, at_ms: i64) {
        if let Some((from_ms, reason)) = self
            .open_gaps
            .remove(&(exchange.to_owned(), symbol.to_owned()))
        {
            self.gaps.push(GapRow {
                exchange: exchange.to_owned(),
                symbol: symbol.to_owned(),
                from_ms,
                to_ms: at_ms.max(from_ms),
                reason,
            });
        }
    }

    fn exchange_now(&self, exchange: &str, wall_ms: i64) -> i64 {
        wall_ms
            - self
                .offsets
                .get(exchange)
                .and_then(Offset::get)
                .unwrap_or(0)
    }

    fn builder(&mut self, exchange: &str, symbol: &str, wall_ms: i64) -> &mut CandleBuilder {
        let key = (exchange.to_owned(), symbol.to_owned());
        let cfg = self.cfg.builder;
        let ceiling = self.exchange_now(exchange, wall_ms) + self.cfg.max_future_ms;
        let restored = &mut self.restored;
        self.builders
            .entry(key.clone())
            .or_insert_with(|| match restored.remove(&key) {
                Some(snapshot) => {
                    let mut b = CandleBuilder::restore(symbol, cfg, snapshot);
                    // A saved clock that is ahead of the real time must not make new trades late.
                    b.clamp_clock(ceiling);
                    b
                }
                None => CandleBuilder::new(symbol, cfg),
            })
    }

    fn push(&mut self, exchange: &str, candle: Candle, closed: bool) {
        let key = (
            exchange.to_owned(),
            candle.symbol.clone(),
            candle.interval,
            candle.open_ms,
        );
        let item = ExCandle::new(exchange, candle, closed);
        if let Some(live) = &self.live {
            // No receiver is fine; a slow receiver is handled by the channel itself.
            let _ = live.send(item.clone());
        }
        self.pending
            .entry(key)
            .and_modify(|old| {
                if !old.closed || closed {
                    *old = item.clone();
                }
            })
            .or_insert(item);
    }

    pub fn on_event(&mut self, event: FeedEvent) {
        self.on_event_at(event, now_ms());
    }

    /// Handles one event. `wall_ms` is the host clock now.
    pub fn on_event_at(&mut self, event: FeedEvent, wall_ms: i64) {
        match event {
            FeedEvent::Trade { exchange, trade } => self.on_trade(exchange, trade, wall_ms),
            FeedEvent::Subscribed { exchange, symbol } => {
                if let Some(status) = &self.status {
                    status.subscribed(&exchange, &symbol);
                }
                self.end_gap(&exchange, &symbol, wall_ms);
            }
            FeedEvent::SourceError { exchange, text } => {
                metrics::get().source_errors.inc();
                if let Some(status) = &self.status {
                    status.error(&exchange, &text);
                }
            }
            FeedEvent::Missed {
                exchange,
                symbol,
                count,
                from_ms,
                to_ms,
            } => {
                metrics::get().missed_trades.add(count);
                metrics::get().gaps.inc();
                warn!(%exchange, %symbol, count, "the exchange skipped trades (seen by its heartbeat)");
                self.gaps.push(GapRow {
                    exchange,
                    symbol,
                    from_ms,
                    to_ms,
                    reason: format!("{count} trades missed"),
                });
            }
            FeedEvent::Disconnected {
                exchange,
                symbols,
                at_ms,
                ..
            } => {
                metrics::get().reconnects.inc();
                if let Some(status) = &self.status {
                    status.disconnected(&exchange, at_ms);
                }
                self.links.entry(exchange.clone()).or_default().connected = false;
                for symbol in symbols {
                    self.begin_gap(&exchange, &symbol, at_ms, "disconnected");
                }
            }
            FeedEvent::Connected { exchange, at_ms } => {
                if let Some(status) = &self.status {
                    status.connected(&exchange, at_ms);
                }
                let link = self.links.entry(exchange.clone()).or_default();
                link.connected = true;
                link.settle_until_ms = wall_ms + self.cfg.settle_ms;
                self.alive.insert(exchange.clone(), wall_ms);
                if let Some(status) = &self.status {
                    status.clear_error(&exchange);
                }
            }
        }
    }

    fn on_trade(&mut self, exchange: String, trade: candlewire_core::Trade, wall_ms: i64) {
        let max_future = self.cfg.max_future_ms;
        // Refused only against the host clock. A trade ahead of it is a wrong stamp or a wrong clock.
        if trade.ts_ms > wall_ms + max_future {
            metrics::get().rejected_future.inc();
            if let Some(status) = &self.status {
                status.refused(&exchange);
            }
            warn!(%exchange, symbol = %trade.symbol, ahead_ms = trade.ts_ms - wall_ms, "trade stamped in the future, refused (is the host clock right?)");
            return;
        }
        if let Some(status) = &self.status {
            status.trade(&exchange, trade.ts_ms);
        }
        let symbol = trade.symbol.clone();
        let outcome = self.builder(&exchange, &symbol, wall_ms).on_trade(&trade);
        let m = metrics::get();
        if outcome.rejected.is_none() {
            self.end_gap(&exchange, &symbol, wall_ms);
            if let Some(status) = &self.status {
                status.used(&exchange, wall_ms);
            }
            // Sample the clock offset only from new trades read in normal running, not from the
            // trades an exchange repeats right after a connect.
            let settling = self
                .links
                .get(&exchange)
                .is_some_and(|l| wall_ms < l.settle_until_ms);
            if !settling {
                self.offsets
                    .entry(exchange.clone())
                    .or_default()
                    .sample(wall_ms - trade.ts_ms, max_future);
            }
        }
        self.window.1 += 1;
        match outcome.rejected {
            None => m.trades.inc(),
            Some(Rejected::Duplicate) => m.rejected_duplicate.inc(),
            Some(Rejected::Late) => {
                m.rejected_late.inc();
                self.window.0 += 1;
            }
            Some(Rejected::Invalid) => m.rejected_invalid.inc(),
        }
        for (interval, open_ms) in &outcome.lost {
            m.late_dropped.inc();
            self.incomplete
                .insert((exchange.clone(), symbol.clone(), *interval, *open_ms));
        }
        if outcome.rejected.is_none() {
            self.dirty_series.insert((exchange.clone(), symbol));
        }
        for c in outcome.updated {
            self.push(&exchange, c, false);
        }
        for c in outcome.closed {
            self.push(&exchange, c, true);
        }
    }

    /// Closes candles of quiet markets by the exchange's clock (host clock minus the measured offset).
    /// Skipped for a feed that is down or has just reconnected. `wall_ms` is Unix milliseconds.
    pub fn tick(&mut self, wall_ms: i64) {
        if !self.cfg.wall_clock {
            return;
        }
        let mut closed: Vec<(String, Candle)> = Vec::new();
        let links = &self.links;
        let offsets = &self.offsets;
        for ((exchange, _), builder) in &mut self.builders {
            let held = links
                .get(exchange)
                .is_some_and(|l| !l.connected || wall_ms < l.settle_until_ms);
            if held {
                continue;
            }
            let now = wall_ms - offsets.get(exchange).and_then(Offset::get).unwrap_or(0);
            for c in builder.close_due(now) {
                closed.push((exchange.clone(), c));
            }
        }
        for (exchange, c) in closed {
            self.dirty_series
                .insert((exchange.clone(), c.symbol.clone()));
            self.push(&exchange, c, true);
        }
    }

    /// Once a second: extends open outages, records that connected feeds are alive, watches the late share.
    pub fn housekeeping(&mut self, wall_ms: i64) {
        if let Some(status) = &self.status {
            status.beat(wall_ms);
        }
        for ((exchange, symbol), (from_ms, reason)) in &self.open_gaps {
            self.gaps.push(GapRow {
                exchange: exchange.clone(),
                symbol: symbol.clone(),
                from_ms: *from_ms,
                to_ms: wall_ms,
                reason: reason.clone(),
            });
        }
        for (exchange, link) in &self.links {
            if link.connected {
                self.alive.insert(exchange.clone(), wall_ms);
            }
        }
        if wall_ms - self.window.2 >= 60_000 {
            let (late, total, _) = self.window;
            if late > 10 && late * 20 > total {
                warn!(late, total, "many trades arrive too late; the host clock may be wrong or the engine is overloaded");
            }
            self.window = (0, 0, wall_ms);
        }
    }

    pub fn pending_len(&self) -> usize {
        self.pending.len()
    }

    /// Takes what changed since the last call. Snapshots are included for every series that changed,
    /// so the database always holds candles and the state that produced them together.
    pub fn take_batch(&mut self) -> Batch {
        let mut states = Vec::new();
        for key in self.dirty_series.drain() {
            if let Some(b) = self.builders.get(&key) {
                states.push((key.0, key.1, b.snapshot()));
            }
        }
        Batch {
            candles: self.pending.drain().map(|(_, v)| v).collect(),
            gaps: dedupe_gaps(std::mem::take(&mut self.gaps)),
            states,
            alive: self.alive.iter().map(|(e, t)| (e.clone(), *t)).collect(),
            incomplete: self.incomplete.drain().collect(),
            clean_stop: false,
        }
    }

    /// The last batch at a clean stop: open candles and states of every series. Nothing is closed early.
    pub fn final_batch(&mut self, wall_ms: i64) -> Batch {
        self.housekeeping(wall_ms);
        for key in self.builders.keys() {
            self.dirty_series.insert(key.clone());
        }
        for ((exchange, _), b) in &self.builders {
            for c in b.snapshot().candles {
                let key = (exchange.clone(), c.symbol.clone(), c.interval, c.open_ms);
                self.pending
                    .entry(key)
                    .or_insert(ExCandle::new(exchange.clone(), c, false));
            }
        }
        let mut batch = self.take_batch();
        batch.clean_stop = true;
        batch
    }
}

/// Why a write failed. A temporary error (the database is away or slow) is worth retrying. A permanent
/// one (the database refuses the data itself) never succeeds, however often it is retried.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SinkError {
    Temporary(String),
    Permanent(String),
}

type SinkFuture<'a> = Pin<Box<dyn Future<Output = Result<(), SinkError>> + Send + 'a>>;

/// Where batches go. The real one is [`Store`]; tests use one that can fail and stall.
pub trait BatchSink: Send + Sync {
    fn write<'a>(&'a self, batch: &'a Batch) -> SinkFuture<'a>;
}

impl BatchSink for Store {
    fn write<'a>(&'a self, batch: &'a Batch) -> SinkFuture<'a> {
        Box::pin(async move {
            self.write_batch(batch).await.map_err(|e| {
                if e.is_permanent() {
                    SinkError::Permanent(e.to_string())
                } else {
                    SinkError::Temporary(e.to_string())
                }
            })
        })
    }
}

/// How long one database write may take, and how long to wait before trying again.
#[derive(Debug, Clone, Copy)]
pub struct WriterConfig {
    pub write_timeout: Duration,
    pub retry_pause: Duration,
    /// Attempts for the last batch after shutdown began.
    pub final_attempts: u32,
}

impl Default for WriterConfig {
    fn default() -> Self {
        Self {
            write_timeout: Duration::from_secs(10),
            retry_pause: Duration::from_secs(1),
            final_attempts: 3,
        }
    }
}

const MAX_WAITING_CANDLES: usize = 200_000;

/// Writes batches one at a time. A failed or slow write is retried while the engine keeps running.
/// A permanent error is not retried: the batch is cut into single rows, the rows the database
/// refuses are logged and counted and dropped, and everything else goes in.
/// Returns `false` if the last batch could not be written, or if any row had to be dropped.
pub async fn run_writer(
    sink: Arc<dyn BatchSink>,
    mut rx: mpsc::Receiver<Batch>,
    cfg: WriterConfig,
) -> bool {
    let mut refused_any = false;
    while let Some(batch) = rx.recv().await {
        let mut attempts_after_close = 0;
        loop {
            match timeout(cfg.write_timeout, sink.write(&batch)).await {
                Ok(Ok(())) => break,
                Ok(Err(SinkError::Permanent(e))) => {
                    warn!(error = %e, "the database refuses part of a batch; writing it row by row");
                    refused_any |= write_row_by_row(&*sink, batch, cfg).await;
                    break;
                }
                Ok(Err(SinkError::Temporary(e))) => warn!(error = %e, "database write failed"),
                Err(_) => warn!(timeout = ?cfg.write_timeout, "database write timed out"),
            }
            metrics::get().write_errors.inc();
            if rx.is_closed() {
                attempts_after_close += 1;
                if attempts_after_close >= cfg.final_attempts {
                    error!("the last batch could not be written");
                    return false;
                }
            }
            tokio::time::sleep(cfg.retry_pause).await;
        }
    }
    !refused_any
}

/// Writes each row of a batch on its own. Returns true if any row was refused for good.
async fn write_row_by_row(sink: &dyn BatchSink, batch: Batch, cfg: WriterConfig) -> bool {
    let mut refused = false;
    for single in batch.into_singles() {
        let mut tries = 0;
        loop {
            match timeout(cfg.write_timeout, sink.write(&single)).await {
                Ok(Ok(())) => break,
                Ok(Err(SinkError::Permanent(e))) => {
                    metrics::get().rows_refused.inc();
                    error!(error = %e, row = ?single, "a row was refused by the database and dropped");
                    refused = true;
                    break;
                }
                _ => {
                    tries += 1;
                    if tries >= 5 {
                        metrics::get().rows_refused.inc();
                        error!(row = ?single, "a row could not be written after several tries and was dropped");
                        refused = true;
                        break;
                    }
                    tokio::time::sleep(cfg.retry_pause).await;
                }
            }
        }
    }
    refused
}

/// Runs the engine until the feed channel closes, then writes a last batch through the writer.
/// Returns `false` if the last write failed.
pub async fn run_engine(
    mut engine: Engine,
    mut rx: mpsc::Receiver<FeedEvent>,
    sink: Option<Arc<dyn BatchSink>>,
    writer_cfg: WriterConfig,
) -> bool {
    let mut tick = interval(Duration::from_millis(250));
    tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut flush = interval(Duration::from_secs(1));
    flush.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let (wtx, wrx) = mpsc::channel::<Batch>(1);
    let writer = sink.map(|s| tokio::spawn(run_writer(s, wrx, writer_cfg)));
    let mut backlog = Batch::default();
    let has_writer = writer.is_some();

    loop {
        tokio::select! {
            event = rx.recv() => match event {
                Some(event) => {
                    engine.on_event(event);
                    if engine.pending_len() >= 500 {
                        hand_over(&mut engine, &mut backlog, &wtx, has_writer);
                    }
                }
                None => break,
            },
            // The wall clock only moves candles when the queue is empty: after a stall the queued
            // trades must be read first, or they would all look late.
            _ = tick.tick() => if rx.is_empty() { engine.tick(now_ms()) },
            _ = flush.tick() => {
                engine.housekeeping(now_ms());
                hand_over(&mut engine, &mut backlog, &wtx, has_writer);
            }
        }
    }

    let last = engine.final_batch(now_ms());
    backlog.merge(last);
    let mut ok = true;
    if has_writer {
        // The writer takes the last batch when it is done with an earlier one. If the database is
        // dead it never is, so do not wait for ever.
        let sent = timeout(
            Duration::from_secs(20),
            wtx.send(std::mem::take(&mut backlog)),
        )
        .await;
        if !matches!(sent, Ok(Ok(()))) {
            ok = false;
        }
    }
    drop(wtx);
    if let Some(w) = writer {
        ok &= w.await.unwrap_or(false);
    }
    info!(ok, "engine stopped");
    ok
}

/// Moves what changed into the backlog and offers it to the writer without waiting.
fn hand_over(
    engine: &mut Engine,
    backlog: &mut Batch,
    wtx: &mpsc::Sender<Batch>,
    has_writer: bool,
) {
    backlog.merge(engine.take_batch());
    if !has_writer {
        *backlog = Batch::default();
        return;
    }
    backlog.trim(MAX_WAITING_CANDLES);
    if backlog.is_empty() {
        return;
    }
    match wtx.try_send(std::mem::take(backlog)) {
        Ok(()) => {}
        Err(mpsc::error::TrySendError::Full(b) | mpsc::error::TrySendError::Closed(b)) => {
            *backlog = b
        }
    }
}

/// One row per outage, the latest version of it. Rows are pushed in time order.
fn dedupe_gaps(rows: Vec<GapRow>) -> Vec<GapRow> {
    let mut latest: HashMap<(String, String, i64), GapRow> = HashMap::new();
    for g in rows {
        latest.insert((g.exchange.clone(), g.symbol.clone(), g.from_ms), g);
    }
    let mut out: Vec<GapRow> = latest.into_values().collect();
    out.sort_by_key(|g| (g.from_ms, g.symbol.clone()));
    out
}
