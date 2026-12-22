//! The engine turns feed events into candles. It owns one [`CandleBuilder`] per (exchange, symbol),
//! collects what must be saved, and hands it out in batches.
//!
//! [`Engine`] itself is plain synchronous code, so tests drive it with fake time.
//! [`run_engine`] wraps it in a Tokio task with timers and a clean shutdown.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use candlewire_core::{BuilderConfig, Candle, CandleBuilder, Interval, Rejected, Snapshot};
use serde::Serialize;
use tokio::sync::{broadcast, mpsc};
use tokio::time::{interval, MissedTickBehavior};
use tokio_util::sync::CancellationToken;
use tracing::{error, info, warn};

use crate::feed::FeedEvent;
use crate::metrics;
use crate::now_ms;
use crate::store::Store;

/// A candle together with the exchange it came from.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct ExCandle {
    pub exchange: String,
    #[serde(flatten)]
    pub candle: Candle,
    /// `false` while the candle can still change.
    pub closed: bool,
}

/// A period with no data, kept so the API can say "nothing here" instead of showing a flat line.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct GapRow {
    pub exchange: String,
    pub symbol: String,
    pub from_ms: i64,
    pub to_ms: i64,
    pub reason: String,
}

/// Everything to write in one database transaction.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Batch {
    pub candles: Vec<ExCandle>,
    pub gaps: Vec<GapRow>,
    pub states: Vec<(String, String, Snapshot)>,
}

impl Batch {
    pub fn is_empty(&self) -> bool {
        self.candles.is_empty() && self.gaps.is_empty() && self.states.is_empty()
    }

    /// Puts `newer` on top of `self`: the newest version of each candle and state wins.
    pub fn merge(&mut self, newer: Batch) {
        let mut candles: HashMap<(String, String, Interval, i64), ExCandle> = HashMap::new();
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
        self.gaps.extend(newer.gaps);
        let mut states: HashMap<(String, String), Snapshot> = HashMap::new();
        for (e, s, snap) in self.states.drain(..).chain(newer.states) {
            states.insert((e, s), snap);
        }
        self.states = states
            .into_iter()
            .map(|((e, s), snap)| (e, s, snap))
            .collect();
    }
}

type Key = (String, String);

pub struct Engine {
    cfg: BuilderConfig,
    builders: HashMap<Key, CandleBuilder>,
    restored: HashMap<Key, Snapshot>,
    dirty_series: HashSet<Key>,
    pending: HashMap<(String, String, Interval, i64), ExCandle>,
    gaps: Vec<GapRow>,
    live: Option<broadcast::Sender<ExCandle>>,
}

impl Engine {
    /// `restored` are the saved snapshots from the database, if any.
    pub fn new(
        cfg: BuilderConfig,
        restored: HashMap<Key, Snapshot>,
        live: Option<broadcast::Sender<ExCandle>>,
    ) -> Self {
        Self {
            cfg,
            builders: HashMap::new(),
            restored,
            dirty_series: HashSet::new(),
            pending: HashMap::new(),
            gaps: Vec::new(),
            live,
        }
    }

    /// Records a gap for every restored series that was silent for longer than the lateness allowance,
    /// so a restart does not look like a quiet market.
    pub fn note_restart(&mut self, now_ms: i64) {
        let threshold = self.cfg.lateness_ms.saturating_mul(2);
        for ((exchange, symbol), snap) in &self.restored {
            if let Some(clock) = snap.clock_ms {
                if now_ms.saturating_sub(clock) > threshold {
                    metrics::get().gaps.inc();
                    self.gaps.push(GapRow {
                        exchange: exchange.clone(),
                        symbol: symbol.clone(),
                        from_ms: clock,
                        to_ms: now_ms,
                        reason: "restart".into(),
                    });
                }
            }
        }
    }

    fn builder(&mut self, exchange: &str, symbol: &str) -> &mut CandleBuilder {
        let key = (exchange.to_owned(), symbol.to_owned());
        let cfg = self.cfg;
        let restored = &mut self.restored;
        self.builders
            .entry(key.clone())
            .or_insert_with(|| match restored.remove(&key) {
                Some(snapshot) => CandleBuilder::restore(symbol, cfg, snapshot),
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
        let item = ExCandle {
            exchange: exchange.to_owned(),
            candle,
            closed,
        };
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
        match event {
            FeedEvent::Trade { exchange, trade } => {
                let symbol = trade.symbol.clone();
                let outcome = self.builder(&exchange, &symbol).on_trade(&trade);
                let m = metrics::get();
                match outcome.rejected {
                    None => m.trades.inc(),
                    Some(Rejected::Duplicate) => m.rejected_duplicate.inc(),
                    Some(Rejected::Late) => m.rejected_late.inc(),
                    Some(Rejected::Invalid) => m.rejected_invalid.inc(),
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
            FeedEvent::Gap {
                exchange,
                symbols,
                from_ms,
                to_ms,
                reason,
            } => {
                for symbol in symbols {
                    metrics::get().gaps.inc();
                    self.gaps.push(GapRow {
                        exchange: exchange.clone(),
                        symbol,
                        from_ms,
                        to_ms,
                        reason: reason.clone(),
                    });
                }
            }
            FeedEvent::Disconnected { .. } => metrics::get().reconnects.inc(),
            FeedEvent::Connected { .. } => {}
        }
    }

    /// Closes candles of quiet markets. `now_ms` is Unix milliseconds.
    pub fn tick(&mut self, now_ms: i64) {
        let mut closed: Vec<(String, Candle)> = Vec::new();
        for ((exchange, _), builder) in &mut self.builders {
            for c in builder.close_due(now_ms) {
                closed.push((exchange.clone(), c));
            }
        }
        for (exchange, c) in closed {
            self.dirty_series
                .insert((exchange.clone(), c.symbol.clone()));
            self.push(&exchange, c, true);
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
            gaps: std::mem::take(&mut self.gaps),
            states,
        }
    }

    /// Snapshots of every series, for the final write at shutdown.
    pub fn final_batch(&mut self) -> Batch {
        for key in self.builders.keys() {
            self.dirty_series.insert(key.clone());
        }
        // Open candles are written as they are; nothing is closed early.
        for ((exchange, _), b) in self.builders.iter() {
            for c in b.snapshot().candles {
                let key = (exchange.clone(), c.symbol.clone(), c.interval, c.open_ms);
                self.pending.entry(key).or_insert(ExCandle {
                    exchange: exchange.clone(),
                    candle: c,
                    closed: false,
                });
            }
        }
        self.take_batch()
    }
}

/// Runs the engine until `cancel` fires, then drains the queue and writes a final batch.
pub async fn run_engine(
    mut engine: Engine,
    mut rx: mpsc::Receiver<FeedEvent>,
    store: Option<Arc<Store>>,
    cancel: CancellationToken,
) {
    let mut tick = interval(Duration::from_millis(250));
    tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut flush = interval(Duration::from_secs(1));
    flush.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut carry = Batch::default();
    engine.note_restart(now_ms());

    loop {
        tokio::select! {
            () = cancel.cancelled() => break,
            event = rx.recv() => match event {
                Some(event) => {
                    engine.on_event(event);
                    if engine.pending_len() >= 500 {
                        write(&store, &mut engine, &mut carry).await;
                    }
                }
                None => break,
            },
            _ = tick.tick() => engine.tick(now_ms()),
            _ = flush.tick() => write(&store, &mut engine, &mut carry).await,
        }
    }

    rx.close();
    while let Some(event) = rx.recv().await {
        engine.on_event(event);
    }
    let last = engine.final_batch();
    carry.merge(last);
    if let Some(store) = &store {
        match store.write_batch(&carry).await {
            Ok(()) => info!(candles = carry.candles.len(), "final write done"),
            Err(e) => error!(error = %e, "final write failed"),
        }
    }
}

async fn write(store: &Option<Arc<Store>>, engine: &mut Engine, carry: &mut Batch) {
    let batch = engine.take_batch();
    carry.merge(batch);
    let Some(store) = store else {
        *carry = Batch::default();
        return;
    };
    if carry.is_empty() {
        return;
    }
    match store.write_batch(carry).await {
        Ok(()) => *carry = Batch::default(),
        Err(e) => {
            metrics::get().write_errors.inc();
            warn!(error = %e, kept = carry.candles.len(), "write failed, will retry with the next batch");
        }
    }
}
