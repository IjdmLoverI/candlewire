#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::collections::HashMap;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use candlewire_core::{BuilderConfig, CandleBuilder, Interval, Snapshot, Trade};
use candlewire_server::engine::{
    run_engine, Batch, BatchSink, Engine, ExCandle, SinkError, WriterConfig,
};
use candlewire_server::feed::{backoff_delay, FeedEvent};
use candlewire_server::replay::generate_trades;
use proptest::prelude::*;
use rust_decimal::Decimal;
use tokio::sync::mpsc;

const T0: i64 = 1_700_000_040_000;
type Restored = HashMap<(String, String), Snapshot>;

fn event(trade: Trade) -> FeedEvent {
    FeedEvent::Trade {
        exchange: "replay".into(),
        trade,
    }
}

fn engine() -> Engine {
    Engine::new(BuilderConfig::default(), HashMap::new(), None)
}

fn connected(at: i64) -> FeedEvent {
    FeedEvent::Connected {
        exchange: "replay".into(),
        at_ms: at,
    }
}

fn subscribed(_at: i64) -> FeedEvent {
    FeedEvent::Subscribed {
        exchange: "replay".into(),
        symbol: "BTC/USD".into(),
    }
}

fn disconnected(at: i64) -> FeedEvent {
    FeedEvent::Disconnected {
        exchange: "replay".into(),
        symbols: vec!["BTC/USD".into()],
        at_ms: at,
        reason: "test".into(),
    }
}

fn trade(id: u32, ts: i64, qty: i64) -> Trade {
    Trade {
        symbol: "BTC/USD".into(),
        id: id.to_string(),
        ts_ms: ts,
        price: Decimal::new(10_000 + i64::from(id), 2),
        qty: Decimal::new(qty, 0),
        side: None,
    }
}

fn minute_volume(b: &Batch) -> Decimal {
    b.candles
        .iter()
        .find(|c| c.candle.interval == Interval::Minute)
        .map(|c| c.candle.volume)
        .unwrap_or_default()
}

#[test]
fn a_batch_holds_updated_and_closed_candles_and_the_state() {
    let trades = generate_trades(1, "BTC/USD", T0, 50, 200); // 10 seconds of trades
    let mut e = engine();
    for t in &trades {
        e.on_event_at(event(t.clone()), T0 + 10_000);
    }
    e.tick(T0 + 20_000);
    let batch = e.take_batch();
    let seconds = batch
        .candles
        .iter()
        .filter(|c| c.candle.interval == Interval::Second)
        .count();
    assert_eq!(seconds, 10);
    assert!(batch
        .candles
        .iter()
        .filter(|c| c.candle.interval == Interval::Second)
        .all(|c| c.closed));
    assert_eq!(batch.states.len(), 1);
    assert!(
        e.take_batch().candles.is_empty(),
        "a second take has no candles"
    );
}

#[test]
fn an_outage_is_a_gap_from_the_last_frame_that_grows_and_ends_at_the_next_answer() {
    let mut e = engine();
    e.on_event_at(connected(T0), T0);
    e.on_event_at(disconnected(T0 + 5_000), T0 + 35_000);
    let first = e.take_batch();
    assert_eq!(first.gaps.len(), 1);
    assert_eq!(
        (first.gaps[0].from_ms, first.gaps[0].to_ms),
        (T0 + 5_000, T0 + 5_000)
    );
    // The row is written again, longer, while the outage lasts. A stop during an outage keeps it.
    e.housekeeping(T0 + 40_000);
    let growing = e.take_batch();
    assert_eq!(
        (growing.gaps[0].from_ms, growing.gaps[0].to_ms),
        (T0 + 5_000, T0 + 40_000)
    );
    e.on_event_at(connected(T0 + 50_000), T0 + 50_000);
    // Connected is not enough: the gap ends when the subscription is acknowledged.
    e.housekeeping(T0 + 50_500);
    assert_eq!(
        e.take_batch().gaps[0].to_ms,
        T0 + 50_500,
        "still open after Connected"
    );
    e.on_event_at(subscribed(T0 + 51_000), T0 + 51_000);
    let ended = e.take_batch();
    assert_eq!(
        (ended.gaps[0].from_ms, ended.gaps[0].to_ms),
        (T0 + 5_000, T0 + 51_000)
    );
    e.housekeeping(T0 + 60_000);
    assert!(
        e.take_batch().gaps.is_empty(),
        "no more rows after the outage ended"
    );
}

#[test]
fn a_restart_after_a_long_stop_opens_a_gap_until_the_feed_answers() {
    let mut first = engine();
    first.on_event_at(connected(T0), T0);
    for t in generate_trades(2, "BTC/USD", T0, 10, 100) {
        first.on_event_at(event(t), T0 + 1_000);
    }
    first.housekeeping(T0 + 1_000);
    let batch = first.final_batch(T0 + 1_000);
    let restored: Restored = batch
        .states
        .into_iter()
        .map(|(e, s, snap)| ((e, s), snap))
        .collect();
    let clean = batch.clean_stop;
    let alive: HashMap<String, (i64, bool)> = batch
        .alive
        .into_iter()
        .map(|(e, t)| (e, (t, clean)))
        .collect();

    let mut second = Engine::new(BuilderConfig::default(), restored, None);
    second.resume(alive, T0 + 600_000); // ten minutes later, and the network is still down
    second.housekeeping(T0 + 601_000);
    let b = second.take_batch();
    assert_eq!(b.gaps.len(), 1);
    assert_eq!(b.gaps[0].reason, "restart");
    assert_eq!(b.gaps[0].from_ms, T0 + 1_000);
    assert_eq!(b.gaps[0].to_ms, T0 + 601_000);
    second.on_event_at(connected(T0 + 700_000), T0 + 700_000);
    second.on_event_at(subscribed(T0 + 700_000), T0 + 700_000);
    let end = second.take_batch();
    assert_eq!(end.gaps[0].to_ms, T0 + 700_000);
}

#[test]
fn a_quiet_symbol_on_a_feed_that_was_alive_is_not_a_gap() {
    let mut first = engine();
    first.on_event_at(connected(T0), T0);
    first.on_event_at(event(trade(1, T0 + 100, 1)), T0 + 200);
    first.housekeeping(T0 + 300_000); // five quiet minutes, feed still connected and alive
    let batch = first.final_batch(T0 + 300_000);
    let restored: Restored = batch
        .states
        .into_iter()
        .map(|(e, s, snap)| ((e, s), snap))
        .collect();
    let clean = batch.clean_stop;
    let alive: HashMap<String, (i64, bool)> = batch
        .alive
        .into_iter()
        .map(|(e, t)| (e, (t, clean)))
        .collect();
    let mut second = Engine::new(BuilderConfig::default(), restored, None);
    second.resume(alive, T0 + 301_000); // restarted one second later
    second.on_event_at(connected(T0 + 301_500), T0 + 301_500);
    assert!(second.take_batch().gaps.is_empty());
}

#[test]
fn the_wall_clock_does_not_close_candles_while_the_feed_is_down_or_settling() {
    let mut e = engine();
    e.on_event_at(connected(T0), T0);
    e.on_event_at(event(trade(1, T0 + 100, 1)), T0 + 200);
    e.on_event_at(disconnected(T0 + 200), T0 + 30_000);
    e.tick(T0 + 120_000);
    assert!(
        e.take_batch().candles.iter().all(|c| !c.closed),
        "nothing closes during an outage"
    );
    e.on_event_at(connected(T0 + 120_000), T0 + 120_000);
    e.tick(T0 + 121_000); // 1 s after the reconnect: the repeated trades are not read yet
    assert!(e.take_batch().candles.iter().all(|c| !c.closed));
    e.tick(T0 + 124_000);
    assert!(e.take_batch().candles.iter().any(|c| c.closed));
}

#[test]
fn replaying_history_is_driven_by_trade_times_only() {
    use candlewire_server::engine::EngineConfig;
    let cfg = EngineConfig {
        wall_clock: false,
        ..EngineConfig::default()
    };
    let mut e = Engine::with_config(cfg, HashMap::new(), None);
    e.on_event_at(event(trade(1, T0 + 100, 1)), T0 + 100);
    e.tick(T0 + 3_600_000); // an hour of wall time passes: nothing closes
    e.on_event_at(event(trade(2, T0 + 200, 1)), T0 + 3_600_100);
    let b = e.take_batch();
    assert!(b.candles.iter().all(|c| !c.closed));
    assert_eq!(minute_volume(&b), Decimal::new(2, 0));
}

#[test]
fn trades_repeated_after_a_reconnect_reach_the_open_candles() {
    let mut e = engine();
    e.on_event_at(connected(T0), T0);
    // Trades 1-10 arrive live. Trades 11-20 happen during a 20 s outage and are not delivered.
    for i in 1..=10 {
        e.on_event_at(
            event(trade(i, T0 + i64::from(i) * 100, 1)),
            T0 + i64::from(i) * 100,
        );
    }
    e.on_event_at(disconnected(T0 + 1_000), T0 + 1_000);
    e.tick(T0 + 25_000);
    e.on_event_at(connected(T0 + 26_000), T0 + 26_000);
    // After the reconnect the exchange sends its last trades again: 1-20.
    for i in 1..=20 {
        e.on_event_at(
            event(trade(i, T0 + i64::from(i) * 1_000 / 2, 1)),
            T0 + 26_100,
        );
    }
    // ids 1-10 were already known (duplicates) but their times differ in this test; only 11-20 are new.
    let batch = e.take_batch();
    assert_eq!(
        minute_volume(&batch),
        Decimal::new(20, 0),
        "all twenty trades are in the minute candle"
    );
    let late_seconds = batch.incomplete.len();
    assert_eq!(
        late_seconds, 0,
        "the seconds were still open, nothing is missing"
    );
}

#[test]
fn a_trade_that_is_late_for_its_second_marks_that_candle_incomplete_but_reaches_the_minute() {
    let mut e = engine();
    e.on_event_at(event(trade(1, T0 + 100, 1)), T0 + 100);
    e.on_event_at(event(trade(2, T0 + 9_000, 1)), T0 + 9_000);
    e.on_event_at(event(trade(3, T0 + 300, 5)), T0 + 9_100);
    let b = e.take_batch();
    assert_eq!(minute_volume(&b), Decimal::new(7, 0));
    assert_eq!(
        b.incomplete,
        vec![(
            "replay".to_owned(),
            "BTC/USD".to_owned(),
            Interval::Second,
            T0
        )]
    );
}

#[test]
fn a_trade_stamped_in_the_future_is_refused_and_does_not_poison_the_clock() {
    let mut e = engine();
    e.on_event_at(event(trade(1, T0 + 100, 1)), T0 + 200);
    e.on_event_at(event(trade(2, T0 + 3_600_000, 1)), T0 + 300); // an hour ahead
    e.on_event_at(event(trade(3, T0 + 400, 1)), T0 + 500);
    let b = e.take_batch();
    assert_eq!(minute_volume(&b), Decimal::new(2, 0));
    assert!(b.candles.iter().all(|c| c.candle.open_ms < T0 + 60_000));
}

#[test]
fn a_host_clock_that_runs_ahead_does_not_close_candles_early() {
    let mut e = engine();
    // The host clock is 3 s ahead of the exchange: every trade arrives "3 s late".
    e.on_event_at(event(trade(1, T0 + 100, 1)), T0 + 3_150);
    e.on_event_at(event(trade(2, T0 + 200, 1)), T0 + 3_250);
    e.tick(T0 + 3_150 + 1_500); // exchange time T0+1650: the second is over, its allowance is not
    assert!(e.take_batch().candles.iter().all(|c| !c.closed));
    e.tick(T0 + 6_300); // exchange time T0+3300
    assert!(e
        .take_batch()
        .candles
        .iter()
        .any(|c| c.closed && c.candle.interval == Interval::Second));
}

#[test]
fn a_saved_clock_that_is_ahead_is_pulled_back_after_a_restore() {
    let mut first = engine();
    first.on_event_at(event(trade(1, T0 + 3_600_000, 1)), T0 + 3_600_000); // the clock was wrong during that run
    let batch = first.take_batch();
    let restored: Restored = batch
        .states
        .into_iter()
        .map(|(e, s, snap)| ((e, s), snap))
        .collect();
    let mut second = Engine::new(BuilderConfig::default(), restored, None);
    second.on_event_at(event(trade(2, T0 + 100, 1)), T0 + 200); // real time is T0
    let b = second.take_batch();
    assert!(b
        .candles
        .iter()
        .any(|c| c.candle.open_ms == T0 - T0 % 1_000 && c.candle.trades == 1));
}

#[test]
fn restart_through_saved_state_gives_the_same_candles_as_no_restart() {
    let trades = generate_trades(3, "ETH/USD", T0, 200, 150);
    let mut straight = engine();
    for t in &trades {
        straight.on_event_at(event(t.clone()), T0 + 40_000);
    }
    let mut want = straight.final_batch(T0 + 40_000).candles;
    want.sort_by_key(|c| (c.candle.interval, c.candle.open_ms));

    let mut first = engine();
    for t in &trades[..120] {
        first.on_event_at(event(t.clone()), T0 + 40_000);
    }
    let mut saved = first.final_batch(T0 + 40_000);
    let restored: Restored = saved
        .states
        .drain(..)
        .map(|(e, s, snap)| ((e, s), snap))
        .collect();
    let mut second = Engine::new(BuilderConfig::default(), restored, None);
    // The feed repeats the last 50 trades after the restart (Kraken snapshot), then goes on.
    for t in &trades[70..] {
        second.on_event_at(event(t.clone()), T0 + 40_000);
    }
    let after = second.final_batch(T0 + 40_000);
    saved.merge(after);
    let key = |c: &candlewire_server::engine::ExCandle| {
        (c.candle.symbol.clone(), c.candle.interval, c.candle.open_ms)
    };
    let mut got: Vec<_> = saved
        .candles
        .iter()
        .map(|c| (key(c), c.candle.clone()))
        .collect();
    let mut expected: Vec<_> = want.iter().map(|c| (key(c), c.candle.clone())).collect();
    got.sort_by_key(|(k, _)| k.clone());
    expected.sort_by_key(|(k, _)| k.clone());
    assert_eq!(got, expected);
}

/// A database that can fail or stall, to prove the engine does not wait for it.
#[derive(Default)]
struct FakeSink {
    batches: Mutex<Vec<Batch>>,
    fail_first: AtomicU32,
    stall: tokio::sync::Notify,
    stalled: std::sync::atomic::AtomicBool,
    /// A candle with this start time is refused for good, as a database constraint would.
    refuse_open_ms: Mutex<Option<i64>>,
}

impl BatchSink for FakeSink {
    fn write<'a>(
        &'a self,
        batch: &'a Batch,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), SinkError>> + Send + 'a>>
    {
        Box::pin(async move {
            if self.stalled.load(Ordering::SeqCst) {
                self.stall.notified().await;
            }
            let refused = *self.refuse_open_ms.lock().unwrap();
            if refused.is_some_and(|ms| batch.candles.iter().any(|c| c.candle.open_ms == ms)) {
                return Err(SinkError::Permanent("value out of range".into()));
            }
            if self.fail_first.load(Ordering::SeqCst) > 0 {
                self.fail_first.fetch_sub(1, Ordering::SeqCst);
                return Err(SinkError::Temporary("fake failure".into()));
            }
            self.batches.lock().unwrap().push(batch.clone());
            Ok(())
        })
    }
}

fn now() -> i64 {
    candlewire_server::now_ms()
}

fn quick_writer() -> WriterConfig {
    WriterConfig {
        write_timeout: Duration::from_secs(2),
        retry_pause: Duration::from_millis(100),
        shutdown_budget: Duration::from_secs(15),
    }
}

#[tokio::test(start_paused = true)]
async fn a_stalled_database_does_not_stop_the_engine_reading_trades() {
    let sink = Arc::new(FakeSink::default());
    sink.stalled.store(true, Ordering::SeqCst);
    let (tx, rx) = mpsc::channel(100);
    let task = tokio::spawn(run_engine(
        engine(),
        rx,
        Some(sink.clone() as Arc<dyn BatchSink>),
        quick_writer(),
    ));
    let base = now() - now() % 60_000; // a whole minute, so all trades are in one minute candle
                                       // The queue holds 100 events. If the engine waited for the database, sending 3000 would block for ever.
    tx.send(connected(base)).await.unwrap();
    for i in 1..=3000u32 {
        tx.send(event(trade(i, base + i64::from(i % 900), 1)))
            .await
            .unwrap();
        if i % 500 == 0 {
            tokio::time::sleep(Duration::from_secs(2)).await; // a few flushes happen while the sink is stalled
        }
    }
    assert!(
        sink.batches.lock().unwrap().is_empty(),
        "the database is still stalled"
    );
    sink.stalled.store(false, Ordering::SeqCst);
    sink.stall.notify_waiters();
    drop(tx);
    assert!(
        task.await.unwrap(),
        "the last write succeeds once the database is back"
    );
    let written = sink.batches.lock().unwrap();
    let mut all = Batch::default();
    for b in written.iter() {
        all.merge(b.clone());
    }
    assert_eq!(
        minute_volume(&all),
        Decimal::new(3000, 0),
        "no trade was lost or counted late"
    );
}

#[tokio::test(start_paused = true)]
async fn failed_writes_are_retried_and_a_dead_database_ends_with_false() {
    let sink = Arc::new(FakeSink::default());
    sink.fail_first.store(3, Ordering::SeqCst);
    let (tx, rx) = mpsc::channel(100);
    let task = tokio::spawn(run_engine(
        engine(),
        rx,
        Some(sink.clone() as Arc<dyn BatchSink>),
        quick_writer(),
    ));
    let base = now();
    tx.send(event(trade(1, base, 1))).await.unwrap();
    tokio::time::sleep(Duration::from_secs(3)).await;
    drop(tx);
    assert!(task.await.unwrap());
    assert!(!sink.batches.lock().unwrap().is_empty());

    let dead = Arc::new(FakeSink::default());
    dead.fail_first.store(u32::MAX, Ordering::SeqCst);
    let (tx, rx) = mpsc::channel(10);
    let task = tokio::spawn(run_engine(
        engine(),
        rx,
        Some(dead as Arc<dyn BatchSink>),
        quick_writer(),
    ));
    tx.send(event(trade(1, now(), 1))).await.unwrap();
    drop(tx);
    assert!(!task.await.unwrap(), "the last batch could not be written");
}

#[tokio::test(start_paused = true)]
async fn a_row_the_database_refuses_is_dropped_and_counted_and_the_rest_goes_in() {
    let sink = Arc::new(FakeSink::default());
    let base = now() - now() % 1_000;
    *sink.refuse_open_ms.lock().unwrap() = Some(base + 1_000);
    let before = candlewire_server::metrics::get().rows_refused.get();
    let (tx, rx) = mpsc::channel(100);
    let task = tokio::spawn(run_engine(
        engine(),
        rx,
        Some(sink.clone() as Arc<dyn BatchSink>),
        quick_writer(),
    ));
    for i in 0..3u32 {
        tx.send(event(trade(i + 1, base + 100 + i64::from(i) * 1_000, 1)))
            .await
            .unwrap();
    }
    drop(tx);
    assert!(
        !task.await.unwrap(),
        "a dropped row makes the exit status say so"
    );
    assert!(candlewire_server::metrics::get().rows_refused.get() > before);
    let mut all = Batch::default();
    for b in sink.batches.lock().unwrap().iter() {
        all.merge(b.clone());
    }
    let seconds: Vec<i64> = all
        .candles
        .iter()
        .filter(|c| c.candle.interval == Interval::Second)
        .map(|c| c.candle.open_ms)
        .collect();
    assert!(
        !seconds.contains(&(base + 1_000)),
        "the refused candle is not there"
    );
    assert!(
        seconds.contains(&base) && seconds.contains(&(base + 2_000)),
        "its neighbours are"
    );
    assert!(
        all.candles
            .iter()
            .any(|c| c.candle.interval == Interval::Minute),
        "the minute candle was written"
    );
}

#[test]
fn trim_keeps_open_candles_and_the_newest_closed_ones_and_leaves_gap_rows() {
    let make = |open_ms: i64, closed: bool| {
        let t = trade(1, open_ms + 10, 1);
        let mut b = CandleBuilder::new("BTC/USD", BuilderConfig::default());
        b.on_trade(&t);
        let c = b
            .snapshot()
            .candles
            .into_iter()
            .find(|c| c.interval == Interval::Second)
            .unwrap();
        ExCandle::new("replay", c, closed)
    };
    let mut batch = Batch::default();
    for i in 0..10 {
        batch.candles.push(make(T0 + i * 1_000, i >= 2)); // two open (the oldest), eight closed
    }
    batch.trim(6);
    assert_eq!(batch.candles.len(), 6);
    assert_eq!(
        batch.candles.iter().filter(|c| !c.closed).count(),
        2,
        "open candles are kept"
    );
    let closed_starts: Vec<i64> = batch
        .candles
        .iter()
        .filter(|c| c.closed)
        .map(|c| c.candle.open_ms)
        .collect();
    assert!(
        closed_starts.iter().all(|s| *s >= T0 + 6_000),
        "the newest closed candles are kept: {closed_starts:?}"
    );
    assert_eq!(batch.gaps.len(), 1, "the dropped time is marked");
    assert_eq!(
        (batch.gaps[0].from_ms, batch.gaps[0].to_ms),
        (T0 + 2_000, T0 + 6_000)
    );
}

proptest! {
    #[test]
    fn backoff_grows_and_stays_in_bounds(attempt in 0u32..64, unit in 0.0f64..=1.0) {
        let (min, max) = (Duration::from_secs(1), Duration::from_secs(60));
        let d = backoff_delay(min, max, attempt, unit);
        prop_assert!(d <= max);
        prop_assert!(d >= min / 2);
        prop_assert!(backoff_delay(min, max, attempt + 1, 1.0) >= backoff_delay(min, max, attempt, 1.0));
    }
}

#[test]
fn the_generated_price_stays_in_a_sensible_band_for_months() {
    use candlewire_server::replay::{next_price, Rng};
    // 20 trades a second for 60 days would be 100 million steps; 20 million is enough to show the pull works.
    for (base, seed) in [(6_500_000i64, 7u64), (350_000, 8), (100_000, 9)] {
        let mut rng = Rng::new(seed);
        let (mut p, mut lo, mut hi) = (base, base, base);
        for _ in 0..20_000_000u32 {
            p = next_price(&mut rng, p, base);
            lo = lo.min(p);
            hi = hi.max(p);
        }
        assert!(
            lo > base * 7 / 10 && hi < base * 13 / 10,
            "base {base}: went from {lo} to {hi}"
        );
    }
}

// ---- the clock must never refuse a feed for ever ----

fn kraken(ev: Trade) -> FeedEvent {
    FeedEvent::Trade {
        exchange: "kraken".into(),
        trade: ev,
    }
}

fn k_trade(id: u32, ts: i64) -> Trade {
    trade(id, ts, 1)
}

fn k_connect(e: &mut Engine, at: i64) {
    e.on_event_at(
        FeedEvent::Connected {
            exchange: "kraken".into(),
            at_ms: at,
        },
        at,
    );
    e.on_event_at(
        FeedEvent::Subscribed {
            exchange: "kraken".into(),
            symbol: "BTC/USD".into(),
        },
        at,
    );
}

/// The newest count of trades in each minute candle, over all batches and engines of one scenario.
#[derive(Default)]
struct Tally(HashMap<i64, u32>);

impl Tally {
    fn absorb(&mut self, batch: &Batch) {
        for c in batch
            .candles
            .iter()
            .filter(|c| c.candle.interval == Interval::Minute)
        {
            self.0.insert(c.candle.open_ms, c.candle.trades);
        }
    }

    fn take(&mut self, e: &mut Engine) {
        self.absorb(&e.take_batch());
    }

    fn total(&self) -> u32 {
        self.0.values().sum()
    }
}

/// An hour of live trades, one a second with 50 ms latency, starting at `from`.
fn live_hour(e: &mut Engine, from: i64, first_id: u32) {
    for i in 0..3600u32 {
        let ts = from + i64::from(i) * 1_000;
        e.on_event_at(kraken(k_trade(first_id + i, ts)), ts + 50);
    }
}

/// Stops the engine cleanly and starts a new one from what it saved, as a restart would.
fn restart(e: &mut Engine, tally: &mut Tally, now: i64) -> Engine {
    let batch = e.final_batch(now);
    tally.absorb(&batch);
    let clean = batch.clean_stop;
    let restored: Restored = batch
        .states
        .into_iter()
        .map(|(x, s, snap)| ((x, s), snap))
        .collect();
    let alive: HashMap<String, (i64, bool)> = batch
        .alive
        .into_iter()
        .map(|(x, t)| (x, (t, clean)))
        .collect();
    let mut next = Engine::new(BuilderConfig::default(), restored, None);
    next.resume(alive, now + 1_000);
    next
}

#[test]
fn a_kraken_start_with_old_repeated_trades_still_uses_every_live_trade() {
    for with_restart in [false, true] {
        let (mut e, mut tally) = (engine(), Tally::default());
        k_connect(&mut e, T0);
        // The snapshot: 50 trades 5 s apart, the newest 20 s old, all read at once.
        for i in 0..50u32 {
            e.on_event_at(
                kraken(k_trade(i, T0 - 20_000 - i64::from(49 - i) * 5_000)),
                T0 + 10,
            );
        }
        tally.take(&mut e);
        assert_eq!(tally.total(), 50, "the old trades are used too");
        if with_restart {
            e = restart(&mut e, &mut tally, T0 + 500);
            k_connect(&mut e, T0 + 1_500);
        }
        live_hour(&mut e, T0 + 5_000, 1_000);
        tally.take(&mut e);
        assert_eq!(tally.total(), 50 + 3600, "restart: {with_restart}");
    }
}

#[test]
fn one_fifteen_second_old_first_trade_does_not_spoil_the_clock() {
    // Coinbase sends its last match on subscribe; it can be old.
    for with_restart in [false, true] {
        let (mut e, mut tally) = (engine(), Tally::default());
        k_connect(&mut e, T0);
        e.on_event_at(kraken(k_trade(1, T0 - 15_000)), T0 + 10);
        tally.take(&mut e);
        if with_restart {
            e = restart(&mut e, &mut tally, T0 + 500);
            k_connect(&mut e, T0 + 1_500);
        }
        live_hour(&mut e, T0 + 5_000, 1_000);
        tally.take(&mut e);
        assert_eq!(tally.total(), 1 + 3600, "restart: {with_restart}");
    }
}

#[test]
fn a_fifteen_second_outage_with_repeated_trades_does_not_spoil_the_clock() {
    for with_restart in [false, true] {
        let (mut e, mut tally) = (engine(), Tally::default());
        k_connect(&mut e, T0);
        for i in 0..100u32 {
            let ts = T0 + i64::from(i) * 1_000;
            e.on_event_at(kraken(k_trade(i, ts)), ts + 50);
        }
        let end = T0 + 99_000;
        e.on_event_at(
            FeedEvent::Disconnected {
                exchange: "kraken".into(),
                symbols: vec!["BTC/USD".into()],
                at_ms: end,
                reason: "x".into(),
            },
            end + 100,
        );
        let back = end + 15_000;
        k_connect(&mut e, back);
        for i in 50..100u32 {
            e.on_event_at(kraken(k_trade(i, T0 + i64::from(i) * 1_000)), back + 10);
            // repeated
        }
        tally.take(&mut e);
        assert_eq!(tally.total(), 100, "the repeats were not counted twice");
        if with_restart {
            e = restart(&mut e, &mut tally, back + 500);
            k_connect(&mut e, back + 1_500);
        }
        live_hour(&mut e, back + 5_000, 1_000);
        tally.take(&mut e);
        assert_eq!(tally.total(), 100 + 3600, "restart: {with_restart}");
    }
}

#[test]
fn a_host_clock_far_behind_is_loud_and_makes_healthz_bad() {
    use candlewire_server::status::Status;
    let status = Arc::new(Status::default());
    let mut e =
        Engine::new(BuilderConfig::default(), HashMap::new(), None).with_status(status.clone());
    // Every trade is 15 s ahead of the host clock.
    for i in 0..25u32 {
        let wall = T0 + i64::from(i) * 1_000;
        e.on_event_at(kraken(k_trade(i, wall + 15_000)), wall);
    }
    let mut tally = Tally::default();
    tally.take(&mut e);
    assert_eq!(tally.total(), 0, "nothing was used");
    assert!(status.snapshot()["kraken"].refused_since_used >= 20);
}

#[test]
fn a_crash_restart_always_leaves_a_gap_even_when_it_is_quick() {
    let mut first = engine();
    first.on_event_at(connected(T0), T0);
    first.on_event_at(event(trade(1, T0 + 100, 1)), T0 + 200);
    first.housekeeping(T0 + 1_000);
    let batch = first.take_batch(); // what the last flush wrote: not a clean stop
    assert!(!batch.clean_stop);
    let restored: Restored = batch
        .states
        .into_iter()
        .map(|(e, s, snap)| ((e, s), snap))
        .collect();
    let alive: HashMap<String, (i64, bool)> = batch
        .alive
        .into_iter()
        .map(|(e, t)| (e, (t, false)))
        .collect();
    let mut second = Engine::new(BuilderConfig::default(), restored, None);
    second.resume(alive, T0 + 1_300); // back after 0.3 s, well inside the lateness allowance
    let gaps = second.take_batch().gaps;
    assert_eq!(gaps.len(), 1);
    assert_eq!(gaps[0].reason, "restart after a crash");
}

// ---- final review 3: the clock, the gaps and the writer (rules in docs/design.md) ----

/// Steady live trades, one a second, `n` of them from `from`; each arrives `delay` after its time.
/// The clock of the quiet candles ticks every second of host time, as the engine task does.
fn steady(e: &mut Engine, from: i64, n: u32, first_id: u32, delay: i64, tally: &mut Tally) {
    for i in 0..n {
        let ts = from + i64::from(i) * 1_000;
        let wall = ts + delay;
        e.tick(wall - 500);
        e.on_event_at(kraken(k_trade(first_id + i, ts)), wall);
        tally.take(e);
    }
}

#[test]
fn a_host_clock_90_seconds_ahead_loses_nothing_and_closes_nothing_early() {
    // The host clock is 90 s ahead of the exchange: each trade arrives "90 s late".
    let (mut e, mut tally) = (engine(), Tally::default());
    k_connect(&mut e, T0 + 30_000);
    let mut early = 0;
    for i in 0..300u32 {
        let ts = T0 + i64::from(i) * 1_000;
        let wall = ts + 90_000;
        e.tick(wall - 500);
        e.on_event_at(kraken(k_trade(i, ts)), wall);
        let batch = e.take_batch();
        // A second may close only when exchange time, here the newest trade, is 3 s past its start.
        early += batch
            .candles
            .iter()
            .filter(|c| {
                c.closed && c.candle.interval == Interval::Second && c.candle.open_ms + 3_000 > ts
            })
            .count();
        tally.absorb(&batch);
    }
    assert_eq!(
        early, 0,
        "no candle closed before the exchange time allowed it"
    );
    assert_eq!(tally.total(), 300, "no trade was refused or late");
}

#[test]
fn a_host_clock_90_seconds_behind_is_refused_loudly_and_recovers_when_the_clock_is_right() {
    use candlewire_server::status::Status;
    let status = Arc::new(Status::default());
    let mut e =
        Engine::new(BuilderConfig::default(), HashMap::new(), None).with_status(status.clone());
    let mut tally = Tally::default();
    for i in 0..30u32 {
        let wall = T0 + i64::from(i) * 1_000;
        e.on_event_at(kraken(k_trade(i, wall + 90_000)), wall); // the exchange is 90 s ahead
        tally.take(&mut e);
    }
    assert_eq!(tally.total(), 0);
    assert!(
        status.snapshot()["kraken"].refused_since_used >= 20,
        "healthz says it"
    );
    // The host clock is set right: trades flow and the alarm clears.
    e.on_event_at(kraken(k_trade(100, T0 + 40_000)), T0 + 40_100);
    tally.take(&mut e);
    assert_eq!(tally.total(), 1);
    assert_eq!(status.snapshot()["kraken"].refused_since_used, 0);
}

#[test]
fn a_feed_that_turns_90_seconds_late_is_followed_and_not_refused_for_ever() {
    use candlewire_server::status::Status;
    let status = Arc::new(Status::default());
    let mut e =
        Engine::new(BuilderConfig::default(), HashMap::new(), None).with_status(status.clone());
    let mut tally = Tally::default();
    k_connect(&mut e, T0 - 60_000);
    steady(&mut e, T0, 60, 0, 50, &mut tally); // a minute on time
                                               // Silence of 90 s: the quiet candles are closed by the running clock.
    let silent_until = T0 + 59_000 + 90_000;
    let mut w = T0 + 60_000;
    while w < silent_until {
        e.tick(w);
        w += 1_000;
    }
    tally.take(&mut e);
    let before = candlewire_server::metrics::get().clock_pullbacks.get();
    // The backlog arrives: 120 trades, each stamped 90 s before it arrives.
    for i in 0..120u32 {
        let ts = T0 + 60_000 + i64::from(i) * 1_000;
        e.on_event_at(kraken(k_trade(1_000 + i, ts)), ts + 90_000);
        tally.take(&mut e);
    }
    assert!(
        candlewire_server::metrics::get().clock_pullbacks.get() > before,
        "the clock was set back"
    );
    assert_eq!(
        tally.total(),
        60 + 100,
        "only the first 20 late trades were lost, the rest are used"
    );
    assert_eq!(
        status.snapshot()["kraken"].refused_since_used,
        0,
        "healthz is good again"
    );
}

#[test]
fn a_closed_candle_is_never_opened_again_when_the_clock_is_pulled_back() {
    let (mut e, mut tally) = (engine(), Tally::default());
    k_connect(&mut e, T0 - 60_000);
    steady(&mut e, T0, 10, 0, 50, &mut tally);
    for w in 0..20 {
        e.tick(T0 + 10_000 + w * 1_000);
    }
    let closed = e.take_batch();
    assert!(closed
        .candles
        .iter()
        .any(|c| c.closed && c.candle.open_ms == T0 + 9_000));
    // 25 late trades for the closed seconds, then one that is new: the stored candle is not rewritten.
    for i in 0..25u32 {
        e.on_event_at(kraken(k_trade(500 + i, T0 + 9_000)), T0 + 40_000);
    }
    let after = e.take_batch();
    assert!(
        after
            .candles
            .iter()
            .all(|c| !(c.candle.interval == Interval::Second && c.candle.open_ms == T0 + 9_000)),
        "a closed second candle was written again"
    );
}

fn alive_state(batch: &Batch) -> (Restored, HashMap<String, (i64, bool)>) {
    let clean = batch.clean_stop;
    (
        batch
            .states
            .iter()
            .cloned()
            .map(|(e, s, snap)| ((e, s), snap))
            .collect(),
        batch
            .alive
            .iter()
            .cloned()
            .map(|(e, t)| (e, (t, clean)))
            .collect(),
    )
}

#[test]
fn a_clean_restart_with_a_slow_connect_leaves_exactly_one_gap_and_a_quick_one_none() {
    let mut first = engine();
    first.on_event_at(connected(T0), T0);
    first.on_event_at(event(trade(1, T0 + 100, 1)), T0 + 200);
    let batch = first.final_batch(T0 + 1_000);
    let (restored, alive) = alive_state(&batch);

    // Slow: the exchange answers 7 s after the start.
    let mut slow = Engine::new(BuilderConfig::default(), restored.clone(), None);
    slow.resume(alive.clone(), T0 + 1_300);
    slow.on_event_at(connected(T0 + 7_900), T0 + 7_900);
    slow.on_event_at(subscribed(T0 + 8_000), T0 + 8_000);
    let gaps = slow.take_batch().gaps;
    assert_eq!(gaps.len(), 1, "{gaps:?}");
    assert_eq!((gaps[0].from_ms, gaps[0].to_ms), (T0 + 1_000, T0 + 8_000));
    assert_eq!(gaps[0].reason, "restart");

    // Quick: back inside the 2 s allowance, nothing is lost, so there is no gap.
    let mut quick = Engine::new(BuilderConfig::default(), restored.clone(), None);
    quick.resume(alive.clone(), T0 + 1_300);
    quick.on_event_at(connected(T0 + 2_000), T0 + 2_000);
    quick.on_event_at(subscribed(T0 + 2_500), T0 + 2_500);
    assert!(quick.take_batch().gaps.is_empty());

    // Never answered: the one-second housekeeping makes the gap, and a later answer ends it.
    let mut silent = Engine::new(BuilderConfig::default(), restored, None);
    silent.resume(alive, T0 + 1_300);
    silent.housekeeping(T0 + 2_000);
    assert!(
        silent.take_batch().gaps.is_empty(),
        "still inside the allowance"
    );
    silent.housekeeping(T0 + 4_000);
    let g = silent.take_batch().gaps;
    assert_eq!((g.len(), g[0].reason.as_str()), (1, "restart"));
}

#[test]
fn the_first_start_marks_the_partial_first_candle_and_a_restore_does_not() {
    use candlewire_server::engine::EngineConfig;
    let cfg = EngineConfig {
        mark_start: true,
        ..EngineConfig::default()
    };
    let mut e = Engine::with_config(cfg, HashMap::new(), None);
    e.on_event_at(kraken(k_trade(1, T0 + 30_500)), T0 + 30_600);
    e.on_event_at(kraken(k_trade(2, T0 + 31_000)), T0 + 31_100);
    let gaps = e.take_batch().gaps;
    assert_eq!(gaps.len(), 1, "one row, not one per trade: {gaps:?}");
    assert_eq!((gaps[0].from_ms, gaps[0].to_ms), (T0, T0 + 30_500));
    assert_eq!(gaps[0].reason, "feed joined mid-candle");
    // From saved state the first candle is whole: no row.
    let batch = e.final_batch(T0 + 32_000);
    let (restored, _) = alive_state(&batch);
    let mut again = Engine::with_config(cfg, restored, None);
    again.on_event_at(kraken(k_trade(3, T0 + 33_000)), T0 + 33_100);
    assert!(again.take_batch().gaps.is_empty());
    // A trade exactly on the minute has nothing partial before it.
    let mut aligned = Engine::with_config(cfg, HashMap::new(), None);
    aligned.on_event_at(kraken(k_trade(1, T0 + 60_000)), T0 + 60_100);
    assert!(aligned.take_batch().gaps.is_empty());
}

/// Refuses any batch of more than one row for good; a single row waits for `tries` temporary errors,
/// except the candle at `refuse_open_ms`, which is refused for good.
struct Flaky {
    tries: AtomicU32,
    refuse_open_ms: i64,
    written: Mutex<Vec<Batch>>,
}

impl BatchSink for Flaky {
    fn write<'a>(
        &'a self,
        batch: &'a Batch,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), SinkError>> + Send + 'a>>
    {
        Box::pin(async move {
            let rows = batch.candles.len()
                + batch.gaps.len()
                + batch.states.len()
                + batch.alive.len()
                + batch.incomplete.len();
            if rows > 1 {
                return Err(SinkError::Permanent("one row is bad".into()));
            }
            if batch
                .candles
                .iter()
                .any(|c| c.candle.open_ms == self.refuse_open_ms)
            {
                return Err(SinkError::Permanent("value out of range".into()));
            }
            if self.tries.load(Ordering::SeqCst) > 0 {
                self.tries.fetch_sub(1, Ordering::SeqCst);
                return Err(SinkError::Temporary("away".into()));
            }
            self.written.lock().unwrap().push(batch.clone());
            Ok(())
        })
    }
}

#[tokio::test(start_paused = true)]
async fn row_by_row_waits_out_a_temporary_error_and_drops_only_what_is_refused_for_good() {
    let base = now() - now() % 1_000;
    let sink = Arc::new(Flaky {
        tries: AtomicU32::new(10),
        refuse_open_ms: base + 1_000,
        written: Mutex::new(Vec::new()),
    });
    let (tx, rx) = mpsc::channel(100);
    let task = tokio::spawn(run_engine(
        engine(),
        rx,
        Some(sink.clone() as Arc<dyn BatchSink>),
        quick_writer(),
    ));
    tx.send(connected(base)).await.unwrap();
    for i in 0..3u32 {
        tx.send(event(trade(i + 1, base + 100 + i64::from(i) * 1_000, 1)))
            .await
            .unwrap();
    }
    drop(tx);
    assert!(!task.await.unwrap(), "one row was refused for good");
    let mut all = Batch::default();
    for b in sink.written.lock().unwrap().iter() {
        all.merge(b.clone());
    }
    let seconds: Vec<i64> = all
        .candles
        .iter()
        .filter(|c| c.candle.interval == Interval::Second)
        .map(|c| c.candle.open_ms)
        .collect();
    assert!(
        seconds.contains(&base) && seconds.contains(&(base + 2_000)),
        "{seconds:?}"
    );
    assert!(!seconds.contains(&(base + 1_000)));
    assert!(
        !all.states.is_empty() && !all.alive.is_empty(),
        "the state and the alive time were written"
    );
    // The alive row of the last batch says the stop was clean.
    assert!(
        sink.written
            .lock()
            .unwrap()
            .iter()
            .any(|b| b.clean_stop && !b.alive.is_empty()),
        "clean_stop reached the database"
    );
}

/// A database that never answers.
struct Never;

impl BatchSink for Never {
    fn write<'a>(
        &'a self,
        _: &'a Batch,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), SinkError>> + Send + 'a>>
    {
        Box::pin(std::future::pending())
    }
}

#[tokio::test(start_paused = true)]
async fn a_database_that_never_answers_cannot_keep_the_stop_beyond_the_shutdown_budget() {
    let (tx, rx) = mpsc::channel(10);
    let task = tokio::spawn(run_engine(
        engine(),
        rx,
        Some(Arc::new(Never) as Arc<dyn BatchSink>),
        WriterConfig::default(),
    ));
    tx.send(event(trade(1, now(), 1))).await.unwrap();
    tokio::time::sleep(Duration::from_secs(3)).await; // the first batch is stuck in the writer
    tx.send(event(trade(2, now(), 1))).await.unwrap();
    tokio::time::sleep(Duration::from_secs(2)).await;
    drop(tx);
    let stopped_at = tokio::time::Instant::now();
    let ok = task.await.unwrap();
    assert!(!ok);
    assert!(
        stopped_at.elapsed() < Duration::from_secs(20),
        "the stop took {:?}, Docker waits 20 s",
        stopped_at.elapsed()
    );
}
