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
    let ended = e.take_batch();
    assert_eq!(
        (ended.gaps[0].from_ms, ended.gaps[0].to_ms),
        (T0 + 5_000, T0 + 50_000)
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
    let alive: HashMap<String, i64> = batch.alive.into_iter().collect();

    let mut second = Engine::new(BuilderConfig::default(), restored, None);
    second.resume(alive, T0 + 600_000); // ten minutes later, and the network is still down
    second.housekeeping(T0 + 601_000);
    let b = second.take_batch();
    assert_eq!(b.gaps.len(), 1);
    assert_eq!(b.gaps[0].reason, "restart");
    assert_eq!(b.gaps[0].from_ms, T0 + 1_000);
    assert_eq!(b.gaps[0].to_ms, T0 + 601_000);
    second.on_event_at(connected(T0 + 700_000), T0 + 700_000);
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
    let alive: HashMap<String, i64> = batch.alive.into_iter().collect();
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
        final_attempts: 2,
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
    let base = now();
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
