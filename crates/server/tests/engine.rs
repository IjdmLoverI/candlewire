#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::collections::HashMap;

use candlewire_core::{BuilderConfig, Interval, Trade};
use candlewire_server::engine::{Batch, Engine};
use candlewire_server::feed::{backoff_delay, FeedEvent};
use candlewire_server::replay::generate_trades;
use proptest::prelude::*;
use std::time::Duration;

const T0: i64 = 1_700_000_040_000;

fn event(trade: Trade) -> FeedEvent {
    FeedEvent::Trade {
        exchange: "replay".into(),
        trade,
    }
}

fn run(trades: &[Trade]) -> Engine {
    let mut e = Engine::new(BuilderConfig::default(), HashMap::new(), None);
    for t in trades {
        e.on_event(event(t.clone()));
    }
    e
}

#[test]
fn a_batch_holds_updated_and_closed_candles_and_the_state() {
    let trades = generate_trades(1, "BTC/USD", T0, 50, 200); // 10 seconds of trades
    let mut e = run(&trades);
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
    assert!(e.take_batch().is_empty(), "a second take has nothing new");
}

#[test]
fn a_gap_event_becomes_one_row_per_symbol() {
    let mut e = Engine::new(BuilderConfig::default(), HashMap::new(), None);
    e.on_event(FeedEvent::Gap {
        exchange: "kraken".into(),
        symbols: vec!["BTC/USD".into(), "ETH/USD".into()],
        from_ms: 1,
        to_ms: 9,
        reason: "disconnected".into(),
    });
    let b = e.take_batch();
    assert_eq!(b.gaps.len(), 2);
    assert_eq!((b.gaps[0].from_ms, b.gaps[0].to_ms), (1, 9));
}

#[test]
fn a_restored_engine_reports_the_downtime_as_a_gap() {
    let trades = generate_trades(2, "BTC/USD", T0, 10, 100);
    let mut first = run(&trades);
    let saved: HashMap<(String, String), _> = first
        .take_batch()
        .states
        .into_iter()
        .map(|(e, s, snap)| ((e, s), snap))
        .collect();
    let mut second = Engine::new(BuilderConfig::default(), saved, None);
    second.note_restart(T0 + 60_000);
    let b = second.take_batch();
    assert_eq!(b.gaps.len(), 1);
    assert_eq!(b.gaps[0].reason, "restart");
}

#[test]
fn restart_through_saved_state_gives_the_same_candles_as_no_restart() {
    let trades = generate_trades(3, "ETH/USD", T0, 200, 150);
    let mut straight = run(&trades);
    let mut expected = straight.final_batch();

    let mut first = run(&trades[..120]);
    let mut saved_batch: Batch = first.final_batch();
    let saved: HashMap<(String, String), _> = saved_batch
        .states
        .drain(..)
        .map(|(e, s, snap)| ((e, s), snap))
        .collect();
    let mut second = Engine::new(BuilderConfig::default(), saved, None);
    // The feed repeats the last 50 trades after the restart (Kraken snapshot), then goes on.
    for t in &trades[70..] {
        second.on_event(event(t.clone()));
    }
    let mut after = second.final_batch();
    // Candles written before the restart plus candles after it, newest version wins.
    saved_batch.merge(after.clone());
    let key = |c: &candlewire_server::engine::ExCandle| {
        (c.candle.symbol.clone(), c.candle.interval, c.candle.open_ms)
    };
    let mut got: Vec<_> = saved_batch
        .candles
        .iter()
        .map(|c| (key(c), c.candle.clone()))
        .collect();
    let mut want: Vec<_> = expected
        .candles
        .drain(..)
        .map(|c| (key(&c), c.candle))
        .collect();
    got.sort_by_key(|(k, _)| k.clone());
    want.sort_by_key(|(k, _)| k.clone());
    assert_eq!(got, want);
    after.candles.clear();
}

proptest! {
    #[test]
    fn backoff_grows_and_stays_in_bounds(attempt in 0u32..64, unit in 0.0f64..=1.0) {
        let (min, max) = (Duration::from_secs(1), Duration::from_secs(60));
        let d = backoff_delay(min, max, attempt, unit);
        prop_assert!(d <= max);
        prop_assert!(d >= min / 2);
        // Without jitter the pause never shrinks as attempts grow.
        prop_assert!(backoff_delay(min, max, attempt + 1, 1.0) >= backoff_delay(min, max, attempt, 1.0));
    }
}
