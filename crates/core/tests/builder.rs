#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use candlewire_core::{BuilderConfig, Candle, CandleBuilder, Interval, Rejected, Snapshot, Trade};
use proptest::prelude::*;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;

const T0: i64 = 1_700_000_040_000; // a whole minute

fn trade(id: &str, ts_ms: i64, price: Decimal, qty: Decimal) -> Trade {
    Trade {
        symbol: "BTC/USD".into(),
        id: id.into(),
        ts_ms,
        price,
        qty,
        side: None,
    }
}

fn builder() -> CandleBuilder {
    CandleBuilder::new("BTC/USD", BuilderConfig::default())
}

fn find(candles: &[Candle], interval: Interval, open_ms: i64) -> &Candle {
    candles
        .iter()
        .find(|c| c.interval == interval && c.open_ms == open_ms)
        .expect("candle")
}

#[test]
fn builds_ohlcv_for_both_intervals() {
    let mut b = builder();
    b.on_trade(&trade("1", T0 + 100, dec!(100.5), dec!(1)));
    b.on_trade(&trade("2", T0 + 200, dec!(101), dec!(0.5)));
    b.on_trade(&trade("3", T0 + 300, dec!(99), dec!(2)));
    let out = b.on_trade(&trade("4", T0 + 900, dec!(100), dec!(0.25)));
    let s = find(&out.updated, Interval::Second, T0);
    assert_eq!(
        (s.open, s.high, s.low, s.close),
        (dec!(100.5), dec!(101), dec!(99), dec!(100))
    );
    assert_eq!(s.volume, dec!(3.75));
    assert_eq!(s.trades, 4);
    let m = find(&out.updated, Interval::Minute, T0);
    assert_eq!(m.trades, 4);
}

#[test]
fn out_of_order_trades_inside_the_allowance_give_the_same_candle() {
    let mut ordered = builder();
    let mut shuffled = builder();
    let trades = [
        trade("1", T0 + 100, dec!(10), dec!(1)),
        trade("2", T0 + 400, dec!(12), dec!(1)),
        trade("3", T0 + 700, dec!(11), dec!(1)),
    ];
    for t in &trades {
        ordered.on_trade(t);
    }
    for i in [2, 0, 1] {
        shuffled.on_trade(&trades[i]);
    }
    assert_eq!(ordered.snapshot().candles, shuffled.snapshot().candles);
    let snap = ordered.snapshot();
    let s = find(&snap.candles, Interval::Second, T0);
    assert_eq!((s.open, s.close), (dec!(10), dec!(11)));
}

#[test]
fn a_repeated_trade_id_is_dropped() {
    let mut b = builder();
    b.on_trade(&trade("1", T0 + 100, dec!(10), dec!(1)));
    let out = b.on_trade(&trade("1", T0 + 100, dec!(10), dec!(1)));
    assert_eq!(out.rejected, Some(Rejected::Duplicate));
    assert_eq!(b.snapshot().candles[0].trades, 1);
}

#[test]
fn a_late_trade_is_accepted_inside_the_allowance_and_rejected_after_it() {
    let mut b = builder();
    b.on_trade(&trade("1", T0 + 500, dec!(10), dec!(1)));
    // Clock T0+2500: second [T0, T0+1000) ends at +1000, allowance 2000, so it closes at +3000.
    b.on_trade(&trade("2", T0 + 2_500, dec!(11), dec!(1)));
    let late = b.on_trade(&trade("3", T0 + 900, dec!(9), dec!(1)));
    assert_eq!(late.rejected, None);
    let closed = b
        .on_trade(&trade("4", T0 + 3_100, dec!(12), dec!(1)))
        .closed;
    let first = find(&closed, Interval::Second, T0);
    assert_eq!(first.low, dec!(9));
    assert_eq!(first.trades, 2);
    // Too late for its second, but the minute is still open: it goes there and the second is reported short.
    let too_late = b.on_trade(&trade("5", T0 + 800, dec!(8), dec!(1)));
    assert_eq!(too_late.rejected, None);
    assert_eq!(too_late.lost, vec![(Interval::Second, T0)]);
    // Too late for both candles: rejected.
    let way_late = b.on_trade(&trade("6", T0 - 30_000, dec!(8), dec!(1)));
    assert_eq!(way_late.rejected, Some(Rejected::Late));
}

#[test]
fn quiet_intervals_make_no_candles() {
    let mut b = builder();
    b.on_trade(&trade("1", T0 + 100, dec!(10), dec!(1)));
    let out = b.on_trade(&trade("2", T0 + 10_100, dec!(11), dec!(1)));
    let seconds: Vec<i64> = out
        .closed
        .iter()
        .filter(|c| c.interval == Interval::Second)
        .map(|c| c.open_ms)
        .collect();
    assert_eq!(seconds, vec![T0]);
}

#[test]
fn close_due_closes_candles_of_a_quiet_market() {
    let mut b = builder();
    b.on_trade(&trade("1", T0 + 100, dec!(10), dec!(1)));
    assert!(b.close_due(T0 + 2_999).is_empty());
    let closed = b.close_due(T0 + 3_000);
    assert_eq!(closed.len(), 1);
    assert_eq!(closed[0].interval, Interval::Second);
}

#[test]
fn bad_trades_are_rejected() {
    let mut b = builder();
    for t in [
        trade("a", T0, dec!(0), dec!(1)),
        trade("b", T0, dec!(-1), dec!(1)),
        trade("c", T0, dec!(1), dec!(-1)),
        trade("d", 0, dec!(1), dec!(1)),
    ] {
        assert_eq!(b.on_trade(&t).rejected, Some(Rejected::Invalid));
    }
    let mut other = trade("e", T0, dec!(1), dec!(1));
    other.symbol = "ETH/USD".into();
    assert_eq!(b.on_trade(&other).rejected, Some(Rejected::Invalid));
    assert!(b.snapshot().candles.is_empty());
}

/// Runs `trades` straight through, and again with a restart after `cut` trades (the snapshot goes
/// through JSON, as it would through the database). Returns both final snapshots.
fn straight_and_restarted(
    trades: &[Trade],
    cut: usize,
    cfg: BuilderConfig,
) -> (Snapshot, Snapshot) {
    let mut straight = CandleBuilder::new("BTC/USD", cfg);
    for t in trades {
        straight.on_trade(t);
    }
    let mut first = CandleBuilder::new("BTC/USD", cfg);
    for t in &trades[..cut] {
        first.on_trade(t);
    }
    let saved: Snapshot =
        serde_json::from_str(&serde_json::to_string(&first.snapshot()).unwrap()).unwrap();
    let mut second = CandleBuilder::restore("BTC/USD", cfg, saved);
    for t in &trades[cut..] {
        second.on_trade(t);
    }
    (straight.snapshot(), second.snapshot())
}

#[test]
fn restart_continues_the_open_candle_and_drops_a_repeated_trade() {
    let trades = vec![
        trade("1", T0 + 100, dec!(10), dec!(1)),
        trade("2", T0 + 300, dec!(12), dec!(2)),
        trade("3", T0 + 500, dec!(9), dec!(1)),
        trade("4", T0 + 700, dec!(11), dec!(3)),
        trade("5", T0 + 900, dec!(10.5), dec!(1)),
    ];
    let mut straight = builder();
    for t in &trades {
        straight.on_trade(t);
    }
    let mut first = builder();
    for t in &trades[..3] {
        first.on_trade(t);
    }
    let mut second = CandleBuilder::restore("BTC/USD", BuilderConfig::default(), first.snapshot());
    // The feed repeats a trade from before the stop (a snapshot after reconnect), then goes on.
    assert_eq!(
        second.on_trade(&trades[2]).rejected,
        Some(Rejected::Duplicate)
    );
    for t in &trades[3..] {
        second.on_trade(t);
    }
    assert_eq!(second.snapshot(), straight.snapshot());
}

#[test]
fn two_trades_on_the_same_millisecond_split_by_a_restart_are_both_kept() {
    let trades = vec![
        trade("1", T0 + 100, dec!(10), dec!(1)),
        trade("2", T0 + 400, dec!(12), dec!(2)),
        trade("3", T0 + 400, dec!(13), dec!(4)), // same millisecond as "2", arrives after the restart
    ];
    let (straight, restarted) = straight_and_restarted(&trades, 2, BuilderConfig::default());
    assert_eq!(restarted, straight);
    let s = restarted
        .candles
        .iter()
        .find(|c| c.interval == Interval::Second)
        .unwrap();
    assert_eq!(s.trades, 3);
    assert_eq!(s.volume, dec!(7));
    assert_eq!(s.close, dec!(13));
}

#[test]
fn an_older_trade_arriving_just_after_a_restart_is_merged_not_lost() {
    let trades = vec![
        trade("1", T0 + 100, dec!(10), dec!(1)),
        trade("3", T0 + 600, dec!(12), dec!(1)),
        trade("2", T0 + 300, dec!(8), dec!(1)), // older than "3", arrives after the restart
    ];
    let (straight, restarted) = straight_and_restarted(&trades, 2, BuilderConfig::default());
    assert_eq!(restarted, straight);
    let s = restarted
        .candles
        .iter()
        .find(|c| c.interval == Interval::Second)
        .unwrap();
    assert_eq!((s.trades, s.low, s.close), (3, dec!(8), dec!(12)));
}

#[test]
fn a_trade_for_a_candle_closed_before_the_restart_is_still_late() {
    let cfg = BuilderConfig::default();
    let mut first = CandleBuilder::new("BTC/USD", cfg);
    first.on_trade(&trade("1", T0 + 100, dec!(10), dec!(1)));
    first.on_trade(&trade("2", T0 + 5_000, dec!(11), dec!(1))); // closes the first second
    let mut second = CandleBuilder::restore("BTC/USD", cfg, first.snapshot());
    assert_eq!(
        second
            .on_trade(&trade("3", T0 - 30_000, dec!(9), dec!(1)))
            .rejected,
        Some(Rejected::Late)
    );
    // Its second is closed, so a trade for it reaches only the minute that is still open.
    let out = second.on_trade(&trade("4", T0 + 200, dec!(9), dec!(1)));
    assert_eq!(out.lost, vec![(Interval::Second, T0)]);
}

fn arb_trades() -> impl Strategy<Value = Vec<Trade>> {
    prop::collection::vec((0i64..2_000, 1i64..100_000, 0i64..10_000), 1..40).prop_map(|rows| {
        rows.into_iter()
            .enumerate()
            .map(|(i, (dt, price, qty))| {
                trade(
                    &i.to_string(),
                    T0 + dt,
                    Decimal::new(price, 2),
                    Decimal::new(qty, 2),
                )
            })
            .collect()
    })
}

fn wide() -> BuilderConfig {
    BuilderConfig {
        lateness_ms: 10_000,
        dedupe_window: 100,
    }
}

proptest! {
    #[test]
    fn candle_values_are_consistent(trades in arb_trades()) {
        let mut b = CandleBuilder::new("BTC/USD", wide());
        for t in &trades { b.on_trade(t); }
        for c in b.snapshot().candles {
            prop_assert!(c.low <= c.open && c.open <= c.high);
            prop_assert!(c.low <= c.close && c.close <= c.high);
            let inside: Vec<&Trade> = trades.iter().filter(|t| c.interval.bucket_start(t.ts_ms) == c.open_ms).collect();
            prop_assert_eq!(c.trades as usize, inside.len());
            let volume: Decimal = inside.iter().map(|t| t.qty).sum();
            prop_assert_eq!(c.volume, volume);
            prop_assert_eq!(c.high, inside.iter().map(|t| t.price).max().unwrap());
            prop_assert_eq!(c.low, inside.iter().map(|t| t.price).min().unwrap());
        }
    }

    #[test]
    fn arrival_order_inside_the_allowance_does_not_matter(trades in arb_trades(), seed in any::<u64>()) {
        let mut sorted = trades.clone();
        sorted.sort_by_key(|t| t.ts_ms);
        let mut shuffled = trades.clone();
        let n = shuffled.len();
        let mut s = seed | 1;
        for i in (1..n).rev() {
            s ^= s << 13; s ^= s >> 7; s ^= s << 17;
            shuffled.swap(i, (s % (i as u64 + 1)) as usize);
        }
        let mut a = CandleBuilder::new("BTC/USD", wide());
        let mut b = CandleBuilder::new("BTC/USD", wide());
        for t in &sorted { a.on_trade(t); }
        for t in &shuffled { b.on_trade(t); }
        // Open and close of equal timestamps may tie-break by arrival; compare what does not depend on it.
        let strip = |s: Snapshot| s.candles.into_iter().map(|c| (c.interval, c.open_ms, c.high, c.low, c.volume, c.trades, c.first_ts_ms, c.last_ts_ms)).collect::<Vec<_>>();
        prop_assert_eq!(strip(a.snapshot()), strip(b.snapshot()));
    }

    #[test]
    fn a_restart_at_any_point_gives_the_same_candles(trades in arb_trades(), cut in 0usize..40) {
        // Arrival order as generated: out of order, many trades on the same millisecond.
        let cut = cut.min(trades.len());
        let (straight, restarted) = straight_and_restarted(&trades, cut, wide());
        prop_assert_eq!(restarted, straight);
    }
}

#[test]
fn a_trade_too_late_for_its_second_still_goes_into_the_open_minute() {
    let mut b = builder();
    b.on_trade(&trade("1", T0 + 100, dec!(10), dec!(1)));
    // 5 s later the first second is closed (end + 2 s allowance passed), the minute is still open.
    b.on_trade(&trade("2", T0 + 5_000, dec!(11), dec!(1)));
    let out = b.on_trade(&trade("3", T0 + 300, dec!(9), dec!(2))); // a repeat after a reconnect, now late for its second
    assert_eq!(out.rejected, None);
    assert_eq!(out.lost, vec![(Interval::Second, T0)]);
    assert_eq!(out.updated.len(), 1);
    let m = &out.updated[0];
    assert_eq!(
        (m.interval, m.trades, m.volume, m.low),
        (Interval::Minute, 3, dec!(4), dec!(9))
    );
}

#[test]
fn a_trade_late_for_every_candle_reports_what_it_could_not_fill() {
    let mut b = builder();
    b.on_trade(&trade("1", T0 + 100, dec!(10), dec!(1)));
    b.on_trade(&trade("2", T0 + 200_000, dec!(11), dec!(1))); // closes the first minute and second
    let out = b.on_trade(&trade("3", T0 + 300, dec!(9), dec!(2)));
    assert_eq!(out.rejected, Some(Rejected::Late));
    assert_eq!(out.lost.len(), 2);
}

#[test]
fn a_restored_clock_can_be_pulled_back() {
    let mut first = builder();
    first.on_trade(&trade("1", T0 + 3_600_000, dec!(10), dec!(1))); // a trade an hour "in the future"
    let mut second = CandleBuilder::restore("BTC/USD", BuilderConfig::default(), first.snapshot());
    assert_eq!(
        second
            .on_trade(&trade("2", T0 + 100, dec!(9), dec!(1)))
            .rejected,
        Some(Rejected::Late)
    );
    second.clamp_clock(T0 + 1_000);
    assert_eq!(
        second
            .on_trade(&trade("3", T0 + 200, dec!(9), dec!(1)))
            .rejected,
        None
    );
}

#[test]
fn a_candle_that_was_closed_is_not_opened_again_after_the_clock_is_pulled_back() {
    let mut b = builder();
    b.on_trade(&trade("1", T0 + 100, dec!(10), dec!(1)));
    let closed = b
        .on_trade(&trade("2", T0 + 5_000, dec!(11), dec!(1)))
        .closed;
    assert!(closed
        .iter()
        .any(|c| c.interval == Interval::Second && c.open_ms == T0));
    b.pull_clock_back(T0 + 200); // the clock was wrong and is corrected
    let again = b.on_trade(&trade("3", T0 + 300, dec!(9), dec!(1)));
    // The second T0 was closed and stored. It must not start again from this one trade.
    assert!(again
        .updated
        .iter()
        .all(|c| !(c.interval == Interval::Second && c.open_ms == T0)));
    assert_eq!(again.lost, vec![(Interval::Second, T0)]);
    // The minute is still open and takes the trade; later seconds work as usual.
    assert!(again
        .updated
        .iter()
        .any(|c| c.interval == Interval::Minute && c.trades == 3));
    let next = b.on_trade(&trade("4", T0 + 5_500, dec!(12), dec!(1)));
    assert!(next.rejected.is_none());
}

#[test]
fn the_closed_marks_survive_a_restart() {
    let mut first = builder();
    first.on_trade(&trade("1", T0 + 100, dec!(10), dec!(1)));
    first.on_trade(&trade("2", T0 + 5_000, dec!(11), dec!(1)));
    let snap: Snapshot =
        serde_json::from_str(&serde_json::to_string(&first.snapshot()).unwrap()).unwrap();
    assert!(!snap.closed_through.is_empty());
    let mut second = CandleBuilder::restore("BTC/USD", BuilderConfig::default(), snap);
    second.pull_clock_back(T0);
    assert_eq!(
        second
            .on_trade(&trade("3", T0 + 300, dec!(9), dec!(1)))
            .lost,
        vec![(Interval::Second, T0)]
    );
}
