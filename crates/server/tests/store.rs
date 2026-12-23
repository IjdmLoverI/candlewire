#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

//! Tests against a real PostgreSQL. Run them with `DATABASE_URL=... cargo test -- --ignored`.
//! CI runs them with a PostgreSQL service. Each test uses its own exchange name, so they do not disturb each other.

use std::collections::HashMap;

use candlewire_core::{BuilderConfig, Interval};
use candlewire_server::engine::{Batch, Engine, ExCandle, GapRow};
use candlewire_server::feed::FeedEvent;
use candlewire_server::replay::generate_trades;
use candlewire_server::store::Store;

const T0: i64 = 1_700_000_040_000;

async fn store() -> Store {
    let url = std::env::var("DATABASE_URL").expect("set DATABASE_URL to run the database tests");
    let store = Store::connect(&url).await.unwrap();
    store.migrate().await.unwrap();
    store
}

fn feed(exchange: &str, trades: &[candlewire_core::Trade]) -> Vec<FeedEvent> {
    trades
        .iter()
        .cloned()
        .map(|trade| FeedEvent::Trade {
            exchange: exchange.into(),
            trade,
        })
        .collect()
}

async fn all_candles(
    store: &Store,
    exchange: &str,
    symbol: &str,
    interval: Interval,
) -> Vec<(i64, String, String, String, String, String, u32, bool)> {
    let mut rows = store
        .candles(exchange, symbol, interval, None, 1000)
        .await
        .unwrap();
    rows.sort_by_key(|c| c.candle.open_ms);
    rows.into_iter()
        .map(|x| {
            let (c, closed) = (x.candle, x.closed);
            (
                c.open_ms,
                c.open.to_string(),
                c.high.to_string(),
                c.low.to_string(),
                c.close.to_string(),
                c.volume.to_string(),
                c.trades,
                closed,
            )
        })
        .collect()
}

#[tokio::test]
#[ignore = "needs DATABASE_URL"]
async fn batches_are_upserted_and_a_closed_candle_stays_closed() {
    let store = store().await;
    let ex = "t_upsert";
    let trades = generate_trades(1, "BTC/USD", T0, 30, 200);
    let mut e = Engine::new(BuilderConfig::default(), HashMap::new(), None);
    for ev in feed(ex, &trades[..10]) {
        e.on_event_at(ev, T0 + 6_000);
    }
    store.write_batch(&e.take_batch()).await.unwrap();
    for ev in feed(ex, &trades[10..]) {
        e.on_event_at(ev, T0 + 6_000);
    }
    e.tick(T0 + 60_000);
    store.write_batch(&e.take_batch()).await.unwrap();
    // Writing an old open version again must not reopen a closed candle.
    let stale: Vec<ExCandle> = store
        .candles(ex, "BTC/USD", Interval::Second, None, 5)
        .await
        .unwrap()
        .into_iter()
        .map(|c| ExCandle::new(ex, c.candle, false))
        .collect();
    store
        .write_batch(&Batch {
            candles: stale,
            ..Batch::default()
        })
        .await
        .unwrap();

    let rows = all_candles(&store, ex, "BTC/USD", Interval::Second).await;
    assert_eq!(rows.len(), 6); // 30 trades, 200 ms apart = 6 seconds
    assert!(rows.iter().all(|r| r.7));
    assert_eq!(rows.iter().map(|r| r.6).sum::<u32>(), 30);
}

#[tokio::test]
#[ignore = "needs DATABASE_URL"]
async fn history_paging_and_gaps() {
    let store = store().await;
    let ex = "t_history";
    let trades = generate_trades(2, "ETH/USD", T0, 100, 1000); // 100 seconds, one trade per second
    let mut e = Engine::new(BuilderConfig::default(), HashMap::new(), None);
    for ev in feed(ex, &trades) {
        e.on_event(ev);
    }
    e.on_event_at(
        FeedEvent::Disconnected {
            exchange: ex.into(),
            symbols: vec!["ETH/USD".into()],
            at_ms: T0 + 10_000,
            reason: "test".into(),
        },
        T0 + 15_000,
    );
    e.on_event_at(
        FeedEvent::Connected {
            exchange: ex.into(),
            at_ms: T0 + 20_000,
        },
        T0 + 20_000,
    );
    e.on_event_at(
        FeedEvent::Subscribed {
            exchange: ex.into(),
            symbol: "ETH/USD".into(),
        },
        T0 + 20_000,
    );
    e.tick(T0 + 200_000);
    store.write_batch(&e.take_batch()).await.unwrap();

    let first = store
        .candles(ex, "ETH/USD", Interval::Second, None, 30)
        .await
        .unwrap();
    assert_eq!(first.len(), 30);
    assert!(
        first
            .windows(2)
            .all(|w| w[0].candle.open_ms > w[1].candle.open_ms),
        "newest first"
    );
    let second = store
        .candles(
            ex,
            "ETH/USD",
            Interval::Second,
            Some(first[29].candle.open_ms),
            30,
        )
        .await
        .unwrap();
    assert_eq!(second[0].candle.open_ms, first[29].candle.open_ms - 1000);
    assert_eq!(
        store
            .candles(ex, "ETH/USD", Interval::Minute, None, 10)
            .await
            .unwrap()
            .len(),
        2
    );

    let gaps: Vec<GapRow> = store.gaps(ex, "ETH/USD", 0, None, 100).await.unwrap();
    assert_eq!(
        (gaps.len(), gaps[0].from_ms, gaps[0].to_ms),
        (1, T0 + 10_000, T0 + 20_000)
    );
}

#[tokio::test]
#[ignore = "needs DATABASE_URL"]
async fn a_restart_from_the_database_loses_and_doubles_nothing() {
    let store = store().await;
    let ex = "t_restart";
    let trades = generate_trades(3, "BTC/USD", T0, 400, 90);

    // Reference: one engine, no restart, kept in memory.
    let mut straight = Engine::new(BuilderConfig::default(), HashMap::new(), None);
    for ev in feed("ref", &trades) {
        straight.on_event(ev);
    }
    let mut want = straight.final_batch(T0 + 600_000).candles;
    want.sort_by_key(|c| (c.candle.interval, c.candle.open_ms));

    // Run 1 stops after 250 trades and is dropped without any shutdown step (like a crash after its last commit).
    let mut run1 = Engine::new(BuilderConfig::default(), HashMap::new(), None);
    for ev in feed(ex, &trades[..250]) {
        run1.on_event(ev);
    }
    store.write_batch(&run1.take_batch()).await.unwrap();
    drop(run1);

    // Run 2 loads the saved state. The feed repeats the last 50 trades, then goes on.
    let restored = store
        .load_snapshots()
        .await
        .unwrap()
        .into_iter()
        .filter(|((e, _), _)| e == ex)
        .collect();
    let mut run2 = Engine::new(BuilderConfig::default(), restored, None);
    for ev in feed(ex, &trades[200..]) {
        run2.on_event(ev);
    }
    store
        .write_batch(&run2.final_batch(T0 + 600_000))
        .await
        .unwrap();

    for interval in Interval::ALL {
        let got = store
            .candles(ex, "BTC/USD", interval, None, 1000)
            .await
            .unwrap();
        let expected: Vec<_> = want
            .iter()
            .filter(|c| c.candle.interval == interval)
            .collect();
        assert_eq!(got.len(), expected.len(), "{interval:?}");
        for (g, w) in got.iter().rev().zip(expected) {
            assert_eq!(g.candle, w.candle, "{interval:?} {}", w.candle.open_ms);
        }
    }
}

#[tokio::test]
#[ignore = "needs DATABASE_URL"]
async fn a_late_trade_for_a_second_with_no_candle_is_kept_as_a_gap() {
    let store = store().await;
    let ex = "t_late_gap";
    let mut e = Engine::new(BuilderConfig::default(), HashMap::new(), None);
    let trade = |id: &str, ts: i64| candlewire_core::Trade {
        symbol: "BTC/USD".into(),
        id: id.into(),
        ts_ms: ts,
        price: rust_decimal::Decimal::ONE_HUNDRED,
        qty: rust_decimal::Decimal::ONE,
        side: None,
    };
    for (id, ts) in [("1", T0 + 100), ("2", T0 + 9_000), ("3", T0 + 4_000)] {
        e.on_event_at(
            FeedEvent::Trade {
                exchange: ex.into(),
                trade: trade(id, ts),
            },
            ts + 50,
        );
    }
    let batch = e.take_batch();
    assert_eq!(batch.incomplete.len(), 1, "the late trade was marked");
    store.write_batch(&batch).await.unwrap();
    let rows = store
        .candles(ex, "BTC/USD", Interval::Second, None, 100)
        .await
        .unwrap();
    assert!(
        rows.iter().all(|c| c.candle.open_ms != T0 + 4_000),
        "there is no candle for that second"
    );
    let gaps = store.gaps(ex, "BTC/USD", 0, None, 100).await.unwrap();
    assert!(
        gaps.iter()
            .any(|g| g.from_ms == T0 + 4_000 && g.to_ms == T0 + 5_000 && g.reason.contains("late")),
        "a gap row says so: {gaps:?}"
    );
}

#[tokio::test]
#[ignore = "needs DATABASE_URL"]
async fn a_clean_stop_is_remembered_and_a_running_process_is_not_clean() {
    let store = store().await;
    let ex = "t_clean_flag";
    let mut e = Engine::new(BuilderConfig::default(), HashMap::new(), None);
    e.on_event_at(
        FeedEvent::Connected {
            exchange: ex.into(),
            at_ms: T0,
        },
        T0,
    );
    e.housekeeping(T0 + 1_000);
    store.write_batch(&e.take_batch()).await.unwrap();
    assert!(
        !store.load_alive().await.unwrap()[ex].1,
        "a normal flush is not a clean stop"
    );
    store.write_batch(&e.final_batch(T0 + 2_000)).await.unwrap();
    assert!(
        store.load_alive().await.unwrap()[ex].1,
        "the last batch of a clean stop says so"
    );
    store.mark_running().await.unwrap();
    assert!(
        !store.load_alive().await.unwrap()[ex].1,
        "after the next start it is not clean until it stops again"
    );
}
