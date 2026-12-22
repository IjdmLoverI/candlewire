#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

//! Retention deletes old rows of every exchange, so it lives in its own test binary:
//! cargo runs binaries one after another, and the other database tests cannot lose rows under it.

use std::collections::HashMap;

use candlewire_core::{BuilderConfig, Interval};
use candlewire_server::engine::Engine;
use candlewire_server::feed::FeedEvent;
use candlewire_server::replay::generate_trades;
use candlewire_server::store::Store;

const T0: i64 = 1_700_000_040_000;

#[tokio::test]
#[ignore = "needs DATABASE_URL"]
async fn retention_removes_old_seconds_and_keeps_minutes() {
    let url = std::env::var("DATABASE_URL").expect("set DATABASE_URL to run the database tests");
    let store = Store::connect(&url).await.unwrap();
    store.migrate().await.unwrap();
    let ex = "t_retention";
    let mut e = Engine::new(BuilderConfig::default(), HashMap::new(), None);
    for trade in generate_trades(2, "ETH/USD", T0, 100, 1000) {
        e.on_event(FeedEvent::Trade {
            exchange: ex.into(),
            trade,
        });
    }
    e.tick(T0 + 200_000);
    store.write_batch(&e.take_batch()).await.unwrap();

    // An alert that fired two days ago, with its outbox line, must go too.
    sqlx::query("INSERT INTO alerts (id, client, exchange, symbol, direction, price, target, created_ms, fired_ms) VALUES ('t_ret_alert', 't_ret_client', 't_retention', 'ETH/USD', 'above', 1, '{\"kind\":\"outbox\"}', $1, $1)").bind(T0).execute(store.pool()).await.unwrap();
    sqlx::query("INSERT INTO outbox (client, alert_id, text, created_ms) VALUES ('t_ret_client', 't_ret_alert', 'x', $1)").bind(T0).execute(store.pool()).await.unwrap();

    // "Now" is a day and ten minutes after the data; the limit for seconds is one day, for minutes 90 days.
    let removed = store
        .retention(T0 + 86_400_000 + 600_000, 1, 90)
        .await
        .unwrap();
    assert!(removed >= 100);
    assert!(store
        .candles(ex, "ETH/USD", Interval::Second, None, 10)
        .await
        .unwrap()
        .is_empty());
    assert_eq!(
        store
            .candles(ex, "ETH/USD", Interval::Minute, None, 10)
            .await
            .unwrap()
            .len(),
        2
    );
    let left: i64 = sqlx::query_scalar("SELECT (SELECT count(*) FROM alerts WHERE client = 't_ret_client') + (SELECT count(*) FROM outbox WHERE client = 't_ret_client')")
        .fetch_one(store.pool())
        .await
        .unwrap();
    assert_eq!(
        left, 0,
        "old fired alerts and their outbox lines are removed"
    );
}
