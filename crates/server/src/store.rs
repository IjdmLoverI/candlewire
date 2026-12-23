//! PostgreSQL storage: batch writes, restore, history and retention.

use std::collections::HashMap;

use candlewire_core::{Candle, Interval, Snapshot};
use rust_decimal::Decimal;
use sqlx::postgres::{PgPool, PgPoolOptions, PgRow};
use sqlx::Row;

use crate::engine::{Batch, ExCandle, GapRow};
use crate::metrics;
use crate::now_ms;

#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("database error: {0}")]
    Db(#[from] sqlx::Error),
    #[error("migration error: {0}")]
    Migrate(#[from] sqlx::migrate::MigrateError),
    #[error("bad data in the database: {0}")]
    Data(String),
}

#[derive(Debug, Clone)]
pub struct Store {
    pool: PgPool,
}

impl StoreError {
    /// True when retrying can never help: the database refused the data (bad value, constraint,
    /// too big a number), as opposed to being away or slow.
    pub fn is_permanent(&self) -> bool {
        match self {
            StoreError::Db(sqlx::Error::Database(e)) => e
                .code()
                .is_some_and(|c| c.starts_with("22") || c.starts_with("23")),
            StoreError::Data(_) => true,
            _ => false,
        }
    }
}

impl Store {
    pub async fn connect(url: &str) -> Result<Self, StoreError> {
        Self::connect_with(url, 8, std::time::Duration::from_secs(10)).await
    }

    /// Like `connect`, with the size of the pool and how long a query waits for a free connection.
    /// Tests use a pool of one that they hold, to make the database look away.
    pub async fn connect_with(
        url: &str,
        max_connections: u32,
        acquire_timeout: std::time::Duration,
    ) -> Result<Self, StoreError> {
        let pool = PgPoolOptions::new()
            .max_connections(max_connections)
            .acquire_timeout(acquire_timeout)
            .connect(url)
            .await?;
        Ok(Self { pool })
    }

    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    pub async fn migrate(&self) -> Result<(), StoreError> {
        sqlx::migrate!("../../migrations").run(&self.pool).await?;
        Ok(())
    }

    /// Writes candles, gaps and builder states in one transaction.
    pub async fn write_batch(&self, batch: &Batch) -> Result<(), StoreError> {
        if batch.is_empty() {
            return Ok(());
        }
        let mut tx = self.pool.begin().await?;
        if !batch.candles.is_empty() {
            let n = batch.candles.len();
            let mut exchange = Vec::with_capacity(n);
            let mut symbol = Vec::with_capacity(n);
            let mut interval = Vec::with_capacity(n);
            let mut open_ms = Vec::with_capacity(n);
            let mut open: Vec<Decimal> = Vec::with_capacity(n);
            let mut high: Vec<Decimal> = Vec::with_capacity(n);
            let mut low: Vec<Decimal> = Vec::with_capacity(n);
            let mut close: Vec<Decimal> = Vec::with_capacity(n);
            let mut volume: Vec<Decimal> = Vec::with_capacity(n);
            let mut trades = Vec::with_capacity(n);
            let mut first_ts = Vec::with_capacity(n);
            let mut last_ts = Vec::with_capacity(n);
            let mut closed = Vec::with_capacity(n);
            for c in &batch.candles {
                exchange.push(c.exchange.clone());
                symbol.push(c.candle.symbol.clone());
                interval.push(c.candle.interval.as_str().to_owned());
                open_ms.push(c.candle.open_ms);
                open.push(c.candle.open);
                high.push(c.candle.high);
                low.push(c.candle.low);
                close.push(c.candle.close);
                volume.push(c.candle.volume);
                trades.push(i32::try_from(c.candle.trades).unwrap_or(i32::MAX));
                first_ts.push(c.candle.first_ts_ms);
                last_ts.push(c.candle.last_ts_ms);
                closed.push(c.closed);
            }
            sqlx::query(
                "INSERT INTO candles (exchange, symbol, interval, open_ms, open, high, low, close, volume, trades, first_ts_ms, last_ts_ms, closed)
                 SELECT * FROM UNNEST($1::text[], $2::text[], $3::text[], $4::bigint[], $5::numeric[], $6::numeric[], $7::numeric[], $8::numeric[], $9::numeric[], $10::int[], $11::bigint[], $12::bigint[], $13::bool[])
                 ON CONFLICT (exchange, symbol, interval, open_ms) DO UPDATE SET
                    open = EXCLUDED.open, high = EXCLUDED.high, low = EXCLUDED.low, close = EXCLUDED.close,
                    volume = EXCLUDED.volume, trades = EXCLUDED.trades, first_ts_ms = EXCLUDED.first_ts_ms,
                    last_ts_ms = EXCLUDED.last_ts_ms, closed = candles.closed OR EXCLUDED.closed",
            )
            .bind(exchange)
            .bind(symbol)
            .bind(interval)
            .bind(open_ms)
            .bind(open)
            .bind(high)
            .bind(low)
            .bind(close)
            .bind(volume)
            .bind(trades)
            .bind(first_ts)
            .bind(last_ts)
            .bind(closed)
            .execute(&mut *tx)
            .await?;
        }
        for (exchange, symbol, interval, open_ms) in &batch.incomplete {
            let marked = sqlx::query("UPDATE candles SET incomplete = true WHERE exchange = $1 AND symbol = $2 AND interval = $3 AND open_ms = $4")
                .bind(exchange)
                .bind(symbol)
                .bind(interval.as_str())
                .bind(open_ms)
                .execute(&mut *tx)
                .await?;
            if marked.rows_affected() == 0 {
                // No trade had reached that second, so there is no candle to mark. The lost trade is a gap.
                sqlx::query("INSERT INTO gaps (exchange, symbol, from_ms, to_ms, reason) VALUES ($1, $2, $3, $4, 'a late trade was lost') ON CONFLICT (exchange, symbol, from_ms) DO NOTHING")
                    .bind(exchange)
                    .bind(symbol)
                    .bind(open_ms)
                    .bind(open_ms + interval.millis())
                    .execute(&mut *tx)
                    .await?;
            }
        }
        for (exchange, alive_ms) in &batch.alive {
            sqlx::query("INSERT INTO feed_state (exchange, alive_ms, clean) VALUES ($1, $2, $3) ON CONFLICT (exchange) DO UPDATE SET alive_ms = GREATEST(feed_state.alive_ms, EXCLUDED.alive_ms), clean = EXCLUDED.clean")
                .bind(exchange)
                .bind(alive_ms)
                .bind(batch.clean_stop)
                .execute(&mut *tx)
                .await?;
        }
        for g in &batch.gaps {
            sqlx::query(
                "INSERT INTO gaps (exchange, symbol, from_ms, to_ms, reason) VALUES ($1, $2, $3, $4, $5)
                 ON CONFLICT (exchange, symbol, from_ms) DO UPDATE SET to_ms = EXCLUDED.to_ms, reason = EXCLUDED.reason",
            )
            .bind(&g.exchange)
            .bind(&g.symbol)
            .bind(g.from_ms)
            .bind(g.to_ms)
            .bind(&g.reason)
            .execute(&mut *tx)
            .await?;
        }
        let saved = now_ms();
        for (exchange, symbol, snapshot) in &batch.states {
            let json =
                serde_json::to_value(snapshot).map_err(|e| StoreError::Data(e.to_string()))?;
            sqlx::query(
                "INSERT INTO builder_state (exchange, symbol, snapshot, saved_ms) VALUES ($1, $2, $3, $4)
                 ON CONFLICT (exchange, symbol) DO UPDATE SET snapshot = EXCLUDED.snapshot, saved_ms = EXCLUDED.saved_ms",
            )
            .bind(exchange)
            .bind(symbol)
            .bind(json)
            .bind(saved)
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        metrics::get()
            .candles_written
            .add(batch.candles.len() as u64);
        Ok(())
    }

    /// Saved builder states, keyed by (exchange, symbol).
    pub async fn load_snapshots(&self) -> Result<HashMap<(String, String), Snapshot>, StoreError> {
        let rows = sqlx::query("SELECT exchange, symbol, snapshot FROM builder_state")
            .fetch_all(&self.pool)
            .await?;
        let mut out = HashMap::new();
        for row in rows {
            let exchange: String = row.try_get("exchange")?;
            let symbol: String = row.try_get("symbol")?;
            let json: serde_json::Value = row.try_get("snapshot")?;
            let snapshot: Snapshot =
                serde_json::from_value(json).map_err(|e| StoreError::Data(e.to_string()))?;
            out.insert((exchange, symbol), snapshot);
        }
        Ok(out)
    }

    /// Candles newest first, older than `before_ms` when given.
    pub async fn candles(
        &self,
        exchange: &str,
        symbol: &str,
        interval: Interval,
        before_ms: Option<i64>,
        limit: i64,
    ) -> Result<Vec<ExCandle>, StoreError> {
        let rows = sqlx::query(
            "SELECT open_ms, open, high, low, close, volume, trades, first_ts_ms, last_ts_ms, closed, incomplete FROM candles
             WHERE exchange = $1 AND symbol = $2 AND interval = $3 AND open_ms < $4
             ORDER BY open_ms DESC LIMIT $5",
        )
        .bind(exchange)
        .bind(symbol)
        .bind(interval.as_str())
        .bind(before_ms.unwrap_or(i64::MAX))
        .bind(limit.clamp(1, 1000))
        .fetch_all(&self.pool)
        .await?;
        rows.iter()
            .map(|r| row_to_candle(r, exchange, symbol, interval))
            .collect()
    }

    /// When each feed was last known to be alive, and whether the last run stopped cleanly.
    pub async fn load_alive(&self) -> Result<HashMap<String, (i64, bool)>, StoreError> {
        let rows = sqlx::query("SELECT exchange, alive_ms, clean FROM feed_state")
            .fetch_all(&self.pool)
            .await?;
        rows.iter()
            .map(|r| {
                Ok((
                    r.try_get("exchange")?,
                    (r.try_get("alive_ms")?, r.try_get("clean")?),
                ))
            })
            .collect()
    }

    /// Says "running": until a clean stop writes true again, a start knows the last run did not end properly.
    pub async fn mark_running(&self) -> Result<(), StoreError> {
        sqlx::query("UPDATE feed_state SET clean = false")
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    /// The gaps of one series that overlap the time from `since_ms` up to (not including) `until_ms`,
    /// oldest first. At most `limit` rows, the newest ones if there are more.
    pub async fn gaps(
        &self,
        exchange: &str,
        symbol: &str,
        since_ms: i64,
        until_ms: Option<i64>,
        limit: i64,
    ) -> Result<Vec<GapRow>, StoreError> {
        let rows = sqlx::query("SELECT from_ms, to_ms, reason FROM gaps WHERE exchange = $1 AND symbol = $2 AND to_ms >= $3 AND from_ms < $4 ORDER BY from_ms DESC LIMIT $5")
            .bind(exchange)
            .bind(symbol)
            .bind(since_ms)
            .bind(until_ms.unwrap_or(i64::MAX))
            .bind(limit.clamp(1, 1000))
            .fetch_all(&self.pool)
            .await?;
        let mut out: Vec<GapRow> = rows
            .iter()
            .map(|r| {
                Ok(GapRow {
                    exchange: exchange.to_owned(),
                    symbol: symbol.to_owned(),
                    from_ms: r.try_get("from_ms")?,
                    to_ms: r.try_get("to_ms")?,
                    reason: r.try_get("reason")?,
                })
            })
            .collect::<Result<_, sqlx::Error>>()?;
        out.reverse();
        Ok(out)
    }

    /// A secret kept in the database: made on first use and the same afterwards.
    pub async fn secret(&self, name: &str) -> Result<String, StoreError> {
        let candidate = uuid::Uuid::new_v4().simple().to_string();
        sqlx::query("INSERT INTO meta (key, value) VALUES ($1, $2) ON CONFLICT (key) DO NOTHING")
            .bind(name)
            .bind(&candidate)
            .execute(&self.pool)
            .await?;
        Ok(sqlx::query_scalar("SELECT value FROM meta WHERE key = $1")
            .bind(name)
            .fetch_one(&self.pool)
            .await?)
    }

    /// Deletes old rows. Returns how many candles went.
    pub async fn retention(
        &self,
        now_ms: i64,
        days_1s: i64,
        days_1m: i64,
    ) -> Result<u64, StoreError> {
        let day = 86_400_000i64;
        let mut removed = 0;
        for (interval, days) in [("1s", days_1s), ("1m", days_1m)] {
            let r = sqlx::query("DELETE FROM candles WHERE interval = $1 AND open_ms < $2")
                .bind(interval)
                .bind(now_ms.saturating_sub(days.saturating_mul(day)))
                .execute(&self.pool)
                .await?;
            removed += r.rows_affected();
        }
        // Alerts and their outbox are kept for a day after they fire (a week if they never fire).
        sqlx::query("DELETE FROM outbox WHERE created_ms < $1")
            .bind(now_ms.saturating_sub(day))
            .execute(&self.pool)
            .await?;
        sqlx::query(
            "DELETE FROM alerts WHERE (fired_ms IS NOT NULL AND fired_ms < $1) OR created_ms < $2",
        )
        .bind(now_ms.saturating_sub(day))
        .bind(now_ms.saturating_sub(7 * day))
        .execute(&self.pool)
        .await?;
        sqlx::query("DELETE FROM gaps WHERE to_ms < $1")
            .bind(now_ms.saturating_sub(days_1m.saturating_mul(day)))
            .execute(&self.pool)
            .await?;
        Ok(removed)
    }
}

fn row_to_candle(
    r: &PgRow,
    exchange: &str,
    symbol: &str,
    interval: Interval,
) -> Result<ExCandle, StoreError> {
    let trades: i32 = r.try_get("trades")?;
    Ok(ExCandle {
        exchange: exchange.to_owned(),
        candle: Candle {
            symbol: symbol.to_owned(),
            interval,
            open_ms: r.try_get("open_ms")?,
            open: r.try_get("open")?,
            high: r.try_get("high")?,
            low: r.try_get("low")?,
            close: r.try_get("close")?,
            volume: r.try_get("volume")?,
            trades: u32::try_from(trades).unwrap_or(0),
            first_ts_ms: r.try_get("first_ts_ms")?,
            last_ts_ms: r.try_get("last_ts_ms")?,
        },
        closed: r.try_get("closed")?,
        incomplete: r.try_get("incomplete")?,
    })
}
