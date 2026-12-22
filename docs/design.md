# Design

Candlewire turns public exchange trades into candles, stores them and shows them live.
It reads prices only. It never trades and holds no keys.

## Crates

| Crate | Does | I/O |
| --- | --- | --- |
| `candlewire-core` | `Trade`, `Candle`, `Interval`, `CandleBuilder`. Decimal numbers (`rust_decimal`), no floats. | none |
| `candlewire-server` | Exchange adapters (Kraken, Coinbase) behind one trait, replay source, storage (sqlx), Axum API and WebSocket, alerts, static web page. | network, database |

The core takes time as an argument and never reads a clock. Live feed, replay and tests all drive it the same way.

## Candle rules

1. A trade belongs to the candle that holds its exchange timestamp. Candles are 1 s and 1 min, aligned to the Unix epoch.
2. Open is the earliest trade of the candle, close the latest, by (timestamp, arrival order). Trades may arrive in any order inside the allowance.
3. The clock is the newest trade time seen, or the time passed to `close_due`, whichever is later. A candle closes when `end + lateness <= clock` (default lateness 2 s).
4. A trade for a closed candle is rejected as `Late`. A repeated trade id is `Duplicate` (last 10,000 ids kept). Every rejection is counted in a metric.
5. A quiet interval makes no candle. Gaps stay gaps. Disconnect periods are stored as gap rows so the API can say "no data here".
6. Restart and crash. For each symbol the writer saves a snapshot (open candles, the last 10,000 trade ids, the builder clock) in the same database transaction as the candle batch. So the database is always consistent with itself. After a restore the same rules apply as if the process never stopped: a repeat is a duplicate, an older trade inside the allowance is merged, a trade for an already closed candle is late. Trades are compared by the exchange trade id, not by time, so many trades on one millisecond are safe.
   - Clean stop: the engine drains its queue, closes nothing early, and writes a final batch with the open candles. Nothing is lost.
   - Crash (kill -9, power loss): the database holds everything up to the last committed batch (a batch is written every second or every 500 trades). Open candles are stored with `closed = false`. Trades received after the last commit are lost, at most about one second, unless the exchange sends them again: Kraken is subscribed with `snapshot: true`, which repeats the last 50 trades, and Coinbase sends the last match on subscribe. Those repeats are matched by trade id against the saved ids, so they fill the hole without doubling. If the stop was longer than the allowance, a gap row records the time between the last saved trade and the restart.
   - This is tested by killing the real binary (SIGKILL) in replay mode and comparing its candles with an uninterrupted run (stage 3, runs in CI with PostgreSQL).

Tested with unit tests and property tests: values are consistent, arrival order inside the allowance does not matter, a restart at any point (with repeated ids, equal timestamps and out-of-order arrival) gives the same candles as an uninterrupted run.

## Tables (PostgreSQL)

```
builder_state(exchange text, symbol text, snapshot jsonb, saved_ms bigint,
              primary key (exchange, symbol))
candles(exchange text, symbol text, interval text, open_ms bigint,
        open numeric, high numeric, low numeric, close numeric, volume numeric,
        trades int, first_ts_ms bigint, last_ts_ms bigint, closed bool,
        primary key (exchange, symbol, interval, open_ms))
gaps(exchange text, symbol text, from_ms bigint, to_ms bigint, reason text,
     primary key (exchange, symbol, from_ms))
alerts(id uuid primary key, symbol text, direction text, price numeric,
       target_kind text, target text, created_ms bigint, fired_ms bigint null)
outbox(id bigserial primary key, alert_id uuid, text text, created_ms bigint)
```

Candles are upserted in batches, one transaction per batch. A retention job deletes candles older than a set age (default 7 days for 1 s, 90 days for 1 min) so the demo cannot grow without limit.

## Flow

```
exchange WebSocket -> adapter -> Trade -> CandleBuilder (per symbol) -> updated candles -> broadcast -> browsers
                                                                     -> closed + open candles -> batch writer -> PostgreSQL
replay file  ------> same Trade stream
```

Each browser has a small bounded queue. A slow browser drops its oldest messages and is told so; it never blocks the others and memory stays bounded.
