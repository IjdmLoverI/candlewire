# Design

Candlewire turns public exchange trades into candles, stores them and shows them live.
It reads prices only. It never trades and holds no keys.

## Crates

| Crate | Does | I/O |
| --- | --- | --- |
| `candlewire-core` | `Trade`, `Candle`, `Interval`, `CandleBuilder`. Decimal numbers (`rust_decimal`), no floats. | none |
| `candlewire-server` | Exchange adapters (Kraken, Coinbase) behind one trait, replay source, engine, storage (sqlx), Axum API and WebSocket, alerts, the static web page. | network, database |

The core takes time as an argument and never reads a clock. Live feed, replay and tests all drive it the same way.

## Candle rules (core)

1. A trade belongs to the candle that holds its exchange timestamp. Candles are 1 s and 1 min, aligned to the Unix epoch.
2. Open is the earliest trade of the candle, close the latest, by (timestamp, arrival order). Trades may arrive in any order inside the allowance.
3. The builder clock is the newest trade time seen, or a time passed to `close_due`. A candle closes when `end + lateness <= clock` (default lateness 2 s).
4. Lateness is judged per candle length. A trade too late for its 1-second candle still goes into its 1-minute candle if that one is open. What could not be filled is reported (`Outcome::lost`) and the stored candle is marked `incomplete`.
5. A trade for a closed candle is `Late`, a repeated trade id is a `Duplicate` (last 1,000 ids kept), a bad value is `Invalid`. Every rejection is counted in a metric.
6. A quiet interval makes no candle. Gaps stay gaps.
7. A snapshot holds the open candles, the recent trade ids and the clock. After a restore the same rules apply as if the process never stopped. Trades are matched by exchange trade id, not by time, so many trades on one millisecond are safe.

## The clock (engine)

The rules, in the order they apply to one trade:

1. **Refuse the future.** A trade whose time is more than 10 s ahead of the **host clock** is refused and counted (`rejected_future`). If the host clock itself is more than 10 s behind, every trade is refused: that is a wrong setup, and it is loud (log, metric, `/healthz` after 20 in a row).
2. **The builder clock follows the trades.** It is the newest trade time seen (core rule 3). Nothing about the host clock enters here, so a host clock that is 90 s ahead or behind, or a feed that is 90 s late, does not change which trades are accepted.
3. **Quiet candles close on a running estimate of exchange time**, not on the host clock: the newest trade time of the exchange plus the time that has passed since that trade arrived. This needs no knowledge of the host clock's offset, and it can only move forward at the speed of real time. Without any trade read yet since the start (and no saved state) nothing is closed this way. After a restart the estimate starts from the saved clock.
4. **When the estimate is held.** It closes candles only for a feed that is connected, has been so for 3 s (the trades an exchange repeats after a connect are old and must be read first), and only when the event queue is empty.
5. **Closed candles stay closed.** The builder remembers the start of the newest closed candle of each length. A trade for a closed candle is lost (marked), never written over the stored candle, even if the clock is pulled back.
6. **A feed behind the clock is pulled back.** If 20 trades of one symbol in a row are too late, the builder clock and the estimate are set back to the time of the newest of them, and the feed goes on from there. The candles that were closed in the meantime stay closed (rule 5), and their trades are counted as lost. While this lasts `/healthz` is bad (late trades count with refused ones).
7. A saved clock that is more than 10 s ahead of the host clock is pulled back at a restore.
8. If more than 5% of trades are late in a minute, a warning says the clock or the load is wrong.

A Coinbase heartbeat carries the last trade id of a product. If it is higher than the last trade read, the difference is counted as missed trades (`missed_trades`) and written as a short gap row. Kraken has no such field.

Exchanges repeat recent trades after a reconnect: Kraken is subscribed with `snapshot: true` (the last 50 trades), Coinbase sends the last match once. Coinbase therefore cannot refill an outage; a gap row says so.

## Gaps

A gap row says "no data from here to there". It is written (and written again, longer, every second) while the cause lasts, so a stop during an outage keeps it.

* **Connection lost.** The start is the last frame that arrived. For each symbol it ends when the exchange acknowledges that symbol's subscription, or at its first trade.
* **Restart.** The engine saves when each feed was last alive and whether the last run stopped cleanly (`feed_state`). At the next start a pending outage begins at that alive time for each saved symbol. It becomes a gap row if data is back later than the lateness allowance (2 s) after it, which is decided when the subscription is acknowledged or a trade arrives, or earlier by the one-second housekeeping if the feed is still not back; it is dropped if data came back inside the allowance. So a slow connect after a clean restart leaves a gap row, and a quick one does not. After a crash the row is always written, however quick the restart, because up to a second of trades after the last write is gone.
* **First start of a live symbol.** The first trades are the exchange's repeats (Kraken: the last 50), so the candle they start in is partial. A row "feed joined mid-candle" covers the time from the start of that minute to the first trade. A symbol the exchange refuses never gets a trade: it shows the error on the page and no row, because no data was ever expected.
* **Missed trades** (Coinbase heartbeats), **dropped candles** (database away for long) and **a late trade for a second with no candle** are written as short rows with their own reason.
* A quiet but connected symbol is not a gap.

## Writing to PostgreSQL

The engine never waits for the database. It hands a merged batch to a writer task through a channel of one. If a write fails or takes more than 10 s, the writer retries; meanwhile the engine keeps reading and merges new changes into one waiting batch (the newest version of each candle wins, at most 200,000 candles are kept). One transaction holds the candle upserts, the incomplete marks, the gaps, the builder states and the alive times.

If the database refuses the data itself (a SQLSTATE of class 22 or 23: bad value, constraint), retrying cannot help. The writer then cuts the batch into single rows, writes each, drops the ones the database refuses, logs them, counts them (`rows_refused`) and goes on; the process exits with code 2 at the end to say so. If more than 200,000 candles are waiting, the oldest closed ones are dropped and a gap row marks the time, so it is not mistaken for a quiet market.

## Restart and crash

* Clean stop (SIGTERM from `docker stop`, or Ctrl-C): the feeds stop, the engine drains its queue and writes a final batch with every open candle and state. All trades the engine had read are kept. The whole shutdown (hand-over and retries) has one budget of 15 s, shorter than the 20 s Docker allows; if the last write does not succeed in it, the log says so and the process exits with code 2. Trades while the process is down are not seen: see Gaps.
* Crash (kill -9, power loss): the database holds everything up to the last committed batch (a batch is handed over every second, or earlier when 500 candles changed). Trades received after that, about one second, are lost unless the exchange sends them again. Kraken's snapshot of the last 50 trades does that; they are matched by trade id against the saved ids, so the hole is filled without doubling. This works while fewer than 50 trades arrive between the last write and the moment the feed is subscribed again, restart time included. A busy pair at 20 trades a second and a 4 s restart loses about 50; the gap row says when. A gap row always records the crash (the process marks `feed_state` as running at start and as clean only at the end of a clean stop).
* The state saved with each batch holds the last 1,000 trade ids per symbol (about 11 KB of JSON). That is far more than the 50 trades Kraken repeats, and covers the lateness allowance at the trade rates of the demo. A busier symbol would need a larger window or a compact form.

## What is tested

* Core: unit tests and property tests (values are consistent; arrival order inside the allowance does not matter; a restart at any point, with equal timestamps and out-of-order arrival, gives the same candles). Not covered by properties yet: repeated ids and late trades together.
* Exchange parsers: frames copied from the public docs.
* Feed: a fake exchange on localhost that drops the connection, goes silent, sends garbage, and a cancel during backoff.
* Engine, with fake time: the gap life cycle, the clock held while a feed is down or settling, repeated trades after a reconnect, future-stamped trades, a host clock 90 s ahead (nothing lost, nothing closed early), 90 s behind (refused, loud, recovers), a feed that turns 90 s late (followed after 20 late trades, closed candles stay closed), a clean restart with a slow or quick connect, the first start, a saved clock that is ahead, and `run_engine` against a database that stalls, fails, refuses one row for good, or never answers (paused Tokio time).
* Supervisor: an engine, a server or a task that ends or panics early stops the rest in order and the exit status says so; a task that will not stop is dropped after 5 s.
* PostgreSQL (CI): upsert rules, paging, gaps, retention, and a restart from the database (an in-process drop after a commit, not a SIGKILL).
* The real binary (CI, PostgreSQL): SIGTERM gives exit code 0 and a final write of the open candles and states. SIGKILL in the middle of a recorded feed, then a restart that gets the last 50 trades again, gives exactly the candles of an uninterrupted run (none lost, none doubled).
* API and WebSocket (CI, PostgreSQL): history paging and input checks, alerts per browser (limits, ownership, firing once, only candles after the alert was made, outbox), a browser that stops reading does not slow another one, a message over 1 KB or any data message closes a socket, one address cannot hold more than its share of sockets, `/healthz` turns bad on refused trades or a stale engine, SSRF address checks (IPv6 only from 2000::/3 minus the special ranges), a limit of active alerts per address (IPv6 per /64), a spike during a database outage, a delete that fails, `X-Forwarded-For` only from a trusted proxy.
* The page (CI, Playwright against `docker compose up`): layout at ten widths and two heights in English and Ukrainian, axe, live updates, the alert flow.
* Not tested: a real `wss://` connection (tests never call an exchange; the TLS provider is chosen explicitly and was checked once by hand), Telegram and webhook delivery to a real server.

## Tables

See `migrations/`. `candles` (primary key exchange, symbol, interval, open time; `closed`, `incomplete`), `gaps`, `builder_state`, `feed_state`, `alerts`, `outbox`.
A retention job deletes candles older than a set age (default 7 days for 1 s, 90 days for 1 min) so the demo cannot grow without limit.

## Flow

```
exchange WebSocket -> adapter -> Trade -> engine (CandleBuilder per symbol) -> live broadcast -> browsers, alert checks
                                                                      -> merged batches -> writer task -> PostgreSQL
replay source ------> same Trade stream
```

The recorded-feed tests turn the retention job and the wall clock off, because their data is old.

Alerts: the alert is saved first and then made active. When a candle crosses its price (the candle's high for "above", its low for "below"; only candles that start after the alert was made), one transaction marks it fired and writes the outbox line; Telegram or a webhook is then sent from a separate task (at most 8 at a time) and the outbox line gets a note. Delivery is at most once. The price loop only moves a crossed alert to a queue. A worker writes the queue, one alert at a time, and tries the same alert again every second until the database takes it, so a spike during a database outage is not lost, and the loop never waits for the database. Alerts in the queue count for the limits. An alert is removed from memory only after the database has deleted it. Candles sent again when they close are ignored.

Each browser reads from one shared ring (4096 candles). A slow browser loses its oldest messages and is told so (`lagged`); a write that blocks for 5 s closes its connection. It never blocks the others and memory stays bounded. The page's Content-Security-Policy keeps `style-src 'self'` and adds one sha256 hash, the library's own logo style (version 5.4.0), so the TradingView logo is shown without loosening the policy. A socket accepts nothing but pings (no message over 1 KB is ever buffered), and one address may hold 20 sockets. Every 2 s each socket also gets the state of its exchange feed (connected, last trade time, error), which the page uses for its badge: it says "Live" only when the feed is connected and trades are arriving.
