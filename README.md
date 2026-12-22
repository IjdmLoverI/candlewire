# Candlewire

A small Rust service that turns public exchange trades into live 1-second and 1-minute candles, stores them in PostgreSQL and shows them in a web page with a live chart and price alerts.

It is my own portfolio project, not client work. **It only reads public prices. It does not trade, it holds no exchange keys, and it gives no advice or predictions.**

![The page at 1440 px: live candles, an alert and the outbox](docs/screenshots/1440.png)

## Try it

You need Docker. The first build downloads the base images, the Rust toolchain and the crates, so it needs the internet once. After that nothing else is needed: no keys, no internet.

```bash
docker compose up
```

Open <http://localhost:3350>. It starts in **replay mode**: generated prices, clearly labelled "Replay data", so it works offline. There is no login. Add a price alert (for example "above 1") and it shows up in the outbox within seconds.

For real prices from Kraken (public feed, no key): `CANDLEWIRE_SOURCES=kraken docker compose up`. Coinbase works the same way (`coinbase`).

## What it does

- **Feeds.** Kraken and Coinbase public trade streams over WebSocket, one adapter each behind one trait. Frame formats come from the exchanges' public docs.
- **Candles.** Open, high, low, close, volume and trade count, with decimal numbers (no floats). Late, repeated and out-of-order trades are handled by written rules: [docs/design.md](docs/design.md).
- **Honest gaps.** A dropped or silent connection is reconnected with growing, jittered pauses. The time with no data is stored as a gap. No candle is invented.
- **Storage.** PostgreSQL with migrations, batch writes, one transaction per batch, and a retention setting.
- **API.** Symbols, candle history with paging, `/healthz`, Prometheus `/metrics`, and a WebSocket for live candles. A slow browser cannot slow the others or grow memory.
- **Alerts.** "Tell me when X goes above or below Y". They land in an outbox on the page, or go to Telegram or a webhook if the server is set up for it. No accounts. Webhooks cannot reach private addresses.
- **Page.** English and Ukrainian, works from 320 px wide, no framework. The chart is [Lightweight Charts](https://github.com/tradingview/lightweight-charts) by TradingView (Apache-2.0, see `crates/server/web/vendor/`).

## How it works

```
exchange WebSocket -> adapter -> engine (candle builder per symbol) -> live broadcast -> browsers and alerts
replay source ----->                                              \-> writer task -> PostgreSQL
```

Two crates: `candlewire-core` (trades, candles, the builder; no I/O) and `candlewire-server` (feeds, engine, storage, API, page). The engine never waits for the database. After a restart it continues exactly: open candles, recent trade ids and the clock are saved in the same transaction as the candles.

## Tests

```bash
cargo fmt --check && cargo clippy --workspace --all-targets -- -D warnings
DATABASE_URL=postgres://... cargo test --workspace -- --include-ignored --skip measure
```

CI runs all of it, plus `cargo deny`, the Docker image, and browser tests against `docker compose up`. What is covered:

- **Core:** unit and property tests, including "a restart at any point gives the same candles".
- **Feeds:** frames from the docs, and a fake exchange that drops, goes silent and sends garbage.
- **Engine:** gaps, clock handling, a stalled or failing database, a row the database refuses.
- **Real binary, real PostgreSQL:** SIGTERM stops cleanly; SIGKILL in the middle of a feed plus a restart gives exactly the candles of an uninterrupted run (every column, including `closed` and `incomplete`), when the exchange repeats its last 50 trades and fewer than 50 arrive between two writes.
- **API:** paging, alert rules, a browser that stops reading, message and socket limits, `/healthz`, SSRF address checks.
- **Page:** layout at 10 widths and 2 heights in both languages, axe accessibility, the alert flow.

No test calls a real exchange.

## Measured

On a GitHub-hosted runner (4 vCPU, 16 GB RAM), 22 December 2026, release build, real PostgreSQL, one symbol. Command: `cargo test --release -p candlewire-server --test measure -- --ignored --nocapture`. Numbers from CI run 51094362632. The throughput changed from run to run (361,000 to 569,000 in earlier runs), so read it as "a few hundred thousand".

- **Throughput:** 300,000 recorded trades went through the candle engine in 0.6 s, about 480,000 trades per second. Database writes are batched behind it. This is the engine, not the network.
- **Delay from trade to browser:** median 0 ms, 95th and 99th percentile 1 ms, longest 1 ms (200 trades per second, 4,000 updates over 20 s, same machine, so no network). An earlier run showed 41 ms at the 99th percentile; that was Nagle's algorithm, and it went away when the server set `TCP_NODELAY`.
- **Memory:** the process peaked at 94 MiB during the throughput run and held 13 MiB with one browser connected.
- **Image:** 98.1 MB. The app container used 3.1 MiB of memory right after start in `docker stats`.

These are small numbers on purpose: the project is small. They are not a claim about busy exchanges.

## Limits

- Replay mode is generated data. Live mode depends on the exchanges' public feeds; both were checked by hand on 22 December 2026, and CI never calls them.
- After a crash, trades from the last second are lost unless the exchange repeats them (Kraken repeats the last 50, Coinbase one). A gap row records it.
- Coinbase cannot refill an outage. A heartbeat shows skipped trades, which are counted and marked.
- A trade that arrives after its candle closed is dropped. The candle is marked `incomplete`; if no other trade reached that second, a short gap row is written instead.
- The saved state keeps the last 1,000 trade ids per symbol; a much busier symbol would need a larger window.
- Telegram and webhook delivery are written and checked for unsafe addresses, but not tested against real servers.
- One server, one database. It is a demo, not a market data platform.

More: [docs/design.md](docs/design.md), [docs/demo-hosting.md](docs/demo-hosting.md). Licence: MIT.
