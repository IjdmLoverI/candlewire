# Candlewire

A small Rust service that turns public exchange trades into live 1-second and 1-minute candles, stores them in PostgreSQL and shows them in a web page with a live chart and price alerts.

It is my own portfolio project, not client work. **It only reads public prices. It does not trade, it holds no exchange keys, and it gives no advice or predictions.**

![Live one-minute candles from Coinbase, with three price alerts](docs/screenshots/1440.png)

## Try it

You need Docker. The first build downloads the base images, the Rust toolchain and the crates, so it needs the internet once. After that nothing else is needed: no keys, no internet.

```bash
docker compose up
```

Open <http://localhost:3350>. It starts in **replay mode**: generated prices, clearly labelled "Replay data", so it works offline. There is no login. Add a price alert (for example "above 1") and it shows up in the outbox within seconds. All times on the page are UTC. Another port: `PORT=8080 docker compose up`.

For real prices from Kraken (public feed, no key):

```bash
CANDLEWIRE_SOURCES=kraken docker compose up          # Linux, macOS
```

```powershell
$env:CANDLEWIRE_SOURCES = "kraken"; docker compose up   # PowerShell
```

Or put `CANDLEWIRE_SOURCES=kraken` in a file named `.env` next to `docker-compose.yml`. Coinbase works the same way (`coinbase`). Every setting is listed in [docs/demo-hosting.md](docs/demo-hosting.md).

## What it does

- **Feeds.** Kraken and Coinbase public trade streams over WebSocket, one adapter each behind one trait. Frame formats come from the exchanges' public docs.
- **Candles.** Open, high, low, close, volume and trade count, with decimal numbers (no floats). Late, repeated and out-of-order trades are handled by written rules: [docs/design.md](docs/design.md).
- **Gaps are recorded.** A dropped or silent connection is reconnected with growing, jittered pauses. The time with no data is stored as a gap. No candle is invented.
- **Storage.** PostgreSQL with migrations, batch writes, one transaction per batch, and a retention setting.
- **API.** Symbols, candle history with paging, `/healthz`, Prometheus `/metrics`, and a WebSocket for live candles: [docs/api.md](docs/api.md). A slow browser cannot slow the others or grow memory.
- **Alerts.** "Tell me when X goes above or below Y". They land in an outbox on the page, or go to Telegram or a webhook if the server is set up for it. No accounts. Webhooks cannot reach private addresses.
- **Page.** English and Ukrainian, works from 320 px wide, no framework. The chart is [Lightweight Charts](https://github.com/tradingview/lightweight-charts) by TradingView (Apache-2.0, see `crates/server/web/vendor/`).

## How it works

```
exchange WebSocket -> adapter -> engine (candle builder per symbol) -> live broadcast -> browsers and alerts
replay source ----->                                              \-> writer task -> PostgreSQL
```

Two crates: `candlewire-core` (trades, candles, the builder; no I/O) and `candlewire-server` (feeds, engine, storage, API, page). The engine never waits for the database. After a clean stop it continues where it was: open candles, recent trade ids and the clock are saved in the same transaction as the candles. After a crash the last second can be lost (see Limits).

## Tests

```bash
cargo fmt --check && cargo clippy --workspace --all-targets -- -D warnings

# a throw-away PostgreSQL for the database tests (the same settings as CI)
docker run -d --name cw-pg -p 5432:5432 -e POSTGRES_USER=candlewire -e POSTGRES_PASSWORD=candlewire -e POSTGRES_DB=candlewire postgres:16
export DATABASE_URL=postgres://candlewire:candlewire@localhost:5432/candlewire   # PowerShell: $env:DATABASE_URL = "..."
cargo test --workspace -- --include-ignored --skip measure
```

The tests of the real binary (SIGTERM, SIGKILL) run on Linux and macOS only; on Windows they are skipped, and CI runs them.

The browser tests need Node.js and a freshly started app with higher alert limits, because they add many alerts from one address:

```bash
CANDLEWIRE_ALERTS_PER_MIN=1000 CANDLEWIRE_ALERTS_PER_IP=1000 docker compose up -d --build --wait
cd web-tests && npm ci && npx playwright install chromium && npx playwright test
```

CI runs all of it, plus `cargo deny`, the Docker image, and browser tests against `docker compose up`. What is covered:

- **Core:** unit and property tests, including "a restart at any point gives the same candles".
- **Feeds:** frames from the docs, and a fake exchange that drops, goes silent and sends garbage.
- **Engine:** gaps, clock handling with fake time (host clock 90 s ahead or behind, a feed 90 s late, a clean restart with a slow connect, the first start), a stalled or failing database, a row the database refuses.
- **Real binary, real PostgreSQL:** SIGTERM stops cleanly; SIGKILL in the middle of a feed plus a restart gives exactly the candles of an uninterrupted run (every column of the table except the exchange and the symbol, which do not change in the test), when the exchange repeats its last 50 trades and fewer than 50 arrive between two writes.
- **API:** paging, alert rules, a browser that stops reading, message, socket and connection limits, clients that hold connections, `/healthz`, SSRF address checks.
- **Page:** layout at 10 widths and 2 heights in both languages, axe accessibility, the alert flow, a Ukrainian page with no English words left, a failed remove, prices typed with a comma, an outage while the page is open (note and hole in the chart), a page that fell behind, a refused socket, the focus in a list that refreshes.

No test calls a real exchange.

## Measured

On a GitHub-hosted runner (4 vCPU, 16 GB RAM), 22 December 2026, release build, real PostgreSQL, one symbol. Command: `cargo test --release -p candlewire-server --test measure -- --ignored --nocapture`. Numbers from CI run 51094362632. The throughput changed from run to run (about 350,000 to 570,000 trades a second), so read it as "a few hundred thousand".

- **Throughput:** 300,000 generated trades, played from memory, went through the candle engine in 0.6 s, about 480,000 trades per second. Database writes are batched behind it. This is the engine, not the network.
- **Delay from trade to browser:** median 0 ms, 95th and 99th percentile 1 ms, longest 1 ms (200 trades per second, 4,000 updates over 20 s, same machine, so no network). Before `TCP_NODELAY` was set, 3 of 6 runs showed about 41 ms at the 99th percentile (Nagle's algorithm); the 5 runs since then show 1 ms.
- **Memory:** the process peaked at 94 MiB during the throughput run and held 13 MiB with one browser connected.
- **Image:** 98.1 MB. The app container used 3.1 MiB of memory right after start in `docker stats`.

These are test numbers from one machine. They say how fast the engine works on generated trades. They do not tell how it behaves with a busy exchange, a slow network or a large database: that was not measured.

## Limits

- Replay mode is generated data. Live mode depends on the exchanges' public feeds; both were checked by hand on 22 December 2026, and CI never calls them.
- After a crash, trades from the last second are lost unless the exchange repeats them (Kraken repeats the last 50, Coinbase one). The refill works while fewer than 50 trades arrive between the last write and the moment the feed is subscribed again, restart time included. A gap row records the crash.
- Coinbase cannot refill an outage. A heartbeat shows skipped trades, which are counted and marked.
- A trade that arrives after its candle closed is dropped. The candle is marked `incomplete`; if no other trade reached that second, a short gap row is written instead.
- The saved state keeps the last 1,000 trade ids per symbol; a much busier symbol would need a larger window.
- Telegram and webhook delivery are written and checked for unsafe addresses, but not tested against real servers. A Telegram chat id or webhook address is stored with the alert until the alert is removed, or a day after it fired (a week for one that never fired), and sent only to that service.
- Everything on the page is shown in UTC.
- One server, one database. It is a demo, not a market data platform.

More: [docs/api.md](docs/api.md), [docs/design.md](docs/design.md), [docs/demo-hosting.md](docs/demo-hosting.md). Licence: MIT.
