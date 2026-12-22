# Hosting the public demo

The demo needs no keys and no outside service. Two small containers are enough: the app and PostgreSQL.

## Run

```bash
docker compose up -d --build        # http://localhost:3350
curl http://localhost:3350/healthz
```

Put it behind HTTPS (Caddy, Cloudflare, a platform proxy) for a public address. Set `CANDLEWIRE_TRUSTED_PROXY` to the proxy's address, or every visitor shares the proxy's address for the limits.

## Size

Measured in CI (GitHub-hosted runner, 22 December 2026): image 98.1 MB, the app container 3.1 MiB idle after start, up to about 94 MiB while it processes hundreds of thousands of trades in a burst, 13 MiB with one browser connected. PostgreSQL used about 30 MiB. Compose limits the app to 512 MB. The build itself needs about 2 GB of memory and a few minutes.

## Settings (environment variables)

| Variable | Default | Meaning |
| --- | --- | --- |
| `DATABASE_URL` | compose sets it | PostgreSQL address |
| `CANDLEWIRE_SOURCES` | `replay` | `replay`, `kraken`, `coinbase`, comma separated. `replay` works offline and is labelled on the page |
| `CANDLEWIRE_SYMBOLS` | `BTC/USD,ETH/USD` | Pairs in the common spelling |
| `CANDLEWIRE_LISTEN` | `0.0.0.0:3350` | Listen address |
| `CANDLEWIRE_RETENTION_1S_DAYS` / `_1M_DAYS` | 7 / 90 (compose: 2 / 30) | How long candles are kept |
| `CANDLEWIRE_SILENCE_SECS` | 30 | A feed with no frame for this long is reconnected |
| `CANDLEWIRE_REPLAY_RATE` | 20 | Replay trades per second, for each symbol |
| `CANDLEWIRE_TRUSTED_PROXY` | none | Addresses of your reverse proxies, comma separated. Only from these is `X-Forwarded-For` believed (the last address that is not a proxy). Without it the direct peer address is used for the limits |
| `CANDLEWIRE_ALERTS_PER_MIN` | 10 | New alerts one address may create in a minute |
| `CANDLEWIRE_WS_PER_IP` | 20 | Live sockets one address may hold (the total is 200) |
| `CANDLEWIRE_ALLOW_WEBHOOKS` | off | Lets visitors send alerts to a webhook. Off for a public demo |
| `CANDLEWIRE_TELEGRAM_TOKEN` | unset | A bot token turns Telegram alerts on. Without it alerts go to the outbox only |
| `RUST_LOG` | `info` | Log level (structured `tracing` logs) |

## Why it is safe for strangers

- No secret is needed and nothing can cost money: it reads public prices and never trades.
- Alerts have no accounts. A browser keeps a random id; it can have 5 active alerts and create 10 a minute. Fired alerts and outbox lines are deleted after a day, unfired alerts after a week.
- Webhooks are off by default. When on, the address must be public: private, loopback, link-local and similar addresses are refused after name lookup, the request goes to the address that was checked, and redirects are not followed.
- At most 200 live browser connections, 20 per address; a socket accepts no message bigger than 1 KB (anything but a ping closes it); request bodies are limited to 8 KB.
- Candles older than the retention setting are deleted every hour, so the database cannot grow without limit.
- The page sets a strict Content-Security-Policy. It stores no personal data; the only thing kept in the browser is the random id and the language.

## Stopping

`docker compose stop` sends SIGTERM. The app stops its feeds, writes what it has and exits (code 0). Code 2 means the last write failed or a row was refused; the log says which.
