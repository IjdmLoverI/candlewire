# Hosting the public demo

The demo needs no keys and no outside service. Two small containers are enough: the app and PostgreSQL.

## Run

```bash
docker compose up -d --build        # http://localhost:3350
curl http://localhost:3350/healthz
```

Put it behind HTTPS (Caddy, Cloudflare, a platform proxy) for a public address:

1. Close the direct way in, or visitors can go around the proxy and its HTTPS. For a proxy on the same machine start with `BIND=127.0.0.1 docker compose up -d --build`; for a proxy inside the compose network remove `ports` from `docker-compose.yml`.
2. Set `CANDLEWIRE_TRUSTED_PROXY` to the proxy's address, or every visitor shares that address for the limits. For a proxy in the compose network give its container a fixed address (`ipv4_address`) and use that one, not the whole subnet: Docker's own gateway is in the subnet, and requests that come through it could then name any address they like.
3. Do not pass `/metrics` on: it is meant for your own Prometheus and is open to whoever reaches the port.
 For Cloudflare, list the ranges it publishes at <https://www.cloudflare.com/ips/>; this was not tried against Cloudflare itself, only against the same rules in tests.

## Size

Measured in CI (GitHub-hosted runner, 22 December 2026): image 98.1 MB, the app container 3.1 MiB idle after start, up to about 94 MiB while it processes hundreds of thousands of trades in a burst, 13 MiB with one browser connected. PostgreSQL used about 30 MiB. Compose limits the app to 512 MB. The build itself needs about 2 GB of memory and a few minutes.

## Settings (environment variables)

| Variable | Default | Meaning |
| --- | --- | --- |
| `DATABASE_URL` | compose sets it | PostgreSQL address |
| `CANDLEWIRE_SOURCES` | `replay` | `replay`, `kraken`, `coinbase`, comma separated. `replay` works offline and is labelled on the page |
| `CANDLEWIRE_SYMBOLS` | `BTC/USD,ETH/USD` | Pairs in the common spelling |
| `PORT` / `BIND` | 3350 / 0.0.0.0 | Compose only: the port and the address on your machine. The app listens on 3350 inside |
| `CANDLEWIRE_LISTEN` | `0.0.0.0:3350` | Listen address and port |
| `CANDLEWIRE_RETENTION_1S_DAYS` / `_1M_DAYS` | 7 / 90 (compose: 2 / 30) | Days that candles are kept; at least 1. Compose passes both through |
| `CANDLEWIRE_SILENCE_SECS` | 30 | A feed with no frame for this long is reconnected |
| `CANDLEWIRE_REPLAY_RATE` | 20 | Replay trades per second, for each symbol |
| `CANDLEWIRE_TRUSTED_PROXY` | none | Addresses or ranges (for example `172.18.0.0/16`) of your reverse proxies, comma separated. Only from these is `X-Forwarded-For` believed (the last address that is not a proxy; all header lines are read, in order). Without it the direct peer address is used for the limits |
| `CANDLEWIRE_ALERTS_PER_MIN` | 10 | New alerts one address may create in a minute; at least 1 |
| `CANDLEWIRE_ALERTS_PER_IP` | 20 | Active alerts one address may hold at the same time (an IPv6 address counts by its /64); at least 1 |
| `CANDLEWIRE_WS_PER_IP` | 20 | Live sockets one address may hold (the total is 200) |
| `CANDLEWIRE_ALLOW_WEBHOOKS` | off | Lets visitors send alerts to a webhook. Off for a public demo |
| `CANDLEWIRE_TELEGRAM_TOKEN` | unset | A bot token turns Telegram alerts on. Without it alerts go to the outbox only |
| `RUST_LOG` | `info` | Log level (plain text lines with named fields). Compose passes it through |
| `CANDLEWIRE_REPLAY_FILE`, `CANDLEWIRE_REPLAY_FIXED`, `CANDLEWIRE_EXIT_WHEN_DONE` | unset | For tests: play a file of trades (JSON lines), with their own times, and stop at its end |

Switches take `on`, `off`, `true`, `false`, `yes`, `no`, `1` or `0`. A value that cannot be read (a word where a number belongs, a number below its minimum, an unknown source, the same source or symbol twice) stops the start with an error that names the variable. The service never starts on a guess.

## Why it is safe for strangers

- No secret and no paid service is needed: it reads public prices and never trades.
- Alerts have no accounts. A browser keeps a random id; it can have 5 active alerts, and one address (an IPv6 /64) 20, so a script that makes new ids cannot fill the table of 500 for everybody. An address can create 10 a minute. Fired alerts and outbox lines are deleted after a day, unfired alerts after a week.
- Webhooks are off by default. When on, the address must be public: private, loopback, link-local and similar addresses are refused after name lookup, the request goes to the address that was checked, and redirects are not followed.
- At most 200 live browser connections, 20 per address; a socket accepts no message bigger than 1 KB (anything but a ping closes it); request bodies are limited to 8 KB; a request head must arrive in 10 s and fit in 16 KB; a request that takes more than 15 s is cut (not the live socket); an answer that nobody reads is dropped after 20 s; at most 1,000 connections are open, 100 per address (a trusted proxy is not counted).
- The container runs as an ordinary user with a read-only file system and without extra privileges; its logs are kept to 30 MB.
- Candles older than the retention setting are deleted every hour, so the database cannot grow without limit.
- The page sets a strict Content-Security-Policy. The server does not keep visitor addresses. For the per-address limit each alert stores 8 bytes of a SHA-256 hash of the address (the /64 for IPv6), made with a secret that stays in the database; it is deleted with the alert. A Telegram chat id or webhook address is stored with the alert, until the alert is removed, a day after it fired, or a week after it was made if it never fired. The browser keeps the random id and the language.

## Stopping

`docker compose stop` sends SIGTERM. The app stops its feeds, writes what it has and exits (code 0). Code 2 means the last write failed or a row was refused; the log says which.
