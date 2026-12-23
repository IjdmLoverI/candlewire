# API

Everything the page uses. The examples need only the default start (`docker compose up`, replay data). Times are Unix milliseconds in UTC. Prices and volumes are decimal numbers in strings. An error is `{"error":"..."}` with a 4xx or 5xx status.

## Markets and candles

```bash
curl http://localhost:3350/api/symbols
# [{"exchange":"replay","symbol":"BTC/USD","source":"replay"}, ...]     source: live or replay

curl "http://localhost:3350/api/candles?exchange=replay&symbol=BTC%2FUSD&interval=1s&limit=2"
```

| Parameter | |
| --- | --- |
| `exchange`, `symbol` | as in `/api/symbols` |
| `interval` | `1s` or `1m` |
| `limit` | 1 to 1000, default 300 |
| `before` | only candles that start before this time |

```json
{
  "candles": [
    {"exchange":"replay","symbol":"BTC/USD","interval":"1s","open_ms":1798000000000,
     "open":"66887.05","high":"66890.10","low":"66880.00","close":"66884.20","volume":"3.92","trades":20,
     "first_ts_ms":1798000000010,"last_ts_ms":1798000000960,"closed":true,"incomplete":false}
  ],
  "next_before": 1798000000000,
  "gaps": [{"exchange":"replay","symbol":"BTC/USD","from_ms":1797999000000,"to_ms":1797999012000,"reason":"disconnected"}]
}
```

Candles come oldest first. For the next older page pass `next_before` as `before`; it is `null` on the last page. A second without a trade has no candle. `closed` is false while a candle can still change. `incomplete` means that a trade came too late and is missing. `gaps` are the times without data inside this page, at most the newest 100.

## Live candles

`ws://localhost:3350/ws?exchange=replay&symbol=BTC%2FUSD&interval=1s`

The server sends text messages; the client sends nothing, a data message closes the socket.

- **A candle**, in the same form as above, after every trade and once more when it closes. These messages have no `type`.
- **The state of the feed**, every two seconds: `{"type":"status","connected":true,"subscribed":true,"last_trade_ms":1798000000960,"stuck":false,"error":null,"last_change_ms":1797990000000,"now_ms":1798000001000}`. `stuck` means that every trade is refused, usually because the clock of the server is wrong.
- **`{"type":"lagged","skipped":500}`**: this client was too slow and missed messages. Load the candles again.

## Alerts

There are no accounts. The client makes up a random id of 8 to 64 letters, digits or dashes and sends it as `X-Client-Id`; whoever knows the id sees its alerts.

```bash
ID="X-Client-Id: my-random-id-1234"
curl -H "$ID" -H "Content-Type: application/json" http://localhost:3350/api/alerts \
  -d '{"exchange":"replay","symbol":"BTC/USD","direction":"above","price":"1","target":{"kind":"outbox"}}'
curl -H "$ID" http://localhost:3350/api/alerts            # the waiting ones first, then the fired ones, 50 in all
curl -H "$ID" http://localhost:3350/api/outbox            # messages of fired alerts, newest first, 50 at most
curl -H "$ID" -X DELETE http://localhost:3350/api/alerts/<id>
```

`direction` is `above` or `below`. An alert fires once, on the first candle that starts after it was made and reaches the price. `target` may be left out. Where the server is set up for it (see `/api/config`), it can also be `{"kind":"telegram","chat_id":"..."}` or `{"kind":"webhook","url":"https://..."}`. A webhook gets a `POST` with JSON: `text`, `replay`, `exchange`, `symbol` and the facts of the alert.

Status 429 means a limit: 5 active alerts for an id, 20 for an address, 10 new ones a minute.

## Service

- `/api/config`: which alert targets are on, and whether the data is replayed.
- `/healthz`: 200, or 503 with a list of `problems`.
- `/metrics`: Prometheus text.
