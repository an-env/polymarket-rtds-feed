# polymarket-rtds-feed

A minimal, production-hardened Python client for Polymarket's **Real-Time Data Socket (RTDS)** crypto price feed — the same Chainlink oracle stream Polymarket uses to resolve its crypto Up/Down markets.

No API key. No authentication. One dependency (`websockets`).

## Why this exists

If you automate Polymarket's crypto Up/Down markets, you quickly hit a wall: **there is no public REST endpoint that returns the "price to beat"** (the strike price that decides whether Up or Down wins) for crypto markets. The official endpoint only covers equity markets.

The reliable approach is to listen to the exact feed Polymarket resolves against — the Chainlink price stream relayed for free through RTDS — and capture the first fresh tick at each window boundary yourself. This client handles the unglamorous parts of doing that in production:

- **Auto-reconnect with backoff** — home connections drop; the feed comes back on its own.
- **App-level keepalive** — RTDS expects a `PING` text frame every 5 seconds, or it silently drops you.
- **Staleness guard** — every tick carries a source timestamp; anything older than `max_lag_s` is counted and dropped. A delayed feed can never masquerade as live data, and the historical snapshot RTDS replays on subscribe is filtered out automatically. This guard exists because of a real production near-miss, not as a theoretical nicety.
- **Feed health stats** — periodic message/tick/stale counters, so a silently dead feed is visible in the logs.

## Install

```bash
pip install websockets
```

## Quickstart

```python
import asyncio
from feed_client import RTDSFeedClient, PriceTick

def on_tick(tick: PriceTick) -> None:
    print(tick.symbol, tick.price, f"lag={tick.lag_s * 1000:.0f}ms")

client = RTDSFeedClient("btc/usd", on_tick=on_tick)
asyncio.run(client.run())
```

Or just run the examples:

```bash
python example.py                 # stream live BTC/USD ticks
python example_window_open.py     # capture each 5-min window open ("price to beat")
```

## API at a glance

`RTDSFeedClient(symbol, *, on_tick, topic, max_lag_s, url, stats_interval_s)`

| Argument | Default | Notes |
|---|---|---|
| `symbol` | `"btc/usd"` | Any RTDS-supported pair, e.g. `"eth/usd"` |
| `on_tick` | — | Sync or `async` callable receiving a `PriceTick` |
| `topic` | `TOPIC_CHAINLINK` | `TOPIC_BINANCE` also available |
| `max_lag_s` | `10.0` | Staleness cutoff; `None` disables the guard |
| `url` | env `RTDS_URL` or official endpoint | `wss://ws-live-data.polymarket.com` |
| `stats_interval_s` | `60.0` | `None` disables stats logging |

`PriceTick` fields: `symbol`, `price`, `source_ts_ms`, `recv_ts`, and computed `lag_s`.

## Gotchas learned the hard way

- **Chainlink vs Binance:** crypto Up/Down markets resolve against the **Chainlink** topic. The Binance topic is faster-moving but it is *not* the resolution source — mixing them up will make your numbers disagree with Polymarket's UI.
- **One symbol per connection** (community-documented behavior on the Binance topic): subscribing to a second symbol may replace the first. Run one client instance per symbol.
- **Trust the source timestamp, not arrival time.** After a reconnect, buffered ticks arrive in a burst; only the staleness guard tells you which of them still describe the present.

## Scope

This is deliberately *feed infrastructure only*: no signals, no order execution, no strategy. It is the connectivity layer extracted from a private live trading system, published because the "price to beat" problem seems to bite everyone who builds on these markets.

## Disclaimer

Educational infrastructure code. Not affiliated with Polymarket. Nothing here is financial advice; trading prediction markets can lose money.

## License

MIT
