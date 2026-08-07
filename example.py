#!/usr/bin/env python3
"""Stream live crypto prices from Polymarket's RTDS (Chainlink source).

Usage:
    python example.py            # BTC/USD (default)
    python example.py eth/usd    # any supported pair
"""

import asyncio
import logging
import sys

from feed_client import PriceTick, RTDSFeedClient

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)-7s %(message)s",
    datefmt="%H:%M:%S",
)


def on_tick(tick: PriceTick) -> None:
    print(f"{tick.symbol}  {tick.price:,.2f}  (lag {tick.lag_s * 1000:.0f} ms)")


async def main() -> None:
    symbol = sys.argv[1] if len(sys.argv) > 1 else "btc/usd"
    client = RTDSFeedClient(symbol, on_tick=on_tick)
    await client.run()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\nbye")
