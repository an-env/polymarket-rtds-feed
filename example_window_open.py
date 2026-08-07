#!/usr/bin/env python3
"""Capture the open price of each 5-minute window ("price to beat").

Polymarket's crypto Up/Down markets resolve against the first Chainlink
price at the start of each window. There is no public REST endpoint that
exposes this number for crypto markets — the reliable way to obtain it
is to listen to the same Chainlink feed and capture the first *fresh*
tick at or after each window boundary. That is exactly what this
example does, then prints the running deviation from the open.

Usage:
    python example_window_open.py            # 5-minute windows (default)
    python example_window_open.py 60         # custom window length (s)
"""

import asyncio
import logging
import sys
import time

from feed_client import PriceTick, RTDSFeedClient

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)-7s %(message)s",
    datefmt="%H:%M:%S",
)

WINDOW_S = int(sys.argv[1]) if len(sys.argv) > 1 else 300


class WindowOpenTracker:
    """Track the first fresh tick of each fixed-length window."""

    def __init__(self, window_s: int) -> None:
        self.window_s = window_s
        self.window_start: int | None = None
        self.open_price: float | None = None

    def on_tick(self, tick: PriceTick) -> None:
        # Window boundaries are aligned to the epoch: start = now - (now % W)
        source_s = tick.source_ts_ms / 1000.0
        window_start = int(source_s - (source_s % self.window_s))

        if window_start != self.window_start:
            # First fresh tick at/after the boundary = the window open.
            self.window_start = window_start
            self.open_price = tick.price
            opened_at = time.strftime("%H:%M:%S", time.localtime(window_start))
            print(f"\n=== window {opened_at} | open (price to beat): "
                  f"{tick.price:,.2f} ===")
            return

        if self.open_price is not None:
            delta = tick.price - self.open_price
            remaining = self.window_start + self.window_s - source_s
            print(f"  {tick.price:,.2f}  Δ {delta:+,.2f}  "
                  f"({remaining:4.0f}s left)")


async def main() -> None:
    tracker = WindowOpenTracker(WINDOW_S)
    # The staleness guard matters here: a replayed/delayed tick must never
    # be mistaken for a window open.
    client = RTDSFeedClient("btc/usd", on_tick=tracker.on_tick, max_lag_s=10.0)
    await client.run()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\nbye")
