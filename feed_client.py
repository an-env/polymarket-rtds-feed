#!/usr/bin/env python3
"""Minimal async client for Polymarket's Real-Time Data Socket (RTDS).

Streams live crypto prices from the same Chainlink oracle feed that
Polymarket uses to resolve its crypto Up/Down markets. No API key or
authentication required.

Features
--------
* Auto-reconnect with backoff (feeds die; bots should not)
* Application-level PING keepalive (RTDS drops silent connections)
* Staleness guard: ticks older than ``max_lag_s`` are counted and
  dropped, so a delayed feed can never masquerade as live data
* Periodic stats logging, which helps diagnose a silently dead feed
* Zero dependencies beyond ``websockets``

Docs:     https://docs.polymarket.com/developers/RTDS/RTDS-overview
Endpoint: wss://ws-live-data.polymarket.com
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import time
from dataclasses import dataclass
from typing import Callable, Optional

import websockets

__all__ = ["PriceTick", "RTDSFeedClient", "TOPIC_CHAINLINK", "TOPIC_BINANCE"]

log = logging.getLogger("rtds")

DEFAULT_URL = os.environ.get("RTDS_URL", "wss://ws-live-data.polymarket.com")

#: Official keep-alive interval — RTDS docs: "Send PING messages every
#: 5 seconds to maintain the connection."
PING_INTERVAL_S = 5.0

RECONNECT_CLEAN_S = 3.0  # backoff after a normal disconnect
RECONNECT_ERROR_S = 5.0  # backoff after an unexpected error

#: Chainlink-sourced prices — the oracle Polymarket resolves against.
TOPIC_CHAINLINK = "crypto_prices_chainlink"
#: Binance-sourced prices.
TOPIC_BINANCE = "crypto_prices"


@dataclass(frozen=True)
class PriceTick:
    """One price update, with local latency measurement attached."""

    symbol: str
    price: float
    source_ts_ms: int  # oracle/exchange timestamp (unix ms)
    recv_ts: float     # local receive time (unix s)

    @property
    def lag_s(self) -> float:
        """Seconds between the source timestamp and local receipt."""
        return self.recv_ts - self.source_ts_ms / 1000.0


class RTDSFeedClient:
    """Subscribe to an RTDS crypto price topic and stream ticks to a callback.

    Parameters
    ----------
    symbol:
        Pair to stream, e.g. ``"btc/usd"`` or ``"eth/usd"``.
    on_tick:
        Callable invoked for every *fresh* tick. May be a plain function
        or an ``async`` function; async callbacks are scheduled as tasks
        so a slow consumer never blocks the read loop.
    topic:
        ``TOPIC_CHAINLINK`` (default) or ``TOPIC_BINANCE``.
    max_lag_s:
        Drop ticks whose source timestamp is older than this many
        seconds. Protects downstream logic from acting on delayed data
        after network hiccups, and filters out the historical snapshot
        RTDS replays on subscribe. Set to ``None`` to receive
        everything, snapshot included.
    url:
        Websocket endpoint. Override via the ``RTDS_URL`` env var or
        this argument.
    stats_interval_s:
        Log message/tick/stale counters every N seconds (``None`` to
        disable).
    """

    def __init__(
        self,
        symbol: str = "btc/usd",
        *,
        on_tick: Callable[[PriceTick], object],
        topic: str = TOPIC_CHAINLINK,
        max_lag_s: Optional[float] = 10.0,
        url: str = DEFAULT_URL,
        stats_interval_s: Optional[float] = 60.0,
    ) -> None:
        self.symbol = symbol.lower()
        self.on_tick = on_tick
        self.topic = topic
        self.max_lag_s = max_lag_s
        self.url = url
        self.stats_interval_s = stats_interval_s

        self.msg_count = 0    # raw websocket messages received
        self.tick_count = 0   # fresh ticks delivered to the callback
        self.stale_count = 0  # ticks dropped by the staleness guard

        self._stop = asyncio.Event()

    # ------------------------------------------------------------------
    # lifecycle
    # ------------------------------------------------------------------

    async def run(self) -> None:
        """Connect and stream until :meth:`stop` is called.

        Reconnects automatically on any disconnect or error.
        """
        stats_task = (
            asyncio.create_task(self._stats_loop())
            if self.stats_interval_s
            else None
        )
        try:
            while not self._stop.is_set():
                try:
                    await self._connect_and_listen()
                except (websockets.exceptions.ConnectionClosed, OSError) as e:
                    log.warning("Disconnected (%s); reconnecting in %.0fs...",
                                e, RECONNECT_CLEAN_S)
                    await asyncio.sleep(RECONNECT_CLEAN_S)
                except Exception as e:  # noqa: BLE001 — keep the feed alive
                    log.error("Unexpected error (%s); reconnecting in %.0fs...",
                              e, RECONNECT_ERROR_S)
                    await asyncio.sleep(RECONNECT_ERROR_S)
        finally:
            if stats_task:
                stats_task.cancel()

    def stop(self) -> None:
        """Signal :meth:`run` to exit after the current cycle."""
        self._stop.set()

    # ------------------------------------------------------------------
    # internals
    # ------------------------------------------------------------------

    async def _connect_and_listen(self) -> None:
        # Library-level ping is disabled: RTDS uses its own app-level
        # "PING" text frame instead (see _ping_loop).
        async with websockets.connect(self.url, ping_interval=None) as ws:
            await ws.send(json.dumps({
                "action": "subscribe",
                "subscriptions": [{
                    "topic": self.topic,
                    "type": "*",
                    # Docs show a plain string filter. We also enforce
                    # the symbol client-side in _handle_message, so an
                    # over-broad server-side filter is harmless.
                    "filters": self.symbol,
                }],
            }))
            log.info("Connected & subscribed: topic=%s symbol=%s",
                     self.topic, self.symbol)
            ping_task = asyncio.create_task(self._ping_loop(ws))
            try:
                async for raw in ws:
                    self._handle_message(raw)
                    if self._stop.is_set():
                        break
            finally:
                ping_task.cancel()

    async def _ping_loop(self, ws) -> None:
        try:
            while True:
                await asyncio.sleep(PING_INTERVAL_S)
                await ws.send("PING")
        except asyncio.CancelledError:
            pass

    async def _stats_loop(self) -> None:
        try:
            while True:
                await asyncio.sleep(self.stats_interval_s)
                log.info("[STATS] messages=%d | ticks=%d | stale_dropped=%d",
                         self.msg_count, self.tick_count, self.stale_count)
        except asyncio.CancelledError:
            pass

    def _handle_message(self, raw: str) -> None:
        self.msg_count += 1
        try:
            msg = json.loads(raw)
        except (json.JSONDecodeError, TypeError):
            return
        if not isinstance(msg, dict) or msg.get("topic") != self.topic:
            return

        payload = msg.get("payload")
        # A subscribe may replay a short historical snapshot; payloads can
        # arrive as a single object or a list. Normalize to a list.
        items = payload if isinstance(payload, list) else [payload]

        recv_ts = time.time()
        for item in items:
            if not isinstance(item, dict):
                continue
            if str(item.get("symbol", "")).lower() != self.symbol:
                continue
            try:
                tick = PriceTick(
                    symbol=self.symbol,
                    price=float(item["value"]),
                    source_ts_ms=int(item["timestamp"]),
                    recv_ts=recv_ts,
                )
            except (KeyError, TypeError, ValueError):
                continue

            # Staleness guard: never let delayed data pose as live data.
            if self.max_lag_s is not None and tick.lag_s > self.max_lag_s:
                self.stale_count += 1
                if self.stale_count == 1 or self.stale_count % 100 == 0:
                    log.debug("Dropped stale tick (lag=%.1fs, dropped=%d)",
                              tick.lag_s, self.stale_count)
                continue

            self.tick_count += 1
            self._dispatch(tick)

    def _dispatch(self, tick: PriceTick) -> None:
        try:
            result = self.on_tick(tick)
            if asyncio.iscoroutine(result):
                asyncio.create_task(result)
        except Exception:  # noqa: BLE001 — a bad callback must not kill the feed
            log.exception("on_tick callback raised")
