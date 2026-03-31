from __future__ import annotations

import asyncio
import json
import time
from collections.abc import Callable, Coroutine
from typing import Any

import structlog
import websockets
from websockets.asyncio.client import connect

from hlbot.config import settings

log = structlog.get_logger()

Callback = Callable[[dict], Coroutine[Any, Any, None]]


class WSManager:
    """Async WebSocket manager for Hyperliquid real-time data streams."""

    def __init__(self) -> None:
        self._ws: Any = None
        self._callbacks: dict[str, list[Callback]] = {}
        self._subscriptions: list[dict] = []
        self._running = False
        self._reconnect_delay = 1.0
        self._max_reconnect_delay = 60.0
        self._last_msg_time = 0.0

    def on(self, channel: str, callback: Callback) -> None:
        self._callbacks.setdefault(channel, []).append(callback)

    def subscribe_trades(self, coins: list[str]) -> None:
        for coin in coins:
            self._subscriptions.append({"type": "trades", "coin": coin})

    def subscribe_asset_ctx(self, coins: list[str]) -> None:
        for coin in coins:
            self._subscriptions.append({"type": "activeAssetCtx", "coin": coin})

    def subscribe_all_mids(self) -> None:
        self._subscriptions.append({"type": "allMids"})

    def subscribe_l2_book(self, coins: list[str]) -> None:
        for coin in coins:
            self._subscriptions.append({"type": "l2Book", "coin": coin})

    async def start(self) -> None:
        self._running = True
        while self._running:
            try:
                await self._connect_and_listen()
            except (
                websockets.ConnectionClosed,
                websockets.InvalidURI,
                ConnectionRefusedError,
                OSError,
            ) as exc:
                if not self._running:
                    break
                log.warning(
                    "ws_disconnected",
                    error=str(exc),
                    reconnect_in=self._reconnect_delay,
                )
                await asyncio.sleep(self._reconnect_delay)
                self._reconnect_delay = min(
                    self._reconnect_delay * 2, self._max_reconnect_delay
                )
            except Exception:
                if not self._running:
                    break
                log.exception("ws_unexpected_error")
                await asyncio.sleep(self._reconnect_delay)

    async def stop(self) -> None:
        self._running = False
        if self._ws:
            await self._ws.close()

    async def _connect_and_listen(self) -> None:
        url = settings.ws_url
        log.info("ws_connecting", url=url, subscriptions=len(self._subscriptions))

        async with connect(url, ping_interval=None, close_timeout=5) as ws:
            self._ws = ws
            self._reconnect_delay = 1.0
            log.info("ws_connected")

            for sub in self._subscriptions:
                msg = {"method": "subscribe", "subscription": sub}
                await ws.send(json.dumps(msg))
                await asyncio.sleep(0.05)  # Small delay to avoid rate limiting
                log.debug("ws_subscribed", subscription=sub)

            async for raw in ws:
                self._last_msg_time = time.time()
                try:
                    data = json.loads(raw)
                    await self._dispatch(data)
                except json.JSONDecodeError:
                    log.warning("ws_invalid_json", raw=raw[:200])
                except Exception:
                    log.exception("ws_dispatch_error")

    async def _dispatch(self, msg: dict) -> None:
        channel = msg.get("channel")
        data = msg.get("data")

        if not channel or data is None:
            return

        callbacks = self._callbacks.get(channel, [])
        if not callbacks:
            return

        for cb in callbacks:
            try:
                await cb(data)
            except Exception:
                log.exception("ws_callback_error", channel=channel)

        # Also dispatch to wildcard listeners
        for cb in self._callbacks.get("*", []):
            try:
                await cb({"channel": channel, "data": data})
            except Exception:
                log.exception("ws_wildcard_callback_error")
