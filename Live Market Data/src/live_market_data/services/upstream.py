import asyncio
import json
from typing import Callable

import websockets

from ..core.config import UpstreamConfig
from ..core.logger import Logger


class UpstreamConnectionError(Exception):
    pass


class UpstreamConsumer:
    def __init__(
        self,
        config: UpstreamConfig,
        logger: Logger,
        on_tick: Callable[[dict], None] = lambda tick: None,
    ):
        self._config = config
        self._log = logger
        self._on_tick = on_tick
        self._ws = None
        self._stopped = asyncio.Event()
        self._send_lock = asyncio.Lock()
        self._base = set(config.instruments)
        self._symbols: dict[str, None] = dict.fromkeys(config.instruments)

    @property
    def is_connected(self) -> bool:
        return self._ws is not None

    @property
    def symbols(self) -> list[str]:
        return list(self._symbols)

    async def add_symbols(self, symbols: list[str]) -> None:
        added = [symbol for symbol in symbols if symbol not in self._symbols]
        if not added:
            return
        self._symbols.update(dict.fromkeys(added))
        await self._send("subscribe", added)

    async def remove_symbols(self, symbols: list[str]) -> None:
        removed = [
            symbol for symbol in symbols
            if symbol in self._symbols and symbol not in self._base
        ]
        if not removed:
            return
        for symbol in removed:
            del self._symbols[symbol]
        await self._send("unsubscribe", removed)

    async def connect(self) -> None:
        last_error: Exception | None = None
        for attempt in range(1, self._config.max_retries + 1):
            try:
                self._ws = await websockets.connect(self._config.url)
                await self._subscribe()
                self._log.info(
                    "connected to upstream %s (attempt %d)", self._config.url, attempt
                )
                return
            except Exception as exc:
                last_error = exc
                self._ws = None
                self._log.warning(
                    "connect attempt %d/%d failed: %s",
                    attempt,
                    self._config.max_retries,
                    exc,
                )
                if attempt < self._config.max_retries:
                    await asyncio.sleep(self._config.reconnect_seconds)

        self._log.error(
            "could not connect to upstream after %d attempts", self._config.max_retries
        )
        raise UpstreamConnectionError(str(last_error))

    async def run(self) -> None:
        while not self._stopped.is_set():
            try:
                async for raw in self._ws:
                    self._dispatch(raw)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._log.warning("upstream connection dropped: %s", exc)

            if self._stopped.is_set():
                break

            self._ws = None
            self._log.info("reconnecting to upstream ...")
            await self.connect()

    async def close(self) -> None:
        self._stopped.set()
        if self._ws is not None:
            await self._ws.close()
            self._ws = None

    def _dispatch(self, raw: str) -> None:
        try:
            message = json.loads(raw)
        except json.JSONDecodeError:
            self._log.warning("ignored non-json upstream frame")
            return
        if not isinstance(message, dict):
            self._log.warning("ignored non-object upstream frame")
            return
        if "instrument" not in message:
            self._log_control_frame(message)
            return
        try:
            self._on_tick(message)
        except Exception:
            self._log.exception("tick handler failed; connection kept open")

    def _log_control_frame(self, message: dict) -> None:
        rejected = message.get("rejected")
        if message.get("type") == "ack" and rejected:
            self._log.warning("upstream rejected symbols %s", rejected)
        elif message.get("type") == "error":
            self._log.warning("upstream error: %s", message.get("message"))

    async def _subscribe(self) -> None:
        symbols = self.symbols
        async with self._send_lock:
            await self._ws.send(json.dumps({"action": "subscribe", "symbols": symbols}))
        self._log.info("subscribed to %s", symbols)

    async def _send(self, action: str, symbols: list[str]) -> None:
        ws = self._ws
        if ws is None:
            return
        try:
            async with self._send_lock:
                await ws.send(json.dumps({"action": action, "symbols": symbols}))
            self._log.info("upstream %s %s", action, symbols)
        except Exception as exc:
            self._log.warning("upstream %s %s failed: %s", action, symbols, exc)
