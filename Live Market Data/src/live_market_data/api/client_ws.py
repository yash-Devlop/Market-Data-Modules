import asyncio
import json

from fastapi import WebSocket, WebSocketDisconnect

from ..core.logger import Logger
from ..services.hub import SubscriptionHub
from ..services.subscribers import Subscriber


class ClientConnection:
    def __init__(self, websocket: WebSocket, hub: SubscriptionHub, logger: Logger):
        self._ws = websocket
        self._hub = hub
        self._log = logger

    async def serve(self) -> None:
        await self._ws.accept()
        subscriber = self._hub.connect()

        receiver = asyncio.create_task(self._receive_loop(subscriber))
        sender = asyncio.create_task(self._send_loop(subscriber))
        try:
            await asyncio.wait({receiver, sender}, return_when=asyncio.FIRST_COMPLETED)
        finally:
            for task in (receiver, sender):
                task.cancel()
            await asyncio.gather(receiver, sender, return_exceptions=True)
            await self._hub.disconnect(subscriber)

    async def _receive_loop(self, subscriber: Subscriber) -> None:
        try:
            while True:
                text = await self._ws.receive_text()
                await self._handle(subscriber, text)
        except WebSocketDisconnect:
            pass

    async def _send_loop(self, subscriber: Subscriber) -> None:
        try:
            while True:
                await self._ws.send_json(await subscriber.next_message())
        except (WebSocketDisconnect, RuntimeError):
            pass

    async def _handle(self, subscriber: Subscriber, text: str) -> None:
        try:
            message = json.loads(text)
        except json.JSONDecodeError:
            subscriber.offer(_error("message is not valid JSON"))
            return
        if not isinstance(message, dict):
            subscriber.offer(_error("message must be a JSON object"))
            return

        action = message.get("action")
        symbols = message.get("symbols")
        if not isinstance(symbols, list):
            subscriber.offer(_error("'symbols' must be a list"))
            return

        if action == "subscribe":
            await self._hub.subscribe(subscriber, symbols)
        elif action == "unsubscribe":
            await self._hub.unsubscribe(subscriber, symbols)
        else:
            subscriber.offer(_error(f"unknown action: {action!r}"))


def _error(message: str) -> dict:
    return {"type": "error", "message": message}
