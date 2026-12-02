from dataclasses import dataclass, field
from typing import Protocol

from ..core.logger import Logger
from ..domain.instruments import resolve_index
from .store import TickStore
from .subscribers import Subscriber, SubscriberStore


class SymbolFeed(Protocol):
    async def add_symbols(self, symbols: list[str]) -> None: ...

    async def remove_symbols(self, symbols: list[str]) -> None: ...


@dataclass
class SubscribeResult:
    subscribed: list[str] = field(default_factory=list)
    rejected: list[str] = field(default_factory=list)


class SubscriptionHub:
    def __init__(
        self,
        subscribers: SubscriberStore,
        ticks: TickStore,
        feed: SymbolFeed,
        logger: Logger,
    ):
        self._subscribers = subscribers
        self._ticks = ticks
        self._feed = feed
        self._log = logger

    def connect(self) -> Subscriber:
        subscriber = Subscriber()
        self._subscribers.add(subscriber)
        self._log.info("client %d connected", subscriber.id)
        return subscriber

    async def subscribe(self, subscriber: Subscriber, symbols: list) -> SubscribeResult:
        result = self._validate(symbols)
        if not result.subscribed:
            subscriber.offer(self._ack("subscribe", result))
            return result

        newly_demanded = self._subscribers.subscribe(subscriber, result.subscribed)
        subscriber.offer(self._ack("subscribe", result))
        self._send_snapshot(subscriber, result.subscribed)

        await self._feed.add_symbols(newly_demanded)
        return result

    async def unsubscribe(self, subscriber: Subscriber, symbols: list) -> list[str]:
        wanted = self._normalise(symbols)
        current = set(self._subscribers.subscriptions_of(subscriber))
        removed = [symbol for symbol in wanted if symbol in current]

        orphaned = self._subscribers.unsubscribe(subscriber, removed)
        subscriber.offer({"type": "ack", "action": "unsubscribe", "unsubscribed": removed})

        await self._feed.remove_symbols(orphaned)
        return removed

    async def disconnect(self, subscriber: Subscriber) -> None:
        orphaned = self._subscribers.remove(subscriber)
        self._log.info(
            "client %d disconnected (%d messages dropped)", subscriber.id, subscriber.dropped
        )
        await self._feed.remove_symbols(orphaned)

    def _validate(self, symbols: list) -> SubscribeResult:
        result = SubscribeResult()
        for symbol in self._normalise(symbols):
            if resolve_index(symbol) is None:
                result.rejected.append(symbol)
            else:
                result.subscribed.append(symbol)
        return result

    @staticmethod
    def _normalise(symbols: list) -> list[str]:
        seen: dict[str, None] = {}
        for symbol in symbols:
            if isinstance(symbol, str) and symbol.strip():
                seen[symbol.strip().upper()] = None
        return list(seen)

    def _send_snapshot(self, subscriber: Subscriber, instruments: list[str]) -> None:
        for instrument in instruments:
            latest = self._ticks.latest(instrument)
            if latest is not None:
                subscriber.offer(latest.to_payload())

    @staticmethod
    def _ack(action: str, result: SubscribeResult) -> dict:
        return {
            "type": "ack",
            "action": action,
            "subscribed": result.subscribed,
            "rejected": result.rejected,
        }
