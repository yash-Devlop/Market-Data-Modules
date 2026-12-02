import asyncio
import itertools
from datetime import datetime, timezone

from ..domain.ticks import Tick

QUEUE_SIZE = 1000

_ids = itertools.count(1)


class Subscriber:
    def __init__(self, queue_size: int = QUEUE_SIZE):
        self.id = next(_ids)
        self.dropped = 0
        self.connected_at = datetime.now(timezone.utc)
        self._queue: asyncio.Queue[dict] = asyncio.Queue(maxsize=queue_size)

    def offer(self, message: dict) -> None:
        if self._queue.full():
            self._queue.get_nowait()
            self.dropped += 1
        self._queue.put_nowait(message)

    async def next_message(self) -> dict:
        return await self._queue.get()


class SubscriberStore:
    def __init__(self):
        self._by_instrument: dict[str, set[Subscriber]] = {}
        self._by_subscriber: dict[Subscriber, set[str]] = {}

    def add(self, subscriber: Subscriber) -> None:
        self._by_subscriber.setdefault(subscriber, set())

    def subscribe(self, subscriber: Subscriber, instruments: list[str]) -> list[str]:
        newly_demanded = []
        own = self._by_subscriber.setdefault(subscriber, set())
        for instrument in instruments:
            listeners = self._by_instrument.setdefault(instrument, set())
            if not listeners:
                newly_demanded.append(instrument)
            listeners.add(subscriber)
            own.add(instrument)
        return newly_demanded

    def unsubscribe(self, subscriber: Subscriber, instruments: list[str]) -> list[str]:
        orphaned = []
        own = self._by_subscriber.get(subscriber, set())
        for instrument in instruments:
            if instrument not in own:
                continue
            own.discard(instrument)
            listeners = self._by_instrument.get(instrument)
            listeners.discard(subscriber)
            if not listeners:
                del self._by_instrument[instrument]
                orphaned.append(instrument)
        return orphaned

    def remove(self, subscriber: Subscriber) -> list[str]:
        instruments = list(self._by_subscriber.get(subscriber, ()))
        orphaned = self.unsubscribe(subscriber, instruments)
        self._by_subscriber.pop(subscriber, None)
        return orphaned

    def subscriptions_of(self, subscriber: Subscriber) -> list[str]:
        return sorted(self._by_subscriber.get(subscriber, ()))

    def subscribers(self) -> list[Subscriber]:
        return sorted(self._by_subscriber, key=lambda subscriber: subscriber.id)

    def listeners_of(self, instrument: str) -> list[Subscriber]:
        return sorted(self._by_instrument.get(instrument, ()), key=lambda subscriber: subscriber.id)

    def publish(self, tick: Tick) -> None:
        listeners = self._by_instrument.get(tick.instrument)
        if not listeners:
            return
        payload = tick.to_payload()
        for subscriber in listeners:
            subscriber.offer(payload)

    @property
    def subscriber_count(self) -> int:
        return len(self._by_subscriber)

    def demanded(self) -> list[str]:
        return sorted(self._by_instrument)
