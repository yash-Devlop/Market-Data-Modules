import asyncio
import json
from datetime import datetime, timezone

import pytest

from live_market_data.config import UpstreamConfig
from live_market_data.hub import SubscriptionHub
from live_market_data.instruments import resolve_index
from live_market_data.logger import Logger
from live_market_data.store import TickStore
from live_market_data.subscribers import Subscriber, SubscriberStore
from live_market_data.ticks import Tick
from live_market_data.upstream import UpstreamConsumer

OPTION = "NIFTY01DEC2626000CE"


def _tick(instrument="NIFTY", second=0, ltp=26000.5, ltq=25):
    stamp = datetime(2026, 12, 1, 9, 15, second, 125000, tzinfo=timezone.utc)
    return Tick(instrument, stamp, ltp, ltq)


def _drain(subscriber: Subscriber) -> list[dict]:
    messages = []
    while not subscriber._queue.empty():
        messages.append(subscriber._queue.get_nowait())
    return messages


class FakeFeed:
    def __init__(self):
        self.added: list[list[str]] = []
        self.removed: list[list[str]] = []

    async def add_symbols(self, symbols):
        if symbols:
            self.added.append(list(symbols))

    async def remove_symbols(self, symbols):
        if symbols:
            self.removed.append(list(symbols))


@pytest.fixture
def logger(tmp_path):
    return Logger("test-subs", str(tmp_path / "s.log"))


def test_publish_reaches_every_subscriber_of_that_instrument_only():
    store = SubscriberStore()
    a, b, c = Subscriber(), Subscriber(), Subscriber()
    store.subscribe(a, ["NIFTY"])
    store.subscribe(b, ["NIFTY", OPTION])
    store.subscribe(c, [OPTION])

    store.publish(_tick("NIFTY"))

    expected = {
        "instrument": "NIFTY",
        "timestamp": "2026-12-01T09:15:00.125Z",
        "ltp": 26000.5,
        "ltq": 25,
    }
    assert _drain(a) == [expected]
    assert _drain(b) == [expected]
    assert _drain(c) == []


def test_store_reports_first_and_last_listener():
    store = SubscriberStore()
    a, b = Subscriber(), Subscriber()

    assert store.subscribe(a, ["NIFTY", OPTION]) == ["NIFTY", OPTION]
    assert store.subscribe(b, [OPTION]) == []
    assert store.unsubscribe(a, [OPTION]) == []
    assert store.remove(b) == [OPTION]
    assert store.remove(a) == ["NIFTY"]
    assert store.demanded() == []
    assert store.subscriber_count == 0


def test_slow_subscriber_drops_oldest_without_blocking():
    subscriber = Subscriber(queue_size=3)
    for i in range(5):
        subscriber.offer({"n": i})

    assert [m["n"] for m in _drain(subscriber)] == [2, 3, 4]
    assert subscriber.dropped == 2


def test_hub_subscribe_acks_sends_snapshot_and_demands_upstream(logger):
    ticks = TickStore(history=10)
    ticks.add(_tick("NIFTY", second=1, ltp=26001.0))
    feed = FakeFeed()
    hub = SubscriptionHub(SubscriberStore(), ticks, feed, logger)
    client = hub.connect()

    result = asyncio.run(hub.subscribe(client, [" nifty ", OPTION, "FOO", "NIFTY"]))

    assert result.subscribed == ["NIFTY", OPTION]
    assert result.rejected == ["FOO"]
    ack, snapshot = _drain(client)
    assert ack == {
        "type": "ack",
        "action": "subscribe",
        "subscribed": ["NIFTY", OPTION],
        "rejected": ["FOO"],
    }
    assert snapshot["instrument"] == "NIFTY" and snapshot["ltp"] == 26001.0
    assert feed.added == [["NIFTY", OPTION]]


def test_hub_only_releases_upstream_when_last_client_leaves(logger):
    feed = FakeFeed()
    hub = SubscriptionHub(SubscriberStore(), TickStore(10), feed, logger)
    first, second = hub.connect(), hub.connect()

    async def scenario():
        await hub.subscribe(first, [OPTION])
        await hub.subscribe(second, [OPTION])
        await hub.unsubscribe(first, [OPTION])
        assert feed.removed == []
        await hub.disconnect(second)

    asyncio.run(scenario())
    assert feed.added == [[OPTION]]
    assert feed.removed == [[OPTION]]


def test_hub_unsubscribe_ignores_symbols_not_held(logger):
    hub = SubscriptionHub(SubscriberStore(), TickStore(10), FakeFeed(), logger)
    client = hub.connect()

    removed = asyncio.run(hub.unsubscribe(client, ["NIFTY"]))

    assert removed == []
    assert _drain(client) == [{"type": "ack", "action": "unsubscribe", "unsubscribed": []}]


class FakeSocket:
    def __init__(self):
        self.sent: list[dict] = []

    async def send(self, raw):
        self.sent.append(json.loads(raw))


def test_upstream_adds_and_removes_on_demand_but_keeps_configured(logger):
    config = UpstreamConfig("ws://x", ["NIFTY", "SENSEX"], 0, 3)
    consumer = UpstreamConsumer(config, logger)
    socket = FakeSocket()
    consumer._ws = socket

    async def scenario():
        await consumer.add_symbols(["NIFTY", OPTION])
        await consumer.remove_symbols(["NIFTY", OPTION])

    asyncio.run(scenario())
    assert socket.sent == [
        {"action": "subscribe", "symbols": [OPTION]},
        {"action": "unsubscribe", "symbols": [OPTION]},
    ]
    assert consumer.symbols == ["NIFTY", "SENSEX"]


def test_upstream_remembers_demand_while_disconnected(logger):
    consumer = UpstreamConsumer(UpstreamConfig("ws://x", ["NIFTY"], 0, 3), logger)

    asyncio.run(consumer.add_symbols([OPTION]))

    assert consumer.symbols == ["NIFTY", OPTION]


@pytest.mark.parametrize(
    "symbol",
    ["NIFTY99DEC2626000CE", "NIFTY01ABC2626000CE", "NIFTY31FEB2626000CE", "INFY"],
)
def test_resolve_index_rejects_invalid_contracts(symbol):
    assert resolve_index(symbol) is None


def main() -> int:
    return pytest.main([__file__, "-v", "-W", "ignore::pytest.PytestAssertRewriteWarning"])


if __name__ == "__main__":
    raise SystemExit(main())
