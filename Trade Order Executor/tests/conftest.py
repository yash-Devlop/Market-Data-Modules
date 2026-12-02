import time

import pytest

from trade_order_executor.persistence.store import SqliteStore
from trade_order_executor.services.dispatcher import OrderDispatcher
from trade_order_executor.services.exchange import SimulatedExchange
from trade_order_executor.services.rate_limiter import SlidingWindowRateLimiter


def wait_until(condition, timeout: float = 15.0) -> None:
    deadline = time.monotonic() + timeout
    while not condition():
        if time.monotonic() > deadline:
            raise TimeoutError("condition not met in time")
        time.sleep(0.02)


@pytest.fixture
def paths(tmp_path):
    return tmp_path / "executor.db", tmp_path / "dispatches.csv"


@pytest.fixture
def store(paths):
    return SqliteStore(paths[0])


@pytest.fixture
def start_dispatcher(store, paths):
    started = []

    def start(limit: int = 10, window: float = 1.0) -> OrderDispatcher:
        dispatcher = OrderDispatcher(store, SimulatedExchange(paths[1]), SlidingWindowRateLimiter(limit, window))
        dispatcher.start()
        started.append(dispatcher)
        return dispatcher

    yield start
    for dispatcher in started:
        dispatcher.stop()
