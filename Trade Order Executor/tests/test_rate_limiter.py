import threading
import time

import pytest

from trade_order_executor.services.exchange import max_in_window
from trade_order_executor.services.rate_limiter import SlidingWindowRateLimiter

WINDOW = 0.3


def _acquire_times(limiter, count):
    times = []
    for _ in range(count):
        with limiter.slot():
            times.append(time.perf_counter())
    return times


def test_slots_within_limit_are_immediate_and_next_waits_a_window():
    limiter = SlidingWindowRateLimiter(3, WINDOW)
    start = time.perf_counter()
    times = _acquire_times(limiter, 4)

    assert times[2] - start < 0.05
    assert times[3] - times[0] >= WINDOW


def test_window_is_rolling_not_bucketed():
    limiter = SlidingWindowRateLimiter(4, WINDOW)
    first = _acquire_times(limiter, 2)
    time.sleep(WINDOW / 2)
    second = _acquire_times(limiter, 2)
    third = _acquire_times(limiter, 4)

    assert third[0] - first[0] >= WINDOW
    assert third[2] - second[0] >= WINDOW


def test_slot_in_flight_blocks_until_it_finishes():
    limiter = SlidingWindowRateLimiter(1, WINDOW)
    finished = []

    def slow():
        with limiter.slot():
            time.sleep(WINDOW)
            finished.append(time.perf_counter())

    worker = threading.Thread(target=slow)
    worker.start()
    time.sleep(0.05)
    with limiter.slot():
        acquired = time.perf_counter()
    worker.join()

    assert acquired - finished[0] >= WINDOW


def test_seeded_history_delays_next_slot():
    limiter = SlidingWindowRateLimiter(3, WINDOW)
    limiter.seed([0.0, 0.0, 0.0])
    start = time.perf_counter()
    _acquire_times(limiter, 1)

    assert time.perf_counter() - start >= WINDOW * 0.95


def test_concurrent_threads_never_exceed_limit():
    limiter = SlidingWindowRateLimiter(5, WINDOW)
    times, lock = [], threading.Lock()

    def worker():
        for _ in range(4):
            with limiter.slot():
                with lock:
                    times.append(time.perf_counter_ns())

    threads = [threading.Thread(target=worker) for _ in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert len(times) == 32
    assert max_in_window(times, WINDOW) == 5


@pytest.mark.parametrize(
    "times, expected",
    [([], 0), ([0, 999_999_999], 2), ([0, 1_000_000_000], 1), ([0, 1, 2, 1_500_000_000], 3)],
)
def test_max_in_window(times, expected):
    assert max_in_window(times) == expected


def main() -> int:
    return pytest.main([__file__, "-v"])


if __name__ == "__main__":
    raise SystemExit(main())
