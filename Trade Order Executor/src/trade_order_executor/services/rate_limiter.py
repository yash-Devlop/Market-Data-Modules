import threading
import time
from collections import deque
from collections.abc import Iterable, Iterator
from contextlib import contextmanager


class _Slot:
    __slots__ = ("finished_at",)

    def __init__(self, finished_at: float | None = None):
        self.finished_at = finished_at


class SlidingWindowRateLimiter:
    """At most `limit` actions in any rolling `window`.

    A slot counts from the moment its action finishes, so an action that is
    slow to reach the exchange can never overlap the window of a later one.
    """

    def __init__(self, limit: int, window: float, clock=time.perf_counter):
        self.limit = limit
        self._window = window
        self._clock = clock
        self._slots: deque[_Slot] = deque(maxlen=limit)
        self._cond = threading.Condition()

    @contextmanager
    def slot(self) -> Iterator[None]:
        with self._cond:
            while (delay := self._delay()) is None or delay > 0:
                self._cond.wait(delay)
            slot = _Slot()
            self._slots.append(slot)
        try:
            yield
        finally:
            with self._cond:
                slot.finished_at = self._clock()
                self._cond.notify_all()

    def seed(self, ages: Iterable[float]) -> None:
        now = self._clock()
        with self._cond:
            for age in sorted(ages, reverse=True):
                self._slots.append(_Slot(now - age))

    def _delay(self) -> float | None:
        if len(self._slots) < self.limit:
            return 0.0
        oldest = self._slots[0].finished_at
        return None if oldest is None else oldest + self._window - self._clock()
