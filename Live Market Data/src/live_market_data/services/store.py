import threading
from collections import deque

from ..domain.ticks import Tick


class TickStore:
    def __init__(self, history: int):
        self._size = history + 1
        self._ticks: dict[str, deque[Tick]] = {}
        self._lock = threading.Lock()

    def add(self, tick: Tick) -> None:
        with self._lock:
            buffer = self._ticks.get(tick.instrument)
            if buffer is None:
                buffer = self._ticks[tick.instrument] = deque(maxlen=self._size)
            buffer.append(tick)

    def latest(self, instrument: str) -> Tick | None:
        with self._lock:
            buffer = self._ticks.get(instrument)
            return buffer[-1] if buffer else None

    def history(self, instrument: str) -> list[Tick]:
        with self._lock:
            return list(self._ticks.get(instrument, ()))
