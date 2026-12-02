import csv
import os
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Protocol

from ..domain.orders import Action, Order

FIELDS = ["dispatched_at", "monotonic_ns", "action_id", "action", "order_id", "instrument", "side", "quantity", "price"]


class Exchange(Protocol):
    def dispatch(self, action: Action, order: Order) -> None: ...

    def was_dispatched(self, action_id: str) -> bool: ...


class SimulatedExchange:
    def __init__(self, csv_path: str | Path, clock=time.perf_counter_ns):
        self._path = Path(csv_path)
        self._clock = clock
        self._lock = threading.Lock()
        self._path.parent.mkdir(parents=True, exist_ok=True)
        if not self._path.exists() or self._path.stat().st_size == 0:
            self._path.write_text(",".join(FIELDS) + "\n", encoding="utf-8")
        self._sent = {row["action_id"] for row in read_dispatches(self._path)}

    def dispatch(self, action: Action, order: Order) -> None:
        with self._lock:
            row = [
                datetime.now(timezone.utc).isoformat(timespec="microseconds"),
                self._clock(),
                action.id,
                action.type.value,
                order.id,
                order.instrument,
                order.side.value,
                action.quantity if action.quantity is not None else order.quantity,
                action.price if action.price is not None else order.price,
            ]
            with self._path.open("a", newline="", encoding="utf-8") as file:
                csv.writer(file).writerow(row)
                file.flush()
                os.fsync(file.fileno())
            self._sent.add(action.id)

    def was_dispatched(self, action_id: str) -> bool:
        with self._lock:
            return action_id in self._sent


def read_dispatches(csv_path: str | Path) -> list[dict]:
    with Path(csv_path).open(newline="", encoding="utf-8") as file:
        return list(csv.DictReader(file))


def max_in_window(times_ns: list[int], window: float = 1.0) -> int:
    times = sorted(times_ns)
    window_ns = int(window * 1e9)
    best = start = 0
    for end, t in enumerate(times):
        while t - times[start] >= window_ns:
            start += 1
        best = max(best, end - start + 1)
    return best
