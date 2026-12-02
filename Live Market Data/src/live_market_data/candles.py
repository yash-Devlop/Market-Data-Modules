from dataclasses import dataclass
from datetime import datetime, timedelta

CANDLE_SPAN = timedelta(minutes=1)
FLUSH_GRACE = timedelta(seconds=2)


@dataclass
class Candle:
    minute: datetime
    open: float
    high: float
    low: float
    close: float
    volume: int

    @classmethod
    def start(cls, minute: datetime, price: float, qty: int) -> "Candle":
        return cls(minute, price, price, price, price, qty)

    def update(self, price: float, qty: int) -> None:
        self.high = max(self.high, price)
        self.low = min(self.low, price)
        self.close = price
        self.volume += qty

    def to_row(self) -> list:
        return [
            self.minute.strftime("%Y-%m-%dT%H:%M:%SZ"),
            self.open,
            self.high,
            self.low,
            self.close,
            self.volume,
        ]


class CandleAggregator:
    def __init__(self):
        self._current: Candle | None = None
        self._last_flushed: datetime | None = None

    def is_closed(self, timestamp: datetime) -> bool:
        minute = timestamp.replace(second=0, microsecond=0)
        return self._last_flushed is not None and minute <= self._last_flushed

    def add(self, timestamp: datetime, price: float, qty: int) -> Candle | None:
        minute = timestamp.replace(second=0, microsecond=0)

        if self.is_closed(timestamp):
            return None

        if self._current is None:
            self._current = Candle.start(minute, price, qty)
            return None

        if minute == self._current.minute:
            self._current.update(price, qty)
            return None

        if minute < self._current.minute:
            return None

        closed = self._close()
        self._current = Candle.start(minute, price, qty)
        return closed

    def flush_if_stale(self, now: datetime) -> Candle | None:
        if self._current is None:
            return None
        if now < self._current.minute + CANDLE_SPAN + FLUSH_GRACE:
            return None
        return self._close()

    def flush(self) -> Candle | None:
        return self._close() if self._current is not None else None

    def _close(self) -> Candle:
        closed = self._current
        self._last_flushed = closed.minute
        self._current = None
        return closed
