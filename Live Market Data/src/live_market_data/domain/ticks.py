import math
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Callable

from ..core.logger import Logger

MAX_FUTURE_SKEW = timedelta(seconds=5)

REJECT_REASONS = (
    "bad_instrument",
    "bad_timestamp",
    "future_timestamp",
    "bad_price",
    "bad_quantity",
    "duplicate",
    "out_of_order",
)


@dataclass(frozen=True)
class Tick:
    instrument: str
    timestamp: datetime
    ltp: float
    ltq: int

    def to_payload(self) -> dict:
        stamp = self.timestamp.strftime("%Y-%m-%dT%H:%M:%S.")
        return {
            "instrument": self.instrument,
            "timestamp": stamp + f"{self.timestamp.microsecond // 1000:03d}Z",
            "ltp": self.ltp,
            "ltq": self.ltq,
        }


class TickRejected(Exception):
    def __init__(self, reason: str, detail: str):
        super().__init__(detail)
        self.reason = reason


class TickGuard:
    def __init__(
        self,
        logger: Logger,
        clock: Callable[[], datetime] = lambda: datetime.now(timezone.utc),
    ):
        self._log = logger
        self._clock = clock
        self._newest: dict[str, datetime] = {}
        self._seen_at_newest: dict[str, set[tuple[float, int]]] = {}
        self._rejected = dict.fromkeys(REJECT_REASONS, 0)

    def check(self, raw: dict) -> Tick | None:
        try:
            tick = self._parse(raw)
            self._check_sequence(tick)
        except TickRejected as rejected:
            self._rejected[rejected.reason] += 1
            self._log.warning(
                "tick rejected (%s) for %s: %s",
                rejected.reason,
                raw.get("instrument", "?"),
                rejected,
            )
            return None
        return tick

    def rejected_counts(self) -> dict[str, int]:
        return dict(self._rejected)

    def _parse(self, raw: dict) -> Tick:
        instrument = raw.get("instrument")
        if not isinstance(instrument, str) or not instrument.strip():
            raise TickRejected("bad_instrument", f"instrument={instrument!r}")

        return Tick(
            instrument=instrument.strip().upper(),
            timestamp=self._parse_timestamp(raw.get("timestamp")),
            ltp=self._parse_price(raw.get("ltp")),
            ltq=self._parse_quantity(raw.get("ltq")),
        )

    def _parse_timestamp(self, value) -> datetime:
        if not isinstance(value, str):
            raise TickRejected("bad_timestamp", f"timestamp={value!r}")
        try:
            parsed = datetime.fromisoformat(value)
        except ValueError:
            raise TickRejected("bad_timestamp", f"unparseable timestamp {value!r}") from None
        if parsed.tzinfo is None:
            raise TickRejected("bad_timestamp", f"timestamp without timezone {value!r}")

        parsed = parsed.astimezone(timezone.utc)
        if parsed > self._clock() + MAX_FUTURE_SKEW:
            raise TickRejected("future_timestamp", f"timestamp {value} is in the future")
        return parsed

    @staticmethod
    def _parse_price(value) -> float:
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise TickRejected("bad_price", f"ltp={value!r}")
        if not math.isfinite(value) or value <= 0:
            raise TickRejected("bad_price", f"ltp={value!r}")
        return float(value)

    @staticmethod
    def _parse_quantity(value) -> int:
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise TickRejected("bad_quantity", f"ltq={value!r}")
        if not math.isfinite(value) or value < 0 or value != int(value):
            raise TickRejected("bad_quantity", f"ltq={value!r}")
        return int(value)

    def _check_sequence(self, tick: Tick) -> None:
        newest = self._newest.get(tick.instrument)
        key = (tick.ltp, tick.ltq)

        if newest is not None and tick.timestamp < newest:
            raise TickRejected(
                "out_of_order",
                f"{tick.timestamp.isoformat()} is older than {newest.isoformat()}",
            )

        if newest is not None and tick.timestamp == newest:
            seen = self._seen_at_newest[tick.instrument]
            if key in seen:
                raise TickRejected("duplicate", f"repeat of {tick.timestamp.isoformat()}")
            seen.add(key)
            return

        self._newest[tick.instrument] = tick.timestamp
        self._seen_at_newest[tick.instrument] = {key}
