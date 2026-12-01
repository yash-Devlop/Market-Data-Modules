from dataclasses import dataclass
from datetime import datetime, timezone


@dataclass(frozen=True)
class Tick:
    instrument: str
    timestamp: datetime
    ltp: float
    ltq: int

    def to_payload(self) -> dict:
        return {
            "instrument": self.instrument,
            "timestamp": _format_timestamp(self.timestamp),
            "ltp": self.ltp,
            "ltq": self.ltq,
        }


def _format_timestamp(value: datetime) -> str:
    utc = value.astimezone(timezone.utc)
    return utc.strftime("%Y-%m-%dT%H:%M:%S.") + f"{utc.microsecond // 1000:03d}Z"
