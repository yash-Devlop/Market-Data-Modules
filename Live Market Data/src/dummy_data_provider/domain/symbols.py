import re
from dataclasses import dataclass
from datetime import date


@dataclass(frozen=True)
class IndexSpec:
    name: str
    base_price: float
    volatility: float
    tick_size: float
    min_qty: int
    max_qty: int


INDICES: dict[str, IndexSpec] = {
    "NIFTY": IndexSpec("NIFTY", 26000.0, 0.0006, 0.05, 25, 300),
    "SENSEX": IndexSpec("SENSEX", 85000.0, 0.0005, 0.05, 10, 200),
    "BANKNIFTY": IndexSpec("BANKNIFTY", 58000.0, 0.0008, 0.05, 15, 250),
    "BANKEX": IndexSpec("BANKEX", 64000.0, 0.0007, 0.05, 15, 250),
}

OPTION_UNDERLYINGS = ("NIFTY", "SENSEX", "BANKNIFTY", "BANKEX")

_MONTHS = {
    "JAN": 1, "FEB": 2, "MAR": 3, "APR": 4, "MAY": 5, "JUN": 6,
    "JUL": 7, "AUG": 8, "SEP": 9, "OCT": 10, "NOV": 11, "DEC": 12,
}

_OPTION_PATTERN = re.compile(
    r"^(?P<underlying>[A-Z]+?)(?P<day>\d{2})(?P<month>[A-Z]{3})(?P<year>\d{2})"
    r"(?P<strike>\d+)(?P<right>CE|PE)$"
)


@dataclass(frozen=True)
class OptionTicker:
    symbol: str
    underlying: str
    expiry: date
    strike: int
    right: str

    @property
    def is_call(self) -> bool:
        return self.right == "CE"


def parse_option_ticker(symbol: str) -> OptionTicker:
    match = _OPTION_PATTERN.match(symbol)
    if match is None:
        raise ValueError(f"not a valid option ticker: {symbol}")

    underlying = match.group("underlying")
    if underlying not in OPTION_UNDERLYINGS:
        raise ValueError(f"unknown underlying in ticker: {symbol}")

    month = _MONTHS[match.group("month")]
    expiry = date(2000 + int(match.group("year")), month, int(match.group("day")))

    return OptionTicker(
        symbol=symbol,
        underlying=underlying,
        expiry=expiry,
        strike=int(match.group("strike")),
        right=match.group("right"),
    )
