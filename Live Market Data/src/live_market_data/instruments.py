import re
from datetime import datetime

INDICES = ("NIFTY", "SENSEX", "BANKEX", "BANKNIFTY")

_OPTION_PATTERN = re.compile(
    r"^(?P<underlying>NIFTY|SENSEX|BANKEX|BANKNIFTY)"
    r"(?P<expiry>\d{2}[A-Z]{3}\d{2})\d+(CE|PE)$"
)


def resolve_index(instrument: str) -> str | None:
    if instrument in INDICES:
        return instrument

    match = _OPTION_PATTERN.match(instrument)
    if match is None:
        return None
    try:
        datetime.strptime(match.group("expiry").title(), "%d%b%y")
    except ValueError:
        return None
    return match.group("underlying")
