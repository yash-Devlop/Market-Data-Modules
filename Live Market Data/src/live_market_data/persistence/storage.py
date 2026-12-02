import csv
from datetime import datetime
from pathlib import Path

from ..domain.candles import Candle

CSV_HEADER = ["Timestamp", "Open", "High", "Low", "Close", "Volume"]


class CandlePathResolver:
    def __init__(self, root: str | Path):
        self._root = Path(root)

    def path_for(self, index: str, instrument: str, minute: datetime) -> Path:
        index_dir = (
            self._root
            / minute.strftime("%Y")
            / minute.strftime("%m")
            / minute.strftime("%d-%m-%Y")
            / "indexes"
            / index
        )
        if instrument == index:
            return index_dir / "indice.csv"
        return index_dir / "option" / f"{instrument}.csv"


class CsvCandleWriter:
    def append(self, path: Path, candle: Candle) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        is_new = not path.exists()
        with path.open("a", newline="", encoding="utf-8") as handle:
            writer = csv.writer(handle)
            if is_new:
                writer.writerow(CSV_HEADER)
            writer.writerow(candle.to_row())
