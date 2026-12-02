import csv
from datetime import datetime, timedelta, timezone

import pytest

from live_market_data.candles import CandleAggregator
from live_market_data.instruments import resolve_index
from live_market_data.logger import Logger
from live_market_data.storage import CSV_HEADER, CandlePathResolver, CsvCandleWriter
from live_market_data.store import TickStore
from live_market_data.ticks import Tick
from live_market_data.writer import TickPersistence

OPTION = "NIFTY01DEC2626000CE"


def _at(minute: int, second: int) -> datetime:
    return datetime(2026, 12, 1, 9, minute, second, tzinfo=timezone.utc)


def _tick(instrument, minute, second, ltp, ltq):
    return Tick(instrument, _at(minute, second), ltp, ltq)


def _read(path):
    with path.open(newline="", encoding="utf-8") as handle:
        return list(csv.reader(handle))


def test_resolve_index():
    assert resolve_index("NIFTY") == "NIFTY"
    assert resolve_index(OPTION) == "NIFTY"
    assert resolve_index("BANKNIFTY01DEC2658000PE") == "BANKNIFTY"
    assert resolve_index("SENSEX01DEC2685000CE") == "SENSEX"
    assert resolve_index("FOO") is None


def test_aggregator_builds_ohlcv_and_rolls_over():
    agg = CandleAggregator()
    assert agg.add(_at(15, 1), 100.0, 5) is None
    assert agg.add(_at(15, 20), 104.0, 3) is None
    assert agg.add(_at(15, 40), 98.0, 2) is None
    assert agg.add(_at(15, 59), 101.0, 4) is None

    closed = agg.add(_at(16, 0), 102.0, 1)

    assert closed.minute == _at(15, 0)
    assert (closed.open, closed.high, closed.low, closed.close, closed.volume) == (
        100.0, 104.0, 98.0, 101.0, 14,
    )


def test_aggregator_drops_late_ticks():
    agg = CandleAggregator()
    agg.add(_at(15, 10), 100.0, 1)
    agg.add(_at(16, 5), 101.0, 1)

    assert agg.add(_at(15, 50), 999.0, 1) is None
    assert agg.flush().high == 101.0


def test_aggregator_flushes_stale_candle():
    agg = CandleAggregator()
    agg.add(_at(15, 10), 100.0, 1)

    assert agg.flush_if_stale(_at(16, 1)) is None
    stale = agg.flush_if_stale(_at(16, 3))
    assert stale.minute == _at(15, 0)
    assert agg.flush() is None


def test_path_resolver(tmp_path):
    resolver = CandlePathResolver(tmp_path)
    minute = _at(15, 0)
    base = tmp_path / "2026" / "12" / "01-12-2026" / "indexes" / "NIFTY"

    assert resolver.path_for("NIFTY", "NIFTY", minute) == base / "indice.csv"
    assert resolver.path_for("NIFTY", OPTION, minute) == base / "option" / f"{OPTION}.csv"


def test_csv_writer_writes_header_once(tmp_path):
    agg = CandleAggregator()
    agg.add(_at(15, 0), 100.0, 1)
    candle = agg.flush()
    path = tmp_path / "x" / "indice.csv"

    writer = CsvCandleWriter()
    writer.append(path, candle)
    writer.append(path, candle)

    rows = _read(path)
    assert rows[0] == CSV_HEADER
    assert len(rows) == 3
    assert rows[1][0] == "2026-12-01T09:15:00Z"


def test_persistence_writes_index_and_option_csvs(tmp_path):
    logger = Logger("test-persistence", str(tmp_path / "p.log"))
    persistence = TickPersistence(str(tmp_path / "cache"), logger)
    persistence.start()

    for tick in (
        _tick("NIFTY", 15, 1, 26000.0, 10),
        _tick("NIFTY", 15, 30, 26010.0, 5),
        _tick(OPTION, 15, 2, 120.0, 25),
        _tick("NIFTY", 16, 1, 26005.0, 7),
        _tick(OPTION, 16, 3, 121.5, 15),
        _tick("UNKNOWN", 16, 4, 1.0, 1),
    ):
        persistence.submit(tick)
    persistence.stop()

    base = tmp_path / "cache" / "2026" / "12" / "01-12-2026" / "indexes" / "NIFTY"
    index_rows = _read(base / "indice.csv")
    option_rows = _read(base / "option" / f"{OPTION}.csv")

    assert index_rows[0] == CSV_HEADER
    assert index_rows[1] == ["2026-12-01T09:15:00Z", "26000.0", "26010.0", "26000.0", "26010.0", "15"]
    assert index_rows[2] == ["2026-12-01T09:16:00Z", "26005.0", "26005.0", "26005.0", "26005.0", "7"]
    assert len(option_rows) == 3


def test_late_tick_for_written_minute_is_dropped(tmp_path):
    logger = Logger("test-late", str(tmp_path / "p.log"))
    persistence = TickPersistence(str(tmp_path / "cache"), logger)
    persistence.start()

    persistence.submit(_tick("NIFTY", 15, 10, 100.0, 1))
    persistence.submit(_tick("NIFTY", 16, 10, 101.0, 1))
    persistence.submit(_tick("NIFTY", 15, 50, 999.0, 1))
    persistence.stop()

    base = tmp_path / "cache" / "2026" / "12" / "01-12-2026" / "indexes" / "NIFTY"
    rows = _read(base / "indice.csv")
    assert [row[2] for row in rows[1:]] == ["100.0", "101.0"]
    assert "late tick for NIFTY" in (tmp_path / "p.log").read_text(encoding="utf-8")


def test_tick_store_keeps_current_plus_history():
    store = TickStore(history=10)
    for i in range(15):
        store.add(_tick("NIFTY", 15, i, float(i + 1), 1))

    history = store.history("NIFTY")
    assert len(history) == 11
    assert history[0].ltp == 5.0
    assert store.latest("NIFTY").ltp == 15.0
    assert store.latest("SENSEX") is None


def main() -> int:
    return pytest.main([__file__, "-v", "-W", "ignore::pytest.PytestAssertRewriteWarning"])


if __name__ == "__main__":
    raise SystemExit(main())
