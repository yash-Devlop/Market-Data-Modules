import queue
import threading
import time
from datetime import datetime, timedelta

from ..core.logger import Logger
from ..domain.candles import Candle, CandleAggregator
from ..domain.instruments import INDICES, resolve_index
from ..domain.ticks import Tick
from .storage import CandlePathResolver, CsvCandleWriter

_STOP = object()
POLL_SECONDS = 1.0


class IndexWriter(threading.Thread):
    def __init__(self, index: str, resolver: CandlePathResolver, logger: Logger):
        super().__init__(name=f"writer-{index}", daemon=True)
        self.index = index
        self._resolver = resolver
        self._writer = CsvCandleWriter()
        self._log = logger
        self._queue: queue.Queue = queue.Queue()
        self._aggregators: dict[str, CandleAggregator] = {}
        self._feed_time: datetime | None = None
        self._feed_seen_at = 0.0

    def submit(self, tick: Tick) -> None:
        self._queue.put_nowait(tick)

    def stop(self) -> None:
        self._queue.put_nowait(_STOP)

    def run(self) -> None:
        while True:
            try:
                item = self._queue.get(timeout=POLL_SECONDS)
            except queue.Empty:
                item = None

            if item is _STOP:
                self._flush_all()
                return
            try:
                if item is not None:
                    self._handle(item)
                self._flush_stale()
            except Exception:
                self._log.exception("writer %s failed handling a tick", self.index)

    def _handle(self, tick: Tick) -> None:
        if self._feed_time is None or tick.timestamp > self._feed_time:
            self._feed_time = tick.timestamp
            self._feed_seen_at = time.monotonic()

        aggregator = self._aggregators.setdefault(tick.instrument, CandleAggregator())
        if aggregator.is_closed(tick.timestamp):
            self._log.warning(
                "late tick for %s at %s dropped; that minute is already written",
                tick.instrument,
                tick.timestamp.isoformat(),
            )
            return

        closed = aggregator.add(tick.timestamp, tick.ltp, tick.ltq)
        if closed is not None:
            self._close(tick.instrument, closed)

    def _feed_now(self) -> datetime:
        elapsed = time.monotonic() - self._feed_seen_at
        return self._feed_time + timedelta(seconds=elapsed)

    def _flush_stale(self) -> None:
        if self._feed_time is None:
            return
        now = self._feed_now()
        for instrument, aggregator in self._aggregators.items():
            closed = aggregator.flush_if_stale(now)
            if closed is not None:
                self._close(instrument, closed)

    def _flush_all(self) -> None:
        for instrument, aggregator in self._aggregators.items():
            closed = aggregator.flush()
            if closed is not None:
                self._close(instrument, closed)

    def _close(self, instrument: str, candle: Candle) -> None:
        if candle.is_complete():
            self._write(instrument, candle)
        else:
            self._skip(instrument, candle)

    def _skip(self, instrument: str, candle: Candle) -> None:
        self._log.info(
            "partial candle for %s at %s not written (ticks %s..%s)",
            instrument,
            candle.minute.strftime("%H:%M"),
            candle.first_at.strftime("%H:%M:%S"),
            candle.last_at.strftime("%H:%M:%S"),
        )

    def _write(self, instrument: str, candle: Candle) -> None:
        path = self._resolver.path_for(self.index, instrument, candle.minute)
        try:
            self._writer.append(path, candle)
        except OSError as exc:
            self._log.error("failed writing %s: %s", path, exc)


class TickPersistence:
    def __init__(self, root: str, logger: Logger):
        resolver = CandlePathResolver(root)
        self._log = logger
        self._writers = {index: IndexWriter(index, resolver, logger) for index in INDICES}
        self._unknown: set[str] = set()

    def start(self) -> None:
        for writer in self._writers.values():
            writer.start()
        self._log.info("tick persistence started for %s", list(self._writers))

    def submit(self, tick: Tick) -> None:
        instrument = tick.instrument
        index = resolve_index(instrument)
        if index is None:
            if instrument not in self._unknown:
                self._unknown.add(instrument)
                self._log.warning("no index for instrument %s; not persisted", instrument)
            return
        self._writers[index].submit(tick)

    def stop(self) -> None:
        for writer in self._writers.values():
            if writer.is_alive():
                writer.stop()
        for writer in self._writers.values():
            if writer.is_alive():
                writer.join()
        self._log.info("tick persistence stopped")
