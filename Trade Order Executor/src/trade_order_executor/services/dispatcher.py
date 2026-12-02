import logging
import threading
from datetime import datetime, timezone
from queue import Queue

from ..domain.orders import Action, ActionStatus, ActionType, OrderStatus
from ..persistence.store import SqliteStore
from .exchange import Exchange
from .rate_limiter import SlidingWindowRateLimiter

logger = logging.getLogger(__name__)


class OrderDispatcher:
    def __init__(self, store: SqliteStore, exchange: Exchange, limiter: SlidingWindowRateLimiter, workers: int = 10):
        self._store = store
        self._exchange = exchange
        self._limiter = limiter
        self._stopping = threading.Event()
        self._lanes: list[Queue[str | None]] = [Queue() for _ in range(workers)]
        self._threads = [
            threading.Thread(target=self._run, args=(lane,), name=f"dispatch-{i}", daemon=True)
            for i, lane in enumerate(self._lanes)
        ]

    def start(self) -> None:
        now = datetime.now(timezone.utc)
        recent = self._store.recent_dispatch_times(self._limiter.limit)
        self._limiter.seed((now - t).total_seconds() for t in recent)
        self._recover()
        for thread in self._threads:
            thread.start()

    def stop(self, timeout: float = 5.0) -> None:
        self._stopping.set()
        for lane in self._lanes:
            lane.put(None)
        for thread in self._threads:
            thread.join(timeout)

    def submit(self, action: Action) -> None:
        self._lanes[hash(action.order_id) % len(self._lanes)].put(action.id)

    def _recover(self) -> None:
        for action in self._store.pending():
            if action.status is ActionStatus.DISPATCHED and self._exchange.was_dispatched(action.id):
                self._store.complete(action)
            else:
                self.submit(action)

    def _run(self, lane: Queue) -> None:
        while (action_id := lane.get()) is not None and not self._stopping.is_set():
            try:
                self._process(action_id)
            except Exception as error:
                logger.exception("action %s failed", action_id)
                self._store.fail(action_id, str(error))

    def _process(self, action_id: str) -> None:
        action = self._store.get_action(action_id)
        if action.status in (ActionStatus.COMPLETED, ActionStatus.FAILED):
            return
        order = self._store.get_order(action.order_id)
        if action.type is not ActionType.PLACE and order.status is OrderStatus.CANCELLED:
            self._store.fail(action_id, "order is already cancelled")
            return
        with self._limiter.slot():
            self._store.mark_dispatched(action_id)
            self._exchange.dispatch(action, order)
        self._store.complete(action)
