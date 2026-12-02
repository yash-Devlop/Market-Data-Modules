import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

from ..domain.orders import (
    Action,
    ActionStatus,
    ActionType,
    Order,
    OrderClosed,
    OrderNotFound,
    OrderStatus,
    Side,
)

SCHEMA = """
CREATE TABLE IF NOT EXISTS orders (
    id TEXT PRIMARY KEY,
    instrument TEXT NOT NULL,
    side TEXT NOT NULL,
    quantity INTEGER NOT NULL,
    price REAL NOT NULL,
    status TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS actions (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    id TEXT NOT NULL UNIQUE,
    request_key TEXT UNIQUE,
    type TEXT NOT NULL,
    order_id TEXT NOT NULL REFERENCES orders(id),
    quantity INTEGER,
    price REAL,
    status TEXT NOT NULL,
    error TEXT,
    created_at TEXT NOT NULL,
    dispatched_at TEXT,
    completed_at TEXT
);
CREATE INDEX IF NOT EXISTS actions_status ON actions(status);
"""

ACTION_COLUMNS = "id, type, order_id, quantity, price, status, error, created_at, dispatched_at, completed_at"
PENDING = (ActionStatus.QUEUED.value, ActionStatus.DISPATCHED.value)


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds")


class SqliteStore:
    def __init__(self, path: str | Path):
        self._path = Path(path)
        self._path.parent.mkdir(parents=True, exist_ok=True)
        with self._connect() as conn:
            conn.execute("PRAGMA journal_mode=WAL")
            conn.executescript(SCHEMA)

    def enqueue_place(
        self, instrument: str, side: Side, quantity: int, price: float, request_key: str | None = None
    ) -> tuple[Action, bool]:
        def insert(conn: sqlite3.Connection) -> str:
            order_id = str(uuid4())
            conn.execute(
                "INSERT INTO orders VALUES (?, ?, ?, ?, ?, ?, ?)",
                (order_id, instrument, side.value, quantity, price, OrderStatus.PENDING.value, _now()),
            )
            return self._insert_action(conn, ActionType.PLACE, order_id, quantity, price, request_key)

        return self._enqueue(insert, request_key)

    def enqueue_action(
        self,
        action_type: ActionType,
        order_id: str,
        quantity: int | None = None,
        price: float | None = None,
        request_key: str | None = None,
    ) -> tuple[Action, bool]:
        def insert(conn: sqlite3.Connection) -> str:
            self._ensure_open(self._order(conn, order_id))
            return self._insert_action(conn, action_type, order_id, quantity, price, request_key)

        return self._enqueue(insert, request_key)

    def get_action(self, action_id: str) -> Action | None:
        with self._connect() as conn:
            row = conn.execute(f"SELECT {ACTION_COLUMNS} FROM actions WHERE id = ?", (action_id,)).fetchone()
        return _to_action(row) if row else None

    def get_order(self, order_id: str) -> Order:
        with self._connect() as conn:
            return self._order(conn, order_id)

    def pending(self) -> list[Action]:
        with self._connect() as conn:
            rows = conn.execute(
                f"SELECT {ACTION_COLUMNS} FROM actions WHERE status IN (?, ?) ORDER BY seq", PENDING
            ).fetchall()
        return [_to_action(row) for row in rows]

    def pending_count(self) -> int:
        with self._connect() as conn:
            return conn.execute("SELECT COUNT(*) FROM actions WHERE status IN (?, ?)", PENDING).fetchone()[0]

    def recent_dispatch_times(self, limit: int) -> list[datetime]:
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT COALESCE(completed_at, ?) FROM actions WHERE dispatched_at IS NOT NULL "
                "ORDER BY dispatched_at DESC LIMIT ?",
                (_now(), limit),
            ).fetchall()
        return [datetime.fromisoformat(row[0]) for row in rows]

    def mark_dispatched(self, action_id: str) -> None:
        self._set_status(action_id, ActionStatus.DISPATCHED, dispatched_at=_now())

    def fail(self, action_id: str, error: str) -> None:
        self._set_status(action_id, ActionStatus.FAILED, error=error, completed_at=_now())

    def complete(self, action: Action) -> None:
        now = _now()
        with self._connect() as conn:
            if action.type is ActionType.PLACE:
                conn.execute(
                    "UPDATE orders SET status = ?, updated_at = ? WHERE id = ?",
                    (OrderStatus.OPEN.value, now, action.order_id),
                )
            elif action.type is ActionType.MODIFY:
                conn.execute(
                    "UPDATE orders SET quantity = COALESCE(?, quantity), price = COALESCE(?, price), "
                    "updated_at = ? WHERE id = ?",
                    (action.quantity, action.price, now, action.order_id),
                )
            else:
                conn.execute(
                    "UPDATE orders SET status = ?, updated_at = ? WHERE id = ?",
                    (OrderStatus.CANCELLED.value, now, action.order_id),
                )
            conn.execute(
                "UPDATE actions SET status = ?, completed_at = ? WHERE id = ?",
                (ActionStatus.COMPLETED.value, now, action.id),
            )

    @contextmanager
    def _connect(self) -> Iterator[sqlite3.Connection]:
        conn = sqlite3.connect(self._path, timeout=30)
        conn.execute("PRAGMA synchronous=FULL")
        try:
            with conn:
                yield conn
        finally:
            conn.close()

    def _enqueue(self, insert, request_key: str | None) -> tuple[Action, bool]:
        if request_key and (existing := self._by_key(request_key)):
            return existing, False
        try:
            with self._connect() as conn:
                action_id = insert(conn)
        except sqlite3.IntegrityError:
            if request_key and (existing := self._by_key(request_key)):
                return existing, False
            raise
        return self.get_action(action_id), True

    def _by_key(self, request_key: str) -> Action | None:
        with self._connect() as conn:
            row = conn.execute(
                f"SELECT {ACTION_COLUMNS} FROM actions WHERE request_key = ?", (request_key,)
            ).fetchone()
        return _to_action(row) if row else None

    @staticmethod
    def _insert_action(conn, action_type, order_id, quantity, price, request_key) -> str:
        action_id = str(uuid4())
        conn.execute(
            "INSERT INTO actions (id, request_key, type, order_id, quantity, price, status, created_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            (action_id, request_key, action_type.value, order_id, quantity, price, ActionStatus.QUEUED.value, _now()),
        )
        return action_id

    @staticmethod
    def _order(conn: sqlite3.Connection, order_id: str) -> Order:
        row = conn.execute("SELECT * FROM orders WHERE id = ?", (order_id,)).fetchone()
        if row is None:
            raise OrderNotFound(order_id)
        return Order(row[0], row[1], Side(row[2]), row[3], row[4], OrderStatus(row[5]), row[6])

    @staticmethod
    def _ensure_open(order: Order) -> None:
        if order.status is OrderStatus.CANCELLED:
            raise OrderClosed(order.id)

    def _set_status(self, action_id: str, status: ActionStatus, **fields) -> None:
        assignments = ", ".join(f"{name} = ?" for name in fields)
        with self._connect() as conn:
            conn.execute(
                f"UPDATE actions SET status = ?, {assignments} WHERE id = ?",
                (status.value, *fields.values(), action_id),
            )


def _to_action(row) -> Action:
    return Action(row[0], ActionType(row[1]), row[2], row[3], row[4], ActionStatus(row[5]), *row[6:])
