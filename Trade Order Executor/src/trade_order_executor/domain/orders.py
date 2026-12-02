from dataclasses import dataclass
from enum import Enum


class Side(str, Enum):
    BUY = "BUY"
    SELL = "SELL"


class ActionType(str, Enum):
    PLACE = "PLACE"
    MODIFY = "MODIFY"
    CANCEL = "CANCEL"


class ActionStatus(str, Enum):
    QUEUED = "QUEUED"
    DISPATCHED = "DISPATCHED"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"


class OrderStatus(str, Enum):
    PENDING = "PENDING"
    OPEN = "OPEN"
    CANCELLED = "CANCELLED"


@dataclass(frozen=True)
class Order:
    id: str
    instrument: str
    side: Side
    quantity: int
    price: float
    status: OrderStatus
    updated_at: str


@dataclass(frozen=True)
class Action:
    id: str
    type: ActionType
    order_id: str
    quantity: int | None
    price: float | None
    status: ActionStatus
    error: str | None
    created_at: str
    dispatched_at: str | None
    completed_at: str | None


class OrderNotFound(Exception):
    pass


class OrderClosed(Exception):
    pass
