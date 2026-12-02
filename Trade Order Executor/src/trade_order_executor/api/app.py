from contextlib import asynccontextmanager

from fastapi import FastAPI, Header, HTTPException
from fastapi.responses import JSONResponse

from ..core.config import AppConfig
from ..domain.orders import Action, ActionType, Order, OrderClosed, OrderNotFound
from ..persistence.store import SqliteStore
from ..services.dispatcher import OrderDispatcher
from ..services.exchange import SimulatedExchange
from ..services.rate_limiter import SlidingWindowRateLimiter
from .schemas import ActionAccepted, ModifyOrderRequest, PlaceOrderRequest


def create_app(config: AppConfig) -> FastAPI:
    store = SqliteStore(config.storage.database)
    dispatcher = OrderDispatcher(
        store,
        SimulatedExchange(config.storage.dispatch_log),
        SlidingWindowRateLimiter(config.limits.actions, config.limits.window_seconds),
        config.limits.workers,
    )

    @asynccontextmanager
    async def lifespan(_: FastAPI):
        dispatcher.start()
        yield
        dispatcher.stop()

    app = FastAPI(title="Trade Order Executor", lifespan=lifespan)

    def accept(result: tuple[Action, bool]) -> ActionAccepted:
        action, created = result
        if created:
            dispatcher.submit(action)
        return ActionAccepted(action_id=action.id, order_id=action.order_id, status=action.status)

    @app.exception_handler(OrderNotFound)
    def not_found(_, error: OrderNotFound):
        return JSONResponse({"detail": f"order {error} not found"}, status_code=404)

    @app.exception_handler(OrderClosed)
    def closed(_, error: OrderClosed):
        return JSONResponse({"detail": f"order {error} is already cancelled"}, status_code=409)

    @app.post("/orders", status_code=202)
    def place_order(body: PlaceOrderRequest, idempotency_key: str | None = Header(None)) -> ActionAccepted:
        return accept(store.enqueue_place(body.instrument, body.side, body.quantity, body.price, idempotency_key))

    @app.patch("/orders/{order_id}", status_code=202)
    def modify_order(
        order_id: str, body: ModifyOrderRequest, idempotency_key: str | None = Header(None)
    ) -> ActionAccepted:
        return accept(store.enqueue_action(ActionType.MODIFY, order_id, body.quantity, body.price, idempotency_key))

    @app.delete("/orders/{order_id}", status_code=202)
    def cancel_order(order_id: str, idempotency_key: str | None = Header(None)) -> ActionAccepted:
        return accept(store.enqueue_action(ActionType.CANCEL, order_id, request_key=idempotency_key))

    @app.get("/orders/{order_id}")
    def get_order(order_id: str) -> Order:
        return store.get_order(order_id)

    @app.get("/actions/{action_id}")
    def get_action(action_id: str) -> Action:
        if (action := store.get_action(action_id)) is None:
            raise HTTPException(404, f"action {action_id} not found")
        return action

    @app.get("/health")
    def health() -> dict:
        return {"status": "ok", "pending_actions": store.pending_count()}

    return app
