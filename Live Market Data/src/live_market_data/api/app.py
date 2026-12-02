import asyncio
import os
from contextlib import asynccontextmanager

from fastapi import FastAPI, WebSocket

from ..core.config import load_config
from ..core.logger import Logger
from ..domain.ticks import TickGuard
from ..persistence.writer import TickPersistence
from ..services.hub import SubscriptionHub
from ..services.store import TickStore
from ..services.subscribers import SubscriberStore
from ..services.upstream import UpstreamConsumer
from .client_ws import ClientConnection


@asynccontextmanager
async def lifespan(app: FastAPI):
    config = load_config()
    logger = Logger("upstream", config.logging.file, config.logging.level)
    guard = TickGuard(logger)
    store = TickStore(config.storage.history)
    subscribers = SubscriberStore()
    persistence = TickPersistence(config.storage.root, logger)

    def on_tick(raw: dict) -> None:
        tick = guard.check(raw)
        if tick is None:
            return
        store.add(tick)
        subscribers.publish(tick)
        persistence.submit(tick)

    consumer = UpstreamConsumer(config.upstream, logger, on_tick)
    hub = SubscriptionHub(subscribers, store, consumer, logger)

    persistence.start()
    try:
        await consumer.connect()
    except Exception:
        await asyncio.to_thread(persistence.stop)
        raise

    task = asyncio.create_task(consumer.run())
    task.add_done_callback(lambda t: _handle_consumer_exit(app, logger, t))

    app.state.config = config
    app.state.consumer = consumer
    app.state.store = store
    app.state.guard = guard
    app.state.subscribers = subscribers
    app.state.hub = hub
    app.state.logger = logger
    try:
        yield
    finally:
        await consumer.close()
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        await asyncio.to_thread(persistence.stop)


def _handle_consumer_exit(app: FastAPI, logger: Logger, task: asyncio.Task) -> None:
    if task.cancelled():
        return
    error = task.exception()
    if error is None:
        return

    logger.error("upstream consumer stopped fatally: %s", error)
    server = getattr(app.state, "server", None)
    if server is not None:
        server.should_exit = True
    else:
        os._exit(1)


app = FastAPI(title="Live Market Data", lifespan=lifespan)


@app.get("/health")
async def health() -> dict:
    return {
        "status": "ok",
        "upstream": app.state.config.upstream.url,
        "connected": app.state.consumer.is_connected,
        "upstream_symbols": app.state.consumer.symbols,
        "clients": app.state.subscribers.subscriber_count,
        "rejected_ticks": app.state.guard.rejected_counts(),
    }


@app.get("/subscribers")
async def live_subscribers() -> dict:
    store = app.state.subscribers
    return {
        "count": store.subscriber_count,
        "subscribers": [
            {
                "id": subscriber.id,
                "connected_at": subscriber.connected_at.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "instruments": store.subscriptions_of(subscriber),
                "dropped_messages": subscriber.dropped,
            }
            for subscriber in store.subscribers()
        ],
        "instruments": {
            instrument: [subscriber.id for subscriber in store.listeners_of(instrument)]
            for instrument in store.demanded()
        },
    }


@app.websocket("/ws")
async def ticks_ws(websocket: WebSocket) -> None:
    connection = ClientConnection(websocket, app.state.hub, app.state.logger)
    await connection.serve()
