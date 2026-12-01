import asyncio
import os
from contextlib import asynccontextmanager

from fastapi import FastAPI, WebSocket

from .client_ws import ClientConnection
from .config import load_config
from .hub import SubscriptionHub
from .logger import Logger
from .store import TickStore
from .subscribers import SubscriberStore
from .ticks import TickGuard
from .upstream import UpstreamConsumer
from .writer import TickPersistence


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


@app.websocket("/ws")
async def ticks_ws(websocket: WebSocket) -> None:
    connection = ClientConnection(websocket, app.state.hub, app.state.logger)
    await connection.serve()
