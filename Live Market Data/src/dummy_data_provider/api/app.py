import asyncio
from datetime import datetime, timezone

from fastapi import FastAPI, WebSocket, WebSocketDisconnect

from ..services.factory import GeneratorFactory
from ..services.subscription import ConnectionSession

app = FastAPI(title="Dummy Market Data Provider")

TICK_INTERVAL_SECONDS = 1.0


@app.get("/")
def index() -> dict:
    return {
        "service": "dummy-data-provider",
        "websocket": "/ws",
        "indices": ["NIFTY", "SENSEX", "BANKEX", "BANKNIFTY"],
        "option_example": "NIFTY01DEC2626000CE",
    }


@app.websocket("/ws")
async def market_feed(websocket: WebSocket) -> None:
    await websocket.accept()
    session = ConnectionSession(GeneratorFactory())

    emitter = asyncio.create_task(_emit_loop(websocket, session))
    try:
        await _receive_loop(websocket, session)
    except WebSocketDisconnect:
        pass
    finally:
        emitter.cancel()


async def _receive_loop(websocket: WebSocket, session: ConnectionSession) -> None:
    while True:
        message = await websocket.receive_json()
        await _handle_message(websocket, session, message)


async def _handle_message(websocket: WebSocket, session: ConnectionSession, message: dict) -> None:
    action = message.get("action")
    symbols = message.get("symbols") or []

    if action == "subscribe":
        result = session.subscribe(symbols)
        await websocket.send_json({
            "type": "ack",
            "action": "subscribe",
            "subscribed": result.accepted,
            "rejected": result.rejected,
        })
    elif action == "unsubscribe":
        removed = session.unsubscribe(symbols)
        await websocket.send_json({
            "type": "ack",
            "action": "unsubscribe",
            "unsubscribed": removed,
        })
    else:
        await websocket.send_json({
            "type": "error",
            "message": f"unknown action: {action!r}",
        })


async def _emit_loop(websocket: WebSocket, session: ConnectionSession) -> None:
    while True:
        await asyncio.sleep(TICK_INTERVAL_SECONDS)
        for tick in session.collect_ticks(datetime.now(timezone.utc)):
            await websocket.send_json(tick.to_payload())
