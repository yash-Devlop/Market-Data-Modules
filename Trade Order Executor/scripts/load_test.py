import argparse
import asyncio
import random
import time

import httpx

from trade_order_executor.core.config import load_config
from trade_order_executor.services.exchange import max_in_window, read_dispatches

INSTRUMENTS = ["NIFTY", "SENSEX", "BANKNIFTY", "BANKEX"]


async def producer(client: httpx.AsyncClient, orders: int, action_ids: list[str]) -> None:
    for _ in range(orders):
        order = {"instrument": random.choice(INSTRUMENTS), "side": "BUY", "quantity": 75, "price": 26000.0}
        placed = (await client.post("/orders", json=order)).json()
        modified = await client.patch(f"/orders/{placed['order_id']}", json={"price": 26010.0})
        cancelled = await client.delete(f"/orders/{placed['order_id']}")
        action_ids += [placed["action_id"], modified.json()["action_id"], cancelled.json()["action_id"]]


async def main(producers: int, orders: int) -> None:
    config = load_config()
    base_url = f"http://{config.server.host}:{config.server.port}"
    action_ids: list[str] = []

    async with httpx.AsyncClient(base_url=base_url, timeout=30) as client:
        started = time.monotonic()
        await asyncio.gather(*(producer(client, orders, action_ids) for _ in range(producers)))
        accepted = time.monotonic() - started
        print(f"{len(action_ids)} actions accepted from {producers} producers in {accepted:.2f}s")

        while (await client.get("/health")).json()["pending_actions"]:
            await asyncio.sleep(0.2)
        print(f"all actions dispatched after {time.monotonic() - started:.2f}s")

    ours = set(action_ids)
    times = [int(row["monotonic_ns"]) for row in read_dispatches(config.storage.dispatch_log) if row["action_id"] in ours]
    print(f"dispatches recorded: {len(times)}")
    print(f"max dispatches in any rolling 1s window: {max_in_window(times, config.limits.window_seconds)}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Burst concurrent order actions at the executor")
    parser.add_argument("--producers", type=int, default=10)
    parser.add_argument("--orders", type=int, default=2, help="orders per producer (each = place, modify, cancel)")
    args = parser.parse_args()
    asyncio.run(main(args.producers, args.orders))
