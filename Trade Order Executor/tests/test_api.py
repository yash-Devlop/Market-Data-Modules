from concurrent.futures import ThreadPoolExecutor

import pytest
from conftest import wait_until
from fastapi.testclient import TestClient

from trade_order_executor import create_app
from trade_order_executor.core.config import AppConfig, LimitsConfig, ServerConfig, StorageConfig
from trade_order_executor.services.exchange import max_in_window, read_dispatches

ORDER = {"instrument": "NIFTY", "side": "BUY", "quantity": 75, "price": 26000.5}


@pytest.fixture
def client(paths):
    config = AppConfig(
        ServerConfig("127.0.0.1", 0),
        LimitsConfig(actions=10, window_seconds=1.0, workers=10),
        StorageConfig(str(paths[0]), str(paths[1])),
    )
    with TestClient(create_app(config)) as client:
        yield client


def _completed(client, response):
    assert response.status_code == 202
    action_id = response.json()["action_id"]
    wait_until(lambda: client.get(f"/actions/{action_id}").json()["status"] == "COMPLETED")
    return response.json()["order_id"]


def test_place_modify_cancel(client):
    order_id = _completed(client, client.post("/orders", json=ORDER))
    assert client.get(f"/orders/{order_id}").json()["status"] == "OPEN"

    _completed(client, client.patch(f"/orders/{order_id}", json={"quantity": 50}))
    assert client.get(f"/orders/{order_id}").json()["quantity"] == 50

    _completed(client, client.delete(f"/orders/{order_id}"))
    assert client.get(f"/orders/{order_id}").json()["status"] == "CANCELLED"
    assert client.delete(f"/orders/{order_id}").status_code == 409


@pytest.mark.parametrize(
    "method, path, body",
    [
        ("post", "/orders", {**ORDER, "quantity": 0}),
        ("post", "/orders", {**ORDER, "side": "HOLD"}),
        ("patch", "/orders/x", {}),
    ],
)
def test_invalid_requests_are_rejected(client, method, path, body):
    assert client.request(method, path, json=body).status_code == 422


def test_unknown_ids_return_404(client):
    assert client.delete("/orders/missing").status_code == 404
    assert client.patch("/orders/missing", json={"price": 1}).status_code == 404
    assert client.get("/actions/missing").status_code == 404


def test_idempotency_key_prevents_duplicates(client, paths):
    headers = {"Idempotency-Key": "order-1"}
    first = client.post("/orders", json=ORDER, headers=headers).json()
    second = client.post("/orders", json=ORDER, headers=headers).json()
    wait_until(lambda: client.get("/health").json()["pending_actions"] == 0)

    assert first["action_id"] == second["action_id"]
    assert len(read_dispatches(paths[1])) == 1


def test_burst_of_concurrent_requests_respects_limit(client, paths):
    with ThreadPoolExecutor(max_workers=25) as pool:
        responses = list(pool.map(lambda _: client.post("/orders", json=ORDER), range(25)))
    wait_until(lambda: client.get("/health").json()["pending_actions"] == 0)

    assert all(r.status_code == 202 for r in responses)
    times = [int(row["monotonic_ns"]) for row in read_dispatches(paths[1])]
    assert len(times) == 25
    assert max_in_window(times) == 10


def main() -> int:
    return pytest.main([__file__, "-v"])


if __name__ == "__main__":
    raise SystemExit(main())
