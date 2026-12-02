# Setup and running

This module runs one service:

| Module | Port | Role |
|---|---|---|
| `trade_order_executor` | `8200` | Rate-limited order executor with a CSV-recording simulated exchange. |

It doesn't need any other service, including the Live Market Data services. It can be
started on its own, at any time.

For how the service works and why it is built this way, see [README.md](README.md).

---

## 1. Requirements

- **Python >= 3.12**, declared in `pyproject.toml` and `.python-version` in this folder.
- [`uv`](https://docs.astral.sh/uv/) (recommended). It installs the right Python version and
  creates the virtual environment for you.

## 2. Install

From the `Trade Order Executor` folder (not the repository root):

```bash
cd "Trade Order Executor"
uv sync            # creates .venv in this folder and installs runtime + dev dependencies
```

Runtime dependencies: `fastapi`, `uvicorn[standard]`, `pyyaml`.
Dev dependencies: `pytest`, `httpx` (for the FastAPI test client and the load-test script).
SQLite comes with Python, so nothing else is needed.

If you don't use `uv`, plain `pip` also works:

```bash
python -m venv .venv
.venv\Scripts\activate        # Windows
# source .venv/bin/activate   # macOS / Linux
pip install -e . pytest httpx
```

## 3. Configure

No `.env` file, secrets or environment variables are needed. All settings are in
**`config.yaml`** in this folder:

| Section | Keys |
|---|---|
| `server` | `host` and `port` (default `127.0.0.1:8200`) |
| `limits` | `actions` (10), `window_seconds` (1.0), `workers` (10 dispatch threads) |
| `storage` | `database` (`data/executor.db`) and `dispatch_log` (`data/exchange_dispatches.csv`) |

The service reads `config.yaml` from the **current working directory**, so run it from the
`Trade Order Executor` folder. The `data/` folder is created at startup and is git-ignored.

The module has its own `.venv`. If the repository-root virtual environment is active, `uv`
prints a harmless `VIRTUAL_ENV ... will be ignored` warning and uses this folder's `.venv`
anyway. Run `deactivate` first to hide it.

## 4. Run

```bash
uv run trade-order-executor
# or: uv run python -m trade_order_executor
```

```
INFO:     Started server process [12345]
INFO:     Application startup complete.
INFO:     Uvicorn running on http://127.0.0.1:8200 (Press CTRL+C to quit)
```

Check it is up:

```bash
curl http://127.0.0.1:8200/health
# {"status":"ok","pending_actions":0}
```

Open `http://127.0.0.1:8200/docs` to try the endpoints in the browser.

**Place, modify and cancel an order** (in a second terminal):

```bash
curl -s -X POST localhost:8200/orders -H "Content-Type: application/json" \
     -d '{"instrument":"NIFTY","side":"BUY","quantity":75,"price":26000.5}'
# {"action_id":"…","order_id":"<ORDER_ID>","status":"QUEUED"}

curl -s -X PATCH localhost:8200/orders/<ORDER_ID> -H "Content-Type: application/json" -d '{"price":26010}'
curl -s -X DELETE localhost:8200/orders/<ORDER_ID>
curl -s localhost:8200/orders/<ORDER_ID>
# {"id":"<ORDER_ID>",…,"price":26010.0,"status":"CANCELLED",…}
```

**Burst many concurrent producers** at the running service:

```bash
uv run python scripts/load_test.py                         # 10 producers × 2 orders × 3 actions = 60
uv run python scripts/load_test.py --producers 20 --orders 5   # 300 actions
```

```
60 actions accepted from 10 producers in 0.70s
all actions dispatched after 5.61s
dispatches recorded: 60
max dispatches in any rolling 1s window: 10
```

Every dispatched action is recorded in `data/exchange_dispatches.csv`.

## 5. Test

```bash
uv run python tests/run_all_tests.py
```

The tests use temporary files and start their own dispatchers, so the service doesn't need
to be running. The full suite takes about 12 seconds, because the rate-limit tests wait for
real one-second windows.

## 6. Stop and restart

Press `Ctrl+C`. Workers finish the action they are on and exit. Actions still queued stay
in `data/executor.db` and are dispatched in order the next time the service starts. This
also happens after a hard crash (see "Crash recovery" in the README).

To start from a clean state, stop the service and delete the `data/` folder.

## Troubleshooting

| Symptom | Cause and fix |
|---|---|
| `FileNotFoundError: config.yaml` | Started from the wrong folder. `cd "Trade Order Executor"` first. |
| Port 8200 already in use | Another instance is running, or something else uses the port. Stop it or change `server.port`. |
| `ModuleNotFoundError: trade_order_executor` | Not using this folder's environment. Use `uv run …` from the `Trade Order Executor` folder. |
| `pending_actions` stays high | This is expected during a burst: actions clear at 10 per second. Poll `/actions/{id}` for a specific one. |
| Action status `FAILED`, error `order is already cancelled` | A modify or cancel was queued behind a cancel for the same order. Nothing was sent to the exchange. |
