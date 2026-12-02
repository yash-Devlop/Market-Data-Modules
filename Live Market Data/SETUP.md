# Setup and running

This repository has two services. **Start the dummy data provider first**,
then the live market data service.

| Order | Module | Port | Role |
|---|---|---|---|
| 1 | `dummy_data_provider` | `8000` | Fake exchange feed. It streams ticks for NIFTY, SENSEX, BANKEX, BANKNIFTY and their options at `ws://127.0.0.1:8000/ws`. |
| 2 | `live_market_data` | `8100` | Main service. It subscribes to the feed, validates ticks, writes 1-minute candles to CSV and streams ticks to clients at `ws://127.0.0.1:8100/ws`. |

`live_market_data` needs a running upstream feed to receive market data. If it
can't connect to the feed at startup, it retries `max_retries` times and then
exits. In development, the dummy data provider is that feed, so it must already
be running.

For how the services work and why they are built this way, see
[README.md](README.md).

---

## 1. Requirements

- **Python >= 3.12**, declared in `pyproject.toml` and `.python-version`.
- [`uv`](https://docs.astral.sh/uv/) (recommended). It installs the right
  Python version and creates the virtual environment for you.

## 2. Install

From the project root:

```bash
uv sync            # creates .venv and installs runtime + dev dependencies
```

Runtime dependencies: `fastapi`, `uvicorn[standard]`, `websockets`, `pyyaml`.
Dev dependency: `pytest`.

If you don't use `uv`, plain `pip` also works:

```bash
python -m venv .venv
.venv\Scripts\activate        # Windows
# source .venv/bin/activate   # macOS / Linux
pip install -e .
```

## 3. Configure

No `.env` file, secrets or environment variables are needed. All settings for
`live_market_data` are in **`config.yaml`** at the project root:

| Section | Keys |
|---|---|
| `upstream` | `url` (the feed, `ws://127.0.0.1:8000/ws` by default), `instruments` (always subscribed), `reconnect_seconds`, `max_retries` |
| `server` | `host` and `port` for this service |
| `logging` | log `file` and `level` |
| `storage` | the cache `root` folder, and `history`, the number of earlier ticks kept per instrument |

`upstream.url` must point at the port the dummy data provider listens on. The
service reads `config.yaml` from the **current working directory**, so run it
from the project root. The `logs/` and `cache/` folders are created at runtime
and are git-ignored.

## 4. Run

Use two terminals, both opened in the project root.

**Terminal 1: start the dummy data provider first**

```bash
uv run dummy-data-provider
# or: uv run python -m dummy_data_provider
```

It listens on `127.0.0.1:8000`. To check it: `curl http://127.0.0.1:8000/`.

**Terminal 2: start the live market data service**

```bash
uv run live-market-data
# or: uv run python -m live_market_data
```

It connects to the provider, subscribes to the instruments in `config.yaml`,
and listens on `127.0.0.1:8100`. To check it:

```bash
curl http://127.0.0.1:8100/health
```

`"connected": true` in the response means the upstream connection is up.

To see which clients are connected and what each is subscribed to:

```bash
curl http://127.0.0.1:8100/subscribers
```

**Terminal 3 (optional): connect a client**

```python
import asyncio, json, websockets

async def main():
    async with websockets.connect("ws://127.0.0.1:8100/ws") as ws:
        await ws.send(json.dumps({"action": "subscribe", "symbols": ["NIFTY", "NIFTY01DEC2626500PE"]}))
        while True:
            print(await ws.recv())

asyncio.run(main())
```

Within a minute or two, candle files appear under
`cache/<YYYY>/<MM>/<DD-MM-YYYY>/indexes/`, and lifecycle events appear in
`logs/upstream.log`.

## 5. Stop

Press `Ctrl+C` in each terminal. Stop `live_market_data` first, so it
processes every tick it has received before exiting. If you stop the provider
first, the service tries to reconnect, gives up after `max_retries`, and then
exits.

Only complete minutes (ticks from `:00` to `:59`) are written to the cache. The
first minute (when the service started partway through it) and the last minute
(when it stopped partway through) are logged as partial and not stored. The
first row appears in the CSV after about two minutes.

## Troubleshooting

If you start `live_market_data` before the provider, or `upstream.url` points
at the wrong port, the log shows this and the service exits with a non-zero
code:

```
[WARNING] upstream: connect attempt 1/3 failed: ... connection refused
[WARNING] upstream: connect attempt 2/3 failed: ... connection refused
[WARNING] upstream: connect attempt 3/3 failed: ... connection refused
[ERROR] upstream: could not connect to upstream after 3 attempts
```

Start the dummy data provider, check that `upstream.url` in `config.yaml`
matches its port, then start `live_market_data` again.
