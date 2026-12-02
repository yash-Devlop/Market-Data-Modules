# Live Market Data

## Contents

1. [Project overview](#project-overview)
2. [Architecture design](#architecture-design)
3. [How each module works](#how-each-module-works)
4. [Quick start: Python version, install, environment, run](#quick-start)
5. [How to execute tests](#how-to-execute-tests)
6. [Example output](#example-output)
7. [Component responsibilities](#component-responsibilities)
8. [Important design decisions](#important-design-decisions)
9. [Trade-offs](#trade-offs)
10. [Performance considerations](#performance-considerations)
11. [Project layout](#project-layout)

---

## Project overview

This folder contains two services:

| Module | Port | What it does |
|---|---|---|
| `dummy_data_provider` | `8000` | A fake exchange feed. It streams ticks for NIFTY, SENSEX, BANKEX, BANKNIFTY and their options over WebSocket at `ws://127.0.0.1:8000/ws`. |
| `live_market_data` | `8100` | The main service. It subscribes to an upstream feed, validates every tick, keeps recent ticks in memory, writes 1-minute OHLC candles to CSV and streams ticks to any number of clients at `ws://127.0.0.1:8100/ws`. |

What `live_market_data` guarantees:

- **Clean data:** every tick is validated, and duplicates, out-of-order ticks and
  defective timestamps or fields are rejected before anything stores them.
- **A slow part never delays the feed:** file writes run on writer threads, and each client
  has its own bounded queue, so neither a slow disk nor a slow client can stall the
  upstream reader.
- **Demand-driven options:** an option is subscribed upstream only while at least one
  client is watching it.
- **One row per minute:** only complete 1-minute candles are written, so a restart can't
  create duplicate rows.
- **Fail fast, then self-heal:** the service exits if the feed is unreachable at startup,
  and reconnects if the feed drops later.

> **Start the dummy data provider first.** `live_market_data` needs a running upstream feed
> to receive market data, and exits if it can't connect at startup. In development, the
> dummy data provider is that feed.

The folder has its own `pyproject.toml`, `.python-version`, `.venv` and `config.yaml`. It
doesn't depend on the Trade Order Executor module. Full setup steps are in
**[SETUP.md](SETUP.md)**.

---

## Architecture design

### System context

```
  ┌──────────────────┐    subscribe (WS)   ┌──────────────────────┐  ws /ws   ┌──────────┐
  │  upstream feed   │ ◀────────────────── │   live_market_data   │ ◀───────▶ │ clients  │
  │ dummy provider   │ ──────────────────▶ │  (FastAPI + upstream │  (many)   │  1..N    │
  │ or real gateway  │     tick stream     │   consumer + fan-out)│           └──────────┘
  └──────────────────┘                     └──────────┬───────────┘
                                                      │
                                   cache/ (1-min CSV candles) · logs/upstream.log
                                   config.yaml (upstream URL, instruments, retries,
                                   logging, storage, server host/port)
```

### Layers

```
┌──────────────────────────────────────────────────────────────────────────────┐
│ api/          FastAPI app + lifespan · WS /ws (ClientConnection) · /health   │
│               · /subscribers                                                 │
└───────┬─────────────────────────────┬────────────────────────────────┬───────┘
        ▼                             ▼                                ▼
┌──────────────────────┐  ┌───────────────────────────┐  ┌──────────────────────┐
│ services/            │  │ services/                 │  │ persistence/         │
│ UpstreamConsumer     │  │ SubscriptionHub           │  │ TickPersistence      │
│ (connect, retry,     │  │ SubscriberStore (fan-out) │  │ IndexWriter × 4      │
│  reconnect, on_tick) │  │ TickStore (recent ticks)  │  │ CsvCandleWriter      │
└──────────┬───────────┘  └─────────────┬─────────────┘  └──────────┬───────────┘
           └────────────────────────────┼───────────────────────────┘
                                        ▼
               domain/   Tick + TickGuard · Candle + CandleAggregator ·
                         resolve_index        (pure rules, no I/O)
                                        ▼
               core/     config loader · custom Logger
```

Dependencies point inwards. `domain/` depends only on `core/` (for logging), never on
`api/`, `services/` or `persistence/`, so its rules can be tested and reused on their own.
`api/app.py` is the single place where the parts are wired together.

### Concurrency model

| Thread / task | Count | Does | Shared state |
|---|---|---|---|
| Event loop | 1 | Reads the upstream WebSocket. Runs `TickGuard`, `TickStore.add`, publishing to clients, and every client's receive and send loops | Guard state and subscriber maps are touched **only here**, so they need no lock |
| FastAPI threadpool | Starlette default | Runs the sync endpoints (`/health`, `/subscribers`) | `TickStore` has a short lock for these reads |
| `IndexWriter` threads | 4: NIFTY, SENSEX, BANKEX, BANKNIFTY | Each one takes ticks from its queue, aggregates candles and appends to CSV | Each CSV file has exactly one writer, so no file locks are needed |
| `dummy_data_provider` | Separate process | One emit loop per connection, sending 1 tick per second per subscribed symbol | None |

### Tick data flow

```
upstream WS ──► UpstreamConsumer.run() ──► on_tick(raw)           (event loop: O(1), never blocks)
                                             └─► TickGuard.check(raw)  ── rejected ─► counted + logged
                                                   │ clean, typed Tick
                                                   ├─► TickStore.add(tick)           deque per instrument
                                                   ├─► SubscriberStore.publish(tick) per-client queue.offer ─► client /ws send loop
                                                   └─► TickPersistence.submit(tick)  queue.put_nowait
                                                          └─► IndexWriter thread  [NIFTY | SENSEX | BANKEX | BANKNIFTY]
                                                                CandleAggregator per instrument ─► CsvCandleWriter.append
```

Each option is routed to the thread of its underlying index. For example,
`NIFTY01DEC2626000CE` goes to the NIFTY thread.

### SOLID in practice

| Principle | Where |
|---|---|
| Single responsibility | `TickGuard` only validates, `TickStore` only buffers, `SubscriberStore` only fans out, `IndexWriter` only aggregates and writes, `UpstreamConsumer` only manages the connection. |
| Open/closed | A new feed is a config change (the URL). A new storage format is a new writer class, with no change to the guard or the consumer. |
| Liskov substitution | Tests replace the upstream with a fake `SymbolFeed`, and the hub behaves the same. |
| Interface segregation | The hub sees the upstream only through `SymbolFeed` (`add_symbols` / `remove_symbols`). The consumer sees the rest of the system only as an `on_tick` callback. |
| Dependency inversion | `SubscriptionHub` depends on the `SymbolFeed` protocol, not on `UpstreamConsumer`. Everything is constructed in `api/app.py`. |

---

## How each module works

### `dummy_data_provider`

A FastAPI app that stands in for an exchange feed.

- `GET /` lists the supported indices and an example option ticker.
- `WS /ws` accepts `{"action": "subscribe" | "unsubscribe", "symbols": [...]}` and replies
  with an ack listing `subscribed` and `rejected` symbols. Unknown actions get an error message.
- Each connection has its own session. Every second, it sends one tick per subscribed
  symbol: `{instrument, timestamp, ltp, ltq}`.
- Prices follow a random walk with mean reversion, rounded to the tick size. Indices start
  from realistic base prices. Each option starts at its intrinsic value (from the strike
  and whether it is a call or a put) plus a time value, and never falls below 0.05.

### `live_market_data`

A FastAPI service that consumes a live Indian market-data feed for NIFTY, SENSEX, BANKEX,
BANKNIFTY and their options.

On startup it opens a **persistent WebSocket connection** to the upstream feed named in
`config.yaml` and subscribes to the configured instruments. Every received tick is
**validated** and then put into an **in-memory store**, which holds the current tick and the
10 previous ones per instrument. The tick is also aggregated into **1-minute OHLC
candles**, which are appended to CSV files under `cache/` by **one writer thread per
index**.

Any number of clients can connect to **`ws://…:8100/ws`** and subscribe to indices or
options. Each client receives ticks for exactly the instruments it asked for. WebSocket is
the only way to get tick data. The service also exposes `GET /health` and
`GET /subscribers`, and logs lifecycle events to `logs/upstream.log`.

#### Upstream contract

The service works with any WebSocket feed that follows this contract.

The service sends this message to subscribe:

```json
{ "action": "subscribe", "symbols": ["NIFTY", "NIFTY01DEC2626000CE"] }
```

The feed then streams one tick per message:

```json
{ "instrument": "NIFTY", "timestamp": "2026-12-01T15:18:11.247Z", "ltp": 26048.55, "ltq": 189 }
```

Option tickers follow the format `UNDERLYING + DDMMMYY + STRIKE + CE|PE`. For example,
`NIFTY01DEC2626000CE` is NIFTY, 01 Dec 2026 expiry, 26000 strike, Call. Frames that are not
ticks, such as subscribe acknowledgements, are ignored. The upstream URL is configuration,
not code: to use a real exchange gateway, change the URL in `config.yaml`.

#### Cache layout (dates in UTC, as received)

```
cache/2026/12/01-12-2026/indexes/
  NIFTY/
    indice.csv                         # NIFTY 1-min candles
    option/NIFTY01DEC2626000CE.csv     # one file per subscribed option
  SENSEX/indice.csv
  BANKEX/indice.csv
  BANKNIFTY/indice.csv
```

Every CSV has the columns `Timestamp,Open,High,Low,Close,Volume`:

| Column | Meaning |
|---|---|
| Timestamp | Minute start, UTC (`2026-12-01T16:56:00Z`) |
| Open | First trade price in the interval |
| High | Highest trade price |
| Low | Lowest trade price |
| Close | Last trade price |
| Volume | Sum of trade quantities (`ltq`) |

Files are created only for instruments the service is subscribed to upstream: the
`instruments` in `config.yaml`, plus any option a client is currently subscribed to.

#### Client WebSocket (`/ws`): subscribing to ticks

Clients connect to `ws://127.0.0.1:8100/ws` and send control messages:

```json
{ "action": "subscribe",   "symbols": ["NIFTY", "NIFTY01DEC2626500PE"] }
{ "action": "unsubscribe", "symbols": ["NIFTY01DEC2626500PE"] }
```

The server sends these messages:

| Message | When |
|---|---|
| `{"type":"ack","action":"subscribe","subscribed":[...],"rejected":[...]}` | After every subscribe |
| `{"type":"ack","action":"unsubscribe","unsubscribed":[...]}` | After every unsubscribe |
| `{"instrument":"NIFTY","timestamp":"2026-12-01T09:15:00.125Z","ltp":25999.5,"ltq":25}` | One message per tick, for each subscribed instrument |
| `{"type":"error","message":"..."}` | The message was not valid JSON, `symbols` was not a list, or the action was unknown |

Subscription rules:

- **Accepted symbols.** A symbol is accepted if it is one of the four indices, or a
  well-formed option on one of them with a real expiry date. `NIFTY31FEB2626000CE` and
  `INFY` are rejected in the ack. Symbols are trimmed, upper-cased and de-duplicated.
- **Snapshot on subscribe.** Right after the ack, the client receives the latest tick from
  the in-memory store for each accepted instrument, if there is one. Live ticks follow. The
  ack, the snapshot and the subscription happen together on the event loop, so a live tick
  can never arrive before the snapshot.
- **Options are subscribed upstream on demand.** The first client to ask for an option makes
  the service subscribe to it upstream. When the last client holding it unsubscribes or
  disconnects, it is unsubscribed upstream. Instruments in `config.yaml` are never
  unsubscribed. While the option is subscribed, its candles are written to its own CSV file.
- **Reconnects keep demand.** After an upstream reconnect, the service subscribes again to
  everything clients currently hold, including changes made while the upstream was
  disconnected.
- **Cleanup on disconnect.** When a client disconnects, all of its subscriptions are
  released automatically.
- **Slow clients drop their oldest messages.** Each client has a bounded queue of 1000
  messages. If a client can't keep up, its oldest messages are dropped, and the number
  dropped is logged when it disconnects.
- **Upstream rejections are logged only.** If the upstream rejects a symbol, a warning is
  logged. The client has already been acked, and it simply receives no ticks for that symbol.

#### Tick validation (duplicates and defective timestamps)

Every raw tick passes through `TickGuard` before it reaches the store or the writers. When
a tick is rejected, the service logs a warning with the reason and counts the rejection.
The tick is never stored or written. The counts are reported under `rejected_ticks` in
`GET /health`.

| Reason | Rejected when |
|---|---|
| `bad_instrument` | `instrument` is missing, empty, or not a string |
| `bad_timestamp` | timestamp is missing, not a string, unparseable (e.g. month 13), or has no timezone |
| `future_timestamp` | timestamp is more than 5 s ahead of the server clock |
| `bad_price` | `ltp` is not a number, is a bool, is NaN/inf, or is ≤ 0 |
| `bad_quantity` | `ltq` is not a whole number ≥ 0, or is a bool |
| `duplicate` | it has the same instrument, timestamp, `ltp` and `ltq` as a tick already accepted |
| `out_of_order` | timestamp is older than the newest accepted tick for that instrument |

Other validation rules:

- **Other UTC offsets** (for example `+05:30`) are accepted and converted to UTC.
- **Same timestamp, different trade.** If two ticks share a timestamp but have a different
  price or quantity, both are kept as separate trades.
- **Constant memory.** For each instrument, only the newest timestamp and the trades seen at
  it are remembered.
- **Rejected ticks change nothing.** A rejected tick doesn't update this state, so a bogus
  `2099-…` tick can't block the valid ticks that follow it.
- **Late ticks after a candle is written.** As a second safety net, a writer thread drops
  and logs any tick for a minute whose candle is already written. This can happen when the
  stale-candle timer has closed a quiet instrument's minute.
- **Malformed frames** (non-JSON, or JSON that is not an object) are ignored and logged.
- **Handler errors don't drop the connection.** If the tick handler raises an error, the
  error is logged and the connection stays open.

#### Connection resilience

The consumer makes up to `max_retries` connection attempts, waiting `reconnect_seconds`
between them.

- **At startup:** if the connection can't be established, the service raises an error and
  exits with a non-zero code.
- **At runtime:** if an established connection drops, the consumer reconnects with the same
  retry policy. If those attempts are exhausted, it logs a fatal error and shuts the service
  down. Before exiting, it writes every complete open candle and drops the partial ones.

#### Graceful shutdown

On shutdown, every complete minute the service has accepted is written to disk. The minute
still in progress is partial, so it is logged and dropped. The same steps run in all three
cases where the service stops:

| Trigger | What starts the shutdown |
|---|---|
| `Ctrl+C` / `SIGTERM` | uvicorn stops accepting connections and runs the FastAPI lifespan shutdown ([api/app.py](src/live_market_data/api/app.py)). |
| Upstream retries exhausted at runtime | The consumer task fails. A done-callback logs a fatal error and sets `uvicorn.Server.should_exit`, so the server goes through its normal shutdown instead of being killed. |
| Upstream unreachable at startup | `connect()` raises. The writer threads that were already started are stopped first, then the error is re-raised and the process exits with a non-zero code. |

The shutdown runs in this order:

1. **Disconnect clients.** uvicorn closes the open `/ws` connections. For each client,
   `ClientConnection` cancels its receive and send loops and releases its subscriptions
   through the hub.
2. **Stop the upstream.** `consumer.close()` sets a stop flag, so the consumer doesn't try
   to reconnect, and closes the upstream WebSocket. The consumer task is then cancelled and
   awaited. No new ticks come in after this.
3. **Drain and flush the writers.** `persistence.stop()` puts a stop marker on each index
   thread's queue. The queues are FIFO, so every tick queued before the marker is
   aggregated first. The thread then closes every open candle, writes the complete ones,
   logs and drops the partial current minute, and exits. The main thread `join`s all four
   writer threads, inside `asyncio.to_thread` so it doesn't block the event loop.
4. **Exit.** The log shows `tick persistence stopped` as the last step.

Two other details make the shutdown safe:

- **CSV rows are written all at once.** Each append opens the file, writes one full row
  and closes it. If the process is killed hard (`kill -9`, power loss), only the candles
  still in memory are lost; the rows already on disk are complete.
- **Writer errors don't block shutdown.** A writer thread logs any error while handling a
  tick and keeps running, so it always reaches the stop marker.

#### API

| Endpoint | Returns |
|---|---|
| `WS /ws` | Tick stream for subscribed indices and options. This is the only way to get tick data |
| `GET /health` | `{status, upstream, connected, upstream_symbols, clients, rejected_ticks}`: upstream URL and connection state, the symbols subscribed upstream, the number of connected clients, and rejected-tick counts by reason |
| `GET /subscribers` | The clients connected to `/ws` right now: each client's `id`, `connected_at` (UTC), the `instruments` it is subscribed to and its `dropped_messages`, plus an `instruments` map from each instrument to the ids of its subscribers |

`GET /subscribers` reads the subscriber maps on the event loop, the same place they are
changed, so it needs no lock and always returns a consistent snapshot. Its `instruments`
lists only what clients are subscribed to. The full upstream subscription, including the
instruments in `config.yaml`, is in `upstream_symbols` in `GET /health`.

---

## Quick start

Full details, configuration keys and troubleshooting are in [SETUP.md](SETUP.md).

| Topic | Details |
|---|---|
| **Python version** | **>= 3.12**, declared in `pyproject.toml` and `.python-version` in this folder |
| **Dependency installation** | `uv sync` from this folder (or `pip install -e . pytest`). Runtime: `fastapi`, `uvicorn[standard]`, `websockets`, `pyyaml`. Dev: `pytest`. |
| **Environment setup** | No `.env` or secrets. All settings are in `config.yaml`: `upstream` (url, instruments, reconnect_seconds, max_retries), `server` (host, port), `logging` (file, level), `storage` (root, history). It is read from the current folder. `logs/` and `cache/` are created at runtime. |
| **Run each module independently** | `uv run dummy-data-provider` (port 8000) runs on its own. `uv run live-market-data` (port 8100) runs against any feed that follows the [upstream contract](#upstream-contract): point `upstream.url` at it. In development, start the dummy provider first. |

```bash
cd "Live Market Data"
uv sync
uv run dummy-data-provider          # terminal 1: the feed, :8000
uv run live-market-data             # terminal 2: the service, :8100
curl http://127.0.0.1:8100/health   # terminal 3: "connected": true
```

---

## How to execute tests

From the `Live Market Data` folder, run the whole suite with either command:

```bash
uv run pytest
uv run python tests/run_all_tests.py
```

`tests/run_all_tests.py` runs every test file in `tests/` in verbose mode and exits with
pytest's exit code, so it works from any folder. Every test file also has a `main()`, so a
single file can be run directly:

```bash
uv run python tests/test_ticks.py
uv run python tests/test_persistence.py
```

The suite has 56 tests, takes under a second, and doesn't need either service to be running.

| Area | What is covered |
|---|---|
| Configuration | Config loading and its defaults |
| Logging | The custom logger writes its file |
| Upstream consumer | Retry-and-raise behaviour. Bad frames and handler errors never break the connection |
| Tick validation | UTC normalisation. Duplicates versus distinct trades at the same timestamp. Out-of-order ticks. Every defective timestamp and field case. A rejected tick doesn't change the validation state |
| Candles and persistence | Index resolution. OHLCV aggregation and minute rollover. Dropping late ticks and the stale-candle flush. Cache paths and writing the CSV header once. An end-to-end multi-thread write |
| In-memory store | The rolling buffer |
| Subscribers | A tick reaches every subscriber of its instrument, and only them. First and last subscriber events. A slow client's queue drops its oldest messages. The hub sends the ack, then the snapshot, and normalises and rejects symbols. An option is released upstream only when its last client leaves. On-demand upstream subscribe that never removes configured instruments and remembers demand while disconnected. Invalid option contracts are rejected |
| Dummy provider | Option ticker parsing and rejection of malformed tickers. The generator factory builds index and option generators and rejects unknown symbols |

---

## Example output

A client subscribes to `["NIFTY", "NIFTY01DEC2626500PE", "FOO"]` on `/ws` and receives:

```json
{"type": "ack", "action": "subscribe", "subscribed": ["NIFTY", "NIFTY01DEC2626500PE"], "rejected": ["FOO"]}
{"instrument": "NIFTY", "timestamp": "2026-12-01T17:12:46.896Z", "ltp": 25994.1, "ltq": 169}
{"instrument": "NIFTY", "timestamp": "2026-12-01T17:12:47.913Z", "ltp": 25990.35, "ltq": 112}
{"instrument": "NIFTY01DEC2626500PE", "timestamp": "2026-12-01T17:12:47.913Z", "ltp": 622.7, "ltq": 280}
```

The second line is the snapshot (the latest stored tick), and live ticks follow.

`logs/upstream.log` while that client subscribes to the option on demand and then
disconnects:

```
2026-12-01 22:42:47,617 [INFO] upstream: client 1 connected
2026-12-01 22:42:47,619 [INFO] upstream: upstream subscribe ['NIFTY01DEC2626500PE']
2026-12-01 22:42:50,888 [INFO] upstream: client 1 disconnected (0 messages dropped)
2026-12-01 22:42:50,888 [INFO] upstream: upstream unsubscribe ['NIFTY01DEC2626500PE']
```

`GET /health`:

```json
{
  "status": "ok",
  "upstream": "ws://127.0.0.1:8000/ws",
  "connected": true,
  "upstream_symbols": ["NIFTY", "SENSEX", "BANKEX", "BANKNIFTY", "NIFTY01DEC2626000CE"],
  "clients": 0,
  "rejected_ticks": {
    "bad_instrument": 0, "bad_timestamp": 0, "future_timestamp": 0,
    "bad_price": 0, "bad_quantity": 0, "duplicate": 0, "out_of_order": 0
  }
}
```

`GET /subscribers` with two clients connected:

```json
{
  "count": 2,
  "subscribers": [
    {"id": 1, "connected_at": "2026-12-02T10:48:26Z", "instruments": ["NIFTY", "NIFTY01DEC2626500PE"], "dropped_messages": 0},
    {"id": 2, "connected_at": "2026-12-02T10:48:26Z", "instruments": ["BANKEX", "NIFTY"], "dropped_messages": 0}
  ],
  "instruments": {"BANKEX": [2], "NIFTY": [1, 2], "NIFTY01DEC2626500PE": [1]}
}
```

`logs/upstream.log` on a healthy start (the same lines also go to the console):

```
2026-12-01 22:10:24,822 [INFO] upstream: subscribed to ['NIFTY', 'SENSEX', 'BANKEX', 'BANKNIFTY', 'NIFTY01DEC2626000CE']
2026-12-01 22:10:24,822 [INFO] upstream: connected to upstream ws://127.0.0.1:8000/ws (attempt 1)
```

A rejected tick and a partial candle:

```
2026-12-01 22:40:12,301 [WARNING] upstream: tick rejected (duplicate) for NIFTY: repeat of 2026-12-01T16:58:03.112000+00:00
[INFO] upstream: partial candle for NIFTY at 09:06 not written (ticks 09:06:42..09:06:59)
```

`cache/2026/12/01-12-2026/indexes/NIFTY/indice.csv` after a run from about 16:54:30 to
16:57:20. Only the full minutes are stored. 16:54 (started partway through) and 16:57
(stopped partway through) are logged as partial and dropped:

```
Timestamp,Open,High,Low,Close,Volume
2026-12-01T16:55:00Z,26018.6,26037.95,26004.95,26020.65,1897
2026-12-01T16:56:00Z,26015.3,26063.25,25886.65,25976.1,9069
```

`.../NIFTY/option/NIFTY01DEC2626000CE.csv`:

```
Timestamp,Open,High,Low,Close,Volume
2026-12-01T16:55:00Z,135.85,137.45,129.1,131.3,1677
2026-12-01T16:56:00Z,132.1,140.9,124.4,124.45,12179
```

Upstream unreachable at startup, which is what you see if `live_market_data` starts before
the dummy data provider. The service then exits with a non-zero code:

```
2026-12-01 22:11:13,191 [WARNING] upstream: connect attempt 1/3 failed: ... connection refused
2026-12-01 22:11:18,253 [WARNING] upstream: connect attempt 2/3 failed: ... connection refused
2026-12-01 22:11:23,318 [WARNING] upstream: connect attempt 3/3 failed: ... connection refused
2026-12-01 22:11:23,318 [ERROR] upstream: could not connect to upstream after 3 attempts
```

---

## Component responsibilities

| Module (under `src/`) | Responsibility |
|---|---|
| `live_market_data/core/config.py` | Loads `config.yaml` into typed dataclasses (upstream, server, logging, storage) |
| `live_market_data/core/logger.py` | Custom `Logger` class with file and console handlers and a shared format |
| `live_market_data/services/upstream.py` | `UpstreamConsumer`: connects and subscribes over a persistent connection, applies the retry policy and reconnects. Adds and removes symbols on demand (configured instruments are never removed), logs upstream rejections, and passes each tick to an `on_tick` callback. Also defines `UpstreamConnectionError` |
| `live_market_data/services/subscribers.py` | `Subscriber` (a bounded queue that drops its oldest messages) and `SubscriberStore` (maps instruments to subscribers, publishes ticks, reports first and last subscribers) |
| `live_market_data/services/hub.py` | `SubscriptionHub`: validates symbols, subscribes and unsubscribes clients, sends acks and snapshots, and turns client demand into upstream add/remove calls through the `SymbolFeed` protocol |
| `live_market_data/services/store.py` | `TickStore`: a thread-safe rolling buffer of recent ticks per instrument |
| `live_market_data/api/client_ws.py` | `ClientConnection`: one per `/ws` client. Runs the receive loop (commands) and the send loop (drains the queue), and cleans up on disconnect |
| `live_market_data/api/app.py` | FastAPI app and lifespan (start persistence, connect, supervise the consumer, flush on shutdown), plus `WS /ws`, `GET /health` and `GET /subscribers` |
| `live_market_data/domain/ticks.py` | `Tick` (typed, UTC) and `TickGuard`, which validates fields and timestamps, rejects duplicates and out-of-order ticks, and counts rejections |
| `live_market_data/domain/instruments.py` | `resolve_index`: maps an index or option ticker to its underlying index |
| `live_market_data/domain/candles.py` | `Candle` and `CandleAggregator`: 1-minute OHLCV, minute rollover, dropping late ticks, stale-candle flush, complete-minute check |
| `live_market_data/persistence/storage.py` | `CandlePathResolver` (dated cache paths) and `CsvCandleWriter` (writes the header once, then appends) |
| `live_market_data/persistence/writer.py` | `IndexWriter`, one thread per index (queue → aggregate → write), and `TickPersistence`, which routes ticks and starts and stops the threads |
| `dummy_data_provider/api/app.py` | `GET /` and `WS /ws`: the subscribe/unsubscribe protocol and the 1-second emit loop |
| `dummy_data_provider/services/` | `ConnectionSession` (per-connection subscriptions) and `GeneratorFactory` (symbol → generator) |
| `dummy_data_provider/domain/` | Tick model, index specs, option ticker parsing, random-walk price generators |

---

## Important design decisions

### One writer thread per index
Each index (NIFTY, SENSEX, BANKEX, BANKNIFTY) has its own writer thread, and an index's
options use the same thread. A slow write for one index never delays another index, and
never delays the WebSocket feed. Because each CSV file has exactly one writer, no file locks
are needed, while the four indices write in parallel.

### Validate once, at the edge
`TickGuard` sits in front of both the store and the writers, so neither ever sees a bad
tick. It hands them a typed `Tick` with a UTC `datetime`, so nothing downstream parses
strings. It runs on the event loop and its state is only touched there, so it needs no lock.

- **Strict ordering per instrument.** A live feed delivers each instrument's ticks in
  order, so an older timestamp means a delayed or replayed message. Rejecting it keeps each
  candle's Open and Close, and the store's `latest()`, correct by time rather than by
  arrival order.
- **A duplicate is an identical trade, not just an identical timestamp.** The feed has no
  trade IDs, and several trades can happen in the same millisecond. Only an exact repeat of
  `(timestamp, ltp, ltq)` is dropped.
- **The future bound uses the server clock.** A tick can't legitimately come from the
  future. The +5 s limit stops one bad timestamp from pushing the feed clock forward and
  closing candles early.

### Non-blocking hot path
The upstream reader only appends to a deque and calls `queue.put_nowait`. Candle
aggregation and all file I/O run on writer threads, so a slow disk never stalls the feed or
the clients.

### One queue per client
Publishing to a client is a single `put_nowait` into its own bounded queue, and a separate
send loop for each client drains it to the socket. A slow or stalled client only affects
itself: it loses its oldest messages and never holds up the upstream reader or other clients.

### Options are subscribed upstream on demand
Only the instruments in `config.yaml` are always subscribed. `SubscriberStore` reports when
an instrument gets its first subscriber and when it loses its last one, and
`SubscriptionHub` turns those events into upstream subscribe and unsubscribe calls. Each
index has a large number of strikes and expiries, and subscribing to all of them would load
the upstream connection, the validator, memory and disk with data nobody may be watching.

### No gap or reversal on subscribe
Registering the client, sending the ack and sending the snapshot happen in one synchronous
step on the event loop. The upstream call is awaited only afterwards, so no live tick can
arrive before the snapshot.

### Candles close on the feed's clock, not the server's
A minute closes when the next minute's tick arrives, or when the feed clock passes the end
of the minute plus a 2 s grace period. The feed clock is the last tick's timestamp, moved
forward by the time since that tick arrived, so clock skew or replayed data can't close a
candle early.

### Only complete minutes are written
A candle row is written only if its first tick is in second `:00` and its last tick is in
second `:59`. Otherwise the candle is partial, and it is logged and dropped. This prevents
**duplicate rows**: without it, a restart partway through a minute left two rows for that
minute, one from the old process on shutdown and one from the new process. Two runs can't
both see `:00` and `:59` of the same minute. It also keeps every row a true 1-minute OHLCV
bar.

### CSV for storage
CSV has lower write throughput than a binary format or a database. That doesn't matter
here: writing happens on the writer threads, never on the event loop; only one row per
instrument per minute is written; and a CSV opens in Excel, Google Sheets, pandas or any
other tool with no database or special library.

### Timestamps follow the assessment sheet format
Ticks are ISO 8601 in UTC with milliseconds (`2026-12-01T15:18:11.247Z`), and candles use
the minute start in UTC (`2026-12-01T16:56:00Z`). Ticks with another UTC offset (such as
`+05:30`) are accepted and converted to UTC, so all output uses one format.

### Fail fast, then self-heal
Without the feed the service has no data to serve, so if it can't connect at startup it
retries `max_retries` times and exits with a non-zero code, which makes the problem visible
at once. A drop *after* startup is recoverable: the consumer reconnects with the same
policy, and only running out of retries is fatal.

### `config.yaml` instead of `.env`
The service is meant to run in-house, where people who aren't developers may need to change
the feed URL, the instrument list or the retry count. A commented, nested YAML file is
easier to edit than a flat list of environment variables, and the service has no secrets.

### Logging
Every important event goes to both the console and `logs/upstream.log` through one custom
`Logger`: connects and retries, upstream subscribes and unsubscribes, client connects and
disconnects, rejected ticks with the reason, late ticks, partial candles and write errors.

### Decoupled components
`UpstreamConsumer` only knows an `on_tick` callback, and `SubscriptionHub` only knows the
`SymbolFeed` protocol. The guard, store, hub and persistence are wired together in
`api/app.py`, so each part can be tested with fakes and replaced on its own.

---

## Trade-offs

### Alternatives considered

| Decision | Chosen | Alternative | Why the choice |
|---|---|---|---|
| File writing | One writer thread per index | Async file writes (`aiofiles`, `asyncio.to_thread`) | Async writes still use pool threads, and make per-file write order and the one-writer-per-file guarantee harder to keep. |
| Parallelism | Threads | One process per index (`multiprocessing`) | Processes avoid the GIL, but ticks would have to be serialized between them. The work is mostly disk I/O, which already releases the GIL. |
| Storage | CSV | Parquet, SQLite, or a time-series database (QuestDB, TimescaleDB, ClickHouse) | Those give faster queries, compression and typed columns, but are harder for non-developers to open, and a database is another service to run and back up. |
| Option subscription | On demand | Subscribe to every option eagerly | Eager subscription gives full history from market open, but much more upstream traffic, validation work, memory and disk, mostly for strikes nobody watches. |
| Option subscription | On demand | Hybrid: near-the-money strikes for the nearest expiry eagerly, the rest on demand | Keeps history for the most traded contracts with bounded load, but needs logic to choose and roll strikes as the index moves. |
| Pipeline | Single process | Message broker (Redis Streams, Kafka, NATS) between ingestion, storage and the client gateway | A broker allows independent scaling, several consumers and replay after a crash, but is another system to run and adds latency. More than needed for one host. |
| Deployment | One service | Separate ingestion and client-gateway services | Isolates ingestion from client load and lets the gateway scale behind a load balancer, but needs a channel such as a broker between them. |
| Upstream down at startup | Fail fast | Start in degraded mode and retry in the background | Degraded mode keeps `/health` up, but clients could connect and get no data. Failing fast plus a supervisor (systemd, Docker, Kubernetes) restart policy does the same job more simply. |
| Configuration | YAML | Environment variables / `.env` | Environment variables suit containers and secrets, but are harder for non-developers to edit and fit nested settings such as the instrument list poorly. |
| Writer queues | Unbounded | Bounded | Bounded queues cap memory if the disk stalls, but then ticks must be dropped or the feed must wait. At about 1 tick per second per instrument, unbounded is fine. |
| Client queues | Bounded, drop oldest | Unbounded, or disconnect slow clients | Unbounded queues let one stalled client use unlimited memory. Disconnecting is harsher than losing old ticks, which are superseded by newer ones anyway. |
| Duplicate rule | Exact `(timestamp, ltp, ltq)` repeat | Same timestamp = duplicate | The feed has no trade IDs, and real trades can share a millisecond. A small risk remains that a genuine identical trade is dropped. |
| Logs | Plain text | Structured JSON | JSON is easier to send to ELK, Loki or Datadog, but harder to read in a terminal. |

### Known limitations

- **On-demand options have no earlier history.** An option has no candles from before its
  first subscriber, and the first subscriber gets no snapshot until the first tick arrives.
- **Edge minutes are never stored.** The minute in which the service starts, and the one in
  which it stops, are partial and dropped.
- **Thin instruments can lose minutes.** An instrument with no tick in second `:00` or `:59`
  loses that minute. The dummy provider's timer drifts a few milliseconds per tick, so on
  rare occasions it skips a second.
- **Mid-minute gaps aren't detected.** The complete-minute check looks only at a candle's
  first and last tick, so a short reconnect between `:10` and `:20` still produces a row.
- **Use the provided entry point.** The writer threads are daemon threads. If the app is run
  another way (for example `uvicorn live_market_data.app:app`), there is no `Server` handle
  to stop. A fatal upstream error then calls `os._exit(1)`, which skips the flush, and the
  current minute's candles are lost.
- **Single host.** Ingestion, storage and the client gateway share one process, so the
  number of clients is limited by one event loop.

---

## Performance considerations

- **One persistent upstream connection.** A single long-lived WebSocket is read as an async
  iterator. There is no per-tick connection cost, and reading needs no extra threads.
- **O(1) hot path.** For each tick, the event loop parses one ISO timestamp and checks a few
  fields, does two dict lookups for the ordering and duplicate checks, appends to a deque
  and calls `put_nowait`. That takes a few microseconds; aggregation and writing happen off
  the loop.
- **Short store lock.** `TickStore` takes a lock only because sync FastAPI endpoints run in
  a thread pool. Each operation holds it for O(1) work, or at most an 11-item copy.
- **Constant-size validation state.** For each instrument, `TickGuard` keeps only the newest
  timestamp and the set of trades at that timestamp, which is normally one entry.
- **Bounded store memory.** Each instrument keeps at most `history + 1` ticks (11 by
  default), so memory grows only with the number of instruments.
- **Few disk writes.** One row per minute per instrument, not one per tick. Every append
  opens the file, writes one row and closes it, so the files stay consistent if the process
  is killed.
- **Unbounded writer queues.** `put_nowait` never blocks. If the disk falls far behind, the
  queues grow in memory instead of slowing the feed. At 1 tick per second per instrument
  this is negligible.
- **Cheap fan-out.** Publishing is one dict lookup for the instrument's subscriber set. The
  JSON payload is built once and shared by all subscribers, then each subscriber gets a
  `put_nowait`. The cost grows with the number of subscribers to that instrument, not the
  total number of clients.
- **Bounded client memory.** Each client queue holds at most 1000 messages, so a stalled
  client can't use unbounded memory.
- **Lock-free subscriber state.** The subscriber maps are touched only on the event loop, by
  the tick handler and by client commands, so they need no lock.
- **Parallel writers.** The four index threads spend most of their time waiting on disk I/O,
  which releases the GIL, so writes for different indices overlap.

---

## Project layout

```
Live Market Data/
├── .python-version
├── config.yaml                     # upstream, retries, logging, storage, host/port
├── pyproject.toml                  # project, dependencies, entry points
├── README.md
├── SETUP.md
├── src/
│   ├── dummy_data_provider/        # fake upstream feed on :8000 (run this first)
│   │   ├── __main__.py             # entry point (uvicorn on 127.0.0.1:8000)
│   │   ├── api/app.py              # GET / and WS /ws (subscribe/unsubscribe, 1 tick/s)
│   │   ├── domain/                 # tick models, symbol parsing, price generators
│   │   └── services/               # generator factory + per-connection subscription session
│   └── live_market_data/
│       ├── __main__.py             # entry point (uvicorn.Server)
│       ├── api/
│       │   ├── app.py              # FastAPI app + lifespan + WS /ws + GET /health + GET /subscribers
│       │   └── client_ws.py        # ClientConnection (per-client /ws receive + send loops)
│       ├── core/
│       │   ├── config.py           # load config.yaml
│       │   └── logger.py           # custom Logger (file + console)
│       ├── domain/                 # pure market-data logic, no I/O
│       │   ├── ticks.py            # Tick model + TickGuard (validation, dedup, ordering)
│       │   ├── candles.py          # Candle + CandleAggregator (1-min OHLCV, complete-minute check)
│       │   └── instruments.py      # instrument -> index resolution
│       ├── services/
│       │   ├── upstream.py         # UpstreamConsumer (persistent connect, retries, reconnect, on_tick)
│       │   ├── hub.py              # SubscriptionHub (validation, snapshot, upstream demand)
│       │   ├── subscribers.py      # Subscriber queue + SubscriberStore (fan-out)
│       │   └── store.py            # TickStore (rolling in-memory buffer)
│       └── persistence/
│           ├── writer.py           # IndexWriter threads + TickPersistence
│           └── storage.py          # cache path resolver + CSV writer
├── tests/                          # pytest suite (56 tests)
├── logs/                           # upstream.log, created at runtime (git-ignored)
└── cache/                          # 1-min OHLC CSVs, created at runtime (git-ignored)
```

Only the top-level package folders (`live_market_data/`, `dummy_data_provider/`) have an
`__init__.py`. The subfolders are Python namespace packages and are imported with relative
imports, such as `from ..domain.ticks import Tick`.
