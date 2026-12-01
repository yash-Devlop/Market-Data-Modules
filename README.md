# Live Market Data

`live_market_data` is a FastAPI service that consumes a live Indian market-data
feed. It covers the indices NIFTY, SENSEX, BANKEX and BANKNIFTY and their options.

On startup it opens a **persistent WebSocket connection** to the upstream feed
named in `config.yaml` and subscribes to the configured instruments. Every
received tick is **validated** and then put into an **in-memory store**, which
holds the current tick and the 10 previous ones per instrument. The tick is also
aggregated into **1-minute OHLC candles**, which are appended to CSV files under
`cache/` by **one writer thread per index**.

Any number of clients can connect to **`ws://…:8100/ws`** and subscribe to
indices or options. Each client receives ticks for exactly the instruments it
asked for. WebSocket is the only way to get tick data. The service also exposes
`GET /health` and logs lifecycle events to `logs/upstream.log`.

```
  ┌──────────────────┐    subscribe (WS)   ┌──────────────────────┐  ws /ws   ┌──────────┐
  │  upstream feed   │ ◀────────────────── │   live_market_data   │ ◀───────▶ │ clients  │
  │ (config.yaml url)│ ──────────────────▶ │  (FastAPI + upstream │  (many)   │  1..N    │
  └──────────────────┘     tick stream     │   consumer + fan-out)│           └──────────┘
                                           └──────────────────────┘
                                                     │
                                            config.yaml (upstream URL,
                                            instruments, retries, logging,
                                            storage, server host/port)
```

### Upstream contract

The service works with any WebSocket feed that follows this contract.

The service sends this message to subscribe:

```json
{ "action": "subscribe", "symbols": ["NIFTY", "NIFTY01DEC2626000CE"] }
```

The feed then streams one tick per message, in this format:

```json
{ "instrument": "NIFTY", "timestamp": "2026-12-01T15:18:11.247Z", "ltp": 26048.55, "ltq": 189 }
```

Option tickers follow the format `UNDERLYING + DDMMMYY + STRIKE + CE|PE`. For
example, `NIFTY01DEC2626000CE` is NIFTY, 01 Dec 2026 expiry, 26000 strike, Call.
Frames that are not ticks, such as subscribe acknowledgements, are ignored.

The upstream URL is configuration, not code. To use a real exchange gateway,
change the URL in `config.yaml`.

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

Each option is routed to the thread of its underlying index; for example,
`NIFTY01DEC2626000CE` goes to the NIFTY thread. Each CSV file therefore has
exactly one writer.

### Cache layout (dates in UTC, as received)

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

Files are created only for instruments the service is subscribed to upstream.
These are the `instruments` in `config.yaml`, plus any option a client is
currently subscribed to.

### Client WebSocket (`/ws`): subscribing to ticks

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
- **Accepted symbols.** A symbol is accepted if it is one of the four indices or
  a well-formed option on one of them with a real expiry date.
  `NIFTY31FEB2626000CE` and `INFY` are rejected in the ack. Symbols are trimmed,
  upper-cased and de-duplicated.
- **Snapshot on subscribe.** Right after the ack, the client receives the latest
  tick from the in-memory store for each accepted instrument, if there is one.
  Live ticks follow. The ack, the snapshot and the subscription happen together
  on the event loop, so a live tick can never arrive before the snapshot.
- **Options are subscribed upstream on demand.** The first client to ask for an
  option makes the service subscribe to it upstream. When the last client holding
  it unsubscribes or disconnects, it is unsubscribed upstream. Instruments in
  `config.yaml` are never unsubscribed. While the option is subscribed, its
  candles are written to its own CSV file.
- **Reconnects keep demand.** After an upstream reconnect, the service subscribes
  again to everything clients currently hold. Changes made while the upstream
  was disconnected are kept in that set.
- **Cleanup on disconnect.** When a client disconnects, all of its subscriptions
  are released automatically.
- **Slow clients drop their oldest messages.** Each client has a bounded queue of
  1000 messages. If a client can't keep up, its oldest messages are dropped, and
  the number dropped is logged when it disconnects. A slow client never delays
  the upstream reader or other clients.
- **Upstream rejections are logged only.** If the upstream rejects a symbol, a
  warning is logged. The client has already been acked, and it simply receives
  no ticks for that symbol.

### Tick validation (duplicates and defective timestamps)

Every raw tick passes through `TickGuard` before it reaches the store or the
writers. When a tick is rejected, the service logs a warning with the reason
and counts the rejection. The tick is never stored or written. The counts are
reported under `rejected_ticks` in `GET /health`.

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
- **Same timestamp, different trade.** If two ticks share a timestamp but have a
  different price or quantity, both are kept as separate trades.
- **Constant memory.** For each instrument, only the newest timestamp and the
  trades seen at it are remembered.
- **Rejected ticks change nothing.** A rejected tick does not update this
  state, so a bogus `2099-…` tick cannot block the valid ticks that follow it.
- **Late ticks after a candle is written.** As a second safety net, a writer
  thread drops and logs any tick for a minute whose candle is already written.
  This can happen when the stale-candle timer has closed a quiet instrument's
  minute.
- **Malformed frames** (non-JSON, or JSON that is not an object) are ignored and
  logged.
- **Handler errors don't drop the connection.** If the tick handler raises an
  error, the error is logged and the connection stays open.

### Connection resilience

The consumer makes up to `max_retries` connection attempts, waiting
`reconnect_seconds` between them.

- **At startup:** if the connection can't be established, the service raises an
  error and exits with a non-zero code.
- **At runtime:** if an established connection drops, the consumer reconnects
  with the same retry policy. If those attempts are exhausted, it logs a fatal
  error and shuts the service down. Before exiting, it writes all open candles.

---

## Python version requirements

- **Python >= 3.12**, declared in `pyproject.toml` and `.python-version`.
- The project is managed with [`uv`](https://docs.astral.sh/uv/), which sets up
  the interpreter and virtual environment for you.

## Dependency installation

```bash
uv sync            # creates .venv and installs runtime + dev dependencies
```

Runtime: `fastapi`, `uvicorn[standard]`, `websockets`, `pyyaml`.
Dev: `pytest`.

## Environment setup

No secrets, environment variables, or `.env` file are needed.

- All configuration lives in **`config.yaml`** at the project root:
  - `upstream`: `url`, `instruments`, `reconnect_seconds`, `max_retries`
  - `server`: `host` and `port`
  - `logging`: log `file` and `level`
  - `storage`: the cache `root` folder, and `history`, the number of earlier
    ticks kept per instrument
- The service reads `config.yaml` from the current working directory, so run it
  from the project root.
- The log file (default `logs/upstream.log`) and the `cache/` folder are created
  at runtime. Both are git-ignored.

## How to run

The REST service listens on `127.0.0.1:8100`:

```bash
uv run python -m live_market_data
curl http://127.0.0.1:8100/health
```

> The service connects to the upstream feed on startup, so the feed must be
> reachable at `upstream.url` first. If it isn't, the service retries
> `max_retries` times and then exits with a non-zero code. Details are in
> `logs/upstream.log`.

### API

| Endpoint | Returns |
|---|---|
| `WS /ws` | Tick stream for subscribed indices and options. This is the only way to get tick data; see "Client WebSocket" above |
| `GET /health` | `{status, upstream, connected, upstream_symbols, clients, rejected_ticks}`: upstream URL and connection state, the symbols subscribed upstream, the number of connected clients, and rejected-tick counts by reason |

To try it from Python:

```python
import asyncio, json, websockets

async def main():
    async with websockets.connect("ws://127.0.0.1:8100/ws") as ws:
        await ws.send(json.dumps({"action": "subscribe", "symbols": ["NIFTY"]}))
        while True:
            print(await ws.recv())

asyncio.run(main())
```

## How to execute tests

```bash
uv run pytest
```

The tests cover these areas:

- **Configuration:** config loading and its defaults.
- **Logging:** the custom logger writes its file.
- **Upstream consumer:** the retry-and-raise behaviour, and that bad frames or
  handler errors never break the connection.
- **Tick validation:**
  - UTC normalisation
  - Duplicates versus distinct trades at the same timestamp
  - Out-of-order ticks
  - Every defective-timestamp and defective-field case
  - A rejected tick does not change the validation state
- **Candles and persistence:**
  - Index resolution
  - OHLCV aggregation and minute rollover
  - Dropping late ticks and the stale-candle flush
  - Cache paths and writing the CSV header once
  - An end-to-end multi-thread write
- **In-memory store:** the rolling buffer.
- **Subscribers:**
  - A tick reaches every subscriber of its instrument, and only them.
  - The store reports when an instrument gets its first or loses its last
    subscriber.
  - A slow client's queue drops its oldest messages.
  - The hub sends the ack, then the snapshot, and normalises and rejects
    symbols.
  - An option is released upstream only when its last client leaves.
  - The upstream consumer subscribes on demand, never removes configured
    instruments, and remembers demand while disconnected.
  - Invalid option contracts are rejected.

## Example output

A client subscribes to `["NIFTY", "NIFTY01DEC2626500PE", "FOO"]` on `/ws` and
receives:

```json
{"type": "ack", "action": "subscribe", "subscribed": ["NIFTY", "NIFTY01DEC2626500PE"], "rejected": ["FOO"]}
{"instrument": "NIFTY", "timestamp": "2026-12-01T17:12:46.896Z", "ltp": 25994.1, "ltq": 169}
{"instrument": "NIFTY", "timestamp": "2026-12-01T17:12:47.913Z", "ltp": 25990.35, "ltq": 112}
{"instrument": "NIFTY01DEC2626500PE", "timestamp": "2026-12-01T17:12:47.913Z", "ltp": 622.7, "ltq": 280}
```

The second line is the snapshot (the latest stored tick); live ticks follow.

`logs/upstream.log` while that client subscribes to the option on demand and
then disconnects:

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

`logs/upstream.log` on a healthy start (the same lines also go to the console):

```
2026-12-01 22:10:24,822 [INFO] upstream: subscribed to ['NIFTY', 'SENSEX', 'BANKEX', 'BANKNIFTY', 'NIFTY01DEC2626000CE']
2026-12-01 22:10:24,822 [INFO] upstream: connected to upstream ws://127.0.0.1:8000/ws (attempt 1)
```

A rejected tick:

```
2026-12-01 22:40:12,301 [WARNING] upstream: tick rejected (duplicate) for NIFTY: repeat of 2026-12-01T16:58:03.112000+00:00
```

`cache/2026/12/01-12-2026/indexes/NIFTY/indice.csv` after about two minutes. The
last row is the partial minute, written on shutdown:

```
Timestamp,Open,High,Low,Close,Volume
2026-12-01T16:55:00Z,26018.6,26037.95,26004.95,26020.65,1897
2026-12-01T16:56:00Z,26015.3,26063.25,25886.65,25976.1,9069
2026-12-01T16:57:00Z,25978.1,26037.35,25948.25,26035.0,2881
```

`.../NIFTY/option/NIFTY01DEC2626000CE.csv`:

```
Timestamp,Open,High,Low,Close,Volume
2026-12-01T16:55:00Z,135.85,137.45,129.1,131.3,1677
2026-12-01T16:56:00Z,132.1,140.9,124.4,124.45,12179
```

When the upstream is unreachable at startup (the service then exits with a
non-zero code):

```
2026-12-01 22:11:13,191 [WARNING] upstream: connect attempt 1/3 failed: ... connection refused
2026-12-01 22:11:18,253 [WARNING] upstream: connect attempt 2/3 failed: ... connection refused
2026-12-01 22:11:23,318 [WARNING] upstream: connect attempt 3/3 failed: ... connection refused
2026-12-01 22:11:23,318 [ERROR] upstream: could not connect to upstream after 3 attempts
```

---

## Component responsibilities

| Module | Responsibility |
|---|---|
| `config.py` | Loads `config.yaml` into typed dataclasses (upstream, server, logging, storage) |
| `logger.py` | Custom `Logger` class with file and console handlers and a shared format |
| `upstream.py` | `UpstreamConsumer`: connects and subscribes over a persistent connection, applies the retry policy and reconnects. It also adds and removes symbols on demand (configured instruments are never removed), logs upstream rejections, and passes each tick to an `on_tick` callback. Also defines `UpstreamConnectionError` |
| `subscribers.py` | `Subscriber` (a bounded queue that drops its oldest messages) and `SubscriberStore` (maps instruments to subscribers, publishes ticks, reports first and last subscribers) |
| `hub.py` | `SubscriptionHub`: validates symbols, subscribes and unsubscribes clients, sends acks and snapshots, and turns client demand into upstream add/remove calls through the `SymbolFeed` protocol |
| `client_ws.py` | `ClientConnection`: one per `/ws` client. It runs the receive loop (commands) and the send loop (drains the queue), and cleans up on disconnect |
| `ticks.py` | `Tick` (typed, UTC) and `TickGuard`, which validates fields and timestamps, rejects duplicates and out-of-order ticks, and counts rejections |
| `instruments.py` | `resolve_index`, which maps an index or option ticker to its underlying index |
| `candles.py` | `Candle` and `CandleAggregator`: 1-minute OHLCV, minute rollover, dropping late ticks, stale-candle flush |
| `storage.py` | `CandlePathResolver` (dated cache paths) and `CsvCandleWriter` (writes the header once, then appends) |
| `writer.py` | `IndexWriter`, one thread per index (queue → aggregate → write), and `TickPersistence`, which routes ticks and starts and stops the threads |
| `store.py` | `TickStore`, a thread-safe rolling buffer of recent ticks per instrument |
| `app.py` | FastAPI app and lifespan (start persistence, connect, supervise the consumer, flush on shutdown), plus `WS /ws` and `GET /health` |

## Important design decisions

- **Config-driven upstream.** The feed URL and the instrument list live in
  `config.yaml`. Switching feeds is a config change, not a code change.
- **Fail fast, then self-heal.** If the upstream is unreachable at startup, the
  service retries `max_retries` times, then raises and exits with a non-zero
  code. A drop at runtime is recoverable: the consumer reconnects with the same
  policy, and only running out of retries is fatal. At startup the failure is
  raised from the lifespan; at runtime it stops the server through
  `uvicorn.Server.should_exit`.
- **Custom `Logger` class.** It sets up the file and console handlers and the
  format in one place, so every component logs consistently.
- **Validate once, at the edge.** `TickGuard` sits in front of both the store
  and the writers, so neither ever sees a bad tick. It hands them a typed `Tick`
  with a UTC `datetime`, so nothing downstream parses strings. It runs on the
  event loop and its state is only touched there, so it needs no lock.
- **Strict ordering per instrument.** A live feed delivers each instrument's
  ticks in order, so an older timestamp means a delayed or replayed message.
  Rejecting it keeps each candle's Open and Close, and the store's `latest()`,
  correct by time rather than by arrival order.
- **A duplicate is an identical trade, not just an identical timestamp.** The
  feed has no trade IDs, and several trades can happen in the same millisecond.
  Only an exact repeat of `(timestamp, ltp, ltq)` is dropped.
- **The future bound uses the server clock.** A tick can't legitimately come
  from the future. The +5 s limit stops one bad timestamp from pushing the feed
  clock forward and closing candles early.
- **Non-blocking persistence.** The upstream reader only appends to a deque and
  calls `queue.put_nowait`. Candle aggregation and all file I/O run on writer
  threads, so a slow disk never stalls the feed or future subscribers.
- **One writer thread per index.** An index and its options share a thread, so
  every CSV file has a single writer and needs no file locks, while the four
  indices write in parallel.
- **Candles close on the feed's clock, not the server's.** A minute closes when
  the next minute's tick arrives, or when the feed clock passes the end of the
  minute plus a 2 s grace period. The feed clock is the last tick's timestamp,
  moved forward by the time since that tick arrived. Clock skew or replayed data
  therefore can't close a candle early.
- **Ticks reach clients only over WebSocket.** Tick data is pushed over `/ws`,
  never polled over REST. Clients get each tick as soon as it is accepted, and
  there are no per-request reads of the store.
- **One queue per client.** Publishing to a client is a single `put_nowait` into
  its own bounded queue. A separate send loop for each client drains the queue
  to the socket. A slow or stalled client therefore only affects itself: it
  loses its oldest messages and never holds up the upstream reader or other
  clients.
- **Upstream subscriptions follow demand.** `SubscriberStore` reports when an
  instrument gets its first subscriber and when it loses its last one.
  `SubscriptionHub` turns those events into upstream subscribe and unsubscribe
  calls, so only options someone is watching are streamed and persisted.
  Configured instruments are always subscribed.
- **The hub depends on a protocol.** It talks to the upstream only through a
  small `SymbolFeed` protocol (`add_symbols` / `remove_symbols`), not the
  concrete consumer. It can be tested with a fake feed, and the upstream can be
  swapped without changing it.
- **No gap or reversal on subscribe.** Registering the client, sending the ack
  and sending the snapshot happen in one synchronous step on the event loop.
  The upstream call is awaited only afterwards, so no live tick can arrive
  before the snapshot.
- **Errors stay contained.** A bad frame or a handler error never triggers a
  reconnect. Writer threads log unexpected errors and keep running instead of
  dying silently.
- **Flush on shutdown.** When the service stops, including a shutdown after
  running out of retries, every open candle is written before the threads exit.
- **Decoupled storage.** `UpstreamConsumer` only knows an `on_tick` callback.
  The guard, store and persistence are wired together in `app.py`, so the
  consumer can be tested and reused without them.
- **Standard tooling.** `uv` manages the environment and dependencies, the
  project is built from `pyproject.toml`, and `uvicorn` serves the app.

## Performance considerations

- **One persistent upstream connection.** The service holds a single long-lived
  WebSocket and reads it as an async iterator. There is no per-tick connection
  cost, and reading needs no extra threads.
- **O(1) hot path.** For each tick, the event loop:
  - parses one ISO timestamp and checks a few fields
  - does two dict lookups for the ordering and duplicate checks
  - appends to a deque and calls `put_nowait`

  That takes a few microseconds. Aggregation and writing happen off the loop.
- **Short store lock.** `TickStore` takes a lock only because sync FastAPI
  endpoints run in a thread pool. Each operation holds it for O(1) work, or at
  most an 11-item copy.
- **Constant-size validation state.** For each instrument, `TickGuard` keeps only
  the newest timestamp and the set of trades at that timestamp, which is
  normally one entry.
- **Bounded store memory.** Each instrument keeps at most `history + 1` ticks
  (11 by default), so memory grows only with the number of instruments.
- **Few disk writes.** Each file gets one row per minute per instrument, not one
  per tick. Every append opens the file, writes one row and closes it, so the
  files stay consistent if the process is killed.
- **Unbounded writer queues.** `put_nowait` never blocks. If the disk falls far
  behind, the queues grow in memory instead of slowing the feed. At 1 tick/s per
  instrument this is negligible.
- **Cheap fan-out.** For each tick, publishing is one dict lookup for the
  instrument's subscriber set. The JSON payload is built once and shared by all
  subscribers, then each subscriber gets a `put_nowait`. The cost grows with the
  number of subscribers to that instrument, not with the total number of
  clients.
- **Bounded client memory.** Each client queue holds at most 1000 messages, so a
  stalled client can't use unbounded memory.
- **Lock-free subscriber state.** The subscriber maps are touched only on the
  event loop: by the tick handler and by client commands. They need no lock.
- **Parallel writers.** The four index threads spend most of their time waiting
  on disk I/O, which releases the GIL, so writes for different indices overlap.

---

## Project layout

```
config.yaml                       # service config (upstream, retries, logging, storage, host/port)
pyproject.toml                    # project, dependencies, entry points
logs/                             # upstream.log written here at runtime (git-ignored)
cache/                            # 1-min OHLC CSVs, YYYY/MM/DD-MM-YYYY/indexes/... (git-ignored)
src/
  live_market_data/
    config.py                     # load config.yaml
    logger.py                     # custom Logger (file + console)
    upstream.py                   # UpstreamConsumer (persistent connect, retries, reconnect, on_tick)
    ticks.py                      # Tick model + TickGuard (validation, dedup, ordering)
    instruments.py                # instrument -> index resolution
    candles.py                    # Candle + CandleAggregator (1-min OHLCV)
    storage.py                    # cache path resolver + CSV writer
    writer.py                     # IndexWriter threads + TickPersistence
    store.py                      # TickStore (rolling in-memory buffer)
    subscribers.py                # Subscriber queue + SubscriberStore (fan-out)
    hub.py                        # SubscriptionHub (validation, snapshot, upstream demand)
    client_ws.py                  # ClientConnection (per-client /ws receive + send loops)
    app.py                        # FastAPI app + lifespan + WS /ws + GET /health
    __main__.py                   # entry point (uvicorn.Server)
tests/                            # pytest suite
```
