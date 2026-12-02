# Market Data Modules

This repository contains two services:

| Module | Port | What it does |
|---|---|---|
| `dummy_data_provider` | `8000` | A fake exchange feed. It streams ticks for NIFTY, SENSEX, BANKEX, BANKNIFTY and their options over WebSocket at `ws://127.0.0.1:8000/ws`. |
| `live_market_data` | `8100` | The main service. It subscribes to an upstream feed, validates every tick, keeps recent ticks in memory, writes 1-minute OHLC candles to CSV and streams ticks to any number of clients at `ws://127.0.0.1:8100/ws`. |

> **Start the dummy data provider first.** `live_market_data` needs a running
> upstream feed to receive market data, and exits if it can't connect at
> startup. In development, the dummy data provider is that feed.
>
> Installation, configuration and the order to run the services are in
> **[SETUP.md](SETUP.md)**.

---

## Why it is built this way

These are the main design choices, with the reasons behind them.

### One writer thread per index

Each index (NIFTY, SENSEX, BANKEX, BANKNIFTY) has its own writer thread, and an
index's options use the same thread. Each index is therefore processed
independently: a slow write for one index never delays another index, and
never delays the WebSocket feed. Because each CSV file has exactly one writer,
no file locks are needed.

### CSV for storage

CSV has lower write throughput than a binary format or a database. That doesn't
matter here, because:

- Writing happens on the writer threads, never on the event loop that reads the
  WebSocket. A slow disk can't delay live ticks to clients.
- Only one row per instrument per minute is written, not one row per tick.
- Historical data is easy to share. A CSV opens in Excel, Google Sheets, pandas
  or any other tool, with no database or special library needed.

### Options are subscribed upstream on demand

Only the instruments in `config.yaml` are always subscribed. An option is
subscribed upstream when the first client asks for it, and unsubscribed when the
last client holding it leaves. Each index has a large number of strikes and
expiries, and subscribing to all of them would put a heavy load on the
upstream connection, the validator, memory and disk, for data nobody may be
watching.

This choice is open for discussion. Its downside is that an option has no
history from before its first subscriber, and the first subscriber gets no
snapshot until the first tick arrives. Alternatives are listed under
[Alternative designs](#alternative-designs-and-trade-offs) below.

### Timestamps follow the assessment sheet format

Timestamps are kept in the format given in the assessment sheet:

- Ticks: ISO 8601 in UTC with milliseconds, for example
  `2026-12-01T15:18:11.247Z`.
- Candles: the minute start in UTC, for example `2026-12-01T16:56:00Z`.

Ticks with another UTC offset (such as `+05:30`) are accepted and converted to
UTC, so all output uses one format.

### Logging

Every important event is logged to both the console and `logs/upstream.log`:
connects and retries, upstream subscribes and unsubscribes, client connects and
disconnects, rejected ticks with the reason, late ticks, and write errors. You
can watch the console while the service runs, and use the log file to
investigate a problem afterwards.

### `config.yaml` instead of `.env`

The service is meant to run in-house, where people who aren't developers may
need to change settings such as the feed URL, the instrument list or the retry
count. A YAML file with comments and nested sections is easier to read and edit
than a flat list of environment variables. The service has no secrets, so
nothing needs to be kept out of the file.

### The service doesn't start without the upstream feed

If the service can't connect and subscribe to the upstream feed at startup, it
retries `max_retries` times and then exits with a non-zero code. Without the
feed, the service has no data to serve, so running it would only use
resources: threads, a port and client connections that would never receive a
tick. Exiting makes the problem visible at once. A drop *after* startup is
handled differently: the service reconnects with the same retry policy, and
only exits if all retries fail.

### Only complete minutes are written

A candle row is written only if the candle covers the **whole minute**: its
first tick is in second `:00` and its last tick is in second `:59`. Otherwise
the candle is partial. It is logged and dropped:

```
[INFO] upstream: partial candle for NIFTY at 09:06 not written (ticks 09:06:42..09:06:59)
```

A candle is partial when the service starts or stops partway through a minute,
when an option is subscribed partway through a minute, or when the feed has a
gap at the start or end of the minute.

This rule prevents **duplicate rows**. Without it, a restart partway through a
minute left two rows for that minute: one written by the old process on
shutdown, and one by the new process. Two runs can't both see `:00` and `:59`
of the same minute, so at most one row is ever written for each minute. It
also keeps the data clean: every row in a CSV is a true 1-minute OHLCV bar, so
analysis tools never mix partial bars with full ones.

Trade-offs:
- The minute in which the service starts, and the one in which it stops, are
  never stored.
- An instrument with no tick in second `:00` or `:59` of a minute loses that
  minute. This can happen with a thinly traded option on a real feed. The
  dummy provider sends one tick about every second, but its timer drifts a few
  milliseconds per tick, so on rare occasions it skips a second.
- The check is per candle, so it doesn't catch a gap in the *middle* of a
  minute, for example a short upstream reconnect between `:10` and `:20`.

### Graceful shutdown

On shutdown, every complete minute the service has accepted is written to
disk. The minute still in progress is partial, so it is logged and dropped
(see [Only complete minutes are written](#only-complete-minutes-are-written)).
The same shutdown steps run in all three cases where the service stops:

| Trigger | What starts the shutdown |
|---|---|
| `Ctrl+C` / `SIGTERM` | uvicorn stops accepting connections and runs the FastAPI lifespan shutdown ([api/app.py](src/live_market_data/api/app.py)). |
| Upstream retries exhausted at runtime | The consumer task fails. A done-callback logs a fatal error and sets `uvicorn.Server.should_exit`, so the server goes through its normal shutdown instead of being killed. |
| Upstream unreachable at startup | `connect()` raises. The writer threads that were already started are stopped first, then the error is re-raised and the process exits with a non-zero code. |

The shutdown runs in this order:

1. **Disconnect clients.** uvicorn closes the open `/ws` connections. For each
   client, `ClientConnection` cancels its receive and send loops and releases
   its subscriptions through the hub, so no client tasks are left running.
2. **Stop the upstream.** In the lifespan shutdown, `consumer.close()` sets a
   stop flag, so the consumer doesn't try to reconnect, and closes the
   upstream WebSocket. The consumer task is then cancelled and awaited. No new
   ticks come in after this.
3. **Drain and flush the writers.** `persistence.stop()` puts a stop marker on
   each index thread's queue. The queues are FIFO, so every tick queued before
   the marker is aggregated first. The thread then closes every open candle,
   writes the complete ones, logs and drops the partial current minute, and
   exits. The main thread `join`s all
   four writer threads. This runs in `asyncio.to_thread` so it doesn't block
   the event loop.
4. **Exit.** The log shows `tick persistence stopped` as the last step.

Two other details make the shutdown safe:

- **CSV rows are written all at once.** Each append opens the file, writes one
  full row and closes it. If the process is killed hard (`kill -9`, power
  loss), only the candles still in memory are lost; the rows already on disk
  are complete.
- **Writer errors don't block shutdown.** A writer thread logs any error while
  handling a tick and keeps running, so it always reaches the stop marker.

**Limitation:** the writer threads are daemon threads. If the app is not run
through `python -m live_market_data` (for example, with `uvicorn
live_market_data.app:app`), there is no `Server` handle to stop. A fatal
upstream error then calls `os._exit(1)`, which skips the flush, and the
current minute's candles are lost. Use the provided entry point in production.

---

## Alternative designs and trade-offs

These designs were considered. Each could replace or extend the current one,
depending on scale and how the service is run.

| Alternative | Benefits | Trade-offs |
|---|---|---|
| **Async file writes** (`aiofiles` or `asyncio.to_thread`) instead of writer threads | No threads to manage. Everything runs in one event loop. | Each write still uses a thread-pool thread. Per-file write order and the one-writer-per-file guarantee are harder to keep. |
| **One process per index** (`multiprocessing`) instead of threads | Avoids the GIL, so CPU-heavy work such as more indicators per candle scales across cores. | Ticks must be sent between processes, which adds serialization cost and complexity. Not needed while the work is mostly disk I/O. |
| **Parquet, SQLite, or a time-series database** (QuestDB, TimescaleDB, ClickHouse) instead of CSV | Faster queries over long periods, compression, and types are stored with the data. A database allows SQL across instruments and days. | Harder for non-developers to open and share. A database is another service to run and back up. |
| **Subscribe to every option eagerly** | Full history for every option from market open. No wait for the first tick. | Much more upstream traffic, validation work, memory and disk, mostly for strikes nobody watches. |
| **Hybrid subscription**: eagerly subscribe to near-the-money strikes for the nearest expiry, and the rest on demand | History is kept for the contracts that are traded most, while load stays bounded. | Needs logic to choose and roll the strikes as the index moves. |
| **A message broker** (Redis Streams, Kafka or NATS) between ingestion, storage and the client gateway | Each part can scale and restart on its own. Several consumers can read the same feed. Ticks can be replayed after a crash. | Another system to run and monitor. Adds a little latency. More than needed for a single host. |
| **Separate ingestion and client gateway services** | Many client connections can't affect ingestion. The gateway can be scaled out behind a load balancer. | Needs a channel between the two services, such as a broker. More to deploy. |
| **Start in degraded mode** when the upstream is down, retrying in the background | `/health` and stored history stay available. The service recovers without a restart. | Uses resources while it has nothing to serve. Clients may connect and get no data. Failing fast together with a supervisor (systemd, Docker or Kubernetes restart policy) usually does the same job more simply. |
| **Environment variables or `.env`**, or both (YAML for settings, environment for overrides and secrets) | Standard for containers and 12-factor apps. Easy to override per environment. A safe place for future API keys. | Harder for non-developers to edit. Flat keys suit nested settings such as the instrument list poorly. |
| **Bounded writer queues** instead of unbounded ones | Memory has a hard limit if the disk stalls for a long time. | When a queue is full, ticks must be dropped or the feed must wait. Unbounded queues are fine at the current rate of about 1 tick per second per instrument. |
| **Structured (JSON) logs** | Easy to send to and search in tools such as ELK, Loki or Datadog. | Harder to read in a plain terminal. |

---

## How `live_market_data` works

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
  error and shuts the service down. Before exiting, it writes every complete
  open candle and drops the partial ones.

### API

| Endpoint | Returns |
|---|---|
| `WS /ws` | Tick stream for subscribed indices and options. This is the only way to get tick data; see "Client WebSocket" above |
| `GET /health` | `{status, upstream, connected, upstream_symbols, clients, rejected_ticks}`: upstream URL and connection state, the symbols subscribed upstream, the number of connected clients, and rejected-tick counts by reason |
| `GET /subscribers` | The clients connected to `/ws` right now: each client's `id`, `connected_at` (UTC), the `instruments` it is subscribed to and its `dropped_messages`, plus an `instruments` map from each instrument to the ids of its subscribers |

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

The endpoint reads the subscriber maps on the event loop, the same place they
are changed, so it needs no lock and always returns a consistent snapshot.
`instruments` lists only what clients are subscribed to. The full upstream
subscription, including the instruments in `config.yaml`, is in
`upstream_symbols` in `GET /health`.

---

## How to execute tests

Run the whole suite with either command:

```bash
uv run pytest
uv run python tests/run_all_tests.py
```

`tests/run_all_tests.py` runs every test file in `tests/` in verbose mode and
exits with pytest's exit code, so it works from any folder.

Every test file also has a `main()`, so you can run a single file directly. It
runs that file's tests through pytest in verbose mode and exits with pytest's
exit code (`0` if everything passed):

```bash
uv run python tests/test_ticks.py
uv run python tests/test_persistence.py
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

`cache/2026/12/01-12-2026/indexes/NIFTY/indice.csv` after a run from about
16:54:30 to 16:57:20. Only the full minutes are stored. 16:54 (started partway
through) and 16:57 (stopped partway through) are logged as partial and dropped:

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

When the upstream is unreachable at startup (the service then exits with a
non-zero code). This is what you see if you start `live_market_data` before the
dummy data provider:

```
2026-12-01 22:11:13,191 [WARNING] upstream: connect attempt 1/3 failed: ... connection refused
2026-12-01 22:11:18,253 [WARNING] upstream: connect attempt 2/3 failed: ... connection refused
2026-12-01 22:11:23,318 [WARNING] upstream: connect attempt 3/3 failed: ... connection refused
2026-12-01 22:11:23,318 [ERROR] upstream: could not connect to upstream after 3 attempts
```

---

## Component responsibilities

| Module (under `src/live_market_data/`) | Responsibility |
|---|---|
| `core/config.py` | Loads `config.yaml` into typed dataclasses (upstream, server, logging, storage) |
| `core/logger.py` | Custom `Logger` class with file and console handlers and a shared format |
| `services/upstream.py` | `UpstreamConsumer`: connects and subscribes over a persistent connection, applies the retry policy and reconnects. It also adds and removes symbols on demand (configured instruments are never removed), logs upstream rejections, and passes each tick to an `on_tick` callback. Also defines `UpstreamConnectionError` |
| `services/subscribers.py` | `Subscriber` (a bounded queue that drops its oldest messages) and `SubscriberStore` (maps instruments to subscribers, publishes ticks, reports first and last subscribers) |
| `services/hub.py` | `SubscriptionHub`: validates symbols, subscribes and unsubscribes clients, sends acks and snapshots, and turns client demand into upstream add/remove calls through the `SymbolFeed` protocol |
| `api/client_ws.py` | `ClientConnection`: one per `/ws` client. It runs the receive loop (commands) and the send loop (drains the queue), and cleans up on disconnect |
| `domain/ticks.py` | `Tick` (typed, UTC) and `TickGuard`, which validates fields and timestamps, rejects duplicates and out-of-order ticks, and counts rejections |
| `domain/instruments.py` | `resolve_index`, which maps an index or option ticker to its underlying index |
| `domain/candles.py` | `Candle` and `CandleAggregator`: 1-minute OHLCV, minute rollover, dropping late ticks, stale-candle flush |
| `persistence/storage.py` | `CandlePathResolver` (dated cache paths) and `CsvCandleWriter` (writes the header once, then appends) |
| `persistence/writer.py` | `IndexWriter`, one thread per index (queue → aggregate → write), and `TickPersistence`, which routes ticks and starts and stops the threads |
| `services/store.py` | `TickStore`, a thread-safe rolling buffer of recent ticks per instrument |
| `api/app.py` | FastAPI app and lifespan (start persistence, connect, supervise the consumer, flush on shutdown), plus `WS /ws`, `GET /health` and `GET /subscribers` |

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
  running out of retries, every open candle is closed before the threads exit.
  Complete ones are written; partial ones are logged and dropped.
- **Complete minutes only.** A row is written only for a candle whose first
  tick is at `:00` and last tick at `:59`, so a restart can't create a
  duplicate row for a minute.
- **Decoupled storage.** `UpstreamConsumer` only knows an `on_tick` callback.
  The guard, store and persistence are wired together in `api/app.py`, so the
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
config.yaml                       # live_market_data config (upstream, retries, logging, storage, host/port)
pyproject.toml                    # project, dependencies, entry points
logs/                             # upstream.log written here at runtime (git-ignored)
cache/                            # 1-min OHLC CSVs, YYYY/MM/DD-MM-YYYY/indexes/... (git-ignored)
src/
  dummy_data_provider/            # fake upstream feed on :8000 (run this first; see SETUP.md)
    api/app.py                    # FastAPI app: GET / and WS /ws (subscribe/unsubscribe, 1 tick/s)
    domain/                       # tick models, symbol parsing, price generators
    services/                     # generator factory + per-connection subscription session
    __main__.py                   # entry point (uvicorn on 127.0.0.1:8000)
  live_market_data/
    __main__.py                   # entry point (uvicorn.Server)
    api/                          # HTTP and WebSocket edge
      app.py                      # FastAPI app + lifespan + WS /ws + GET /health + GET /subscribers
      client_ws.py                # ClientConnection (per-client /ws receive + send loops)
    core/                         # cross-cutting setup
      config.py                   # load config.yaml
      logger.py                   # custom Logger (file + console)
    domain/                       # pure market-data logic, no I/O
      ticks.py                    # Tick model + TickGuard (validation, dedup, ordering)
      candles.py                  # Candle + CandleAggregator (1-min OHLCV, complete-minute check)
      instruments.py              # instrument -> index resolution
    services/                     # live data flow
      upstream.py                 # UpstreamConsumer (persistent connect, retries, reconnect, on_tick)
      hub.py                      # SubscriptionHub (validation, snapshot, upstream demand)
      subscribers.py              # Subscriber queue + SubscriberStore (fan-out)
      store.py                    # TickStore (rolling in-memory buffer)
    persistence/                  # disk storage
      writer.py                   # IndexWriter threads + TickPersistence
      storage.py                  # cache path resolver + CSV writer
tests/                            # pytest suite
```

Both services use the same layout. `api/` is the edge that clients talk to.
`domain/` holds the rules and has no I/O. `services/` and `persistence/` do the
work around the domain, and `core/` holds shared setup. Dependencies point
inward. `domain/` depends only on `core/` (for logging), never on `api/`,
`services/` or `persistence/`, so its rules can be tested and reused on their
own.

Only the top-level package folders (`live_market_data/`,
`dummy_data_provider/`) have an `__init__.py`. The subfolders are Python
namespace packages and are imported with relative imports, such as
`from ..domain.ticks import Tick`.
