# Trade Order Executor

## Contents

1. [Project overview](#project-overview)
2. [Architecture design](#architecture-design)
3. [How it works](#how-it-works)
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

An independently runnable service that places, modifies and cancels orders while enforcing
the exchange limit of **10 order actions in any rolling one-second window**.

| Module | Port | What it does |
|---|---|---|
| `trade_order_executor` | `8200` | Accepts order actions over HTTP (FastAPI), saves them in SQLite, and dispatches them through one shared rate limiter to a simulated exchange that records every dispatch in a CSV. |

What it guarantees:

- **Collective limit:** placements, modifications and cancellations share one limit. For
  example, 4 placements + 3 modifications + 3 cancellations use up a whole second, and an
  11th action of any type waits for the next slot.
- **Safe under concurrency:** any number of producers can send requests at the same time.
  Every action reaches the exchange through the same limiter, so none can bypass it.
- **Nothing is dropped:** actions over the limit are queued and dispatched as soon as the
  rolling window allows.
- **Crash safe:** an accepted action is on disk before the API replies, and is dispatched
  after a restart. No action is dispatched twice, and the rolling window carries over the
  restart.
- **Verifiable:** the simulated exchange records every dispatch, with a high-resolution
  timestamp, in a CSV that can be checked independently.

The module doesn't depend on Live Market Data. It has its own `pyproject.toml`,
`.python-version`, `.venv` and `config.yaml`. Full setup steps are in
**[SETUP.md](SETUP.md)**.

---

## Architecture design

### Layers

```
┌───────────────────────────────────────────────────────────────────────────┐
│ API layer             api/app.py, api/schemas.py                          │
│   FastAPI endpoints · request validation · 202 Accepted · error mapping   │
└──────────────┬───────────────────────────────────────────┬────────────────┘
               │ enqueue (write)                           │ submit(action)
               ▼                                           ▼
┌──────────────────────────────┐        ┌────────────────────────────────────┐
│ Persistence layer            │◄───────│ Service layer                      │
│ persistence/store.py         │ status │ services/dispatcher.py             │
│ SqliteStore                  │updates │   10 lanes + 10 worker threads     │
│  orders · actions            │        │   recovery on startup              │
│  idempotency keys            │        │ services/rate_limiter.py           │
│  pending queue (durable)     │        │   SlidingWindowRateLimiter (one)   │
└──────────────────────────────┘        │ services/exchange.py               │
                                        │   Exchange protocol                │
                                        │   SimulatedExchange → CSV          │
                                        └────────────────────────────────────┘
               ▲                                           ▲
               └───────────── domain/orders.py ────────────┘
                 Order · Action · Side · ActionType · statuses · errors
```

Dependencies point inwards: the API depends on the services and the store, and they depend
on the domain. The domain depends on nothing. `core/config.py` builds the settings, and
`api/app.py` (`create_app`) is the single place where the parts are wired together.

### Threading model

| Thread(s) | Count | Does | Blocks on |
|---|---|---|---|
| Uvicorn event loop | 1 | Accepts HTTP connections | Nothing (async) |
| FastAPI threadpool | Starlette default | Runs the endpoints: validation and SQLite inserts | Short SQLite writes only |
| Dispatch workers `dispatch-0..9` | 10, created once and reused | Take an action from their lane, wait for a limiter slot, dispatch, update SQLite | `Queue.get()` while idle, `Condition.wait()` while the window is full |

The two pools are separate, so a long dispatch backlog never slows down accepting new
requests.

### Data flow and state machine

```
Action:  QUEUED ──► DISPATCHED ──► COMPLETED
            │                  └─► FAILED (exchange error)
            └─► FAILED (order already cancelled; never dispatched)

Order:   PENDING ──(PLACE done)──► OPEN ──(MODIFY done)──► OPEN (new qty/price)
                                     └──(CANCEL done)──► CANCELLED
```

### SOLID in practice

| Principle | Where |
|---|---|
| Single responsibility | The API only validates and enqueues. The store only persists. The dispatcher only schedules. The limiter only counts. The exchange only sends (here, records). |
| Open/closed | A real broker is a new class implementing `Exchange`. Nothing else changes. |
| Liskov substitution | Tests use the real `SimulatedExchange` on temporary files. Any `Exchange` implementation can replace it. |
| Interface segregation | `Exchange` has two methods: `dispatch` and `was_dispatched`. |
| Dependency inversion | `OrderDispatcher` receives its store, exchange and limiter through the constructor. `create_app` decides which concrete classes to use. |

---

## How it works

```
 Producers (many concurrent HTTP clients)
     │  POST /orders · PATCH /orders/{id} · DELETE /orders/{id}
     ▼
 FastAPI ──► validate ──► SQLite: insert action (QUEUED) ──► lane[hash(order_id) % 10] ──► 202 {action_id}
                                                                │
 10 worker threads, one per lane, alive for the whole process   ▼
     action = lane.get()
     with limiter.slot():            ◄── ONE SlidingWindowRateLimiter shared by all workers
         store.mark_dispatched()
         exchange.dispatch()         ◄── SimulatedExchange appends one row to the CSV
     store.complete()                ◄── order becomes OPEN / modified / CANCELLED
     ▲
 Clients poll GET /actions/{action_id} and GET /orders/{order_id}
```

1. **Accept.** The endpoint validates the request and writes the action to SQLite as
   `QUEUED`. A placement also creates the order, as `PENDING`, in the same transaction.
   It then puts the action id on a lane and returns **202 Accepted** with the `action_id`.
   The producer never waits for the exchange.
2. **Schedule.** Each order always uses the same lane (`hash(order_id) % 10`), and each lane
   has its own worker thread. An order's actions therefore run in the order they were
   received (a modify never overtakes its placement), while different orders run in parallel.
3. **Rate limit.** Before an action can reach the exchange, the worker takes a slot from the
   shared limiter. If 10 actions have already finished within the last second, the worker
   sleeps until the oldest of them leaves the window.
4. **Dispatch.** The action is marked `DISPATCHED`, sent to the exchange, then marked
   `COMPLETED`, and the order's state is updated.
5. **Poll.** The client reads `GET /actions/{id}` and `GET /orders/{id}`.

### The rate limiter

`SlidingWindowRateLimiter(limit, window)` keeps the finish times of the last `limit`
dispatches in a `deque(maxlen=limit)`, guarded by a `threading.Condition`:

```python
with self._cond:                                   # take a slot
    while (delay := self._delay()) is None or delay > 0:
        self._cond.wait(delay)                     # sleep until the oldest slot expires
    self._slots.append(slot)
# ... dispatch outside the lock ...
with self._cond:                                   # release
    slot.finished_at = self._clock()
    self._cond.notify_all()
```

`_delay()` returns 0 while fewer than `limit` slots are in use. It returns `None` (wait to
be notified) while the oldest slot is still in flight. Otherwise it returns the time until
the oldest slot is `window` seconds old. `limit` and `window` come from `config.yaml`
(`limits.actions` and `limits.window_seconds`).

### API

| Method | Path | Body | Result |
|---|---|---|---|
| POST | `/orders` | `{instrument, side: BUY/SELL, quantity > 0, price > 0}` | 202 `{action_id, order_id, status}` |
| PATCH | `/orders/{order_id}` | `{quantity?, price?}`, at least one | 202. Unknown id: 404. Cancelled order: 409 |
| DELETE | `/orders/{order_id}` | | 202. Unknown id: 404. Cancelled order: 409 |
| GET | `/actions/{action_id}` | | Status, error and timestamps of one action |
| GET | `/orders/{order_id}` | | Current order: status, quantity, price |
| GET | `/health` | | `{status, pending_actions}` |

Every write endpoint accepts an optional **`Idempotency-Key`** header. Repeating a request
with the same key returns the original action instead of creating a new one, so a client
can safely retry after a timeout. Interactive docs: `http://127.0.0.1:8200/docs`.

### Simulated exchange (CSV for verification)

`SimulatedExchange` only **records** what is dispatched. Each action becomes one row in
`data/exchange_dispatches.csv`:

| Column | Meaning |
|---|---|
| `dispatched_at` | UTC time, microseconds |
| `monotonic_ns` | `time.perf_counter_ns()`, the same high-resolution clock the limiter uses. Use this column to check the limit. |
| `action_id`, `action` | Action id and `PLACE` / `MODIFY` / `CANCEL` |
| `order_id`, `instrument`, `side`, `quantity`, `price` | The order as sent |

Rows are written under a lock and `fsync`ed, so the file is in dispatch order and
survives a crash. `max_in_window(times_ns, window)` in the same module returns the largest
number of dispatches in any rolling window. The tests and the load-test script use it to
check the limit.

---

## Quick start

Full details and troubleshooting are in [SETUP.md](SETUP.md).

| Topic | Details |
|---|---|
| **Python version** | **>= 3.12**, declared in `pyproject.toml` and `.python-version` in this folder |
| **Dependency installation** | `uv sync` from this folder (or `pip install -e . pytest httpx`). Runtime: `fastapi`, `uvicorn[standard]`, `pyyaml`. Dev: `pytest`, `httpx`. SQLite comes with Python. |
| **Environment setup** | No `.env` or secrets. All settings are in `config.yaml`: `server` (host, port), `limits` (`actions: 10`, `window_seconds: 1.0`, `workers: 10`), `storage` (SQLite file, CSV file). It is read from the current folder, and `data/` is created at startup. |
| **Run independently** | `uv run trade-order-executor`, which listens on `http://127.0.0.1:8200`. No other service is needed. |

```bash
cd "Trade Order Executor"
uv sync
uv run trade-order-executor                 # terminal 1: start the service
uv run python scripts/load_test.py          # terminal 2: concurrent burst + CSV check
```

---

## How to execute tests

From the `Trade Order Executor` folder:

```bash
uv run python tests/run_all_tests.py
# or a single file: uv run python tests/test_rate_limiter.py
```

| File | What it checks |
|---|---|
| `test_rate_limiter.py` | The first `limit` slots are immediate and the next waits a full window. The window is rolling, not fixed buckets. A slow in-flight action blocks the slot until it finishes. Seeded history delays the next slot. 8 threads × 4 slots never exceed the limit. |
| `test_dispatcher.py` | 4 placements + 3 modifications + 3 cancellations fit in one second, and the 11th action goes into the next. 5 concurrent producers sending 30 actions never exceed 10 per rolling second, each order's actions stay in order, and exactly 10 worker threads are used. An action on a cancelled order fails without being dispatched. |
| `test_recovery.py` | After a restart, queued actions are dispatched in their original order. A `DISPATCHED` action already in the CSV is completed, not sent again. One missing from the CSV is sent once. The rolling window carries over the restart. An idempotency key returns the existing action. |
| `test_api.py` | Place → modify → cancel end to end; 404, 409 and 422 cases; idempotency; a burst of 25 concurrent POSTs stays within the limit. |

The tests use temporary files, so they never touch `data/`, and they don't need the
service to be running. The suite takes about 12 seconds, because the rate-limit tests wait
for real one-second windows.

---

## Example output

**Load test:** 10 concurrent producers, each placing 2 orders, then modifying and
cancelling each one (60 actions):

```
$ uv run python scripts/load_test.py
60 actions accepted from 10 producers in 0.70s
all actions dispatched after 5.61s
dispatches recorded: 60
max dispatches in any rolling 1s window: 10
```

All 60 actions are accepted in under a second. They are then dispatched at the exchange
rate, 10 per second, so the run takes about 6 seconds.

**Crash test:** a burst of 150 actions, with the service force-killed (`Stop-Process -Force`)
partway through and then restarted. Result after the restart:

```
actions: [('COMPLETED', 150)]
csv rows: 150   duplicate action ids: 0
max dispatches in any rolling 1s window (wall clock):   10
max dispatches in any rolling 1s window (perf_counter): 10
```

**A single action:**

```
$ curl -s -X POST localhost:8200/orders -H "Content-Type: application/json" \
       -d '{"instrument":"NIFTY","side":"BUY","quantity":75,"price":26000.5}'
{"action_id":"dbc10031-2fca-4084-ad54-04957827d751","order_id":"cf6a4c81-8011-4014-99b3-5c8ae37741e1","status":"QUEUED"}

$ curl -s localhost:8200/actions/dbc10031-2fca-4084-ad54-04957827d751
{"id":"dbc10031-2fca-4084-ad54-04957827d751","type":"PLACE","order_id":"cf6a4c81-8011-4014-99b3-5c8ae37741e1",
 "quantity":75,"price":26000.5,"status":"COMPLETED","error":null,
 "created_at":"2026-12-02T17:42:55.330271+00:00","dispatched_at":"2026-12-02T17:42:55.344575+00:00",
 "completed_at":"2026-12-02T17:42:55.354574+00:00"}
```

**CSV:**

```
dispatched_at,monotonic_ns,action_id,action,order_id,instrument,side,quantity,price
2026-12-02T17:42:55.352575+00:00,8659293798300,dbc10031-2fca-4084-ad54-04957827d751,PLACE,cf6a4c81-8011-4014-99b3-5c8ae37741e1,NIFTY,BUY,75,26000.5
```

---

## Component responsibilities

| Component | File | Responsibility |
|---|---|---|
| API | `api/app.py`, `api/schemas.py` | Validates requests, saves the action, hands it to the dispatcher, returns 202. Maps `OrderNotFound` to 404 and `OrderClosed` to 409. Starts and stops the dispatcher with the app. |
| Store | `persistence/store.py` | `SqliteStore`: orders and actions tables, idempotency keys, status changes, pending actions for recovery, recent dispatch times for the limiter warm start. |
| Dispatcher | `services/dispatcher.py` | `OrderDispatcher`: the 10 lanes and worker threads, recovery on startup, a re-check of the order state before dispatch, and failure handling. |
| Rate limiter | `services/rate_limiter.py` | `SlidingWindowRateLimiter`: at most `limit` actions in any rolling `window`, safe across threads. |
| Exchange | `services/exchange.py` | `Exchange` protocol, the CSV-recording `SimulatedExchange`, plus `read_dispatches` and `max_in_window` to check the CSV. |
| Domain | `domain/orders.py` | `Order`, `Action`, their enums, and the `OrderNotFound` / `OrderClosed` errors. No framework code. |
| Config | `core/config.py`, `config.yaml` | Port, limit, window, number of workers and file paths. |
| Load test | `scripts/load_test.py` | Concurrent producers against the running service, then checks the CSV. |

---

## Important design decisions

### One limiter, one path to the exchange
Workers are the only code that calls the exchange, and they always go through
`limiter.slot()`. Whatever the action type and whatever the number of producers, every
dispatch is counted in the same window.

### A slot counts from when the action finishes
The limiter records when an action **finished** being sent, not when it was allowed to
start. A new slot opens only once the action 10 places earlier has finished and a full
window has passed since then. If one send is slow (a disk stall, or network latency to a
real exchange), it delays the next actions rather than letting 11 sends land inside one
second. The limiter's lock is held only to check and record a slot, so up to 10 sends still
run in parallel.

### High-resolution clock
On Windows, `time.monotonic()` only advances every **15.6 ms**. With it, gaps measured as
1.000 s were really as short as 0.993 s, which was enough for 11 actions in one rolling
second. The limiter and the CSV therefore use `time.perf_counter()` (100 ns resolution,
also monotonic).

### 10 reused worker threads with per-order lanes
A shared `ThreadPoolExecutor` would let a modify run on another thread before its
placement had finished. Hashing each order to a fixed lane keeps each order's actions in
sequence without extra locks. The threads are created once at startup and reused for every
action.

### 202 Accepted and polling
Under a burst, actions can wait several seconds for a slot. Returning 202 right after the
SQLite commit means producers aren't blocked, HTTP connections aren't held open, and a
client that disconnects can still find out what happened.

### SQLite for persistence
SQLite is part of Python's standard library, needs no server, and keeps the service
independently runnable. It uses WAL mode with `synchronous=FULL`, and each operation opens
a short-lived connection, so the API threads and the 10 workers write safely.

### Crash recovery
| Crash point | What happens |
|---|---|
| Before the SQLite commit | The client gets no 202 and retries. The `Idempotency-Key` prevents a duplicate if the first attempt had in fact committed. |
| `QUEUED` | Dispatched after restart, in the original order. |
| `DISPATCHED` | Checked against the exchange (`was_dispatched`; the simulator reads its CSV). If the action is already there it is marked completed, otherwise it is sent. Each action reaches the exchange once. |
| Within the last second of dispatches | `limiter.seed()` loads the last 10 dispatch times from SQLite, so the first actions after a restart still respect the window. |

### Order state is checked twice
The API rejects an action on an unknown order (404) or a cancelled one (409). The worker
checks again just before dispatch, because an earlier queued cancel may have been
dispatched in the meantime. An action that fails this check is marked `FAILED` and doesn't
use a rate-limit slot.

---

## Trade-offs

### Alternatives considered

| Decision | Chosen | Alternative | Why the choice |
|---|---|---|---|
| Queueing and transport | In-process lanes + SQLite | **Kafka** / RabbitMQ | A broker buffers load but doesn't enforce a rate: the consumer would still need this limiter. It also adds infrastructure, so the service would no longer be independently runnable. |
| Persistence | SQLite (file) | Redis | Redis needs a server. Its benefit, a limiter shared by several instances, isn't needed for one executor per exchange connection. |
| Persistence | SQLite (file) | In-memory only | Simpler and faster, but every queued action is lost on a crash. |
| Rate-limit algorithm | Sliding window (exact log of the last 10) | Token bucket | A token bucket allows bursts and only averages 10/s. It can let 11+ actions into one rolling second, which breaks the exchange rule. |
| Rate-limit algorithm | Sliding window | Fixed one-second buckets | Allows up to 20 in a rolling second: 10 at the end of one bucket and 10 at the start of the next. |
| Slot timestamp | When the send **finishes** | When the slot is granted | Recording the grant time is simpler, but a slow send could then arrive inside the next action's window. Finish time is strict, at the cost of slightly lower throughput when sends are slow. |
| Scheduling | 10 per-order lanes | One shared FIFO pool | A shared pool is strictly FIFO globally, but a modify could overtake its placement. Lanes keep per-order order, but one slow order delays the other orders on its lane. |
| Client response | 202 + polling | Wait for the result | Waiting is simpler for the client, but holds connections open for seconds during a burst. |
| Excess actions | Queue indefinitely | Reject (429) or time out | Rejecting keeps latency bounded but pushes retries onto every producer. Queueing never drops an order, but a huge burst means long waits. |
| Delivery | At-least-once dispatch + reconciliation | At-most-once | At-most-once could lose an action that crashed mid-send. Reconciling with `was_dispatched` gives effectively-once delivery, provided the exchange can be queried by `action_id` (client order id). |
| Durability | `synchronous=FULL` + `fsync` per CSV row | Asynchronous writes | Survives an OS or power crash, at about 4 disk syncs per action. That is negligible at 10 actions per second. |

### Known limitations

- **Single process.** The limit is enforced inside one process. Two instances against the
  same exchange account would together exceed it. A shared limiter (for example a Redis
  sorted set with a Lua script) would be needed to scale out.
- **Lane head-of-line blocking.** If many actions for one order queue up, other orders that
  hash to the same lane wait behind them. With 10 lanes and a global 10/s limit, the effect
  is small.
- **The simulator's `was_dispatched` uses the CSV.** A real exchange integration has to
  provide an equivalent lookup by client order id, or crash recovery falls back to
  at-least-once.
- **Unbounded backlog.** There is no back-pressure. `GET /health` shows `pending_actions`,
  but the service doesn't refuse new work.

---

## Performance considerations

- **The exchange limit sets the throughput.** About 10 actions per second, whatever the
  number of producers. Accepting requests is not limited: the load test accepted 60 actions
  in 0.7 s.
- **No busy waiting.** Idle workers block on `Queue.get()`. A worker waiting for a slot
  sleeps on `Condition.wait(timeout)` until exactly when the oldest slot expires, and is
  woken early when a slot it depends on finishes.
- **Short critical section.** The limiter lock covers only a deque check and an append. The
  SQLite writes and the CSV `fsync` happen outside it, so up to 10 sends run in parallel.
- **Separate thread pools.** The endpoints are plain `def` functions, so FastAPI runs the
  SQLite inserts in its own threadpool. A long queue never blocks request handling.
- **Cost per action.** About three SQLite commits and one CSV `fsync`. At 10 actions per
  second this is far below what the disk can handle.
- **Backlog clears linearly.** A burst of N actions takes about N/10 seconds to dispatch.
- **Accurate timing on Windows.** Using `perf_counter` avoids the 15.6 ms steps of
  `monotonic`, so waits end within microseconds of the true window boundary rather than up
  to 15.6 ms early.

---

## Project layout

```
Trade Order Executor/
├── .python-version
├── config.yaml
├── pyproject.toml
├── README.md
├── SETUP.md
├── scripts/load_test.py
├── src/trade_order_executor/
│   ├── __main__.py               # entry point: trade-order-executor
│   ├── api/app.py, schemas.py    # FastAPI endpoints and request models
│   ├── core/config.py            # config.yaml loader
│   ├── domain/orders.py          # Order, Action, enums, errors
│   ├── persistence/store.py      # SqliteStore
│   └── services/
│       ├── dispatcher.py         # 10 lanes + worker threads, recovery
│       ├── exchange.py           # SimulatedExchange (CSV) + max_in_window
│       └── rate_limiter.py       # SlidingWindowRateLimiter
├── tests/
│   ├── conftest.py
│   ├── run_all_tests.py
│   ├── test_api.py
│   ├── test_dispatcher.py
│   ├── test_rate_limiter.py
│   └── test_recovery.py
└── data/                         # created at runtime, git-ignored
    ├── executor.db
    └── exchange_dispatches.csv
```
