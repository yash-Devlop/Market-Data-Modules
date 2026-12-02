import threading
from collections import defaultdict

import pytest
from conftest import wait_until

from trade_order_executor.domain.orders import ActionStatus, ActionType, OrderStatus, Side
from trade_order_executor.services.exchange import max_in_window, read_dispatches

SECOND_NS = 1_000_000_000


def _place(store, instrument="NIFTY"):
    action, _ = store.enqueue_place(instrument, Side.BUY, 75, 26000.5)
    return action


def _all_done(store):
    return lambda: store.pending_count() == 0


def test_mixed_actions_share_one_limit(store, paths, start_dispatcher):
    orders = [_place(store) for _ in range(4)]
    actions = list(orders)
    actions += [store.enqueue_action(ActionType.MODIFY, o.order_id, price=26001.0)[0] for o in orders[:3]]
    actions += [store.enqueue_action(ActionType.CANCEL, o.order_id)[0] for o in orders[1:]]
    actions.append(_place(store, "SENSEX"))

    start_dispatcher()
    wait_until(_all_done(store))

    assert all(store.get_action(a.id).status is ActionStatus.COMPLETED for a in actions)

    times = sorted(int(row["monotonic_ns"]) for row in read_dispatches(paths[1]))
    assert len(times) == 11
    assert times[9] - times[0] < SECOND_NS
    assert times[10] - times[0] >= SECOND_NS
    assert max_in_window(times) == 10


def test_concurrent_producers_respect_limit_and_order(store, paths, start_dispatcher):
    dispatcher = start_dispatcher()

    def producer():
        for _ in range(2):
            placed = _place(store)
            dispatcher.submit(placed)
            dispatcher.submit(store.enqueue_action(ActionType.MODIFY, placed.order_id, quantity=50)[0])
            dispatcher.submit(store.enqueue_action(ActionType.CANCEL, placed.order_id)[0])

    producers = [threading.Thread(target=producer) for _ in range(5)]
    for thread in producers:
        thread.start()
    for thread in producers:
        thread.join()
    wait_until(_all_done(store))

    rows = read_dispatches(paths[1])
    assert len(rows) == 30
    assert max_in_window([int(row["monotonic_ns"]) for row in rows]) == 10

    sequence = defaultdict(list)
    for row in rows:
        sequence[row["order_id"]].append(row["action"])
    assert all(actions == ["PLACE", "MODIFY", "CANCEL"] for actions in sequence.values())
    assert all(store.get_order(oid).status is OrderStatus.CANCELLED for oid in sequence)

    workers = {t.name for t in threading.enumerate() if t.name.startswith("dispatch-")}
    assert len(workers) == 10


def test_action_on_cancelled_order_fails_without_dispatch(store, paths, start_dispatcher):
    placed = _place(store)
    cancel = store.enqueue_action(ActionType.CANCEL, placed.order_id)[0]
    late_modify = store.enqueue_action(ActionType.MODIFY, placed.order_id, price=1.0)[0]

    start_dispatcher()
    wait_until(_all_done(store))

    assert store.get_action(late_modify.id).status is ActionStatus.FAILED
    assert len(read_dispatches(paths[1])) == 2


def main() -> int:
    return pytest.main([__file__, "-v"])


if __name__ == "__main__":
    raise SystemExit(main())
