from datetime import datetime

import pytest
from conftest import wait_until

from trade_order_executor.domain.orders import ActionStatus, ActionType, Side
from trade_order_executor.persistence.store import SqliteStore
from trade_order_executor.services.exchange import SimulatedExchange, read_dispatches


def _place(store):
    action, _ = store.enqueue_place("NIFTY", Side.SELL, 25, 100.0)
    return action


def _rows_for(paths, action_id):
    return [row for row in read_dispatches(paths[1]) if row["action_id"] == action_id]


def test_queued_actions_are_dispatched_in_order_after_restart(store, paths, start_dispatcher):
    placed = _place(store)
    modify = store.enqueue_action(ActionType.MODIFY, placed.order_id, quantity=10)[0]
    cancel = store.enqueue_action(ActionType.CANCEL, placed.order_id)[0]

    start_dispatcher()
    wait_until(lambda: store.pending_count() == 0)

    assert [row["action_id"] for row in read_dispatches(paths[1])] == [placed.id, modify.id, cancel.id]


def test_dispatched_action_already_at_exchange_is_not_resent(store, paths, start_dispatcher):
    placed = _place(store)
    store.mark_dispatched(placed.id)
    SimulatedExchange(paths[1]).dispatch(placed, store.get_order(placed.order_id))

    start_dispatcher()
    wait_until(lambda: store.pending_count() == 0)

    assert store.get_action(placed.id).status is ActionStatus.COMPLETED
    assert len(_rows_for(paths, placed.id)) == 1


def test_dispatched_action_missing_at_exchange_is_sent_once(store, paths, start_dispatcher):
    placed = _place(store)
    store.mark_dispatched(placed.id)

    start_dispatcher()
    wait_until(lambda: store.pending_count() == 0)

    assert len(_rows_for(paths, placed.id)) == 1


def test_rolling_window_survives_restart(store, paths, start_dispatcher):
    before_crash = []
    for _ in range(10):
        action = _place(store)
        store.mark_dispatched(action.id)
        store.complete(action)
        before_crash.append(datetime.fromisoformat(store.get_action(action.id).completed_at))
    late = _place(store)

    start_dispatcher()
    wait_until(lambda: store.pending_count() == 0)

    sent_at = datetime.fromisoformat(_rows_for(paths, late.id)[0]["dispatched_at"])
    assert (sent_at - before_crash[0]).total_seconds() >= 0.99


def test_idempotency_key_returns_existing_action(paths):
    store = SqliteStore(paths[0])
    first, created = store.enqueue_place("NIFTY", Side.BUY, 1, 1.0, request_key="abc")
    again, created_again = store.enqueue_place("NIFTY", Side.BUY, 1, 1.0, request_key="abc")

    assert created and not created_again
    assert again.id == first.id
    assert store.pending_count() == 1


def main() -> int:
    return pytest.main([__file__, "-v"])


if __name__ == "__main__":
    raise SystemExit(main())
