from datetime import datetime, timezone

import pytest

from live_market_data.config import UpstreamConfig
from live_market_data.logger import Logger
from live_market_data.ticks import TickGuard
from live_market_data.upstream import UpstreamConsumer

NOW = datetime(2026, 12, 1, 9, 30, 0, tzinfo=timezone.utc)


@pytest.fixture
def guard(tmp_path):
    return TickGuard(Logger("test-guard", str(tmp_path / "g.log")), clock=lambda: NOW)


def _raw(timestamp="2026-12-01T09:15:00.125Z", ltp=26000.5, ltq=25, instrument="NIFTY"):
    return {"instrument": instrument, "timestamp": timestamp, "ltp": ltp, "ltq": ltq}


def test_valid_tick_is_normalised_to_utc(guard):
    tick = guard.check(_raw())
    assert tick.instrument == "NIFTY"
    assert tick.timestamp == datetime(2026, 12, 1, 9, 15, 0, 125000, tzinfo=timezone.utc)
    assert tick.ltp == 26000.5 and tick.ltq == 25

    shifted = guard.check(_raw(timestamp="2026-12-01T14:46:00+05:30", instrument="SENSEX"))
    assert shifted.timestamp == datetime(2026, 12, 1, 9, 16, tzinfo=timezone.utc)


def test_payload_round_trips(guard):
    tick = guard.check(_raw())
    assert tick.to_payload() == _raw()


def test_exact_duplicate_is_rejected(guard):
    assert guard.check(_raw()) is not None
    assert guard.check(_raw()) is None
    assert guard.rejected_counts()["duplicate"] == 1


def test_same_timestamp_different_trade_is_accepted(guard):
    assert guard.check(_raw(ltp=26000.5)) is not None
    assert guard.check(_raw(ltp=26001.0)) is not None
    assert guard.rejected_counts()["duplicate"] == 0


def test_out_of_order_tick_is_rejected(guard):
    assert guard.check(_raw(timestamp="2026-12-01T09:15:05Z")) is not None
    assert guard.check(_raw(timestamp="2026-12-01T09:15:04Z")) is None
    assert guard.rejected_counts()["out_of_order"] == 1


def test_sequence_is_tracked_per_instrument(guard):
    assert guard.check(_raw(timestamp="2026-12-01T09:15:05Z")) is not None
    assert guard.check(_raw(timestamp="2026-12-01T09:15:01Z", instrument="SENSEX")) is not None


@pytest.mark.parametrize(
    "timestamp, reason",
    [
        (None, "bad_timestamp"),
        (1733044500, "bad_timestamp"),
        ("not-a-time", "bad_timestamp"),
        ("2026-13-01T09:15:00Z", "bad_timestamp"),
        ("2026-12-01T09:15:00", "bad_timestamp"),
        ("2026-12-01T09:30:06Z", "future_timestamp"),
        ("2099-01-01T00:00:00Z", "future_timestamp"),
    ],
)
def test_defective_timestamps_are_rejected(guard, timestamp, reason):
    assert guard.check(_raw(timestamp=timestamp)) is None
    assert guard.rejected_counts()[reason] == 1


def test_small_future_skew_is_tolerated(guard):
    assert guard.check(_raw(timestamp="2026-12-01T09:30:04Z")) is not None


@pytest.mark.parametrize(
    "field, value, reason",
    [
        ("instrument", "", "bad_instrument"),
        ("instrument", None, "bad_instrument"),
        ("ltp", "26000", "bad_price"),
        ("ltp", 0, "bad_price"),
        ("ltp", -5.0, "bad_price"),
        ("ltp", float("nan"), "bad_price"),
        ("ltp", True, "bad_price"),
        ("ltq", -1, "bad_quantity"),
        ("ltq", 2.5, "bad_quantity"),
        ("ltq", None, "bad_quantity"),
    ],
)
def test_defective_fields_are_rejected(guard, field, value, reason):
    raw = _raw()
    raw[field] = value
    assert guard.check(raw) is None
    assert guard.rejected_counts()[reason] == 1


def test_rejected_tick_does_not_advance_sequence(guard):
    assert guard.check(_raw(timestamp="2099-01-01T00:00:00Z")) is None
    assert guard.check(_raw(timestamp="2026-12-01T09:15:00Z")) is not None


def test_dispatch_survives_bad_frames_and_handler_errors(tmp_path):
    received = []

    def handler(message):
        received.append(message)
        if message["instrument"] == "BOOM":
            raise RuntimeError("handler bug")

    config = UpstreamConfig("ws://x", ["NIFTY"], 0, 3)
    consumer = UpstreamConsumer(config, Logger("test-dispatch", str(tmp_path / "d.log")), handler)

    consumer._dispatch("not json")
    consumer._dispatch("[1, 2, 3]")
    consumer._dispatch('{"type": "ack"}')
    consumer._dispatch('{"instrument": "BOOM"}')
    consumer._dispatch('{"instrument": "NIFTY"}')

    assert [m["instrument"] for m in received] == ["BOOM", "NIFTY"]


def main() -> int:
    return pytest.main([__file__, "-v", "-W", "ignore::pytest.PytestAssertRewriteWarning"])


if __name__ == "__main__":
    raise SystemExit(main())
