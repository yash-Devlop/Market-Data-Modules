from datetime import date, datetime, timezone

import pytest

from dummy_data_provider.domain.symbols import parse_option_ticker
from dummy_data_provider.services.factory import GeneratorFactory, UnknownSymbol


def test_parse_option_ticker():
    ticker = parse_option_ticker("NIFTY01DEC2626000CE")
    assert ticker.underlying == "NIFTY"
    assert ticker.expiry == date(2026, 12, 1)
    assert ticker.strike == 26000
    assert ticker.right == "CE"
    assert ticker.is_call


def test_parse_option_ticker_rejects_garbage():
    with pytest.raises(ValueError):
        parse_option_ticker("NOT_A_TICKER")


def test_factory_builds_index_generator():
    tick = GeneratorFactory().create("nifty").next_tick(datetime.now(timezone.utc))
    assert tick.instrument == "NIFTY"
    assert 20000 < tick.ltp < 32000
    assert tick.ltq > 0


def test_factory_builds_option_generator():
    tick = GeneratorFactory().create("NIFTY01DEC2626000CE").next_tick(datetime.now(timezone.utc))
    assert tick.instrument == "NIFTY01DEC2626000CE"
    assert tick.ltp >= 0.05


def test_factory_rejects_unknown_symbol():
    with pytest.raises(UnknownSymbol):
        GeneratorFactory().create("FOO")


def main() -> int:
    return pytest.main([__file__, "-v", "-W", "ignore::pytest.PytestAssertRewriteWarning"])


if __name__ == "__main__":
    raise SystemExit(main())
