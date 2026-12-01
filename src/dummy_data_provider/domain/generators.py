import random
from abc import ABC, abstractmethod
from datetime import datetime

from .models import Tick
from .symbols import INDICES, IndexSpec, OptionTicker


class TickGenerator(ABC):
    def __init__(self, symbol: str):
        self.symbol = symbol

    @abstractmethod
    def next_tick(self, now: datetime) -> Tick:
        ...


class RandomWalkGenerator(TickGenerator):
    def __init__(
        self,
        symbol: str,
        base_price: float,
        volatility: float,
        tick_size: float,
        qty_range: tuple[int, int],
        floor: float = 0.0,
    ):
        super().__init__(symbol)
        self._base = base_price
        self._price = base_price
        self._volatility = volatility
        self._tick_size = tick_size
        self._qty_range = qty_range
        self._floor = floor

    def next_tick(self, now: datetime) -> Tick:
        shock = random.gauss(0.0, self._volatility)
        reversion = 0.02 * (self._base - self._price) / self._base
        self._price *= 1.0 + shock + reversion
        self._price = max(self._price, self._floor)

        return Tick(
            instrument=self.symbol,
            timestamp=now,
            ltp=self._round_to_tick(self._price),
            ltq=random.randint(*self._qty_range),
        )

    def _round_to_tick(self, price: float) -> float:
        return round(round(price / self._tick_size) * self._tick_size, 2)


class IndexGenerator(RandomWalkGenerator):
    def __init__(self, spec: IndexSpec):
        super().__init__(
            symbol=spec.name,
            base_price=spec.base_price,
            volatility=spec.volatility,
            tick_size=spec.tick_size,
            qty_range=(spec.min_qty, spec.max_qty),
        )


class OptionGenerator(RandomWalkGenerator):
    def __init__(self, ticker: OptionTicker):
        premium = self._seed_premium(ticker)
        super().__init__(
            symbol=ticker.symbol,
            base_price=premium,
            volatility=0.02,
            tick_size=0.05,
            qty_range=(15, 400),
            floor=0.05,
        )

    @staticmethod
    def _seed_premium(ticker: OptionTicker) -> float:
        spot = INDICES[ticker.underlying].base_price
        if ticker.is_call:
            intrinsic = max(0.0, spot - ticker.strike)
        else:
            intrinsic = max(0.0, ticker.strike - spot)
        time_value = 0.004 * spot + random.uniform(10.0, 40.0)
        return round(intrinsic + time_value, 2)
