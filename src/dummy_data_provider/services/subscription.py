from datetime import datetime

from ..domain.models import Tick
from .factory import GeneratorFactory, UnknownSymbol


class SubscriptionResult:
    def __init__(self):
        self.accepted: list[str] = []
        self.rejected: list[str] = []


class ConnectionSession:
    def __init__(self, factory: GeneratorFactory):
        self._factory = factory
        self._generators = {}

    def subscribe(self, symbols: list[str]) -> SubscriptionResult:
        result = SubscriptionResult()
        for symbol in symbols:
            key = symbol.upper().strip()
            if key in self._generators:
                result.accepted.append(key)
                continue
            try:
                self._generators[key] = self._factory.create(key)
                result.accepted.append(key)
            except UnknownSymbol:
                result.rejected.append(symbol)
        return result

    def unsubscribe(self, symbols: list[str]) -> list[str]:
        removed = []
        for symbol in symbols:
            key = symbol.upper().strip()
            if self._generators.pop(key, None) is not None:
                removed.append(key)
        return removed

    def collect_ticks(self, now: datetime) -> list[Tick]:
        return [generator.next_tick(now) for generator in self._generators.values()]

    @property
    def is_empty(self) -> bool:
        return not self._generators
