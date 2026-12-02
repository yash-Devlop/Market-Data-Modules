from ..domain.generators import IndexGenerator, OptionGenerator, TickGenerator
from ..domain.symbols import INDICES, parse_option_ticker


class UnknownSymbol(Exception):
    pass


class GeneratorFactory:
    def create(self, symbol: str) -> TickGenerator:
        key = symbol.upper().strip()

        spec = INDICES.get(key)
        if spec is not None:
            return IndexGenerator(spec)

        try:
            ticker = parse_option_ticker(key)
        except ValueError as exc:
            raise UnknownSymbol(key) from exc

        return OptionGenerator(ticker)
