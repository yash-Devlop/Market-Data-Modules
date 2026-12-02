from pathlib import Path

import pytest

TESTS_DIR = Path(__file__).parent


def main() -> int:
    return pytest.main([str(TESTS_DIR), "-v"])


if __name__ == "__main__":
    raise SystemExit(main())
