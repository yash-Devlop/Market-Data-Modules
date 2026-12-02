import asyncio

import pytest

from live_market_data.config import UpstreamConfig, load_config
from live_market_data.logger import Logger
from live_market_data.upstream import UpstreamConnectionError, UpstreamConsumer


def test_load_config(tmp_path):
    path = tmp_path / "config.yaml"
    path.write_text(
        "upstream:\n"
        "  url: ws://localhost:9999/ws\n"
        "  instruments: [NIFTY, SENSEX]\n"
        "  reconnect_seconds: 1\n"
        "  max_retries: 5\n"
        "server:\n"
        "  host: 0.0.0.0\n"
        "  port: 8100\n"
        "logging:\n"
        "  file: logs/custom.log\n"
        "  level: DEBUG\n",
        encoding="utf-8",
    )

    config = load_config(path)
    assert config.upstream.url == "ws://localhost:9999/ws"
    assert config.upstream.instruments == ["NIFTY", "SENSEX"]
    assert config.upstream.max_retries == 5
    assert config.server.port == 8100
    assert config.logging.file == "logs/custom.log"
    assert config.logging.level == "DEBUG"


def test_load_config_logging_defaults(tmp_path):
    path = tmp_path / "config.yaml"
    path.write_text(
        "upstream:\n"
        "  url: ws://localhost:9999/ws\n"
        "server:\n"
        "  host: 0.0.0.0\n"
        "  port: 8100\n",
        encoding="utf-8",
    )

    config = load_config(path)
    assert config.upstream.max_retries == 3
    assert config.logging.file == "logs/upstream.log"
    assert config.logging.level == "INFO"
    assert config.storage.root == "cache"
    assert config.storage.history == 10


def test_connect_raises_after_retries(tmp_path, monkeypatch):
    attempts = 0

    async def failing_connect(url):
        nonlocal attempts
        attempts += 1
        raise ConnectionRefusedError("refused")

    monkeypatch.setattr("live_market_data.upstream.websockets.connect", failing_connect)

    config = UpstreamConfig(
        url="ws://localhost:9999/ws",
        instruments=["NIFTY"],
        reconnect_seconds=0,
        max_retries=3,
    )
    logger = Logger("test-upstream", str(tmp_path / "u.log"))
    consumer = UpstreamConsumer(config, logger)

    with pytest.raises(UpstreamConnectionError):
        asyncio.run(consumer.connect())

    assert attempts == 3
    assert consumer.is_connected is False


def test_logger_writes_file(tmp_path):
    log_file = tmp_path / "u.log"
    logger = Logger("test-writes", str(log_file))

    logger.info("hello %s", "world")

    assert log_file.exists()
    assert "hello world" in log_file.read_text(encoding="utf-8")


def main() -> int:
    return pytest.main([__file__, "-v", "-W", "ignore::pytest.PytestAssertRewriteWarning"])


if __name__ == "__main__":
    raise SystemExit(main())
