from dataclasses import dataclass
from pathlib import Path

import yaml

DEFAULT_CONFIG_PATH = "config.yaml"


@dataclass(frozen=True)
class UpstreamConfig:
    url: str
    instruments: list[str]
    reconnect_seconds: float
    max_retries: int


@dataclass(frozen=True)
class ServerConfig:
    host: str
    port: int


@dataclass(frozen=True)
class LoggingConfig:
    file: str
    level: str


@dataclass(frozen=True)
class StorageConfig:
    root: str
    history: int


@dataclass(frozen=True)
class AppConfig:
    upstream: UpstreamConfig
    server: ServerConfig
    logging: LoggingConfig
    storage: StorageConfig


def load_config(path: str | Path = DEFAULT_CONFIG_PATH) -> AppConfig:
    raw = yaml.safe_load(Path(path).read_text(encoding="utf-8")) or {}

    upstream = raw["upstream"]
    server = raw["server"]
    logging = raw.get("logging", {})
    storage = raw.get("storage", {})

    return AppConfig(
        upstream=UpstreamConfig(
            url=upstream["url"],
            instruments=list(upstream.get("instruments", [])),
            reconnect_seconds=float(upstream.get("reconnect_seconds", 3)),
            max_retries=int(upstream.get("max_retries", 3)),
        ),
        server=ServerConfig(
            host=server.get("host", "127.0.0.1"),
            port=int(server.get("port", 8100)),
        ),
        logging=LoggingConfig(
            file=logging.get("file", "logs/upstream.log"),
            level=logging.get("level", "INFO"),
        ),
        storage=StorageConfig(
            root=storage.get("root", "cache"),
            history=int(storage.get("history", 10)),
        ),
    )
