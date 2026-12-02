from dataclasses import dataclass
from pathlib import Path

import yaml

DEFAULT_CONFIG_PATH = "config.yaml"


@dataclass(frozen=True)
class ServerConfig:
    host: str
    port: int


@dataclass(frozen=True)
class LimitsConfig:
    actions: int
    window_seconds: float
    workers: int


@dataclass(frozen=True)
class StorageConfig:
    database: str
    dispatch_log: str


@dataclass(frozen=True)
class AppConfig:
    server: ServerConfig
    limits: LimitsConfig
    storage: StorageConfig


def load_config(path: str | Path = DEFAULT_CONFIG_PATH) -> AppConfig:
    raw = yaml.safe_load(Path(path).read_text(encoding="utf-8")) or {}

    server = raw.get("server", {})
    limits = raw.get("limits", {})
    storage = raw.get("storage", {})

    return AppConfig(
        server=ServerConfig(
            host=server.get("host", "127.0.0.1"),
            port=int(server.get("port", 8200)),
        ),
        limits=LimitsConfig(
            actions=int(limits.get("actions", 10)),
            window_seconds=float(limits.get("window_seconds", 1.0)),
            workers=int(limits.get("workers", 10)),
        ),
        storage=StorageConfig(
            database=storage.get("database", "data/executor.db"),
            dispatch_log=storage.get("dispatch_log", "data/exchange_dispatches.csv"),
        ),
    )
