from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any


@dataclass
class RunConfig:
    base_url: str
    ws_url: str
    symbol: str
    stream_mode: str = "kline"
    interval: str = "1m"
    api_key: str = ""
    api_secret: str = ""
    recv_window_ms: int = 5000
    ws_timeout_seconds: float = 35.0
    ws_reconnect_max_seconds: float = 30.0
    queue_maxsize: int = 4096
    queue_offer_timeout_seconds: float = 0.25
    pending_poll_seconds: float = 1.0
    health_host: str = "127.0.0.1"
    health_port: int = 9109


@dataclass
class BrokerConfig:
    adapter: str = "chronos_simulator"


@dataclass
class ChronosConfig:
    enabled: bool = False
    ingest_path: str = "/api/v1/live/telemetry"
    publish_interval_seconds: float = 2.0
    timeout_seconds: float = 8.0


@dataclass
class LoggingConfig:
    enabled: bool = False
    directory: str = "./logs"
    file_name: str = "pulse-runtime.log"
    max_bytes: int = 10 * 1024 * 1024
    backup_count: int = 8
    level: str = "INFO"


@dataclass
class AppConfig:
    run: RunConfig
    strategy_name: str
    strategy: dict[str, Any]
    strategy_paths: list[str]
    broker: BrokerConfig
    chronos: ChronosConfig
    logging: LoggingConfig

    @property
    def platform(self) -> ChronosConfig:
        # Backward-compatible alias for older call sites.
        return self.chronos


class ConfigError(RuntimeError):
    pass


def _require_str(payload: dict[str, Any], key: str) -> str:
    value = payload.get(key)
    if not isinstance(value, str) or not value.strip():
        raise ConfigError(f"config field '{key}' is required and must be a non-empty string")
    return value.strip()


def _coerce_int(payload: dict[str, Any], key: str, default: int) -> int:
    value = payload.get(key, default)
    try:
        return int(value)
    except (TypeError, ValueError) as exc:
        raise ConfigError(f"config field '{key}' must be int") from exc


def _coerce_float(payload: dict[str, Any], key: str, default: float) -> float:
    value = payload.get(key, default)
    try:
        return float(value)
    except (TypeError, ValueError) as exc:
        raise ConfigError(f"config field '{key}' must be number") from exc


def load_json_config(path: str | Path) -> AppConfig:
    raw = Path(path).read_text(encoding="utf-8")
    payload = json.loads(raw)
    if not isinstance(payload, dict):
        raise ConfigError("config root must be an object")

    run_payload = payload.get("run", {})
    if not isinstance(run_payload, dict):
        raise ConfigError("config.run must be an object")

    strategy_payload = payload.get("strategy", {})
    if not isinstance(strategy_payload, dict):
        raise ConfigError("config.strategy must be an object")
    strategy_paths_payload = payload.get("strategy_paths", [])
    if not isinstance(strategy_paths_payload, list):
        raise ConfigError("config.strategy_paths must be an array of strings")
    broker_payload = payload.get("broker", {})
    if not isinstance(broker_payload, dict):
        raise ConfigError("config.broker must be an object")
    chronos_payload = payload.get("chronos")
    if chronos_payload is not None and not isinstance(chronos_payload, dict):
        raise ConfigError("config.chronos must be an object")

    platform_payload = payload.get("platform", {})
    if not isinstance(platform_payload, dict):
        raise ConfigError("config.platform must be an object")
    logging_payload = payload.get("logging", {})
    if logging_payload is None:
        logging_payload = {}
    if not isinstance(logging_payload, dict):
        raise ConfigError("config.logging must be an object")

    # Backward-compatible alias:
    # - prefer "chronos" (new naming)
    # - fallback to "platform" (legacy naming)
    integration_payload = chronos_payload if chronos_payload is not None else platform_payload

    run = RunConfig(
        base_url=_require_str(run_payload, "base_url"),
        ws_url=_require_str(run_payload, "ws_url"),
        symbol=_require_str(run_payload, "symbol"),
        stream_mode=str(run_payload.get("stream_mode", "kline")),
        interval=str(run_payload.get("interval", "1m")),
        api_key=str(run_payload.get("api_key", "")),
        api_secret=str(run_payload.get("api_secret", "")),
        recv_window_ms=_coerce_int(run_payload, "recv_window_ms", 5000),
        ws_timeout_seconds=_coerce_float(run_payload, "ws_timeout_seconds", 35.0),
        ws_reconnect_max_seconds=_coerce_float(run_payload, "ws_reconnect_max_seconds", 30.0),
        queue_maxsize=_coerce_int(run_payload, "queue_maxsize", 4096),
        queue_offer_timeout_seconds=_coerce_float(run_payload, "queue_offer_timeout_seconds", 0.25),
        pending_poll_seconds=_coerce_float(run_payload, "pending_poll_seconds", 1.0),
        health_host=str(run_payload.get("health_host", "127.0.0.1")),
        health_port=_coerce_int(run_payload, "health_port", 9109),
    )

    strategy_name = str(payload.get("strategy_name", "ema_cross")).strip() or "ema_cross"
    strategy = dict(strategy_payload)
    strategy_paths: list[str] = []
    for idx, raw_value in enumerate(strategy_paths_payload):
        if not isinstance(raw_value, str) or not raw_value.strip():
            raise ConfigError(
                f"config.strategy_paths[{idx}] must be a non-empty string"
            )
        strategy_paths.append(raw_value.strip())
    broker_adapter = str(broker_payload.get("adapter", "chronos_simulator")).strip().lower()
    if not broker_adapter:
        raise ConfigError("config.broker.adapter must be a non-empty string")

    chronos = ChronosConfig(
        enabled=bool(integration_payload.get("enabled", False)),
        ingest_path=str(integration_payload.get("ingest_path", "/api/v1/live/telemetry")),
        publish_interval_seconds=_coerce_float(integration_payload, "publish_interval_seconds", 2.0),
        timeout_seconds=_coerce_float(integration_payload, "timeout_seconds", 8.0),
    )

    logging = LoggingConfig(
        enabled=bool(logging_payload.get("enabled", False)),
        directory=str(logging_payload.get("directory", "./logs")).strip() or "./logs",
        file_name=str(logging_payload.get("file_name", "pulse-runtime.log")).strip()
        or "pulse-runtime.log",
        max_bytes=max(1, _coerce_int(logging_payload, "max_bytes", 10 * 1024 * 1024)),
        backup_count=max(1, _coerce_int(logging_payload, "backup_count", 8)),
        level=str(logging_payload.get("level", "INFO")).strip().upper() or "INFO",
    )

    return AppConfig(
        run=run,
        strategy_name=strategy_name,
        strategy=strategy,
        strategy_paths=strategy_paths,
        broker=BrokerConfig(adapter=broker_adapter),
        chronos=chronos,
        logging=logging,
    )
