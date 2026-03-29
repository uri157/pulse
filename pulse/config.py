from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any


@dataclass
class RunConfig:
    base_url: str
    ws_url: str
    session_id: str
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
    session_poll_seconds: float = 4.0
    auto_start_session: bool = False
    stop_on_session_end: bool = True
    health_host: str = "127.0.0.1"
    health_port: int = 9109
    bot_id_hint: str | None = None


@dataclass
class PlatformConfig:
    enabled: bool = False
    ingest_path: str = "/api/v1/live/telemetry"
    publish_interval_seconds: float = 2.0
    timeout_seconds: float = 8.0


@dataclass
class AppConfig:
    run: RunConfig
    strategy_name: str
    strategy: dict[str, Any]
    strategy_paths: list[str]
    platform: PlatformConfig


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
    platform_payload = payload.get("platform", {})
    if not isinstance(platform_payload, dict):
        raise ConfigError("config.platform must be an object")

    run = RunConfig(
        base_url=_require_str(run_payload, "base_url"),
        ws_url=_require_str(run_payload, "ws_url"),
        session_id=_require_str(run_payload, "session_id"),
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
        session_poll_seconds=_coerce_float(run_payload, "session_poll_seconds", 4.0),
        auto_start_session=bool(run_payload.get("auto_start_session", False)),
        stop_on_session_end=bool(run_payload.get("stop_on_session_end", True)),
        health_host=str(run_payload.get("health_host", "127.0.0.1")),
        health_port=_coerce_int(run_payload, "health_port", 9109),
        bot_id_hint=(
            str(run_payload["bot_id_hint"]).strip()
            if run_payload.get("bot_id_hint")
            else None
        ),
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
    platform = PlatformConfig(
        enabled=bool(platform_payload.get("enabled", False)),
        ingest_path=str(platform_payload.get("ingest_path", "/api/v1/live/telemetry")),
        publish_interval_seconds=_coerce_float(platform_payload, "publish_interval_seconds", 2.0),
        timeout_seconds=_coerce_float(platform_payload, "timeout_seconds", 8.0),
    )

    return AppConfig(
        run=run,
        strategy_name=strategy_name,
        strategy=strategy,
        strategy_paths=strategy_paths,
        platform=platform,
    )
