from __future__ import annotations

import argparse
import asyncio
import json
import logging
from logging.handlers import RotatingFileHandler
import signal
import sys
from dataclasses import asdict
from pathlib import Path
from typing import Any

from pulse.adapters.exchange_simulator import ExchangeSimulatorAdapter, SimulatorAdapterConfig
from pulse.adapters.registry import build_broker_adapter, build_telemetry_sink, list_broker_specs
from pulse.config import (
    AppConfig,
    BrokerConfig,
    ChronosConfig,
    ConfigError,
    LoggingConfig,
    RunConfig,
    load_json_config,
)
from pulse.core.engine import RuntimeEngine
from pulse.core.telemetry import RuntimeTelemetry
from pulse.core.validation import validate_runtime_config
from pulse.strategies.base import StrategyConfigError
from pulse.strategies.catalog import build_strategy, list_builtins


def _parse_log_level(raw: str) -> int:
    normalized = str(raw or "INFO").strip().upper()
    level = getattr(logging, normalized, None)
    if isinstance(level, int):
        return level
    return logging.INFO


def _build_logger(verbose: bool, logging_cfg: LoggingConfig) -> logging.Logger:
    logger = logging.getLogger("pulse")
    desired_level = logging.DEBUG if verbose else _parse_log_level(logging_cfg.level)
    logger.setLevel(desired_level)

    formatter = logging.Formatter(
        fmt="%(asctime)s %(levelname)s %(name)s: %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S",
    )
    handler = logging.StreamHandler()
    handler.setLevel(logging.DEBUG if verbose else logging.INFO)
    handler.setFormatter(formatter)
    logger.handlers.clear()
    logger.addHandler(handler)

    if logging_cfg.enabled:
        logs_dir = Path(logging_cfg.directory).expanduser()
        try:
            logs_dir.mkdir(parents=True, exist_ok=True)
        except OSError as exc:
            raise ConfigError(f"cannot create logging.directory '{logs_dir}': {exc}") from exc

        log_path = logs_dir / logging_cfg.file_name
        try:
            file_handler = RotatingFileHandler(
                filename=log_path,
                maxBytes=max(1, int(logging_cfg.max_bytes)),
                backupCount=max(1, int(logging_cfg.backup_count)),
                encoding="utf-8",
            )
        except OSError as exc:
            raise ConfigError(f"cannot initialize log file '{log_path}': {exc}") from exc
        file_handler.setLevel(_parse_log_level(logging_cfg.level))
        file_handler.setFormatter(formatter)
        logger.addHandler(file_handler)

    logger.propagate = False
    return logger


def _strategy_from_config(name: str, cfg: dict[str, Any], *, symbol: str, interval: str):
    try:
        return build_strategy(name, cfg, symbol=symbol, interval=interval)
    except StrategyConfigError as exc:
        raise ConfigError(str(exc)) from exc


def _parse_scalar(value: str) -> Any:
    raw = value.strip()
    if not raw:
        raise ConfigError("strategy param value cannot be empty")
    try:
        return json.loads(raw)
    except json.JSONDecodeError:
        return raw


def _parse_strategy_params(items: list[str] | None) -> dict[str, Any]:
    parsed: dict[str, Any] = {}
    for item in items or []:
        if "=" not in item:
            raise ConfigError(
                f"invalid --strategy-param '{item}'. Expected KEY=VALUE"
            )
        key, value = item.split("=", 1)
        key = key.strip()
        if not key:
            raise ConfigError(
                f"invalid --strategy-param '{item}'. Empty key is not allowed"
            )
        parsed[key] = _parse_scalar(value)
    return parsed


def _normalize_strategy_paths(items: list[str] | None) -> list[str]:
    out: list[str] = []
    seen: set[str] = set()
    for raw in items or []:
        value = str(raw).strip()
        if not value:
            raise ConfigError("strategy path cannot be empty")
        path = Path(value).expanduser().resolve()
        if not path.exists():
            raise ConfigError(f"strategy path does not exist: {path}")
        if not path.is_dir():
            raise ConfigError(f"strategy path is not a directory: {path}")
        normalized = str(path)
        if normalized in seen:
            continue
        seen.add(normalized)
        out.append(normalized)
    return out


def _apply_strategy_paths(paths: list[str], logger: logging.Logger) -> None:
    for path in paths:
        if path in sys.path:
            continue
        sys.path.insert(0, path)
        logger.debug("strategy import path added: %s", path)


def _run_config_from_args(args: argparse.Namespace) -> AppConfig:
    strategy_overrides = _parse_strategy_params(args.strategy_param)
    strategy_path_overrides = [str(value) for value in (args.strategy_path or [])]
    if args.fast_period is not None:
        strategy_overrides["fast_period"] = args.fast_period
    if args.slow_period is not None:
        strategy_overrides["slow_period"] = args.slow_period
    if args.quantity is not None:
        strategy_overrides["quantity"] = args.quantity

    if args.config:
        cfg = load_json_config(args.config)
    else:
        missing: list[str] = []
        for key in ("base_url", "ws_url", "symbol", "api_key", "api_secret"):
            if not getattr(args, key, None):
                missing.append(key)
        if missing:
            raise ConfigError(
                "missing required args without --config: " + ", ".join(missing)
            )

        cfg = AppConfig(
            run=RunConfig(
                base_url=args.base_url,
                ws_url=args.ws_url,
                symbol=args.symbol,
                stream_mode=args.stream_mode or "kline",
                interval=args.interval or "1m",
                api_key=args.api_key,
                api_secret=args.api_secret,
                recv_window_ms=args.recv_window_ms or 5000,
                ws_timeout_seconds=args.ws_timeout_seconds or 35.0,
                ws_reconnect_max_seconds=args.ws_reconnect_max_seconds or 30.0,
                queue_maxsize=args.queue_maxsize or 4096,
                queue_offer_timeout_seconds=args.queue_offer_timeout_seconds or 0.25,
                pending_poll_seconds=args.pending_poll_seconds or 1.0,
                health_host=args.health_host or "127.0.0.1",
                health_port=args.health_port or 9109,
            ),
            strategy_name=args.strategy_name or "ema_cross",
            strategy={},
            strategy_paths=strategy_path_overrides,
            broker=BrokerConfig(
                adapter=args.broker_adapter or "chronos_simulator",
            ),
            chronos=ChronosConfig(
                enabled=bool(args.chronos_enabled or args.platform_enabled),
                ingest_path=args.chronos_ingest_path or args.platform_ingest_path or "/api/v1/live/telemetry",
                publish_interval_seconds=args.chronos_publish_interval_seconds or args.platform_publish_interval_seconds or 2.0,
                timeout_seconds=args.chronos_timeout_seconds or args.platform_timeout_seconds or 8.0,
            ),
            logging=LoggingConfig(),
        )

    overrides: dict[str, Any] = {}
    if args.api_key:
        overrides["api_key"] = args.api_key
    if args.api_secret:
        overrides["api_secret"] = args.api_secret
    if args.stream_mode:
        overrides["stream_mode"] = args.stream_mode
    if args.interval:
        overrides["interval"] = args.interval
    if args.base_url:
        overrides["base_url"] = args.base_url
    if args.ws_url:
        overrides["ws_url"] = args.ws_url
    if args.symbol:
        overrides["symbol"] = args.symbol
    if args.recv_window_ms is not None:
        overrides["recv_window_ms"] = args.recv_window_ms
    if args.ws_timeout_seconds is not None:
        overrides["ws_timeout_seconds"] = args.ws_timeout_seconds
    if args.ws_reconnect_max_seconds is not None:
        overrides["ws_reconnect_max_seconds"] = args.ws_reconnect_max_seconds
    if args.queue_maxsize is not None:
        overrides["queue_maxsize"] = args.queue_maxsize
    if args.queue_offer_timeout_seconds is not None:
        overrides["queue_offer_timeout_seconds"] = args.queue_offer_timeout_seconds
    if args.pending_poll_seconds is not None:
        overrides["pending_poll_seconds"] = args.pending_poll_seconds
    if args.health_host:
        overrides["health_host"] = args.health_host
    if args.health_port is not None:
        overrides["health_port"] = args.health_port

    for field_name, field_value in overrides.items():
        setattr(cfg.run, field_name, field_value)

    if args.broker_adapter:
        cfg.broker.adapter = str(args.broker_adapter).strip().lower()

    if args.strategy_name:
        cfg.strategy_name = args.strategy_name
    if strategy_overrides:
        merged_strategy = dict(cfg.strategy or {})
        merged_strategy.update(strategy_overrides)
        cfg.strategy = merged_strategy
    if strategy_path_overrides:
        merged_paths = list(cfg.strategy_paths or [])
        merged_paths.extend(strategy_path_overrides)
        cfg.strategy_paths = merged_paths

    if args.platform_enabled or args.chronos_enabled:
        cfg.chronos.enabled = True
    ingest_path = args.chronos_ingest_path or args.platform_ingest_path
    if ingest_path:
        cfg.chronos.ingest_path = ingest_path
    publish_interval = (
        args.chronos_publish_interval_seconds
        if args.chronos_publish_interval_seconds is not None
        else args.platform_publish_interval_seconds
    )
    if publish_interval is not None:
        cfg.chronos.publish_interval_seconds = publish_interval
    timeout_seconds = (
        args.chronos_timeout_seconds
        if args.chronos_timeout_seconds is not None
        else args.platform_timeout_seconds
    )
    if timeout_seconds is not None:
        cfg.chronos.timeout_seconds = timeout_seconds

    if args.persist_logs:
        cfg.logging.enabled = True
    if args.logs_dir:
        cfg.logging.directory = str(args.logs_dir).strip()
    if args.logs_file_name:
        cfg.logging.file_name = str(args.logs_file_name).strip()
    if args.logs_max_bytes is not None:
        cfg.logging.max_bytes = max(1, int(args.logs_max_bytes))
    if args.logs_backup_count is not None:
        cfg.logging.backup_count = max(1, int(args.logs_backup_count))
    if args.logs_level:
        cfg.logging.level = str(args.logs_level).strip().upper()

    cfg.strategy = dict(cfg.strategy or {})
    cfg.strategy_paths = _normalize_strategy_paths(cfg.strategy_paths or [])

    if not cfg.run.api_key or not cfg.run.api_secret:
        raise ConfigError("run.api_key and run.api_secret are required for signed endpoints")

    return cfg


async def _run_command(args: argparse.Namespace) -> int:
    cfg = _run_config_from_args(args)
    logger = _build_logger(args.verbose, cfg.logging)
    telemetry = RuntimeTelemetry()
    _apply_strategy_paths(cfg.strategy_paths, logger)

    broker = build_broker_adapter(cfg)
    validate_runtime_config(cfg.run, broker.capabilities, chronos_enabled=cfg.chronos.enabled)
    telemetry_sink = build_telemetry_sink(cfg, broker)

    strategy = _strategy_from_config(
        cfg.strategy_name,
        cfg.strategy,
        symbol=cfg.run.symbol,
        interval=cfg.run.interval,
    )

    engine = RuntimeEngine(
        broker=broker,
        strategy=strategy,
        run_cfg=cfg.run,
        telemetry_sink=telemetry_sink,
        telemetry=telemetry,
        logger=logger,
    )

    loop = asyncio.get_running_loop()
    stop_signals = (signal.SIGINT, signal.SIGTERM)
    for sig in stop_signals:
        try:
            loop.add_signal_handler(sig, engine.stop_event.set)
        except NotImplementedError:
            pass

    logger.info(
        "starting pulse runtime broker=%s symbol=%s stream=%s strategy=%s",
        broker.capabilities.adapter_id,
        cfg.run.symbol,
        cfg.run.stream_mode,
        cfg.strategy_name,
    )
    if cfg.strategy_paths:
        logger.info("strategy_paths=%s", json.dumps(cfg.strategy_paths, ensure_ascii=True))
    logger.info("runtime config: %s", json.dumps(asdict(cfg.run)))
    if cfg.logging.enabled:
        logger.info(
            "file logging: enabled directory=%s file=%s max_bytes=%s backup_count=%s level=%s",
            cfg.logging.directory,
            cfg.logging.file_name,
            cfg.logging.max_bytes,
            cfg.logging.backup_count,
            cfg.logging.level,
        )

    await engine.run()
    logger.info("pulse runtime stopped")
    return 0


async def _bootstrap_bot_command(args: argparse.Namespace) -> int:
    logger = _build_logger(args.verbose, LoggingConfig())
    adapter = ExchangeSimulatorAdapter(
        SimulatorAdapterConfig(
            base_url=args.base_url,
            ws_url=args.ws_url or args.base_url,
            symbol=args.symbol or "BTCUSDT",
            stream_mode="kline",
            interval="1m",
            api_key="",
            api_secret="",
            recv_window_ms=5000,
        )
    )

    bot = await adapter.bootstrap_bot(
        label=args.label,
        description=args.description,
    )

    bot_id = str(bot.get("botId") or bot.get("apiKey") or "")
    if bot_id:
        await adapter.enable_bot(bot_id)

    logger.info("bot bootstrapped and enabled")
    print(json.dumps(bot, indent=2, ensure_ascii=True))
    return 0


async def _strategies_command(args: argparse.Namespace) -> int:
    catalog: list[dict[str, Any]] = []
    for descriptor in list_builtins():
        catalog.append(
            {
                "name": descriptor.name,
                "description": descriptor.description,
                "defaults": descriptor.defaults,
            }
        )
    print(json.dumps({"builtins": catalog}, indent=2, ensure_ascii=True))
    return 0


async def _adapters_command(args: argparse.Namespace) -> int:
    brokers: list[dict[str, Any]] = []
    for spec in list_broker_specs():
        brokers.append(
            {
                "adapter_id": spec.adapter_id,
                "display_name": spec.display_name,
                "capabilities": {
                    "supported_stream_modes": list(spec.capabilities.supported_stream_modes),
                    "supports_order_execution": spec.capabilities.supports_order_execution,
                    "supports_account_queries": spec.capabilities.supports_account_queries,
                    "supports_signed_ws": spec.capabilities.supports_signed_ws,
                    "supports_chronos_telemetry_ingest": spec.capabilities.supports_chronos_telemetry_ingest,
                },
            }
        )
    print(json.dumps({"brokers": brokers}, indent=2, ensure_ascii=True))
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="pulse",
        description="Pulse runtime for exchange-simulator",
    )
    parser.add_argument("--verbose", action="store_true", help="enable debug logs")

    sub = parser.add_subparsers(dest="command", required=True)

    run = sub.add_parser("run", help="run pulse runtime")
    run.add_argument("--config", help="JSON config file")
    run.add_argument("--base-url", help="HTTP base URL, ex: http://localhost:3001")
    run.add_argument("--ws-url", help="WS base URL, ex: ws://localhost:3001")
    run.add_argument("--symbol", help="symbol, ex BTCUSDT")
    run.add_argument("--api-key", help="bot api key")
    run.add_argument("--api-secret", help="bot api secret")
    run.add_argument(
        "--broker-adapter",
        default=None,
        help="broker adapter id (default: chronos_simulator)",
    )
    run.add_argument(
        "--strategy-name",
        default=None,
        help=(
            "built-in strategy name (e.g. ema_cross, buy_and_hold) "
            "or external '<module>:<factory_or_class>'"
        ),
    )
    run.add_argument(
        "--strategy-param",
        action="append",
        default=[],
        help=(
            "strategy param as KEY=VALUE (repeatable). "
            "VALUE supports JSON scalars, e.g. fast_period=20, enabled=true"
        ),
    )
    run.add_argument(
        "--strategy-path",
        action="append",
        default=[],
        help=(
            "Directory to prepend to Python import path for external strategies "
            "(repeatable)."
        ),
    )
    run.add_argument("--stream-mode", default=None, choices=["kline", "aggTrade", "aggtrade"])
    run.add_argument("--interval", default=None)
    run.add_argument(
        "--quantity",
        type=float,
        default=None,
        help="legacy helper for ema_cross quantity (same as --strategy-param quantity=...)",
    )
    run.add_argument(
        "--fast-period",
        type=int,
        default=None,
        help="legacy helper for ema_cross fast_period",
    )
    run.add_argument(
        "--slow-period",
        type=int,
        default=None,
        help="legacy helper for ema_cross slow_period",
    )
    run.add_argument("--recv-window-ms", type=int, default=None)
    run.add_argument("--ws-timeout-seconds", type=float, default=None)
    run.add_argument("--ws-reconnect-max-seconds", type=float, default=None)
    run.add_argument("--queue-maxsize", type=int, default=None)
    run.add_argument("--queue-offer-timeout-seconds", type=float, default=None)
    run.add_argument("--pending-poll-seconds", type=float, default=None)
    run.add_argument("--health-host", default=None)
    run.add_argument("--health-port", type=int, default=None)
    run.add_argument("--persist-logs", action="store_true")
    run.add_argument("--logs-dir", default=None)
    run.add_argument("--logs-file-name", default=None)
    run.add_argument("--logs-max-bytes", type=int, default=None)
    run.add_argument("--logs-backup-count", type=int, default=None)
    run.add_argument("--logs-level", default=None)
    # Chronos control-plane (preferred naming)
    run.add_argument("--chronos-enabled", action="store_true")
    run.add_argument("--chronos-ingest-path", default=None)
    run.add_argument("--chronos-publish-interval-seconds", type=float, default=None)
    run.add_argument("--chronos-timeout-seconds", type=float, default=None)
    # Backward-compatible aliases
    run.add_argument("--platform-enabled", action="store_true")
    run.add_argument("--platform-ingest-path", default=None)
    run.add_argument("--platform-publish-interval-seconds", type=float, default=None)
    run.add_argument("--platform-timeout-seconds", type=float, default=None)

    bootstrap = sub.add_parser("bootstrap-bot", help="create bot credentials")
    bootstrap.add_argument("--base-url", required=True)
    bootstrap.add_argument("--ws-url", help="optional ws url")
    bootstrap.add_argument("--label", required=True)
    bootstrap.add_argument("--description")
    bootstrap.add_argument("--symbol", help="only for default metadata")

    sub.add_parser("strategies", help="list built-in strategies and default configs")
    sub.add_parser("adapters", help="list available broker adapters and capabilities")

    return parser


async def _async_main(args: argparse.Namespace) -> int:
    if args.command == "run":
        return await _run_command(args)
    if args.command == "bootstrap-bot":
        return await _bootstrap_bot_command(args)
    if args.command == "strategies":
        return await _strategies_command(args)
    if args.command == "adapters":
        return await _adapters_command(args)
    raise ConfigError(f"unknown command {args.command}")


def main() -> int:
    parser = build_parser()
    args = parser.parse_args()

    try:
        return asyncio.run(_async_main(args))
    except ConfigError as exc:
        print(f"[config-error] {exc}")
        return 2
    except KeyboardInterrupt:
        return 130


if __name__ == "__main__":
    raise SystemExit(main())
