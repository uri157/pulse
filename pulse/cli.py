from __future__ import annotations

import argparse
import asyncio
import json
import logging
import signal
import sys
from dataclasses import asdict
from pathlib import Path
from typing import Any

from pulse.adapters.exchange_simulator import ExchangeSimulatorAdapter, SimulatorAdapterConfig
from pulse.config import (
    AppConfig,
    ConfigError,
    PlatformConfig,
    RunConfig,
    load_json_config,
)
from pulse.core.engine import RuntimeEngine
from pulse.core.telemetry import RuntimeTelemetry
from pulse.strategies.base import StrategyConfigError
from pulse.strategies.catalog import build_strategy, list_builtins


def _build_logger(verbose: bool) -> logging.Logger:
    logger = logging.getLogger("pulse")
    logger.setLevel(logging.DEBUG if verbose else logging.INFO)
    handler = logging.StreamHandler()
    handler.setLevel(logging.DEBUG if verbose else logging.INFO)
    formatter = logging.Formatter(
        fmt="%(asctime)s %(levelname)s %(name)s: %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S",
    )
    handler.setFormatter(formatter)
    logger.handlers.clear()
    logger.addHandler(handler)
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
        for key in ("base_url", "ws_url", "session_id", "symbol", "api_key", "api_secret"):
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
                session_id=args.session_id,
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
                session_poll_seconds=args.session_poll_seconds or 4.0,
                auto_start_session=args.auto_start_session,
                stop_on_session_end=not args.no_stop_on_session_end,
                health_host=args.health_host or "127.0.0.1",
                health_port=args.health_port or 9109,
                bot_id_hint=args.bot_id_hint,
                ),
            strategy_name=args.strategy_name or "ema_cross",
            strategy={},
            strategy_paths=strategy_path_overrides,
            platform=PlatformConfig(
                enabled=bool(args.platform_enabled),
                ingest_path=args.platform_ingest_path or "/api/v1/live/telemetry",
                publish_interval_seconds=args.platform_publish_interval_seconds or 2.0,
                timeout_seconds=args.platform_timeout_seconds or 8.0,
            ),
        )

    overrides: dict[str, Any] = {}
    if args.api_key:
        overrides["api_key"] = args.api_key
    if args.api_secret:
        overrides["api_secret"] = args.api_secret
    if args.bot_id_hint:
        overrides["bot_id_hint"] = args.bot_id_hint
    if args.auto_start_session:
        overrides["auto_start_session"] = True
    if args.no_stop_on_session_end:
        overrides["stop_on_session_end"] = False
    if args.stream_mode:
        overrides["stream_mode"] = args.stream_mode
    if args.interval:
        overrides["interval"] = args.interval
    if args.base_url:
        overrides["base_url"] = args.base_url
    if args.ws_url:
        overrides["ws_url"] = args.ws_url
    if args.session_id:
        overrides["session_id"] = args.session_id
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
    if args.session_poll_seconds is not None:
        overrides["session_poll_seconds"] = args.session_poll_seconds
    if args.health_host:
        overrides["health_host"] = args.health_host
    if args.health_port is not None:
        overrides["health_port"] = args.health_port

    for field_name, field_value in overrides.items():
        setattr(cfg.run, field_name, field_value)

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

    if args.platform_enabled:
        cfg.platform.enabled = True
    if args.platform_ingest_path:
        cfg.platform.ingest_path = args.platform_ingest_path
    if args.platform_publish_interval_seconds is not None:
        cfg.platform.publish_interval_seconds = args.platform_publish_interval_seconds
    if args.platform_timeout_seconds is not None:
        cfg.platform.timeout_seconds = args.platform_timeout_seconds

    cfg.strategy = dict(cfg.strategy or {})
    cfg.strategy_paths = _normalize_strategy_paths(cfg.strategy_paths or [])

    if not cfg.run.api_key or not cfg.run.api_secret:
        raise ConfigError("run.api_key and run.api_secret are required for signed endpoints")

    return cfg


async def _run_command(args: argparse.Namespace) -> int:
    cfg = _run_config_from_args(args)
    logger = _build_logger(args.verbose)
    telemetry = RuntimeTelemetry()
    _apply_strategy_paths(cfg.strategy_paths, logger)

    adapter = ExchangeSimulatorAdapter(
        SimulatorAdapterConfig(
            base_url=cfg.run.base_url,
            ws_url=cfg.run.ws_url,
            session_id=cfg.run.session_id,
            symbol=cfg.run.symbol,
            stream_mode=cfg.run.stream_mode,
            interval=cfg.run.interval,
            api_key=cfg.run.api_key,
            api_secret=cfg.run.api_secret,
            recv_window_ms=cfg.run.recv_window_ms,
        )
    )

    strategy = _strategy_from_config(
        cfg.strategy_name,
        cfg.strategy,
        symbol=cfg.run.symbol,
        interval=cfg.run.interval,
    )

    engine = RuntimeEngine(
        adapter=adapter,
        strategy=strategy,
        run_cfg=cfg.run,
        platform_cfg=cfg.platform,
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
        "starting pulse runtime session=%s symbol=%s stream=%s strategy=%s",
        cfg.run.session_id,
        cfg.run.symbol,
        cfg.run.stream_mode,
        cfg.strategy_name,
    )
    if cfg.strategy_paths:
        logger.info("strategy_paths=%s", json.dumps(cfg.strategy_paths, ensure_ascii=True))
    logger.info("runtime config: %s", json.dumps(asdict(cfg.run)))

    await engine.run()
    logger.info("pulse runtime stopped")
    return 0


async def _bootstrap_bot_command(args: argparse.Namespace) -> int:
    logger = _build_logger(args.verbose)
    adapter = ExchangeSimulatorAdapter(
        SimulatorAdapterConfig(
            base_url=args.base_url,
            ws_url=args.ws_url or args.base_url,
            session_id=args.session_id,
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
        bind_session_id=args.session_id,
    )

    bot_id = str(bot.get("botId") or bot.get("apiKey") or "")
    if bot_id:
        await adapter.enable_bot(bot_id)
        await adapter.bind_bot(bot_id, args.session_id)

    logger.info("bot bootstrapped and bound")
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
    run.add_argument("--session-id", help="session UUID")
    run.add_argument("--symbol", help="symbol, ex BTCUSDT")
    run.add_argument("--api-key", help="bot api key")
    run.add_argument("--api-secret", help="bot api secret")
    run.add_argument("--bot-id-hint", help="label for logs/metrics")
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
    run.add_argument("--session-poll-seconds", type=float, default=None)
    run.add_argument("--auto-start-session", action="store_true")
    run.add_argument("--no-stop-on-session-end", action="store_true")
    run.add_argument("--health-host", default=None)
    run.add_argument("--health-port", type=int, default=None)
    run.add_argument("--platform-enabled", action="store_true")
    run.add_argument("--platform-ingest-path", default=None)
    run.add_argument("--platform-publish-interval-seconds", type=float, default=None)
    run.add_argument("--platform-timeout-seconds", type=float, default=None)

    bootstrap = sub.add_parser("bootstrap-bot", help="create and bind bot credentials")
    bootstrap.add_argument("--base-url", required=True)
    bootstrap.add_argument("--ws-url", help="optional ws url")
    bootstrap.add_argument("--session-id", required=True)
    bootstrap.add_argument("--label", required=True)
    bootstrap.add_argument("--description")
    bootstrap.add_argument("--symbol", help="only for default metadata")

    sub.add_parser("strategies", help="list built-in strategies and default configs")

    return parser


async def _async_main(args: argparse.Namespace) -> int:
    if args.command == "run":
        return await _run_command(args)
    if args.command == "bootstrap-bot":
        return await _bootstrap_bot_command(args)
    if args.command == "strategies":
        return await _strategies_command(args)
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
