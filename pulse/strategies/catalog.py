from __future__ import annotations

import importlib
import inspect
from dataclasses import dataclass
from typing import Any, Callable

from pulse.strategies.base import Strategy, StrategyConfigError
from pulse.strategies.buy_and_hold import build_buy_and_hold_strategy
from pulse.strategies.ema_cross import build_ema_cross_strategy


StrategyBuilder = Callable[..., Strategy]


@dataclass(frozen=True)
class StrategyDescriptor:
    name: str
    description: str
    defaults: dict[str, Any]
    builder: StrategyBuilder


_BUILTINS: dict[str, StrategyDescriptor] = {
    "ema_cross": StrategyDescriptor(
        name="ema_cross",
        description="EMA cross over/under strategy over klines",
        defaults={"fast_period": 40, "slow_period": 200, "quantity": 0.001},
        builder=build_ema_cross_strategy,
    ),
    "buy_and_hold": StrategyDescriptor(
        name="buy_and_hold",
        description="Single market buy on first matching kline and hold",
        defaults={"quantity": 0.001},
        builder=build_buy_and_hold_strategy,
    ),
}


def list_builtins() -> list[StrategyDescriptor]:
    return sorted(_BUILTINS.values(), key=lambda item: item.name)


def strategy_names() -> list[str]:
    return [item.name for item in list_builtins()]


def _build_builtin(
    descriptor: StrategyDescriptor,
    strategy_cfg: dict[str, Any],
    *,
    symbol: str,
    interval: str,
) -> Strategy:
    merged: dict[str, Any] = dict(descriptor.defaults)
    merged.update(strategy_cfg)
    return descriptor.builder(merged, symbol=symbol, interval=interval)


def _resolve_external_builder(name: str) -> StrategyBuilder:
    if ":" not in name:
        raise StrategyConfigError(
            f"unknown strategy '{name}'. Built-ins: {', '.join(strategy_names())}. "
            "For external, use '<module>:<factory_or_class>'."
        )
    module_name, attr_name = name.split(":", 1)
    if not module_name or not attr_name:
        raise StrategyConfigError(
            "external strategy format must be '<module>:<factory_or_class>'"
        )
    try:
        module = importlib.import_module(module_name)
    except Exception as exc:
        raise StrategyConfigError(
            f"unable to import strategy module '{module_name}': {exc}"
        ) from exc
    try:
        obj = getattr(module, attr_name)
    except AttributeError as exc:
        raise StrategyConfigError(
            f"strategy builder '{attr_name}' not found in module '{module_name}'"
        ) from exc
    if not callable(obj):
        raise StrategyConfigError(
            f"external strategy target '{name}' is not callable"
        )
    return obj


def _call_external_builder(
    builder: StrategyBuilder,
    strategy_cfg: dict[str, Any],
    *,
    symbol: str,
    interval: str,
) -> Strategy:
    attempts: list[tuple[tuple[Any, ...], dict[str, Any]]] = [
        ((), {"config": strategy_cfg, "symbol": symbol, "interval": interval}),
        ((strategy_cfg,), {"symbol": symbol, "interval": interval}),
        ((strategy_cfg,), {}),
    ]

    last_error: Exception | None = None
    for args, kwargs in attempts:
        try:
            result = builder(*args, **kwargs)
            if inspect.isawaitable(result):
                raise StrategyConfigError(
                    "external strategy builder returned awaitable; only sync builders are supported"
                )
            if not isinstance(result, Strategy):
                raise StrategyConfigError(
                    f"external builder returned '{type(result).__name__}', expected Strategy"
                )
            return result
        except TypeError as exc:
            last_error = exc
            continue

    raise StrategyConfigError(
        "unable to instantiate external strategy with supported signatures: "
        "(config=..., symbol=..., interval=...), "
        "(config, symbol=..., interval=...), or (config)"
    ) from last_error


def build_strategy(
    name: str,
    strategy_cfg: dict[str, Any],
    *,
    symbol: str,
    interval: str,
) -> Strategy:
    normalized = name.strip().lower()
    if not normalized:
        raise StrategyConfigError("strategy_name cannot be empty")

    descriptor = _BUILTINS.get(normalized)
    if descriptor is not None:
        return _build_builtin(
            descriptor,
            strategy_cfg,
            symbol=symbol,
            interval=interval,
        )

    external_builder = _resolve_external_builder(name.strip())
    return _call_external_builder(
        external_builder,
        strategy_cfg,
        symbol=symbol,
        interval=interval,
    )
