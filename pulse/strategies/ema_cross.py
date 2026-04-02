from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from pulse.core.models import EventKind, MarketEvent, OrderCommand, OrderUpdate, RuntimeContext
from pulse.strategies.base import Strategy, StrategyConfigError


@dataclass
class EmaCrossConfig:
    fast_period: int = 40
    slow_period: int = 200
    quantity: float = 0.001


def _as_int(raw: Any, *, key: str) -> int:
    try:
        return int(raw)
    except (TypeError, ValueError) as exc:
        raise StrategyConfigError(f"strategy '{key}' must be an integer") from exc


def _as_float(raw: Any, *, key: str) -> float:
    try:
        return float(raw)
    except (TypeError, ValueError) as exc:
        raise StrategyConfigError(f"strategy '{key}' must be a number") from exc


def build_ema_cross_strategy(
    raw_cfg: dict[str, Any],
    *,
    symbol: str,
    interval: str,
) -> Strategy:
    allowed = {"fast_period", "slow_period", "quantity"}
    unknown = sorted(set(raw_cfg.keys()) - allowed)
    if unknown:
        raise StrategyConfigError(
            "ema_cross unknown config keys: " + ", ".join(unknown)
        )

    fast_period = _as_int(raw_cfg.get("fast_period", 40), key="fast_period")
    slow_period = _as_int(raw_cfg.get("slow_period", 200), key="slow_period")
    quantity = _as_float(raw_cfg.get("quantity", 0.001), key="quantity")

    if fast_period <= 0:
        raise StrategyConfigError("strategy 'fast_period' must be > 0")
    if slow_period <= 0:
        raise StrategyConfigError("strategy 'slow_period' must be > 0")
    if fast_period >= slow_period:
        raise StrategyConfigError("strategy requires fast_period < slow_period")
    if quantity <= 0:
        raise StrategyConfigError("strategy 'quantity' must be > 0")

    return EmaCrossStrategy(
        EmaCrossConfig(
            fast_period=fast_period,
            slow_period=slow_period,
            quantity=quantity,
        ),
        symbol=symbol,
        interval=interval,
    )


class EmaTracker:
    def __init__(self, period: int) -> None:
        if period <= 0:
            raise ValueError("EMA period must be > 0")
        self.period = period
        self.mult = 2.0 / (period + 1)
        self.value: float | None = None

    def push(self, price: float) -> float:
        if self.value is None:
            self.value = price
        else:
            self.value = (price * self.mult) + (self.value * (1.0 - self.mult))
        return self.value


class EmaCrossStrategy(Strategy):
    def __init__(self, cfg: EmaCrossConfig, *, symbol: str, interval: str) -> None:
        self.cfg = cfg
        self.symbol = symbol.upper()
        self.interval = interval
        self.fast = EmaTracker(cfg.fast_period)
        self.slow = EmaTracker(cfg.slow_period)
        self.prev_diff: float | None = None
        self.in_position = False
        self.pending_order_id: str | None = None
        self.pending_client_id: str | None = None

    def _is_kline_match(self, event: MarketEvent) -> bool:
        if event.kind != EventKind.KLINE:
            return False
        symbol = str(event.payload.get("symbol", "")).upper()
        interval = str(event.payload.get("interval", ""))
        return symbol == self.symbol and interval == self.interval

    def on_event(self, event: MarketEvent, ctx: RuntimeContext) -> list[OrderCommand]:
        if not self._is_kline_match(event):
            return []

        close = float(event.payload["close"])
        open_time = int(event.payload["openTime"])

        fast_value = self.fast.push(close)
        slow_value = self.slow.push(close)
        diff = fast_value - slow_value

        signal: str | None = None
        if self.prev_diff is not None:
            if self.prev_diff <= 0.0 and diff > 0.0:
                signal = "buy"
            elif self.prev_diff >= 0.0 and diff < 0.0:
                signal = "sell"
        self.prev_diff = diff

        if self.pending_order_id or self.pending_client_id:
            return []

        if signal == "buy" and not self.in_position:
            client_id = f"pulse-ema-buy-{open_time}"
            self.pending_client_id = client_id
            return [
                OrderCommand(
                    symbol=self.symbol,
                    side="BUY",
                    order_type="MARKET",
                    quantity=self.cfg.quantity,
                    client_order_id=client_id,
                )
            ]

        if signal == "sell" and self.in_position:
            client_id = f"pulse-ema-sell-{open_time}"
            self.pending_client_id = client_id
            return [
                OrderCommand(
                    symbol=self.symbol,
                    side="SELL",
                    order_type="MARKET",
                    quantity=self.cfg.quantity,
                    client_order_id=client_id,
                )
            ]

        return []

    def on_order_update(self, update: OrderUpdate, ctx: RuntimeContext) -> list[OrderCommand]:
        status = update.status.upper()
        side = update.side.upper()
        executed_qty = float(update.executed_qty or 0.0)

        self.pending_order_id = update.order_id if not update.is_terminal else None

        if update.client_order_id and self.pending_client_id == update.client_order_id and update.is_terminal:
            self.pending_client_id = None

        if status == "FILLED":
            if side == "BUY":
                self.in_position = True
            elif side == "SELL":
                self.in_position = False
            self.pending_order_id = None
            self.pending_client_id = None
        elif status in {"CANCELED", "REJECTED", "EXPIRED"}:
            # Keep strategy state aligned when a SELL terminates with no execution.
            # This avoids repeated SELL spam after an inventory mismatch (for example dust).
            if side == "SELL" and executed_qty <= 0.0:
                self.in_position = False
            self.pending_order_id = None
            self.pending_client_id = None

        return []
