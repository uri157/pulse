from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from pulse.core.models import EventKind, MarketEvent, OrderCommand, OrderUpdate, RuntimeContext
from pulse.strategies.base import Strategy, StrategyConfigError


@dataclass
class BuyAndHoldConfig:
    quantity: float = 0.001


def _as_float(raw: Any, *, key: str) -> float:
    try:
        return float(raw)
    except (TypeError, ValueError) as exc:
        raise StrategyConfigError(f"strategy '{key}' must be a number") from exc


def build_buy_and_hold_strategy(
    raw_cfg: dict[str, Any],
    *,
    symbol: str,
    interval: str,
) -> Strategy:
    allowed = {"quantity"}
    unknown = sorted(set(raw_cfg.keys()) - allowed)
    if unknown:
        raise StrategyConfigError(
            "buy_and_hold unknown config keys: " + ", ".join(unknown)
        )

    quantity = _as_float(raw_cfg.get("quantity", 0.001), key="quantity")
    if quantity <= 0:
        raise StrategyConfigError("strategy 'quantity' must be > 0")

    return BuyAndHoldStrategy(
        BuyAndHoldConfig(quantity=quantity),
        symbol=symbol,
        interval=interval,
    )


class BuyAndHoldStrategy(Strategy):
    def __init__(self, cfg: BuyAndHoldConfig, *, symbol: str, interval: str) -> None:
        self.cfg = cfg
        self.symbol = symbol.upper()
        self.interval = interval
        self.in_position = False
        self.pending_order_id: str | None = None
        self.pending_client_id: str | None = None
        self._already_bought = False

    def _is_kline_match(self, event: MarketEvent) -> bool:
        if event.kind != EventKind.KLINE:
            return False
        symbol = str(event.payload.get("symbol", "")).upper()
        interval = str(event.payload.get("interval", ""))
        return symbol == self.symbol and interval == self.interval

    def on_event(self, event: MarketEvent, ctx: RuntimeContext) -> list[OrderCommand]:
        if not self._is_kline_match(event):
            return []
        if self._already_bought:
            return []
        if self.pending_order_id or self.pending_client_id:
            return []

        open_time = int(event.payload.get("openTime", event.event_time_ms))
        client_id = f"pulse-bh-buy-{open_time}"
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

    def on_order_update(self, update: OrderUpdate, ctx: RuntimeContext) -> list[OrderCommand]:
        self.pending_order_id = update.order_id if not update.is_terminal else None

        if update.client_order_id and self.pending_client_id == update.client_order_id and update.is_terminal:
            self.pending_client_id = None

        status = update.status.upper()
        side = update.side.upper()
        if status == "FILLED" and side == "BUY":
            self.in_position = True
            self._already_bought = True
            self.pending_order_id = None
            self.pending_client_id = None
        elif status in {"CANCELED", "REJECTED", "EXPIRED"}:
            self.pending_order_id = None
            self.pending_client_id = None

        return []
