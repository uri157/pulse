from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class EventKind(str, Enum):
    KLINE = "kline"
    AGG_TRADE = "aggTrade"


@dataclass(slots=True)
class MarketEvent:
    kind: EventKind
    symbol: str
    event_time_ms: int
    payload: dict[str, Any]
    tick_id: int | None = None


@dataclass(slots=True)
class OrderCommand:
    symbol: str
    side: str
    order_type: str = "MARKET"
    quantity: float = 0.0
    price: float | None = None
    client_order_id: str | None = None


@dataclass(slots=True)
class OrderUpdate:
    order_id: str
    symbol: str
    side: str
    status: str
    order_type: str
    client_order_id: str | None = None
    price: float | None = None
    orig_qty: float | None = None
    executed_qty: float | None = None
    raw: dict[str, Any] = field(default_factory=dict)

    @property
    def is_terminal(self) -> bool:
        return self.status.upper() in {"FILLED", "CANCELED", "REJECTED", "EXPIRED"}


@dataclass(slots=True)
class RuntimeContext:
    bot_id: str
    symbol: str
    interval: str
    stream_mode: str
