from __future__ import annotations

from abc import ABC

from pulse.core.models import MarketEvent, OrderCommand, OrderUpdate, RuntimeContext


class StrategyConfigError(ValueError):
    pass


class Strategy(ABC):
    def on_start(self, ctx: RuntimeContext) -> list[OrderCommand]:
        return []

    def on_event(self, event: MarketEvent, ctx: RuntimeContext) -> list[OrderCommand]:
        return []

    def on_order_update(self, update: OrderUpdate, ctx: RuntimeContext) -> list[OrderCommand]:
        return []

    def on_stop(self, ctx: RuntimeContext) -> None:
        return
