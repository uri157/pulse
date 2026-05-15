from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Protocol, runtime_checkable

from pulse.core.models import MarketEvent, OrderCommand, OrderUpdate


@dataclass(frozen=True)
class BrokerCapabilities:
    adapter_id: str
    display_name: str
    supported_stream_modes: tuple[str, ...] = ("kline", "aggTrade")
    supports_order_execution: bool = True
    supports_account_queries: bool = True
    supports_signed_ws: bool = False
    supports_chronos_telemetry_ingest: bool = False

    def supports_stream_mode(self, stream_mode: str) -> bool:
        normalized = stream_mode.strip()
        return normalized in self.supported_stream_modes


@runtime_checkable
class BrokerPort(Protocol):
    @property
    def capabilities(self) -> BrokerCapabilities:
        ...

    def build_ws_endpoint(self) -> str:
        ...

    def build_ws_headers(self) -> dict[str, str]:
        ...

    def parse_ws_payload(self, message: str) -> MarketEvent | None:
        ...

    async def place_order(self, command: OrderCommand) -> OrderUpdate:
        ...

    async def get_order(
        self,
        symbol: str,
        *,
        order_id: str | None = None,
        client_order_id: str | None = None,
    ) -> OrderUpdate:
        ...

    async def get_account(self) -> dict[str, Any]:
        ...


@runtime_checkable
class TelemetrySinkPort(Protocol):
    @property
    def sink_id(self) -> str:
        ...

    @property
    def publish_interval_seconds(self) -> float:
        ...

    async def publish(self, payload: dict[str, Any]) -> None:
        ...
