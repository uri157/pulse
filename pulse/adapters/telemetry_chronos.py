from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Awaitable, Callable, Protocol


class ChronosPublishCallable(Protocol):
    async def __call__(
        self,
        path: str,
        payload: dict[str, Any],
        *,
        timeout: float = 8.0,
    ) -> dict[str, Any]:
        ...


@dataclass
class ChronosTelemetrySink:
    publish_func: ChronosPublishCallable
    ingest_path: str = "/api/v1/live/telemetry"
    publish_interval_seconds: float = 2.0
    timeout_seconds: float = 8.0

    @property
    def sink_id(self) -> str:
        return "chronos"

    async def publish(self, payload: dict[str, Any]) -> None:
        await self.publish_func(
            self.ingest_path,
            payload,
            timeout=max(1.0, self.timeout_seconds),
        )
