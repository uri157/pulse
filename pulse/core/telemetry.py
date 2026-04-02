from __future__ import annotations

import threading
import time
from dataclasses import dataclass


@dataclass
class _Health:
    ready: bool = False
    status: str = "starting"
    reason: str = "boot"


class RuntimeTelemetry:
    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._health = _Health()
        self._started_at = time.time()
        self._counters: dict[str, float] = {
            "pulse_events_received_total": 0.0,
            "pulse_events_processed_total": 0.0,
            "pulse_orders_submitted_total": 0.0,
            "pulse_orders_errors_total": 0.0,
            "pulse_orders_canceled_total": 0.0,
            "pulse_orders_rejected_total": 0.0,
            "pulse_orders_expired_total": 0.0,
            "pulse_strategy_errors_total": 0.0,
            "pulse_ws_reconnects_total": 0.0,
            "pulse_ws_disconnects_total": 0.0,
            "pulse_ws_messages_total": 0.0,
            "pulse_dropped_events_total": 0.0,
        }
        self._gauges: dict[str, float] = {
            "pulse_queue_size": 0.0,
            "pulse_queue_high_watermark": 0.0,
            "pulse_backlog_seconds": 0.0,
            "pulse_event_processing_ms": 0.0,
            "pulse_last_event_age_seconds": 0.0,
            "pulse_connected": 0.0,
        }
        self._labels: dict[str, str] = {}
        self._last_event_wallclock: float | None = None

    def set_label(self, key: str, value: str) -> None:
        with self._lock:
            self._labels[key] = value

    def set_health(self, status: str, reason: str, *, ready: bool | None = None) -> None:
        with self._lock:
            self._health.status = status
            self._health.reason = reason
            if ready is not None:
                self._health.ready = ready

    def inc(self, key: str, value: float = 1.0) -> None:
        with self._lock:
            self._counters[key] = self._counters.get(key, 0.0) + value

    def set_gauge(self, key: str, value: float) -> None:
        with self._lock:
            self._gauges[key] = value

    def set_connected(self, connected: bool) -> None:
        self.set_gauge("pulse_connected", 1.0 if connected else 0.0)

    def on_ws_message(self) -> None:
        with self._lock:
            self._counters["pulse_ws_messages_total"] += 1.0

    def on_event_received(self) -> None:
        with self._lock:
            self._counters["pulse_events_received_total"] += 1.0
            self._last_event_wallclock = time.time()

    def on_event_processed(self, processing_ms: float) -> None:
        with self._lock:
            self._counters["pulse_events_processed_total"] += 1.0
            self._gauges["pulse_event_processing_ms"] = processing_ms

    def update_queue(self, size: int) -> None:
        with self._lock:
            self._gauges["pulse_queue_size"] = float(size)
            if size > self._gauges["pulse_queue_high_watermark"]:
                self._gauges["pulse_queue_high_watermark"] = float(size)

    def set_backlog_seconds(self, seconds: float) -> None:
        self.set_gauge("pulse_backlog_seconds", max(0.0, seconds))

    def snapshot_health(self) -> dict[str, str | bool | float]:
        with self._lock:
            age = (
                0.0
                if self._last_event_wallclock is None
                else max(0.0, time.time() - self._last_event_wallclock)
            )
            self._gauges["pulse_last_event_age_seconds"] = age
            return {
                "ready": self._health.ready,
                "status": self._health.status,
                "reason": self._health.reason,
                "uptimeSeconds": max(0.0, time.time() - self._started_at),
                "labels": dict(self._labels),
            }

    def snapshot_for_platform(self) -> dict[str, object]:
        with self._lock:
            now = time.time()
            age = (
                0.0
                if self._last_event_wallclock is None
                else max(0.0, now - self._last_event_wallclock)
            )
            self._gauges["pulse_last_event_age_seconds"] = age
            return {
                "status": self._health.status,
                "reason": self._health.reason,
                "connected": bool(self._gauges.get("pulse_connected", 0.0) >= 0.5),
                "counters": dict(self._counters),
                "gauges": dict(self._gauges),
                "labels": dict(self._labels),
                "reportedAt": int(now * 1000),
            }

    def render_prometheus(self) -> str:
        with self._lock:
            age = (
                0.0
                if self._last_event_wallclock is None
                else max(0.0, time.time() - self._last_event_wallclock)
            )
            self._gauges["pulse_last_event_age_seconds"] = age

            lines: list[str] = []
            for key, value in sorted(self._counters.items()):
                lines.append(f"# TYPE {key} counter")
                lines.append(f"{key} {value}")
            for key, value in sorted(self._gauges.items()):
                lines.append(f"# TYPE {key} gauge")
                lines.append(f"{key} {value}")

            status_map = {"starting": 0.0, "healthy": 1.0, "degraded": 2.0, "down": 3.0}
            lines.append("# TYPE pulse_health_status gauge")
            lines.append(f"pulse_health_status {status_map.get(self._health.status, 3.0)}")

            if self._labels:
                labels = ",".join(f'{k}="{v}"' for k, v in sorted(self._labels.items()))
                lines.append("# TYPE pulse_runtime_info gauge")
                lines.append(f"pulse_runtime_info{{{labels}}} 1")

            return "\n".join(lines) + "\n"
