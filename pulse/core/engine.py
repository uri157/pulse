from __future__ import annotations

import asyncio
import inspect
import logging
import random
import time
from dataclasses import dataclass

import websockets

from pulse.config import RunConfig
from pulse.core.health import HealthServer
from pulse.core.models import MarketEvent, OrderCommand, OrderUpdate, RuntimeContext
from pulse.core.ports import BrokerPort, TelemetrySinkPort
from pulse.core.telemetry import RuntimeTelemetry
from pulse.strategies.base import Strategy

_WS_CONNECT_PARAMS = inspect.signature(websockets.connect).parameters
_WS_HEADERS_ARG: str | None = (
    "extra_headers"
    if "extra_headers" in _WS_CONNECT_PARAMS
    else ("additional_headers" if "additional_headers" in _WS_CONNECT_PARAMS else None)
)


@dataclass(slots=True)
class _QueuedEvent:
    event: MarketEvent
    enqueued_at_monotonic: float


class RuntimeEngine:
    def __init__(
        self,
        *,
        broker: BrokerPort,
        strategy: Strategy,
        run_cfg: RunConfig,
        telemetry_sink: TelemetrySinkPort | None,
        telemetry: RuntimeTelemetry,
        logger: logging.Logger,
    ) -> None:
        self.broker = broker
        self.strategy = strategy
        self.cfg = run_cfg
        self.telemetry_sink = telemetry_sink
        self.telemetry = telemetry
        self.log = logger
        self.queue: asyncio.Queue[_QueuedEvent] = asyncio.Queue(maxsize=max(1, self.cfg.queue_maxsize))
        self.pending_orders: dict[str, dict[str, str]] = {}
        self.stop_event = asyncio.Event()
        self._health_server: HealthServer | None = None
        self._platform_prev_processed_total: float | None = None
        self._platform_prev_sent_ms: int | None = None
        self.ctx = RuntimeContext(
            bot_id=self.cfg.api_key,
            symbol=self.cfg.symbol,
            interval=self.cfg.interval,
            stream_mode=self.cfg.stream_mode,
        )

    async def run(self) -> None:
        self.telemetry.set_label("symbol", self.cfg.symbol)
        self.telemetry.set_label("stream_mode", self.cfg.stream_mode)
        self.telemetry.set_label("bot_id", self.ctx.bot_id)
        self.telemetry.set_label("broker_adapter", self.broker.capabilities.adapter_id)

        requested_health_port = max(0, int(self.cfg.health_port))
        health_server: HealthServer | None = None
        try:
            health_server = HealthServer(
                self.cfg.health_host,
                requested_health_port,
                self.telemetry,
            )
        except OSError as exc:
            if requested_health_port > 0:
                self.log.warning(
                    "health server port %s unavailable (%s), retrying with ephemeral port",
                    requested_health_port,
                    exc,
                )
                try:
                    health_server = HealthServer(self.cfg.health_host, 0, self.telemetry)
                except OSError as fallback_exc:
                    self.log.warning(
                        "health server disabled: could not bind host=%s port=0 (%s)",
                        self.cfg.health_host,
                        fallback_exc,
                    )
            else:
                self.log.warning(
                    "health server disabled: could not bind host=%s port=%s (%s)",
                    self.cfg.health_host,
                    requested_health_port,
                    exc,
                )

        self._health_server = health_server
        if self._health_server is not None:
            self._health_server.start()

        self.telemetry.set_health("starting", "booting", ready=False)
        if self._health_server is not None:
            self.log.info(
                "health server listening on http://%s:%s",
                self._health_server.bound_host,
                self._health_server.bound_port,
            )
        else:
            self.log.warning("health server not started")

        try:
            startup_commands = self.strategy.on_start(self.ctx)
            await self._execute_commands(startup_commands)

            self.telemetry.set_health("healthy", "runtime started", ready=True)

            ws_task = asyncio.create_task(self._ws_producer_loop(), name="ws-producer")
            poll_task = asyncio.create_task(self._pending_orders_loop(), name="pending-orders")
            tasks = [ws_task, poll_task]
            if self.telemetry_sink is not None:
                telemetry_task = asyncio.create_task(
                    self._telemetry_sink_loop(),
                    name="telemetry-sink-publish",
                )
                tasks.append(telemetry_task)

            try:
                await self._consume_events_loop()
            finally:
                self.stop_event.set()
                for task in tasks:
                    task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)

        finally:
            try:
                self.strategy.on_stop(self.ctx)
            except Exception:
                self.log.exception("strategy on_stop failed")
            if self._health_server:
                self._health_server.stop()

    async def _consume_events_loop(self) -> None:
        while not self.stop_event.is_set():
            try:
                item = await asyncio.wait_for(self.queue.get(), timeout=1.0)
            except asyncio.TimeoutError:
                continue

            started = time.perf_counter()
            backlog_seconds = max(0.0, time.monotonic() - item.enqueued_at_monotonic)
            self.telemetry.set_backlog_seconds(backlog_seconds)
            self.telemetry.update_queue(self.queue.qsize())

            if backlog_seconds > 3.0:
                self.telemetry.set_health("degraded", f"high backlog {backlog_seconds:.2f}s", ready=True)

            try:
                commands = self.strategy.on_event(item.event, self.ctx)
            except Exception:
                self.telemetry.inc("pulse_strategy_errors_total")
                self.telemetry.set_health("degraded", "strategy error", ready=True)
                self.log.exception("strategy on_event failed")
                commands = []

            await self._execute_commands(commands)

            elapsed_ms = (time.perf_counter() - started) * 1000.0
            self.telemetry.on_event_processed(elapsed_ms)
            self.queue.task_done()

    async def _execute_commands(self, commands: list[OrderCommand]) -> None:
        work = list(commands)
        guard = 0

        while work:
            guard += 1
            if guard > 64:
                self.log.warning("command chain guard reached; stopping command expansion")
                break

            cmd = work.pop(0)
            try:
                update = await self.broker.place_order(cmd)
                self.telemetry.inc("pulse_orders_submitted_total")
                self.log.info(
                    "order submitted side=%s symbol=%s qty=%s order_id=%s status=%s",
                    cmd.side,
                    cmd.symbol,
                    cmd.quantity,
                    update.order_id,
                    update.status,
                )
            except Exception as exc:
                self.telemetry.inc("pulse_orders_errors_total")
                self.telemetry.set_health("degraded", f"order submit error: {exc}", ready=True)
                self.log.error("order submit failed: %s", exc)
                continue

            follow_up = self._apply_order_update(update)
            if follow_up:
                work.extend(follow_up)

    def _apply_order_update(self, update: OrderUpdate) -> list[OrderCommand]:
        status = update.status.upper()
        if status == "CANCELED":
            self.telemetry.inc("pulse_orders_canceled_total")
        elif status == "REJECTED":
            self.telemetry.inc("pulse_orders_rejected_total")
        elif status == "EXPIRED":
            self.telemetry.inc("pulse_orders_expired_total")

        if update.is_terminal:
            self.pending_orders.pop(update.order_id, None)
        else:
            self.pending_orders[update.order_id] = {
                "symbol": update.symbol,
                "status": update.status,
            }

        try:
            return self.strategy.on_order_update(update, self.ctx)
        except Exception:
            self.telemetry.inc("pulse_strategy_errors_total")
            self.telemetry.set_health("degraded", "strategy order-update error", ready=True)
            self.log.exception("strategy on_order_update failed")
            return []

    async def _pending_orders_loop(self) -> None:
        while not self.stop_event.is_set():
            await asyncio.sleep(max(0.2, self.cfg.pending_poll_seconds))
            if not self.pending_orders:
                continue

            for order_id, row in list(self.pending_orders.items()):
                symbol = row.get("symbol", self.cfg.symbol)
                prev_status = str(row.get("status", "")).upper()

                try:
                    update = await self.broker.get_order(symbol, order_id=order_id)
                except Exception as exc:
                    self.telemetry.inc("pulse_orders_errors_total")
                    self.log.warning("pending order poll failed order_id=%s err=%s", order_id, exc)
                    continue

                current_status = update.status.upper()
                if current_status != prev_status or update.is_terminal:
                    self.log.info(
                        "order update order_id=%s status=%s executed=%s",
                        update.order_id,
                        update.status,
                        update.executed_qty,
                    )
                    follow_up = self._apply_order_update(update)
                    await self._execute_commands(follow_up)

    async def _ws_producer_loop(self) -> None:
        endpoint = self.broker.build_ws_endpoint()
        ws_headers = self.broker.build_ws_headers()
        self.log.info("ws endpoint: %s", endpoint)

        reconnect_wait = 1.0
        while not self.stop_event.is_set():
            try:
                connect_kwargs: dict[str, object] = {
                    "ping_interval": 20,
                    "ping_timeout": 20,
                    "close_timeout": 10,
                    "max_queue": 2048,
                }
                if _WS_HEADERS_ARG and ws_headers:
                    connect_kwargs[_WS_HEADERS_ARG] = ws_headers

                async with websockets.connect(
                    endpoint,
                    **connect_kwargs,
                ) as ws:
                    self.telemetry.set_connected(True)
                    reconnect_wait = 1.0
                    self.log.info("websocket connected")

                    async for raw in ws:
                        if self.stop_event.is_set():
                            return

                        self.telemetry.on_ws_message()
                        if not isinstance(raw, str):
                            continue

                        event = self.broker.parse_ws_payload(raw)
                        self._sync_chronos_flow_snapshot()
                        if event is None:
                            continue

                        self.telemetry.on_event_received()
                        item = _QueuedEvent(event=event, enqueued_at_monotonic=time.monotonic())
                        try:
                            await asyncio.wait_for(
                                self.queue.put(item),
                                timeout=max(0.01, self.cfg.queue_offer_timeout_seconds),
                            )
                            self.telemetry.update_queue(self.queue.qsize())
                        except asyncio.TimeoutError:
                            self.telemetry.inc("pulse_dropped_events_total")
                            self.telemetry.set_health("degraded", "queue overflow", ready=True)
                            self.log.warning("event dropped due queue overflow")

            except asyncio.CancelledError:
                return
            except Exception as exc:
                self.telemetry.set_connected(False)
                self.telemetry.inc("pulse_ws_disconnects_total")
                if self.stop_event.is_set():
                    return
                self.telemetry.inc("pulse_ws_reconnects_total")
                self.telemetry.set_health("degraded", f"ws reconnecting after: {exc}", ready=True)
                jitter = random.uniform(0.0, 0.4 * reconnect_wait)
                wait = min(self.cfg.ws_reconnect_max_seconds, reconnect_wait + jitter)
                self.log.warning("websocket disconnected: %s; reconnect in %.2fs", exc, wait)
                await asyncio.sleep(wait)
                reconnect_wait = min(self.cfg.ws_reconnect_max_seconds, reconnect_wait * 2.0)
            finally:
                self.telemetry.set_connected(False)

    def _sync_chronos_flow_snapshot(self) -> None:
        getter = getattr(self.broker, "flow_control_snapshot", None)
        if getter is None or not callable(getter):
            return
        try:
            snapshot = getter()
        except Exception:
            return
        if not isinstance(snapshot, dict):
            return

        state = str(snapshot.get("state", "")).strip().upper()
        if state:
            code_map = {
                "NORMAL": 0.0,
                "THROTTLED": 1.0,
                "PAUSED_BY_FLOW_CONTROL": 2.0,
                "RECOVERING": 3.0,
            }
            self.telemetry.set_gauge("pulse_chronos_flow_state_code", code_map.get(state, -1.0))
            self.telemetry.set_label("chronos_flow_state", state.lower())

        paused = bool(snapshot.get("paused", False))
        self.telemetry.set_gauge("pulse_chronos_flow_paused", 1.0 if paused else 0.0)
        reason = str(snapshot.get("reason", "")).strip() or "flow-control"
        if paused:
            self.telemetry.set_health("degraded", f"chronos flow paused: {reason}", ready=True)

        speed = snapshot.get("speed")
        if speed is not None:
            try:
                self.telemetry.set_gauge("pulse_chronos_session_speed", float(speed))
            except (TypeError, ValueError):
                pass

        data_state = str(snapshot.get("controllerDataState", "")).strip().upper()
        if data_state:
            self.telemetry.set_label("chronos_flow_data_state", data_state.lower())

    async def _telemetry_sink_loop(self) -> None:
        sink = self.telemetry_sink
        if sink is None:
            return

        interval = max(0.5, sink.publish_interval_seconds)
        self.log.info(
            "telemetry sink enabled sink=%s interval=%.2fs",
            sink.sink_id,
            interval,
        )

        while not self.stop_event.is_set():
            snapshot = self.telemetry.snapshot_for_platform()
            counters = dict(snapshot.get("counters", {}))
            gauges = dict(snapshot.get("gauges", {}))
            now_ms = int(time.time() * 1000)

            current_processed = float(counters.get("pulse_events_processed_total", 0.0))
            if (
                self._platform_prev_processed_total is not None
                and self._platform_prev_sent_ms is not None
                and now_ms > self._platform_prev_sent_ms
            ):
                delta_events = max(0.0, current_processed - self._platform_prev_processed_total)
                delta_ms = float(now_ms - self._platform_prev_sent_ms)
                throughput_eps = delta_events / (delta_ms / 1000.0)
                gauges["pulse_throughput_eps"] = max(0.0, throughput_eps)

            self._platform_prev_processed_total = current_processed
            self._platform_prev_sent_ms = now_ms

            payload = {
                "status": snapshot.get("status"),
                "reason": snapshot.get("reason"),
                "connected": snapshot.get("connected"),
                "counters": counters,
                "gauges": gauges,
                "labels": snapshot.get("labels", {}),
                "reportedAt": now_ms,
            }

            try:
                await sink.publish(payload)
            except Exception as exc:
                self.log.warning("telemetry sink publish failed sink=%s err=%s", sink.sink_id, exc)

            try:
                await asyncio.wait_for(self.stop_event.wait(), timeout=interval)
            except asyncio.TimeoutError:
                continue
