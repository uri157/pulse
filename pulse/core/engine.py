from __future__ import annotations

import asyncio
import logging
import random
import time
from dataclasses import dataclass

import websockets

from pulse.adapters.exchange_simulator import AdapterError, ExchangeSimulatorAdapter
from pulse.config import PlatformConfig, RunConfig
from pulse.core.health import HealthServer
from pulse.core.models import MarketEvent, OrderCommand, OrderUpdate, RuntimeContext
from pulse.core.telemetry import RuntimeTelemetry
from pulse.strategies.base import Strategy


@dataclass(slots=True)
class _QueuedEvent:
    event: MarketEvent
    enqueued_at_monotonic: float


class RuntimeEngine:
    def __init__(
        self,
        *,
        adapter: ExchangeSimulatorAdapter,
        strategy: Strategy,
        run_cfg: RunConfig,
        platform_cfg: PlatformConfig,
        telemetry: RuntimeTelemetry,
        logger: logging.Logger,
    ) -> None:
        self.adapter = adapter
        self.strategy = strategy
        self.cfg = run_cfg
        self.platform_cfg = platform_cfg
        self.telemetry = telemetry
        self.log = logger
        self.queue: asyncio.Queue[_QueuedEvent] = asyncio.Queue(maxsize=max(1, self.cfg.queue_maxsize))
        self.pending_orders: dict[str, dict[str, str]] = {}
        self.stop_event = asyncio.Event()
        self._health_server: HealthServer | None = None
        self._platform_prev_processed_total: float | None = None
        self._platform_prev_sent_ms: int | None = None
        self.ctx = RuntimeContext(
            session_id=self.cfg.session_id,
            bot_id=self.cfg.bot_id_hint or self.cfg.api_key,
            symbol=self.cfg.symbol,
            interval=self.cfg.interval,
            stream_mode=self.cfg.stream_mode,
        )

    async def run(self) -> None:
        self.telemetry.set_label("session_id", self.cfg.session_id)
        self.telemetry.set_label("symbol", self.cfg.symbol)
        self.telemetry.set_label("stream_mode", self.cfg.stream_mode)
        self.telemetry.set_label("bot_id", self.ctx.bot_id)

        self._health_server = HealthServer(self.cfg.health_host, self.cfg.health_port, self.telemetry)
        self._health_server.start()

        self.telemetry.set_health("starting", "booting", ready=False)
        self.log.info("health server listening on http://%s:%s", self.cfg.health_host, self.cfg.health_port)

        try:
            if self.cfg.auto_start_session:
                await self._ensure_session_running()

            startup_commands = self.strategy.on_start(self.ctx)
            await self._execute_commands(startup_commands)

            self.telemetry.set_health("healthy", "runtime started", ready=True)

            ws_task = asyncio.create_task(self._ws_producer_loop(), name="ws-producer")
            poll_task = asyncio.create_task(self._pending_orders_loop(), name="pending-orders")
            watch_task = asyncio.create_task(self._session_watch_loop(), name="session-watch")
            tasks = [ws_task, poll_task, watch_task]
            if self.platform_cfg.enabled:
                platform_task = asyncio.create_task(
                    self._platform_publish_loop(),
                    name="platform-publish",
                )
                tasks.append(platform_task)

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

    async def _ensure_session_running(self) -> None:
        session = await self.adapter.get_session(self.cfg.session_id)
        status = str(session.get("status", "")).lower()
        if status == "running":
            self.log.info("session %s already running", self.cfg.session_id)
            return
        if status == "ended":
            self.log.info("session %s is ended; restarting from beginning", self.cfg.session_id)
        await self.adapter.start_session(self.cfg.session_id)
        self.log.info("session %s started", self.cfg.session_id)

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
                update = await self.adapter.place_order(cmd)
                self.telemetry.inc("pulse_orders_submitted_total")
                self.log.info(
                    "order submitted side=%s symbol=%s qty=%s order_id=%s status=%s",
                    cmd.side,
                    cmd.symbol,
                    cmd.quantity,
                    update.order_id,
                    update.status,
                )
            except AdapterError as exc:
                self.telemetry.inc("pulse_orders_errors_total")
                self.telemetry.set_health("degraded", f"order submit error: {exc}", ready=True)
                self.log.error("order submit failed: %s", exc)
                continue

            follow_up = self._apply_order_update(update)
            if follow_up:
                work.extend(follow_up)

    def _apply_order_update(self, update: OrderUpdate) -> list[OrderCommand]:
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
                    update = await self.adapter.get_order(symbol, order_id=order_id)
                except AdapterError as exc:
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

    async def _session_watch_loop(self) -> None:
        if not self.cfg.stop_on_session_end:
            return

        while not self.stop_event.is_set():
            await asyncio.sleep(max(1.0, self.cfg.session_poll_seconds))
            try:
                session = await self.adapter.get_session(self.cfg.session_id)
            except AdapterError as exc:
                self.telemetry.set_health("degraded", f"session poll failed: {exc}", ready=True)
                self.log.warning("session poll failed: %s", exc)
                continue

            status_raw = str(session.get("status", ""))
            status = status_raw.lower()
            if status == "running":
                self.telemetry.set_health("healthy", "running", ready=True)
            elif status == "paused":
                self.telemetry.set_health("degraded", "session paused", ready=True)
            elif status == "created":
                self.telemetry.set_health("degraded", "session created (not started)", ready=True)
            elif status == "ended":
                self.telemetry.set_health("healthy", "session ended", ready=True)
                self.log.info("session ended; stopping pulse runtime")
                self.stop_event.set()
                return
            else:
                self.telemetry.set_health("degraded", f"unknown session status {status_raw}", ready=True)

    async def _ws_producer_loop(self) -> None:
        endpoint = self.adapter.build_ws_endpoint()
        self.log.info("ws endpoint: %s", endpoint)

        reconnect_wait = 1.0
        while not self.stop_event.is_set():
            try:
                async with websockets.connect(
                    endpoint,
                    ping_interval=20,
                    ping_timeout=20,
                    close_timeout=10,
                    max_queue=2048,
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

                        event = self.adapter.parse_ws_payload(raw)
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

    async def _platform_publish_loop(self) -> None:
        interval = max(0.5, self.platform_cfg.publish_interval_seconds)
        path = self.platform_cfg.ingest_path.strip() or "/api/v1/live/telemetry"
        timeout = max(1.0, self.platform_cfg.timeout_seconds)
        self.log.info(
            "platform telemetry enabled path=%s interval=%.2fs timeout=%.2fs",
            path,
            interval,
            timeout,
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
                await self.adapter.post_live_telemetry(path, payload, timeout=timeout)
            except AdapterError as exc:
                self.log.warning("platform telemetry publish failed: %s", exc)

            try:
                await asyncio.wait_for(self.stop_event.wait(), timeout=interval)
            except asyncio.TimeoutError:
                continue
