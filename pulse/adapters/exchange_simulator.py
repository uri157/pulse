from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import random
import socket
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from typing import Any

from pulse.core.models import EventKind, MarketEvent, OrderCommand, OrderUpdate
from pulse.core.ports import BrokerCapabilities


class AdapterError(RuntimeError):
    pass


@dataclass
class SimulatorAdapterConfig:
    base_url: str
    ws_url: str
    symbol: str
    stream_mode: str
    interval: str
    api_key: str
    api_secret: str
    recv_window_ms: int = 5000


class ExchangeSimulatorAdapter:
    CAPABILITIES = BrokerCapabilities(
        adapter_id="chronos_simulator",
        display_name="Chronos Simulator",
        supported_stream_modes=("kline", "aggTrade"),
        supports_order_execution=True,
        supports_account_queries=True,
        supports_signed_ws=True,
        supports_chronos_telemetry_ingest=True,
    )

    def __init__(self, cfg: SimulatorAdapterConfig) -> None:
        self.cfg = cfg
        self._latest_seen_tick_id: int = 0
        self._next_seq: int = 1
        self._flow_state: str = "NORMAL"
        self._flow_reason: str | None = None
        self._flow_paused: bool = False
        self._session_speed: float | None = None
        self._controller_data_state: str | None = None

    @property
    def capabilities(self) -> BrokerCapabilities:
        return self.CAPABILITIES

    @staticmethod
    def _now_ms() -> int:
        return int(time.time() * 1000)

    @staticmethod
    def _json_loads(raw: bytes) -> Any:
        if not raw:
            return None
        try:
            return json.loads(raw.decode("utf-8"))
        except json.JSONDecodeError:
            return raw.decode("utf-8", errors="replace")

    @staticmethod
    def _encode_query(params: list[tuple[str, Any]]) -> str:
        return urllib.parse.urlencode([(k, str(v)) for k, v in params])

    def _sign_query(self, params: list[tuple[str, Any]]) -> str:
        canonical = self._encode_query(params)
        signature = hmac.new(
            self.cfg.api_secret.encode("utf-8"),
            canonical.encode("utf-8"),
            hashlib.sha256,
        ).hexdigest()
        return f"{canonical}&signature={signature}"

    @staticmethod
    def _is_retryable(status: int) -> bool:
        return status in {408, 425, 429, 500, 502, 503, 504}

    def _http_request(
        self,
        method: str,
        path: str,
        *,
        raw_query: str | None = None,
        json_body: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
        timeout: float = 20.0,
        retries: int = 3,
    ) -> Any:
        url = self.cfg.base_url.rstrip("/") + path
        if raw_query:
            url = f"{url}?{raw_query}"

        req_headers = {"Accept": "application/json"}
        if headers:
            req_headers.update(headers)

        payload: bytes | None = None
        if json_body is not None:
            req_headers["Content-Type"] = "application/json"
            payload = json.dumps(json_body).encode("utf-8")

        attempts = max(1, retries + 1)
        for attempt in range(1, attempts + 1):
            req = urllib.request.Request(url, data=payload, method=method.upper(), headers=req_headers)
            try:
                with urllib.request.urlopen(req, timeout=timeout) as response:
                    return self._json_loads(response.read())
            except urllib.error.HTTPError as exc:
                body = self._json_loads(exc.read())
                msg = body.get("error") if isinstance(body, dict) else str(body)
                if attempt >= attempts or not self._is_retryable(exc.code):
                    raise AdapterError(f"HTTP {exc.code} {method} {path}: {msg}") from exc
            except (urllib.error.URLError, socket.timeout, TimeoutError, OSError) as exc:
                if attempt >= attempts:
                    raise AdapterError(f"Network error {method} {path}: {exc}") from exc

            wait = min(30.0, 0.8 * (2 ** (attempt - 1)))
            wait += random.uniform(0.0, min(0.5, wait * 0.25))
            time.sleep(wait)

        raise AdapterError(f"request failed unexpectedly {method} {path}")

    def _signed_request(
        self,
        method: str,
        path: str,
        params: list[tuple[str, Any]],
        *,
        timeout: float = 20.0,
        retries: int = 3,
    ) -> Any:
        q = list(params)
        q.append(("timestamp", self._now_ms()))
        q.append(("recvWindow", self.cfg.recv_window_ms))
        raw_query = self._sign_query(q)
        return self._http_request(
            method,
            path,
            raw_query=raw_query,
            headers={"X-MBX-APIKEY": self.cfg.api_key},
            timeout=timeout,
            retries=retries,
        )

    async def get_session(self, session_id: str) -> dict[str, Any]:
        sid = str(session_id or "").strip()
        if not sid:
            raise AdapterError("session_id is required")
        return await asyncio.to_thread(self._http_request, "GET", f"/api/v1/sessions/{sid}")

    async def start_session(self, session_id: str) -> dict[str, Any]:
        sid = str(session_id or "").strip()
        if not sid:
            raise AdapterError("session_id is required")
        return await asyncio.to_thread(self._http_request, "POST", f"/api/v1/sessions/{sid}/start")

    async def place_order(self, command: OrderCommand) -> OrderUpdate:
        if self._flow_paused:
            raise AdapterError(
                f"session is paused by flow control ({self._flow_reason or 'PAUSED_BY_FLOW_CONTROL'})"
            )
        next_seq = self._next_seq
        self._next_seq += 1
        params: list[tuple[str, Any]] = [
            ("symbol", command.symbol),
            ("side", command.side.upper()),
            ("type", command.order_type.upper()),
            ("quantity", command.quantity),
            ("seq", next_seq),
            ("lastSeenTickId", max(0, self._latest_seen_tick_id)),
        ]
        if command.price is not None:
            params.append(("price", command.price))
        if command.client_order_id:
            params.append(("newClientOrderId", command.client_order_id))

        response = await asyncio.to_thread(self._signed_request, "POST", "/api/v3/order", params)
        return self._order_update_from_response(response)

    async def get_order(
        self,
        symbol: str,
        *,
        order_id: str | None = None,
        client_order_id: str | None = None,
    ) -> OrderUpdate:
        params: list[tuple[str, Any]] = [("symbol", symbol)]
        if order_id:
            params.append(("orderId", order_id))
        elif client_order_id:
            params.append(("origClientOrderId", client_order_id))
        else:
            raise AdapterError("order_id or client_order_id is required")

        response = await asyncio.to_thread(self._signed_request, "GET", "/api/v3/order", params)
        return self._order_update_from_response(response)

    async def get_account(self) -> dict[str, Any]:
        return await asyncio.to_thread(self._signed_request, "GET", "/api/v3/account", [])

    async def post_live_telemetry(
        self,
        path: str,
        payload: dict[str, Any],
        *,
        timeout: float = 8.0,
    ) -> dict[str, Any]:
        params: list[tuple[str, Any]] = []
        q = list(params)
        q.append(("timestamp", self._now_ms()))
        q.append(("recvWindow", self.cfg.recv_window_ms))
        raw_query = self._sign_query(q)
        response = await asyncio.to_thread(
            self._http_request,
            "POST",
            path,
            raw_query=raw_query,
            json_body=payload,
            headers={"X-MBX-APIKEY": self.cfg.api_key},
            timeout=timeout,
            retries=1,
        )
        if isinstance(response, dict):
            return response
        return {"ok": True}

    @staticmethod
    def _order_update_from_response(response: Any) -> OrderUpdate:
        if not isinstance(response, dict):
            raise AdapterError(f"unexpected order response type: {type(response).__name__}")
        order_id = str(response.get("orderId") or response.get("order_id") or "")
        if not order_id:
            raise AdapterError(f"order response does not contain orderId: {response}")

        return OrderUpdate(
            order_id=order_id,
            symbol=str(response.get("symbol", "")),
            side=str(response.get("side", "")),
            status=str(response.get("status", "")),
            order_type=str(response.get("type", response.get("orderType", ""))),
            client_order_id=(
                str(response.get("clientOrderId"))
                if response.get("clientOrderId") is not None
                else None
            ),
            price=(float(response["price"]) if response.get("price") is not None else None),
            orig_qty=(
                float(response["origQty"])
                if response.get("origQty") is not None
                else (float(response["orig_qty"]) if response.get("orig_qty") is not None else None)
            ),
            executed_qty=(
                float(response["executedQty"])
                if response.get("executedQty") is not None
                else (
                    float(response["executed_qty"])
                    if response.get("executed_qty") is not None
                    else None
                )
            ),
            raw=dict(response),
        )

    async def bootstrap_bot(
        self,
        *,
        label: str,
        description: str | None = None,
        bind_session_id: str | None = None,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {"label": label}
        if description:
            payload["description"] = description
        if bind_session_id:
            payload["activeSessionId"] = bind_session_id

        return await asyncio.to_thread(self._http_request, "POST", "/api/v1/bots", json_body=payload)

    async def bind_bot(self, bot_id: str, session_id: str) -> dict[str, Any]:
        return await asyncio.to_thread(
            self._http_request,
            "POST",
            f"/api/v1/bots/{urllib.parse.quote(bot_id, safe='')}/bind",
            json_body={"sessionId": session_id},
        )

    async def enable_bot(self, bot_id: str) -> dict[str, Any]:
        return await asyncio.to_thread(
            self._http_request,
            "POST",
            f"/api/v1/bots/{urllib.parse.quote(bot_id, safe='')}/enable",
        )

    def build_stream_name(self) -> str:
        mode = self.cfg.stream_mode.strip().lower()
        symbol = self.cfg.symbol.strip().upper()
        if mode == "aggtrade":
            return f"aggTrade:{symbol}"
        return f"kline@{self.cfg.interval}:{symbol}"

    def build_ws_endpoint(self) -> str:
        params: list[tuple[str, Any]] = [("streams", self.build_stream_name())]
        params.append(("timestamp", self._now_ms()))
        params.append(("recvWindow", self.cfg.recv_window_ms))
        return f"{self.cfg.ws_url.rstrip('/')}/ws?{self._sign_query(params)}"

    def build_ws_headers(self) -> dict[str, str]:
        return {"X-MBX-APIKEY": self.cfg.api_key}

    def parse_ws_payload(self, message: str) -> MarketEvent | None:
        try:
            payload = json.loads(message)
        except json.JSONDecodeError:
            return None

        if not isinstance(payload, dict):
            return None

        event = str(payload.get("event", ""))
        data = payload.get("data")
        if event == "session_snapshot" and isinstance(data, dict):
            snapshot_tick = int(data.get("currentTickId", 0) or 0)
            self._latest_seen_tick_id = max(self._latest_seen_tick_id, snapshot_tick)
            snapshot_speed = data.get("speed")
            if snapshot_speed is not None:
                try:
                    self._session_speed = float(snapshot_speed)
                except (TypeError, ValueError):
                    self._session_speed = self._session_speed
            self._flow_state = "NORMAL"
            self._flow_paused = False
            self._flow_reason = None
            self._controller_data_state = None
            return None

        if event == "session_state" and isinstance(data, dict):
            state = str(data.get("state", "")).strip().upper() or "NORMAL"
            self._flow_state = state
            self._flow_reason = str(data.get("reason", "")).strip() or None
            self._flow_paused = state == "PAUSED_BY_FLOW_CONTROL"
            new_speed = data.get("newSpeed")
            if new_speed is not None:
                try:
                    self._session_speed = float(new_speed)
                except (TypeError, ValueError):
                    pass
            return None

        if event == "flow_metrics" and isinstance(data, dict):
            self._controller_data_state = str(
                data.get("controllerDataState", "INSUFFICIENT_DATA")
            ).strip() or "INSUFFICIENT_DATA"
            return None

        if event not in {"kline", "aggTrade"} or not isinstance(data, dict):
            return None

        if event == "kline":
            symbol = str(data.get("symbol", ""))
            close_time = int(data.get("closeTime", 0))
            tick_id = int(data.get("tickId", 0) or 0)
            self._latest_seen_tick_id = max(self._latest_seen_tick_id, tick_id)
            return MarketEvent(
                kind=EventKind.KLINE,
                symbol=symbol,
                event_time_ms=close_time,
                payload=data,
                tick_id=tick_id or None,
            )

        symbol = str(data.get("symbol", ""))
        trade_time = int(data.get("tradeTime", 0))
        tick_id = int(data.get("tickId", 0) or 0)
        self._latest_seen_tick_id = max(self._latest_seen_tick_id, tick_id)
        return MarketEvent(
            kind=EventKind.AGG_TRADE,
            symbol=symbol,
            event_time_ms=trade_time,
            payload=data,
            tick_id=tick_id or None,
        )

    def flow_control_snapshot(self) -> dict[str, Any]:
        return {
            "state": self._flow_state,
            "reason": self._flow_reason,
            "paused": self._flow_paused,
            "speed": self._session_speed,
            "controllerDataState": self._controller_data_state,
        }
