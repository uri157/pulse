from __future__ import annotations

import json
import threading
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from .telemetry import RuntimeTelemetry


class _Handler(BaseHTTPRequestHandler):
    telemetry: RuntimeTelemetry

    def _write_json(self, status: HTTPStatus, payload: dict) -> None:
        raw = json.dumps(payload).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def _write_text(self, status: HTTPStatus, payload: str, content_type: str) -> None:
        raw = payload.encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def do_GET(self) -> None:  # noqa: N802
        if self.path == "/healthz":
            health = self.telemetry.snapshot_health()
            status = str(health.get("status", "down"))
            code = HTTPStatus.OK if status in {"healthy", "degraded", "starting"} else HTTPStatus.SERVICE_UNAVAILABLE
            self._write_json(code, health)
            return

        if self.path == "/readyz":
            health = self.telemetry.snapshot_health()
            ready = bool(health.get("ready", False))
            code = HTTPStatus.OK if ready else HTTPStatus.SERVICE_UNAVAILABLE
            self._write_json(code, {"ready": ready, "status": health.get("status"), "reason": health.get("reason")})
            return

        if self.path == "/metrics":
            metrics = self.telemetry.render_prometheus()
            self._write_text(HTTPStatus.OK, metrics, "text/plain; version=0.0.4")
            return

        self._write_json(HTTPStatus.NOT_FOUND, {"error": "not found"})

    def log_message(self, fmt: str, *args) -> None:  # noqa: A003
        return


class _ThreadingHealthHTTPServer(ThreadingHTTPServer):
    allow_reuse_address = True


class HealthServer:
    def __init__(self, host: str, port: int, telemetry: RuntimeTelemetry) -> None:
        self._server = _ThreadingHealthHTTPServer((host, port), _Handler)
        _Handler.telemetry = telemetry
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)

    @property
    def bound_host(self) -> str:
        return str(self._server.server_address[0])

    @property
    def bound_port(self) -> int:
        return int(self._server.server_address[1])

    def start(self) -> None:
        self._thread.start()

    def stop(self) -> None:
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=2.0)
