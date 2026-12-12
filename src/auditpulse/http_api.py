"""Standard-library HTTP adapter for audit stream operations."""
import base64
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from typing import Any
from urllib.parse import parse_qs, urlparse

from .workbench import Workbench


ROUTES = [
    {"method": "GET", "path": "/healthz"},
    {"method": "GET", "path": "/routes"},
    {"method": "GET", "path": "/v1/status"},
    {"method": "GET", "path": "/v1/snapshots"},
    {"method": "GET", "path": "/v1/leases"},
    {"method": "POST", "path": "/v1/streams/start"},
    {"method": "POST", "path": "/v1/streams/chunk"},
    {"method": "POST", "path": "/v1/streams/publish"},
    {"method": "POST", "path": "/v1/leases"},
]


def handle_api(
    workbench: Workbench,
    method: str,
    target: str,
    payload: dict[str, Any] | None = None,
) -> tuple[int, dict[str, Any]]:
    parsed = urlparse(target)
    path = parsed.path.rstrip("/") or "/"
    body = payload or {}
    try:
        if method == "GET" and path == "/healthz":
            return 200, {"status": "ok", "service": "auditpulse"}
        if method == "GET" and path == "/routes":
            return 200, {"routes": ROUTES}
        if method == "GET" and path == "/v1/status":
            session_id = parse_qs(parsed.query)["session_id"][0]
            return 200, workbench.status(session_id)
        if method == "GET" and path == "/v1/snapshots":
            session_id = parse_qs(parsed.query).get("session_id", [None])[0]
            return 200, {"items": workbench.snapshots(session_id)}
        if method == "GET" and path == "/v1/leases":
            lease_id = parse_qs(parsed.query)["lease_id"][0]
            return 200, workbench.read_lease(lease_id)
        if method == "POST" and path == "/v1/streams/start":
            return 200, workbench.start(str(body["session_id"]))
        if method == "POST" and path == "/v1/streams/chunk":
            session_id = str(body["session_id"])
            data = base64.b64decode(str(body["data_b64"]), validate=True)
            width = int(body.get("chunk_width", len(data) or 1))
            return 200, workbench.feed(session_id, data, width)
        if method == "POST" and path == "/v1/streams/publish":
            return 200, workbench.publish(str(body["session_id"]))
        if method == "POST" and path == "/v1/leases":
            return 200, workbench.lease(str(body["session_id"]))
        return 404, {"error": "route-not-found", "path": path}
    except KeyError as exc:
        return 400, {"error": "missing-field", "field": str(exc)}
    except (ValueError, TypeError) as exc:
        return 400, {"error": "invalid-request", "detail": str(exc)}


def make_server(workbench: Workbench, host: str = "127.0.0.1", port: int = 24485):
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            self._handle("GET")

        def do_POST(self):
            self._handle("POST")

        def _handle(self, method):
            body = {}
            if method == "POST":
                length = int(self.headers.get("Content-Length", "0"))
                if length:
                    body = json.loads(self.rfile.read(length).decode("utf-8"))
            status, payload = handle_api(workbench, method, self.path, body)
            encoded = json.dumps(payload, ensure_ascii=False, sort_keys=True).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(encoded)))
            self.end_headers()
            self.wfile.write(encoded)

        def log_message(self, *_args):
            return

    return ThreadingHTTPServer((host, int(port)), Handler)
