"""Standard-library ThreadingHTTPServer exposing harvester index and revert APIs."""

from __future__ import annotations

import argparse
import json
import os
import threading
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import parse_qs, urlparse

from harvester_slot_index.cli import HarvesterIndexRuntime
from harvester_slot_index.county_grid_shard import ConfigHashMismatchError
from harvester_slot_index.harvest_epoch_swap import EpochConflictError

ROUTE_CATALOG = (
    {"method": "GET", "path": "/healthz", "summary": "Liveness and active epoch/config_hash state"},
    {"method": "GET", "path": "/routes", "summary": "Registered HTTP API routes"},
    {"method": "POST", "path": "/api/v1/harvester/feed/publish", "summary": "Publish delta feed and swap epoch"},
    {"method": "POST", "path": "/api/v1/harvester/fault/revert", "summary": "Tombstone faulty harvester and revert"},
    {"method": "POST", "path": "/api/v1/harvester/fleet/search", "summary": "Calibrated multi-channel fleet search"},
    {"method": "GET", "path": "/api/v1/harvester/audit/recent", "summary": "Recent WAL sync and revert vouchers"},
)


class HarvesterRequestHandler(BaseHTTPRequestHandler):
    """HTTP handler dispatching JSON requests to HarvesterIndexRuntime."""

    runtime: HarvesterIndexRuntime
    runtime_lock: threading.RLock

    def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
        return

    def _send_json(self, status: HTTPStatus, payload: dict[str, Any]) -> None:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(int(status))
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _read_json_body(self) -> dict[str, Any]:
        raw_len = self.headers.get("Content-Length", "0").strip()
        try:
            length = int(raw_len)
        except ValueError as exc:
            raise ValueError("Invalid Content-Length header") from exc
        if length <= 0:
            raise ValueError("Request body must be non-empty JSON")
        raw_bytes = self.rfile.read(length)
        data = json.loads(raw_bytes.decode("utf-8"))
        if not isinstance(data, dict):
            raise ValueError("Request JSON payload must be an object")
        return data

    def do_GET(self) -> None:  # noqa: N802
        parsed = urlparse(self.path)
        if parsed.path == "/healthz":
            with self.runtime_lock:
                state = self.runtime.epoch_swap.get_state()
                grid = self.runtime.grid_shard
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "status": "ok",
                        "active_epoch": state["active_epoch"],
                        "healthy_epoch": state["healthy_epoch"],
                        "config_hash": state["config_hash"],
                        "revision": state["revision"],
                        "circuit_open": state["circuit_open"],
                        "journal_mode": self.runtime.wal_db.get_journal_mode(),
                        "effective_slot_count": grid.effective_slot_count,
                        "county_shard_count": grid.county_shard_count,
                        "slot_fingerprint": grid.active_slot_fingerprint,
                        "version_fingerprint": grid.version_fingerprint,
                        "recovery": grid.recovery_report,
                    },
                )
            return

        if parsed.path == "/routes":
            self._send_json(
                HTTPStatus.OK,
                {
                    "service": "harvester-slot-index",
                    "routes": list(ROUTE_CATALOG),
                },
            )
            return

        if parsed.path == "/api/v1/harvester/audit/recent":
            qs = parse_qs(parsed.query)
            limit = int(qs.get("limit", ["20"])[0])
            with self.runtime_lock:
                events = self.runtime.audit.recent_events(limit=limit)
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "active_epoch": self.runtime.audit.active_epoch,
                        "config_hash": self.runtime.audit.active_config_hash,
                        "events": [
                            {
                                "event_id": ev.event_id,
                                "event_type": ev.event_type,
                                "epoch_id": ev.epoch_id,
                                "previous_epoch": ev.previous_epoch,
                                "config_hash": ev.config_hash,
                                "machine_id": ev.machine_id,
                                "voucher_digest": ev.voucher_digest,
                                "detail": ev.detail,
                                "created_at": ev.created_at,
                            }
                            for ev in events
                        ],
                    },
                )
            return

        self._send_json(HTTPStatus.NOT_FOUND, {"error": f"Unknown route: {parsed.path}"})

    def do_POST(self) -> None:  # noqa: N802
        parsed = urlparse(self.path)
        try:
            body = self._read_json_body()
            with self.runtime_lock:
                if parsed.path == "/api/v1/harvester/feed/publish":
                    expected_rev = body.get("expected_revision")
                    mark_healthy = bool(body.get("mark_healthy", True))
                    res = self.runtime.publish_feed_payload(
                        body,
                        expected_revision=int(expected_rev) if expected_rev is not None else None,
                        mark_healthy=mark_healthy,
                    )
                    self._send_json(HTTPStatus.OK, res)
                    return

                if parsed.path == "/api/v1/harvester/fault/revert":
                    res = self.runtime.revert_fault_payload(body)
                    self._send_json(HTTPStatus.OK, res)
                    return

                if parsed.path == "/api/v1/harvester/fleet/search":
                    res = self.runtime.search_fleet_payload(body)
                    self._send_json(HTTPStatus.OK, res)
                    return

            self._send_json(HTTPStatus.NOT_FOUND, {"error": f"Unknown route: {parsed.path}"})
        except (EpochConflictError, ConfigHashMismatchError) as exc:
            self._send_json(HTTPStatus.CONFLICT, {"error": str(exc)})
        except (ValueError, KeyError, json.JSONDecodeError) as exc:
            self._send_json(HTTPStatus.BAD_REQUEST, {"error": str(exc)})
        except Exception as exc:  # pragma: no cover
            self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"error": str(exc)})


def create_server(
    host: str = "127.0.0.1",
    port: int = 8000,
    db_path: str | None = None,
    config_dir: str | None = None,
) -> ThreadingHTTPServer:
    """Create a configured ThreadingHTTPServer bound to the given host/port."""
    resolved_db = db_path or os.environ.get("HARVEST_DB_PATH", "var/harvester_index.db")
    runtime = HarvesterIndexRuntime(resolved_db, config_dir=config_dir)
    lock = threading.RLock()

    class BoundHandler(HarvesterRequestHandler):
        pass

    BoundHandler.runtime = runtime
    BoundHandler.runtime_lock = lock
    return ThreadingHTTPServer((host, port), BoundHandler)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Start harvester_slot_index HTTP service")
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=int(os.environ.get("PORT", "8000")))
    parser.add_argument("--db", default=os.environ.get("HARVEST_DB_PATH", "var/harvester_index.db"))
    args = parser.parse_args(argv)

    server = create_server(host=args.host, port=args.port, db_path=args.db)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
