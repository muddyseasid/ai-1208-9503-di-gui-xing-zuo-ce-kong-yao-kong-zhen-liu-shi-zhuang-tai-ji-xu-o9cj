from __future__ import annotations

import base64
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
from typing import Any
from urllib.parse import unquote, urlparse

from leo_telecmd_fsm.constellation_wal_db.contracts import OptimisticLockError
from leo_telecmd_fsm.coordinator import TelecommandCoordinator
from leo_telecmd_fsm.pass_window_ingress.contracts import SessionClosedError

REGISTERED_ROUTES: tuple[dict[str, str], ...] = (
    {"method": "GET", "path": "/healthz", "summary": "Liveness and SQLite WAL status"},
    {"method": "GET", "path": "/routes", "summary": "List registered HTTP API routes"},
    {"method": "GET", "path": "/api/v1/ephemeris/version", "summary": "Get active ephemeris command policy"},
    {"method": "POST", "path": "/api/v1/ephemeris/version", "summary": "Publish or rollback ephemeris policy version"},
    {"method": "POST", "path": "/api/v1/passes", "summary": "Open a LEO pass-window streaming session"},
    {"method": "POST", "path": "/api/v1/passes/{session_id}/chunks", "summary": "Feed raw or UTF-8 chunk into pass session"},
    {"method": "POST", "path": "/api/v1/passes/{session_id}/cancel", "summary": "Cancel pass session and quarantine partial frame"},
    {"method": "POST", "path": "/api/v1/confirmations/{confirm_token}", "summary": "Submit secondary operator signoff for critical burn"},
    {"method": "GET", "path": "/api/v1/satellites/{sat_id}/queue", "summary": "Query satellite uplink queue, watermark, and quarantine"},
)


class TelecommandHTTPServer(ThreadingHTTPServer):
    allow_reuse_address = True
    daemon_threads = True

    def __init__(self, server_address: tuple[str, int], coordinator: TelecommandCoordinator) -> None:
        self.coordinator = coordinator
        super().__init__(server_address, TelecommandRequestHandler)


class TelecommandRequestHandler(BaseHTTPRequestHandler):
    server: TelecommandHTTPServer

    def log_message(self, format: str, *args: Any) -> None:
        return

    def _send_json(self, status: int, payload: dict[str, Any]) -> None:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _read_json_body(self) -> dict[str, Any]:
        length = int(self.headers.get("Content-Length", "0") or "0")
        if length <= 0:
            return {}
        raw = self.rfile.read(length)
        if not raw:
            return {}
        data = json.loads(raw.decode("utf-8"))
        if not isinstance(data, dict):
            raise ValueError("request body must be a JSON object")
        return data

    def do_GET(self) -> None:
        parsed = urlparse(self.path)
        path = parsed.path.rstrip("/") or "/"
        coord = self.server.coordinator

        if path == "/healthz":
            snap = coord.store.health_snapshot()
            self._send_json(HTTPStatus.OK, {"ok": True, "service": "leo_telecmd_fsm", "wal": snap})
            return

        if path == "/routes":
            self._send_json(HTTPStatus.OK, {"ok": True, "routes": list(REGISTERED_ROUTES)})
            return

        if path == "/api/v1/ephemeris/version":
            active = coord.store.get_active_policy()
            all_policies = [p.to_dict() for p in coord.store.list_policies()]
            self._send_json(
                HTTPStatus.OK,
                {"ok": True, "active": active.to_dict(), "policies": all_policies},
            )
            return

        parts = [unquote(p) for p in path.strip("/").split("/")]
        if len(parts) == 5 and parts[:3] == ["api", "v1", "satellites"] and parts[4] == "queue":
            sat_id = parts[3]
            self._send_json(HTTPStatus.OK, {"ok": True, **coord.satellite_status(sat_id)})
            return

        self._send_json(HTTPStatus.NOT_FOUND, {"ok": False, "error": f"route not found: {path}"})

    def do_POST(self) -> None:
        parsed = urlparse(self.path)
        path = parsed.path.rstrip("/") or "/"
        coord = self.server.coordinator
        try:
            body = self._read_json_body()
        except Exception as exc:
            self._send_json(HTTPStatus.BAD_REQUEST, {"ok": False, "error": f"invalid JSON body: {exc}"})
            return

        parts = [unquote(p) for p in path.strip("/").split("/")]

        try:
            if path == "/api/v1/passes":
                sat_id = str(body.get("sat_id", "")).strip()
                if not sat_id:
                    self._send_json(HTTPStatus.BAD_REQUEST, {"ok": False, "error": "sat_id is required"})
                    return
                station = str(body.get("ground_station", "KS-01"))
                sid = body.get("session_id")
                state = coord.open_pass(sat_id=sat_id, ground_station=station, session_id=sid)
                self._send_json(HTTPStatus.CREATED, {"ok": True, "session": state.to_dict()})
                return

            if len(parts) == 5 and parts[:3] == ["api", "v1", "passes"] and parts[4] == "chunks":
                session_id = parts[3]
                eof = bool(body.get("eof", False))
                if "chunk_b64" in body and body["chunk_b64"] is not None:
                    raw = base64.b64decode(str(body["chunk_b64"]))
                else:
                    raw = str(body.get("chunk_text", "")).encode("utf-8")
                report = coord.feed_chunk(session_id=session_id, data=raw, eof=eof)
                self._send_json(HTTPStatus.OK, {"ok": True, "report": report.to_dict()})
                return

            if len(parts) == 5 and parts[:3] == ["api", "v1", "passes"] and parts[4] == "cancel":
                session_id = parts[3]
                reason = str(body.get("reason", "http_cancel"))
                result = coord.cancel_pass(session_id=session_id, reason=reason)
                self._send_json(HTTPStatus.OK, {"ok": True, **result})
                return

            if len(parts) == 4 and parts[:3] == ["api", "v1", "confirmations"]:
                token = parts[3]
                sec_op = str(body.get("secondary_operator", "")).strip()
                decision = coord.confirm_critical(confirm_token=token, secondary_operator=sec_op)
                self._send_json(HTTPStatus.OK, {"ok": True, "decision": decision.to_dict()})
                return

            if path == "/api/v1/ephemeris/version":
                version_id = str(body.get("version_id", "")).strip()
                if not version_id:
                    self._send_json(HTTPStatus.BAD_REQUEST, {"ok": False, "error": "version_id is required"})
                    return
                if "expected_catalog_revision" not in body:
                    self._send_json(
                        HTTPStatus.BAD_REQUEST,
                        {"ok": False, "error": "expected_catalog_revision is required"},
                    )
                    return
                expected_rev = int(body["expected_catalog_revision"])
                action = str(body.get("action", "publish")).lower()
                if action == "switch":
                    record = coord.switch_ephemeris_version(version_id, expected_rev)
                else:
                    allowed = tuple(body["allowed_opcodes"]) if "allowed_opcodes" in body else None
                    record = coord.publish_ephemeris_version(
                        version_id=version_id,
                        expected_catalog_revision=expected_rev,
                        allowed_opcodes=allowed,
                        max_delta_v_mps=body.get("max_delta_v_mps"),
                        max_slew_deg=body.get("max_slew_deg"),
                        max_burn_sec=body.get("max_burn_sec"),
                        activate=bool(body.get("activate", True)),
                    )
                self._send_json(HTTPStatus.OK, {"ok": True, "policy": record.to_dict()})
                return

            self._send_json(HTTPStatus.NOT_FOUND, {"ok": False, "error": f"route not found: {path}"})
        except OptimisticLockError as exc:
            self._send_json(
                HTTPStatus.CONFLICT,
                {
                    "ok": False,
                    "error": str(exc),
                    "expected_revision": exc.expected_revision,
                    "actual_revision": exc.actual_revision,
                },
            )
        except SessionClosedError as exc:
            self._send_json(HTTPStatus.CONFLICT, {"ok": False, "error": str(exc)})
        except KeyError as exc:
            self._send_json(HTTPStatus.NOT_FOUND, {"ok": False, "error": str(exc)})
        except ValueError as exc:
            self._send_json(HTTPStatus.BAD_REQUEST, {"ok": False, "error": str(exc)})


def create_http_server(
    host: str,
    port: int,
    data_dir: str | Path,
) -> TelecommandHTTPServer:
    coordinator = TelecommandCoordinator(data_dir=data_dir)
    return TelecommandHTTPServer((host, port), coordinator)
