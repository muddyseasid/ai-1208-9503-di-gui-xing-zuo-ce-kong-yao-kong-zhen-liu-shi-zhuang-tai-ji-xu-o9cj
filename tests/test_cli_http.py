from __future__ import annotations

import contextlib
import io
import json
import tempfile
import threading
import unittest
import urllib.error
import urllib.request

from leo_telecmd_fsm.cli import main as cli_main
from leo_telecmd_fsm.coordinator import build_wire_frame
from leo_telecmd_fsm.http_api import create_http_server


class TestCliAndHttpApi(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _run_cli_json(self, argv: list[str]) -> tuple[int, dict]:
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            rc = cli_main(argv)
        return rc, json.loads(buf.getvalue())

    def _http_json(self, base_url: str, method: str, path: str, body: dict | None = None) -> tuple[int, dict]:
        data = json.dumps(body).encode("utf-8") if body is not None else None
        headers = {"Content-Type": "application/json"} if body is not None else {}
        req = urllib.request.Request(f"{base_url}{path}", data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=5) as resp:
                return resp.status, json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as err:
            return err.code, json.loads(err.read().decode("utf-8"))

    def test_cli_demo_executes_cleanly_and_is_repeatable(self) -> None:
        rc1, out1 = self._run_cli_json(["demo", "--data-dir", self._tmp.name])
        self.assertEqual(rc1, 0)
        self.assertTrue(out1["ok"])
        self.assertGreaterEqual(out1["early_telemetry_emits"], 1)
        self.assertEqual(out1["stale_version_intercepted"][0]["reason_code"], "STALE_EPHEMERIS_VERSION")

        rc2, out2 = self._run_cli_json(["demo", "--data-dir", self._tmp.name])
        self.assertEqual(rc2, 0)
        self.assertTrue(out2["ok"])
        self.assertGreater(out2["watermark_seq"], out1["watermark_seq"])

    def test_cli_bench_reports_throughput_p95_and_peak_memory(self) -> None:
        rc, out = self._run_cli_json(["bench", "--items", "120", "--data-dir", self._tmp.name])
        self.assertEqual(rc, 0)
        self.assertTrue(out["ok"])
        self.assertEqual(out["committed"], 120)
        self.assertGreater(out["throughput_frames_per_sec"], 50.0)
        self.assertGreaterEqual(out["peak_memory_kib"], 0.0)
        self.assertLess(out["elapsed_ms"], 5000.0)

    def test_cli_fuzz_verifies_three_way_split_parity(self) -> None:
        rc, out = self._run_cli_json(["fuzz", "--seed", "7", "--iterations", "10", "--data-dir", self._tmp.name])
        self.assertEqual(rc, 0)
        self.assertTrue(out["ok"])
        self.assertEqual(out["equivalence_failures"], 0)
        self.assertGreater(out["total_committed"], 0)
        self.assertGreater(out["total_quarantined"], 0)

    def test_http_healthz_and_routes_endpoints(self) -> None:
        server = create_http_server("127.0.0.1", 0, self._tmp.name)
        port = server.server_address[1]
        base = f"http://127.0.0.1:{port}"
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            st_h, body_h = self._http_json(base, "GET", "/healthz")
            self.assertEqual(st_h, 200)
            self.assertTrue(body_h["ok"])
            self.assertEqual(body_h["wal"]["journal_mode"], "wal")

            st_r, body_r = self._http_json(base, "GET", "/routes")
            self.assertEqual(st_r, 200)
            paths = {r["path"] for r in body_r["routes"]}
            self.assertIn("/api/v1/passes", paths)
            self.assertIn("/api/v1/ephemeris/version", paths)
            self.assertIn("/api/v1/satellites/{sat_id}/queue", paths)
        finally:
            server.shutdown()
            server.server_close()
            server.coordinator.close()
            thread.join(timeout=3)

    def test_http_pass_chunk_stream_two_phase_confirm_and_queue_query(self) -> None:
        server = create_http_server("127.0.0.1", 0, self._tmp.name)
        port = server.server_address[1]
        base = f"http://127.0.0.1:{port}"
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            st_p, body_p = self._http_json(base, "POST", "/api/v1/passes", {"sat_id": "LEO-99", "ground_station": "KS-01"})
            self.assertEqual(st_p, 201)
            sid = body_p["session"]["session_id"]

            f1 = build_wire_frame(1, "LEO-99", {"op": "TELEM_PING", "band": "Ka"}).decode("utf-8")
            f2 = build_wire_frame(
                2,
                "LEO-99",
                {
                    "op": "ORBIT_BURN",
                    "delta_v_mps": 2.5,
                    "burn_sec": 18.0,
                    "thruster": "MAIN-A",
                    "auth_primary": "ops-one",
                },
            ).decode("utf-8")
            st_c1, rep1 = self._http_json(base, "POST", f"/api/v1/passes/{sid}/chunks", {"chunk_text": f1[:25], "eof": False})
            self.assertEqual(st_c1, 200)
            st_c2, rep2 = self._http_json(base, "POST", f"/api/v1/passes/{sid}/chunks", {"chunk_text": f1[25:] + f2, "eof": True})
            self.assertEqual(st_c2, 200)
            decisions = rep2["report"]["decisions"]
            self.assertEqual(decisions[0]["disposition"], "COMMITTED_IMMEDIATE")
            self.assertEqual(decisions[1]["disposition"], "PENDING_DUAL_CONFIRM")
            token = decisions[1]["confirm_token"]

            st_cfm, cfm_body = self._http_json(
                base,
                "POST",
                f"/api/v1/confirmations/{token}",
                {"secondary_operator": "ops-two"},
            )
            self.assertEqual(st_cfm, 200)
            self.assertEqual(cfm_body["decision"]["disposition"], "COMMITTED_DUAL_CONFIRMED")

            st_q, q_body = self._http_json(base, "GET", "/api/v1/satellites/LEO-99/queue")
            self.assertEqual(st_q, 200)
            self.assertEqual(q_body["watermark"]["highest_committed_seq"], 2)
            self.assertEqual(q_body["queue_count"], 2)
        finally:
            server.shutdown()
            server.server_close()
            server.coordinator.close()
            thread.join(timeout=3)

    def test_http_ephemeris_optimistic_lock_and_pass_cancel_quarantine(self) -> None:
        server = create_http_server("127.0.0.1", 0, self._tmp.name)
        port = server.server_address[1]
        base = f"http://127.0.0.1:{port}"
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            st_v, body_v = self._http_json(base, "GET", "/api/v1/ephemeris/version")
            self.assertEqual(st_v, 200)
            rev = body_v["active"]["catalog_revision"]

            st_p, body_p = self._http_json(base, "POST", "/api/v1/passes", {"sat_id": "LEO-88"})
            sid = body_p["session"]["session_id"]
            self._http_json(
                base,
                "POST",
                f"/api/v1/passes/{sid}/chunks",
                {"chunk_text": '@CMD[seq=1,sat=LEO-88] {"op":"ORBIT_BURN"', "eof": False},
            )
            st_can, can_body = self._http_json(base, "POST", f"/api/v1/passes/{sid}/cancel", {"reason": "loss_of_signal"})
            self.assertEqual(st_can, 200)
            self.assertEqual(can_body["quarantined_partials"][0]["reason_code"], "PASS_CANCELLED_PARTIAL")

            st_bad, _ = self._http_json(
                base,
                "POST",
                "/api/v1/ephemeris/version",
                {"version_id": "ephem-bad", "expected_catalog_revision": rev + 99},
            )
            self.assertEqual(st_bad, 409)

            st_up, up_body = self._http_json(
                base,
                "POST",
                "/api/v1/ephemeris/version",
                {"version_id": "ephem-2026.12-r9", "expected_catalog_revision": rev},
            )
            self.assertEqual(st_up, 200)
            self.assertEqual(up_body["policy"]["version_id"], "ephem-2026.12-r9")
        finally:
            server.shutdown()
            server.server_close()
            server.coordinator.close()
            thread.join(timeout=3)

    def test_http_malformed_byte_isolated_with_original_offset_and_good_frame_enqueued(self) -> None:
        server = create_http_server("127.0.0.1", 0, self._tmp.name)
        port = server.server_address[1]
        base = f"http://127.0.0.1:{port}"
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            _, body_p = self._http_json(base, "POST", "/api/v1/passes", {"sat_id": "LEO-77"})
            sid = body_p["session"]["session_id"]
            # One illegal 0xFF byte (base64 /w==), then a legal frame.
            st_c1, _ = self._http_json(
                base, "POST", f"/api/v1/passes/{sid}/chunks", {"chunk_b64": "/w==", "eof": False}
            )
            self.assertEqual(st_c1, 200)
            frame = build_wire_frame(1, "LEO-77", {"op": "TELEM_PING", "band": "Ka"}).decode("utf-8")
            st_c2, _ = self._http_json(
                base, "POST", f"/api/v1/passes/{sid}/chunks", {"chunk_text": frame, "eof": True}
            )
            self.assertEqual(st_c2, 200)

            st_q, q_body = self._http_json(base, "GET", "/api/v1/satellites/LEO-77/queue")
            self.assertEqual(st_q, 200)
            self.assertEqual([q["seq"] for q in q_body["uplink_queue"]], [1])
            self.assertEqual(len(q_body["quarantined"]), 1)
            bad = q_body["quarantined"][0]
            self.assertEqual(bad["reason_code"], "MALFORMED_UTF8_BYTE")
            self.assertEqual(bad["byte_offset"], 0)
        finally:
            server.shutdown()
            server.server_close()
            server.coordinator.close()
            thread.join(timeout=3)

    def test_http_lost_quote_recovers_and_enqueues_following_frame(self) -> None:
        server = create_http_server("127.0.0.1", 0, self._tmp.name)
        port = server.server_address[1]
        base = f"http://127.0.0.1:{port}"
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            _, body_p = self._http_json(base, "POST", "/api/v1/passes", {"sat_id": "LEO-78"})
            sid = body_p["session"]["session_id"]
            damaged = '@CMD[seq=1,sat=LEO-78] {"op":"TELEM_PING","band":"Ka} @END '
            good = build_wire_frame(2, "LEO-78", {"op": "TELEM_PING", "band": "X"}).decode("utf-8")
            # Split across two requests to also exercise cross-chunk recovery.
            self._http_json(
                base, "POST", f"/api/v1/passes/{sid}/chunks",
                {"chunk_text": damaged + good[:20], "eof": False},
            )
            _, _ = self._http_json(
                base, "POST", f"/api/v1/passes/{sid}/chunks",
                {"chunk_text": good[20:], "eof": True},
            )
            st_q, q_body = self._http_json(base, "GET", "/api/v1/satellites/LEO-78/queue")
            self.assertEqual(st_q, 200)
            self.assertEqual([q["seq"] for q in q_body["uplink_queue"]], [2])
            self.assertEqual(
                [q["reason_code"] for q in q_body["quarantined"]], ["MALFORMED_TOKEN"]
            )
        finally:
            server.shutdown()
            server.server_close()
            server.coordinator.close()
            thread.join(timeout=3)


if __name__ == "__main__":
    unittest.main()
