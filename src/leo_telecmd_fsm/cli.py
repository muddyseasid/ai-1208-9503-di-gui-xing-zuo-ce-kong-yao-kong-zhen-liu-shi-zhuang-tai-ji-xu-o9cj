from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import random
import sys
import tempfile
import time
import tracemalloc
from typing import Any
import uuid

from leo_telecmd_fsm.coordinator import TelecommandCoordinator, build_wire_frame
from leo_telecmd_fsm.http_api import create_http_server


def default_data_dir() -> str:
    return os.environ.get("DATA_DIR") or os.path.join(tempfile.gettempdir(), "leo_telecmd_fsm")


def _split_chunks(raw: bytes, mode: str, rng: random.Random) -> list[bytes]:
    if mode == "whole":
        return [raw]
    if mode == "single_byte":
        return [raw[i : i + 1] for i in range(len(raw))]
    chunks, idx, total = [], 0, len(raw)
    while idx < total:
        step = rng.randint(1, 17)
        chunks.append(raw[idx : idx + step])
        idx += step
    return chunks


def _run_stream_capture(raw: bytes, sat_id: str, mode: str, seed: int) -> dict[str, Any]:
    chunks = _split_chunks(raw, mode, random.Random(seed))
    with tempfile.TemporaryDirectory(prefix="leo_fuzz_") as tmp_dir:
        coord = TelecommandCoordinator(data_dir=tmp_dir)
        try:
            sess = coord.open_pass(sat_id=sat_id, ground_station="BJ-02")
            early_out, dec_out, an_out = [], [], []
            for idx, piece in enumerate(chunks):
                rep = coord.feed_chunk(sess.session_id, piece, eof=(idx == len(chunks) - 1))
                an_out.extend((a.kind, a.byte_offset, a.char_offset) for a in rep.anomalies)
                early_out.extend({"disposition": e.disposition.value, "seq": e.seq, "opcode": e.opcode, "reason": e.reason_code} for e in rep.early_emits)
                dec_out.extend({"disposition": d.disposition.value, "seq": d.seq, "opcode": d.opcode, "reason": d.reason_code} for d in rep.decisions)
            status = coord.satellite_status(sat_id)
            return {
                "anomalies": an_out,
                "early_emits": early_out,
                "decisions": dec_out,
                "watermark_seq": status["watermark"]["highest_committed_seq"],
                "queue": [{"seq": i["seq"], "opcode": i["opcode"], "crc32_hex": i["crc32_hex"], "source_span": i["source_span"], "payload": i["payload"]} for i in status["uplink_queue"]],
                "quarantined": [
                    {"seq": i["seq"], "reason_code": i["reason_code"], "char_offset": i["char_offset"], "byte_offset": i["byte_offset"]}
                    for i in status["quarantined"]
                ],
            }
        finally:
            coord.close()


def run_demo(data_dir: str) -> dict[str, Any]:
    Path(data_dir).mkdir(parents=True, exist_ok=True)
    coord = TelecommandCoordinator(data_dir=data_dir)
    try:
        active = coord.store.get_active_policy()
        sat_id = "LEO-07"
        base_seq = coord.store.get_satellite_watermark(sat_id).highest_committed_seq + 1
        pass1 = coord.open_pass(sat_id=sat_id, ground_station="KS-01")
        stream = bytearray(b"\xef\xbb\xbf# pass-window telemetry and maneuver batch\n")
        stream.extend(build_wire_frame(base_seq, sat_id, {"op": "TELEM_PING", "band": "Ka", "tag": "轨道遥测🛰️"}, ver=active.version_id))
        stream.extend(build_wire_frame(
            base_seq + 1, sat_id,
            {"op": "ORBIT_BURN", "delta_v_mps": 3.5, "burn_sec": 24.0, "thruster": "MAIN-A", "note": "轨道抬升🚀", "auth_primary": "ops-alpha", "auth_secondary": "ops-beta"},
            ver=active.version_id,
        ))
        stream.extend(build_wire_frame(base_seq, sat_id, {"op": "TELEM_PING", "band": "Ka"}, ver=active.version_id, idem=f"replay-{uuid.uuid4().hex[:6]}"))

        raw = bytes(stream)
        early_count, decisions, step = 0, [], 11
        for offset in range(0, len(raw), step):
            rep = coord.feed_chunk(pass1.session_id, raw[offset : offset + step], eof=(offset + step >= len(raw)))
            early_count += len(rep.early_emits)
            decisions.extend({"seq": d.seq, "disposition": d.disposition.value, "reason_code": d.reason_code} for d in rep.decisions)

        stale_pass = coord.open_pass(sat_id=sat_id, ground_station="KS-02")
        coord.feed_chunk(stale_pass.session_id, f'@CMD[seq={base_seq + 2},sat={sat_id},ver={active.version_id}] {{"op":"ATTITUDE_SLEW",'.encode("utf-8"), eof=False)
        upgraded = coord.publish_ephemeris_version(f"ephem-demo-{uuid.uuid4().hex[:6]}", active.catalog_revision, max_delta_v_mps=10.0, activate=True)
        stale_rep = coord.feed_chunk(stale_pass.session_id, b'"slew_deg":12.0,"axis":"PITCH","auth_primary":"ops-a","auth_secondary":"ops-b"} @END\n', eof=True)
        rolled = coord.switch_ephemeris_version(active.version_id, upgraded.catalog_revision)
        status = coord.satellite_status(sat_id)
        return {
            "ok": True,
            "sat_id": sat_id,
            "base_seq": base_seq,
            "early_telemetry_emits": early_count,
            "pass1_decisions": decisions,
            "stale_version_intercepted": [{"seq": d.seq, "disposition": d.disposition.value, "reason_code": d.reason_code} for d in stale_rep.decisions],
            "active_ephemeris_version": rolled.version_id,
            "watermark_seq": status["watermark"]["highest_committed_seq"],
            "uplink_queue_count": status["queue_count"],
            "quarantined_count": status["quarantined_count"],
        }
    finally:
        coord.close()


def run_bench(items: int, data_dir: str) -> dict[str, Any]:
    Path(data_dir).mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="leo_bench_", dir=data_dir) as tmp_dir:
        coord = TelecommandCoordinator(data_dir=tmp_dir)
        try:
            active = coord.store.get_active_policy()
            sat_id = "LEO-BENCH-01"
            sess = coord.open_pass(sat_id=sat_id, ground_station="XM-01")
            frames = [
                build_wire_frame(
                    idx, sat_id,
                    {"op": "ORBIT_BURN", "delta_v_mps": 1.25, "burn_sec": 12.0, "thruster": "MAIN-A", "auth_primary": "ctrl-1", "auth_secondary": "ctrl-2"}
                    if idx % 3 == 0 else {"op": "TELEM_PING", "band": "Ka", "sample": idx, "tag": "测控帧"},
                    ver=active.version_id,
                )
                for idx in range(1, items + 1)
            ]
            latencies_ms: list[float] = []
            tracemalloc.start()
            t0 = time.perf_counter()
            committed = 0
            for idx, raw_frame in enumerate(frames):
                f0 = time.perf_counter()
                rep = coord.feed_chunk(sess.session_id, raw_frame, eof=(idx == len(frames) - 1))
                latencies_ms.append((time.perf_counter() - f0) * 1000.0)
                committed += len(rep.decisions)
            elapsed_s = max(time.perf_counter() - t0, 1e-9)
            _, peak_bytes = tracemalloc.get_traced_memory()
            tracemalloc.stop()
            latencies_ms.sort()
            p50 = latencies_ms[len(latencies_ms) // 2] if latencies_ms else 0.0
            p95 = latencies_ms[min(len(latencies_ms) - 1, int(len(latencies_ms) * 0.95))] if latencies_ms else 0.0
            return {
                "ok": committed == items,
                "items": items,
                "committed": committed,
                "elapsed_ms": round(elapsed_s * 1000.0, 3),
                "throughput_frames_per_sec": round(items / elapsed_s, 1),
                "p50_latency_ms": round(p50, 4),
                "p95_latency_ms": round(p95, 4),
                "peak_memory_kib": round(peak_bytes / 1024.0, 2),
            }
        finally:
            coord.close()


def run_fuzz(seed: int, iterations: int, data_dir: str) -> dict[str, Any]:
    Path(data_dir).mkdir(parents=True, exist_ok=True)
    rng = random.Random(seed)
    t0 = time.perf_counter()
    reason_counts: dict[str, int] = {}
    total_committed = total_quarantined = total_invalid_utf8 = eq_failures = 0

    for it in range(iterations):
        sat_id = f"LEO-FZ-{it % 5}"
        buf = bytearray(b"\xef\xbb\xbf" if it % 2 == 0 else b"")
        buf.extend(f"// fuzz iter {it} 测控流\n".encode("utf-8"))
        buf.extend(build_wire_frame(10, sat_id, {"op": "TELEM_PING", "label": '卫星🛰️e\u0301 "quoted"', "metrics": [1, 2.5, {"nested": True}]}))
        if it % 3 == 0:
            buf.extend(f"@CMD[seq=11,sat={sat_id}] ".encode("ascii") + b'{"a":' * 15 + b"1" + b"}" * 15 + b" @END\n")
        elif it % 3 == 1:
            buf.extend(b"\xff\x80# bad bytes before comment\n")
            buf.extend(build_wire_frame(11, sat_id, {"op": "TELEM_PING", "band": "X"}, crc_override="deadbeef"))
        else:
            buf.extend(build_wire_frame(9, sat_id, {"op": "TELEM_PING", "band": "S"}))
        if it % 4 == 0:
            # A quote-damaged frame (lost closing quote, no newline guard) must
            # be isolated while the following complete legal frame still enqueues.
            buf.extend(f'@CMD[seq=11,sat={sat_id}] {{"op":"TELEM_PING","band":"Z}} @END '.encode("ascii"))
            buf.extend(build_wire_frame(12, sat_id, {"op": "TELEM_PING", "band": "Q"}))
            buf.extend(build_wire_frame(
                13, sat_id,
                {"op": "ORBIT_BURN", "delta_v_mps": 2.0 + (it % 4), "burn_sec": 18.0, "thruster": "MAIN-B", "note": "恢复机动🚀", "auth_primary": "op-1", "auth_secondary": "op-2"},
            ))
        else:
            buf.extend(build_wire_frame(
                12, sat_id,
                {"op": "ORBIT_BURN", "delta_v_mps": 2.0 + (it % 4), "burn_sec": 18.0, "thruster": "MAIN-B", "note": "恢复机动🚀", "auth_primary": "op-1", "auth_secondary": "op-2"},
            ))
        if it % 2 == 1:
            buf.extend(f'@CMD[seq=14,sat={sat_id}] {{"op":"THERMAL_POLL"'.encode("utf-8"))

        raw, it_seed = bytes(buf), rng.randint(1, 1_000_000)
        res_w = _run_stream_capture(raw, sat_id, "whole", it_seed)
        res_r = _run_stream_capture(raw, sat_id, "random", it_seed)
        res_b = _run_stream_capture(raw, sat_id, "single_byte", it_seed)
        if not (res_w == res_r == res_b):
            eq_failures += 1
        total_committed += len(res_w["queue"])
        total_quarantined += len(res_w["quarantined"])
        total_invalid_utf8 += sum(1 for k, _, _ in res_w["anomalies"] if k in ("INVALID_UTF8_BYTE", "OVERLONG_UTF8", "SURROGATE_UTF8", "TRUNCATED_UTF8_EOF"))
        for q in res_w["quarantined"]:
            reason_counts[q["reason_code"]] = reason_counts.get(q["reason_code"], 0) + 1

    return {
        "ok": eq_failures == 0 and total_committed > 0 and total_quarantined > 0,
        "seed": seed,
        "iterations": iterations,
        "equivalence_failures": eq_failures,
        "total_committed": total_committed,
        "total_quarantined": total_quarantined,
        "invalid_utf8_replacements": total_invalid_utf8,
        "quarantine_reasons": reason_counts,
        "elapsed_ms": round((time.perf_counter() - t0) * 1000.0, 3),
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="leo_telecmd_fsm", description="LEO streaming telecommand FSM")
    sub = parser.add_subparsers(dest="command", required=True)
    for name, help_text in (
        ("demo", "Run satellite pass telecommand demo"),
        ("bench", "Run streaming throughput and memory benchmark"),
        ("fuzz", "Run arbitrary-split parity and fault recovery fuzzing"),
        ("serve", "Start stdlib ThreadingHTTPServer API"),
    ):
        sp = sub.add_parser(name, help=help_text)
        sp.add_argument("--data-dir", default=default_data_dir())
        if name == "bench":
            sp.add_argument("--items", type=int, default=600)
        elif name == "fuzz":
            sp.add_argument("--seed", type=int, default=42)
            sp.add_argument("--iterations", type=int, default=40)
        elif name == "serve":
            sp.add_argument("--host", default="0.0.0.0")
            sp.add_argument("--port", type=int, default=8000)

    args = parser.parse_args(argv)
    if args.command == "demo":
        res = run_demo(args.data_dir)
    elif args.command == "bench":
        res = run_bench(max(1, args.items), args.data_dir)
    elif args.command == "fuzz":
        res = run_fuzz(args.seed, max(1, args.iterations), args.data_dir)
    else:
        server = create_http_server(args.host, args.port, args.data_dir)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
        finally:
            server.server_close()
            server.coordinator.close()
        return 0
    print(json.dumps(res, ensure_ascii=False, indent=2))
    return 0 if res.get("ok") else 1


if __name__ == "__main__":
    sys.exit(main())
