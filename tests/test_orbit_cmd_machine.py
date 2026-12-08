from __future__ import annotations

import random
import unittest

from leo_telecmd_fsm.directive_tokenizer import DirectiveTokenizer
from leo_telecmd_fsm.orbit_cmd_machine import (
    EarlyTelemetryEvent,
    FrameSealedEvent,
    MachineConfig,
    MachineState,
    OrbitCommandMachine,
    ProtocolFaultEvent,
    compute_payload_crc32,
)
from leo_telecmd_fsm.wire_text_decoder import IncrementalWireDecoder


class TestOrbitCommandMachine(unittest.TestCase):
    def _run_pipeline(self, raw: bytes, chunk_sizes: list[int], max_depth: int = 12) -> list[dict]:
        dec = IncrementalWireDecoder(strip_bom=True)
        tok = DirectiveTokenizer()
        fsm = OrbitCommandMachine(MachineConfig(max_nesting_depth=max_depth), default_sat_id="LEO-07")
        events = []
        idx = 0
        s_idx = 0
        while idx < len(raw):
            step = chunk_sizes[s_idx % len(chunk_sizes)]
            s_idx += 1
            d = dec.feed(raw[idx : idx + step])
            tokens = tok.feed_decoded(d)
            events.extend(fsm.feed_tokens(tokens))
            idx += step
        tail_d = dec.finish()
        tail_tokens = tok.feed_decoded(tail_d) + tok.finish()
        events.extend(fsm.feed_tokens(tail_tokens))
        return [e.to_dict() for e in events]

    def test_early_telemetry_emits_before_end_while_critical_burn_is_buffered(self) -> None:
        tok = DirectiveTokenizer()
        fsm = OrbitCommandMachine()
        first_half = '@CMD[seq=1,sat=LEO-07] {"op":"TELEM_PING","band":"Ka"'
        ev1 = fsm.feed_tokens(tok.feed_text(first_half))
        self.assertEqual(len(ev1), 1)
        self.assertIsInstance(ev1[0], EarlyTelemetryEvent)
        self.assertEqual(fsm.state, MachineState.UPLINK_PARSE)

        ev2 = fsm.feed_tokens(tok.feed_text("} @END\n"))
        self.assertEqual(len(ev2), 1)
        self.assertIsInstance(ev2[0], FrameSealedEvent)
        assert isinstance(ev2[0], FrameSealedEvent)
        self.assertTrue(ev2[0].frame.early_emitted)
        self.assertFalse(ev2[0].frame.buffered_only)
        self.assertEqual(fsm.state, MachineState.WARMUP)

        burn_half = '@CMD[seq=2,sat=LEO-07] {"op":"ORBIT_BURN","delta_v_mps":2.0'
        ev3 = fsm.feed_tokens(tok.feed_text(burn_half))
        self.assertEqual(ev3, [])
        ev4 = fsm.feed_tokens(tok.feed_text("} @END\n"))
        self.assertEqual(len(ev4), 1)
        assert isinstance(ev4[0], FrameSealedEvent)
        self.assertFalse(ev4[0].frame.early_emitted)
        self.assertTrue(ev4[0].frame.buffered_only)

    def test_illegal_transitions_and_nested_cmd_resync_without_losing_next_frame(self) -> None:
        src = (
            "@END\n"
            "@CMD[seq=1,sat=LEO-07] {\"op\":\"ORBIT_BURN\" "
            "@CMD[seq=2,sat=LEO-07] {\"op\":\"TELEM_PING\",\"band\":\"X\"} @END\n"
        ).encode("utf-8")
        events = self._run_pipeline(src, [1])
        faults = [e for e in events if e["event"] == "PROTOCOL_FAULT"]
        sealed = [e for e in events if e["event"] == "FRAME_SEALED"]
        self.assertEqual([f["reason_code"] for f in faults], ["ILLEGAL_TRANSITION", "ILLEGAL_TRANSITION"])
        self.assertEqual(len(sealed), 1)
        self.assertEqual(sealed[0]["frame"]["header"]["seq"], 2)

    def test_excessive_nesting_depth_rejected_and_recovers_to_following_frame(self) -> None:
        deep = "{\"a\":" * 7 + "1" + "}" * 7
        src = (
            f"@CMD[seq=3,sat=LEO-07] {deep} @END\n"
            '@CMD[seq=4,sat=LEO-07] {"op":"THERMAL_POLL","zone":"BUS"} @END\n'
        ).encode("utf-8")
        events = self._run_pipeline(src, [1], max_depth=5)
        faults = [e for e in events if e["event"] == "PROTOCOL_FAULT"]
        sealed = [e for e in events if e["event"] == "FRAME_SEALED"]
        self.assertEqual([f["reason_code"] for f in faults], ["NESTING_LIMIT"])
        self.assertEqual(len(sealed), 1)
        self.assertEqual(sealed[0]["frame"]["header"]["seq"], 4)

    def test_truncated_eof_in_header_payload_and_verify_wait_emits_fault(self) -> None:
        cases = [
            b"@CMD[seq=5,sat=LEO-07",
            b'@CMD[seq=5,sat=LEO-07] {"op":"TELEM_PING"',
            b'@CMD[seq=5,sat=LEO-07] {"op":"TELEM_PING"}',
        ]
        for raw in cases:
            events = self._run_pipeline(raw, [1])
            faults = [e for e in events if e["event"] == "PROTOCOL_FAULT"]
            sealed = [e for e in events if e["event"] == "FRAME_SEALED"]
            self.assertEqual(sealed, [])
            self.assertEqual([f["reason_code"] for f in faults], ["TRUNCATED_EOF"])

    def test_cancel_marker_and_api_cancel_abort_partial_frame_and_block_afterward(self) -> None:
        src = (
            '@CMD[seq=8,sat=LEO-07] {"op":"ORBIT_BURN","delta_v_mps":1.5 @CANCEL\n'
            '@CMD[seq=9,sat=LEO-07] {"op":"TELEM_PING"} @END'
        ).encode("utf-8")
        events = self._run_pipeline(src, [3])
        faults = [e for e in events if e["event"] == "PROTOCOL_FAULT"]
        sealed = [e for e in events if e["event"] == "FRAME_SEALED"]
        self.assertEqual(sealed, [])
        self.assertEqual(faults[0]["reason_code"], "PASS_CANCELLED_PARTIAL")
        self.assertTrue(any(f["reason_code"] == "SESSION_CANCELLED" for f in faults[1:]))

    def test_single_byte_random_and_whole_stream_fsm_parity(self) -> None:
        p1 = {"op": "TELEM_PING", "note": "遥测🛰️", "vals": [1, 2.5, {"k": "v"}]}
        p2 = {"op": "ORBIT_BURN", "delta_v_mps": 3.0, "burn_sec": 20.0, "thruster": "MAIN-A"}
        raw = (
            b"\xef\xbb\xbf# pass start\n"
            + f"@CMD[seq=10,sat=LEO-07,crc={compute_payload_crc32(p1)}] ".encode("utf-8")
            + '{"op":"TELEM_PING","note":"遥测🛰️","vals":[1,2.5,{"k":"v"}]} @END\n'.encode("utf-8")
            + f"@CMD[seq=11,sat=LEO-07,crc={compute_payload_crc32(p2)}] ".encode("utf-8")
            + '{"op":"ORBIT_BURN","delta_v_mps":3.0,"burn_sec":20.0,"thruster":"MAIN-A"} @END\n'.encode("utf-8")
            + b'@CMD[seq=12,sat=LEO-07] {"op":"ORBIT_BURN","delta_v_mps":2.0'
        )
        whole = self._run_pipeline(raw, [len(raw)])
        by_one = self._run_pipeline(raw, [1])
        rng = random.Random(53)
        by_rand = self._run_pipeline(raw, [rng.randint(1, 13) for _ in range(50)])
        self.assertEqual(whole, by_one)
        self.assertEqual(whole, by_rand)
        self.assertEqual(sum(1 for e in whole if e["event"] == "FRAME_SEALED"), 2)
        self.assertEqual(sum(1 for e in whole if e["event"] == "EARLY_TELEMETRY"), 1)
        self.assertEqual(sum(1 for e in whole if e["event"] == "PROTOCOL_FAULT"), 1)


if __name__ == "__main__":
    unittest.main()
