from __future__ import annotations

import random
import tempfile
import unittest

from leo_telecmd_fsm.coordinator import CoordinatorConfig, TelecommandCoordinator, build_wire_frame
from leo_telecmd_fsm.directive_tokenizer import DirectiveTokenizer, TokenKind
from leo_telecmd_fsm.wire_text_decoder import IncrementalWireDecoder


def _split(raw: bytes, mode: str, rng: random.Random) -> list[bytes]:
    if mode == "whole":
        return [raw]
    if mode == "single":
        return [raw[i : i + 1] for i in range(len(raw))]
    chunks: list[bytes] = []
    idx = 0
    while idx < len(raw):
        step = rng.randint(1, 11)
        chunks.append(raw[idx : idx + step])
        idx += step
    return chunks


class _CoordinatorHarness:
    def __init__(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self._run_seq = 0

    def close(self) -> None:
        self._tmp.cleanup()

    def run(self, sat_id: str, raw: bytes, mode: str, seed: int) -> dict:
        # Each run gets a fresh coordinator and an isolated database directory
        # so satellite watermarks and quarantine tables cannot leak between
        # equivalent-split comparisons.
        self._run_seq += 1
        run_dir = tempfile.mkdtemp(dir=self._tmp.name, prefix=f"run{self._run_seq}-")
        coord = TelecommandCoordinator(data_dir=run_dir)
        try:
            rng = random.Random(seed)
            sess = coord.open_pass(sat_id=sat_id, ground_station="KS-TEST")
            pieces = _split(raw, mode, rng)
            for idx, piece in enumerate(pieces):
                coord.feed_chunk(sess.session_id, piece, eof=(idx == len(pieces) - 1))
            status = coord.satellite_status(sat_id)
        finally:
            coord.close()
        return {
            "queue": [(q["seq"], q["source_span"]) for q in status["uplink_queue"]],
            "quarantine": sorted(
                (q["reason_code"], q["byte_offset"], q["char_offset"]) for q in status["quarantined"]
            ),
            "watermark": status["watermark"]["highest_committed_seq"],
        }


class TestQuoteLossRecovery(unittest.TestCase):
    def test_lost_quote_does_not_swallow_following_legal_frame(self) -> None:
        # The closing quote of "Ka is missing; the next complete legal frame
        # must still be enqueued even when no newline separates the frames.
        stream = (
            b'@CMD[seq=1,sat=LEO-R1] {"op":"TELEM_PING","band":"Ka} @END '
            b'@CMD[seq=2,sat=LEO-R1] {"op":"TELEM_PING","band":"X"} @END '
            b'@CMD[seq=3,sat=LEO-R1] {"op":"TELEM_PING","band":"Y"} @END\n'
        )
        harness = _CoordinatorHarness()
        try:
            whole = harness.run("LEO-R1", stream, "whole", 1)
            single = harness.run("LEO-R1", stream, "single", 1)
            random_split = harness.run("LEO-R1", stream, "random", 1)
        finally:
            harness.close()
        self.assertEqual(whole["queue"], single["queue"])
        self.assertEqual(whole["queue"], random_split["queue"])
        self.assertEqual([seq for seq, _ in whole["queue"]], [2, 3])
        # Exactly one malformed frame is isolated, at the original frame start.
        self.assertEqual([code for code, _, _ in whole["quarantine"]], ["MALFORMED_TOKEN"])

    def test_marker_split_across_chunks_still_resynchronizes(self) -> None:
        stream = (
            b'@CMD[seq=1,sat=LEO-R2] {"op":"TELEM_PING","band":"Ka} runaway '
            b'@CMD[seq=2,sat=LEO-R2] {"op":"TELEM_PING"} @END\n'
        )
        marker_at = stream.index(b"@CMD[", 5)
        harness = _CoordinatorHarness()
        try:
            cut_result = harness.run("LEO-R2", stream, "whole", 2)
            # Drive a chunk boundary through every byte of the sync marker.
            for cut in range(marker_at - 1, marker_at + 6):
                run_dir = tempfile.mkdtemp(dir=harness._tmp.name)
                coord = TelecommandCoordinator(data_dir=run_dir)
                try:
                    sess = coord.open_pass(sat_id="LEO-R2")
                    coord.feed_chunk(sess.session_id, stream[:cut], eof=False)
                    coord.feed_chunk(sess.session_id, stream[cut:], eof=True)
                    st = coord.satellite_status("LEO-R2")
                    seqs = [q["seq"] for q in st["uplink_queue"]]
                    self.assertEqual(seqs, [2], f"cut={cut}")
                finally:
                    coord.close()
        finally:
            harness.close()
        self.assertEqual([seq for seq, _ in cut_result["queue"]], [2])

    def test_at_sign_inside_legal_string_is_not_a_false_resync(self) -> None:
        stream = (
            b'@CMD[seq=1,sat=LEO-R3] '
            b'{"op":"TELEM_PING","note":"email a@b and @mention","band":"Ka"} @END\n'
        )
        harness = _CoordinatorHarness()
        try:
            for mode in ("whole", "single", "random"):
                result = harness.run("LEO-R3", stream, mode, 3)
                self.assertEqual([seq for seq, _ in result["queue"]], [1], mode)
                self.assertEqual(result["quarantine"], [], mode)
        finally:
            harness.close()

    def test_oversized_runaway_string_still_resynchronizes_to_next_frame(self) -> None:
        stream = (
            b'@CMD[seq=1,sat=LEO-R4] {"op":"TELEM_PING","band":"'
            + b"a" * 40
            + b" @END "
            + build_wire_frame(2, "LEO-R4", {"op": "TELEM_PING"})
        )
        with tempfile.TemporaryDirectory() as tmp:
            coord = TelecommandCoordinator(data_dir=tmp, config=CoordinatorConfig(max_token_chars=16))
            try:
                sess = coord.open_pass(sat_id="LEO-R4")
                for i in range(0, len(stream), 3):
                    coord.feed_chunk(sess.session_id, stream[i : i + 3], eof=(i + 3 >= len(stream)))
                status = coord.satellite_status("LEO-R4")
                self.assertEqual([q["seq"] for q in status["uplink_queue"]], [2])
                self.assertEqual(
                    [q["reason_code"] for q in status["quarantined"]], ["MALFORMED_TOKEN"]
                )
            finally:
                coord.close()


class TestMalformedByteIsolation(unittest.TestCase):
    def test_malformed_bytes_quarantined_with_absolute_offsets(self) -> None:
        good = build_wire_frame(1, "LEO-M1", {"op": "TELEM_PING", "note": "轨道"})
        stream = good + b"\xff" + build_wire_frame(2, "LEO-M1", {"op": "TELEM_PING"})
        bad_byte_offset = len(good)
        harness = _CoordinatorHarness()
        try:
            results = {mode: harness.run("LEO-M1", stream, mode, 4) for mode in ("whole", "single", "random")}
        finally:
            harness.close()
        self.assertEqual(results["whole"], results["single"])
        self.assertEqual(results["whole"], results["random"])
        self.assertEqual([seq for seq, _ in results["whole"]["queue"]], [1, 2])
        reasons = [code for code, _, _ in results["whole"]["quarantine"]]
        byte_offsets = [boff for _, boff, _ in results["whole"]["quarantine"]]
        self.assertEqual(reasons, ["MALFORMED_UTF8_BYTE"])
        # The original byte offset must be exact and split-independent.
        self.assertEqual(byte_offsets, [bad_byte_offset])

    def test_truncated_multibyte_at_eof_is_isolated(self) -> None:
        good = build_wire_frame(1, "LEO-M2", {"op": "TELEM_PING", "note": "轨道"})
        stream = good + b"\xf0\x9f\x9a"  # truncated 4-byte sequence
        harness = _CoordinatorHarness()
        try:
            whole = harness.run("LEO-M2", stream, "whole", 5)
            single = harness.run("LEO-M2", stream, "single", 5)
            random_split = harness.run("LEO-M2", stream, "random", 5)
        finally:
            harness.close()
        self.assertEqual(whole, single)
        self.assertEqual(whole, random_split)
        self.assertEqual(len(whole["quarantine"]), 1)
        reason, byte_off, _char_off = whole["quarantine"][0]
        self.assertEqual(reason, "TRUNCATED_UTF8_EOF")
        # The truncated sequence starts at the first byte after the good frame.
        self.assertEqual(byte_off, len(good))

    def test_query_interface_exposes_original_byte_offset(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            coord = TelecommandCoordinator(data_dir=tmp)
            try:
                sess = coord.open_pass(sat_id="LEO-M3")
                coord.feed_chunk(sess.session_id, b"\xff", eof=False)
                frame = '@CMD[seq=1,sat=LEO-M3] {"op":"TELEM_PING"} @END\n'.encode("utf-8")
                coord.feed_chunk(sess.session_id, frame, eof=True)
                status = coord.satellite_status("LEO-M3")
                self.assertEqual(len(status["quarantined"]), 1)
                record = status["quarantined"][0]
                self.assertEqual(record["byte_offset"], 0)
                self.assertEqual(record["reason_code"], "MALFORMED_UTF8_BYTE")
                self.assertEqual([q["seq"] for q in status["uplink_queue"]], [1])
            finally:
                coord.close()


class TestSplitParity(unittest.TestCase):
    def test_enqueue_sequence_and_isolation_offsets_identical_across_splits(self) -> None:
        stream = bytearray(b"# pass window\n")
        stream.extend(build_wire_frame(10, "LEO-P1", {"op": "TELEM_PING", "label": "卫星🛰️"}))
        stream.extend(b"\xff\x80")
        stream.extend(build_wire_frame(11, "LEO-P1", {"op": "TELEM_PING", "band": "X"}))
        # A quote-damaged frame followed by a healthy one.
        stream.extend(b'@CMD[seq=12,sat=LEO-P1] {"op":"TELEM_PING","band":"Z} @END ')
        stream.extend(build_wire_frame(13, "LEO-P1", {"op": "TELEM_PING"}))
        raw = bytes(stream)
        harness = _CoordinatorHarness()
        try:
            whole = harness.run("LEO-P1", raw, "whole", 9)
            single = harness.run("LEO-P1", raw, "single", 9)
            random_split = harness.run("LEO-P1", raw, "random", 9)
        finally:
            harness.close()
        self.assertEqual(whole, single)
        self.assertEqual(whole, random_split)
        self.assertEqual([seq for seq, _ in whole["queue"]], [10, 11, 13])

    def test_token_byte_spans_slice_exact_source_bytes(self) -> None:
        raw = '@CMD[seq=1,sat=LEO-S1] {"op":"TELEM_PING","note":"轨道🛰️"} @END\n'.encode("utf-8")

        def tokenize(mode: str):
            dec = IncrementalWireDecoder()
            tok = DirectiveTokenizer()
            out = []
            if mode == "whole":
                out.extend(tok.feed_decoded(dec.feed(raw)))
            else:
                for i in range(len(raw)):
                    out.extend(tok.feed_decoded(dec.feed(raw[i : i + 1])))
            out.extend(tok.feed_decoded(dec.finish()))
            out.extend(tok.finish())
            return out

        whole_tokens = tokenize("whole")
        single_tokens = tokenize("single")
        self.assertEqual(
            [(t.kind, t.char_start, t.char_end, t.byte_start, t.byte_end) for t in whole_tokens],
            [(t.kind, t.char_start, t.char_end, t.byte_start, t.byte_end) for t in single_tokens],
        )
        for token in whole_tokens:
            if token.kind == TokenKind.EOF:
                continue
            self.assertEqual(raw[token.byte_start : token.byte_end].decode("utf-8"), token.raw_lexeme)


if __name__ == "__main__":
    unittest.main()
