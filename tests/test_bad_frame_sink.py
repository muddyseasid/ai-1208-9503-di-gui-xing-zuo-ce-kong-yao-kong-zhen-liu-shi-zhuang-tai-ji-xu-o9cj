from __future__ import annotations

import tempfile
import unittest

from leo_telecmd_fsm.bad_frame_sink import (
    BadFrameSink,
    QuarantineCategory,
    StreamMarkerResyncer,
)
from leo_telecmd_fsm.constellation_wal_db import ConstellationWalStore
from leo_telecmd_fsm.orbit_cmd_machine import (
    FrameHeader,
    ProtocolFaultEvent,
    SealedTelecommandFrame,
    canonical_payload_json,
    compute_payload_crc32,
)


class TestBadFrameSink(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.store = ConstellationWalStore(self._tmp.name)
        self.sink = BadFrameSink(self.store, max_excerpt_chars=48)
        self.ver = self.store.get_active_policy().version_id
        self.store.upsert_pass_session("s-bad", "LEO-31", "KS-01", self.ver)

    def tearDown(self) -> None:
        self.store.close()
        self._tmp.cleanup()

    def test_quarantine_fault_clips_excerpt_and_preserves_offsets(self) -> None:
        fault = ProtocolFaultEvent(
            reason_code="TRUNCATED_EOF",
            detail="unexpected EOF in VERIFY_WAIT",
            sat_id="LEO-31",
            seq_opt=19,
            char_start=120,
            char_end=210,
            raw_excerpt="x" * 120,
        )
        rec = self.sink.quarantine_fault("s-bad", "LEO-31", self.ver, fault, byte_offset=128)
        self.assertEqual(rec.reason_code, "TRUNCATED_EOF")
        self.assertEqual(rec.seq_opt, 19)
        self.assertEqual(rec.char_offset, 120)
        self.assertEqual(rec.byte_offset, 128)
        self.assertLessEqual(len(rec.raw_excerpt), 48)
        self.assertTrue(rec.raw_excerpt.endswith("..."))

    def test_resyncer_finds_sync_marker_split_byte_by_byte(self) -> None:
        raw = b"garbage-noise-\xff\xfe-@CMD[seq=22,sat=LEO-31] {\"op\":\"TELEM_PING\"} @END"
        resyncer = StreamMarkerResyncer()
        found_result = None
        collected_tail = bytearray()
        for idx in range(len(raw)):
            piece = raw[idx : idx + 1]
            if found_result is None:
                res = resyncer.scan_chunk(piece)
                if res.marker_found:
                    found_result = res
                    collected_tail.extend(res.aligned_remainder)
            else:
                collected_tail.extend(piece)
        self.assertIsNotNone(found_result)
        assert found_result is not None
        self.assertEqual(found_result.discarded_bytes, raw.index(b"@CMD["))
        self.assertEqual(bytes(collected_tail), raw[raw.index(b"@CMD[") :])

    def test_resyncer_handles_overlapping_false_prefix_and_unfound_eof(self) -> None:
        resyncer = StreamMarkerResyncer()
        r1 = resyncer.scan_chunk(b"junk@CM")
        self.assertFalse(r1.marker_found)
        r2 = resyncer.scan_chunk(b"@CMD[seq=1]")
        self.assertTrue(r2.marker_found)
        self.assertEqual(r2.discarded_bytes, 7)
        self.assertEqual(r2.aligned_remainder, b"@CMD[seq=1]")

        r3 = resyncer.scan_chunk(b"only-corrupt@CM")
        self.assertFalse(r3.marker_found)
        flushed = resyncer.flush_unfound()
        self.assertFalse(flushed.marker_found)
        self.assertEqual(flushed.discarded_bytes, len(b"only-corrupt@CM"))

    def test_quarantine_frame_and_raw_partial_record_correctly(self) -> None:
        payload = {"op": "ORBIT_BURN", "delta_v_mps": 99.0}
        frame = SealedTelecommandFrame(
            header=FrameHeader(7, "LEO-31", self.ver, "bad00000", None, 5, ()),
            payload=payload,
            canonical_json=canonical_payload_json(payload),
            computed_crc32=compute_payload_crc32(payload),
            early_emitted=False,
            buffered_only=True,
            frame_span_start=10,
            frame_span_end=60,
            payload_span_start=35,
            payload_span_end=55,
        )
        q1 = self.sink.quarantine_frame("s-bad", "LEO-31", self.ver, frame, "CRC_MISMATCH", "bad crc")
        self.assertEqual(q1.reason_code, "CRC_MISMATCH")
        self.assertEqual(q1.seq_opt, 7)

        q2 = self.sink.quarantine_raw_partial(
            "s-bad",
            "LEO-31",
            self.ver,
            "PASS_CANCELLED_PARTIAL",
            "pass aborted mid-frame",
            b"@CMD[seq=8,sat=LEO-31] \xff\xfe",
            byte_offset=64,
            char_offset=61,
            seq_opt=8,
        )
        self.assertEqual(q2.reason_code, "PASS_CANCELLED_PARTIAL")
        self.assertIn("\ufffd", q2.raw_excerpt)

    def test_record_resync_skip_updates_resync_counters(self) -> None:
        resyncer = StreamMarkerResyncer()
        res = resyncer.scan_chunk(b"corrupt-payload-bytes@CMD[seq=9]")
        rec = self.sink.record_resync_skip("s-bad", "LEO-31", self.ver, res, byte_offset=0)
        self.assertIsNotNone(rec)
        assert rec is not None
        self.assertEqual(rec.reason_code, "RESYNC_DISCARDED_BYTES")
        summary = self.sink.summary(sat_id="LEO-31")
        self.assertEqual(summary.resync_events, 1)
        self.assertEqual(summary.resync_discarded_bytes, len(b"corrupt-payload-bytes"))

    def test_summary_aggregates_reasons_and_categories(self) -> None:
        self.sink.quarantine_raw_partial("s-bad", "LEO-31", self.ver, "SEQ_OUT_OF_ORDER", "late", b"a", seq_opt=1)
        self.sink.quarantine_raw_partial("s-bad", "LEO-31", self.ver, "SEQ_REPLAY", "dup", b"b", seq_opt=2)
        self.sink.quarantine_raw_partial("s-bad", "LEO-31", self.ver, "STALE_EPHEMERIS_VERSION", "old", b"c", seq_opt=3)
        summary = self.sink.summary(session_id="s-bad")
        self.assertEqual(summary.total_quarantined, 3)
        self.assertEqual(summary.by_category[QuarantineCategory.SEQUENCE_VIOLATION.value], 2)
        self.assertEqual(summary.by_category[QuarantineCategory.VERSION_STALE.value], 1)


if __name__ == "__main__":
    unittest.main()
