from __future__ import annotations

import tempfile
import unittest

from leo_telecmd_fsm.constellation_wal_db import ConstellationWalStore, PassSessionStatus
from leo_telecmd_fsm.pass_window_ingress import (
    BackpressureError,
    IngressLimits,
    PassWindowIngress,
    SessionClosedError,
    SessionStaleVersionError,
)


class TestPassWindowIngress(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.store = ConstellationWalStore(self._tmp.name)

    def tearDown(self) -> None:
        self.store.close()
        self._tmp.cleanup()

    def test_open_pass_binds_active_ephemeris_and_isolates_satellites(self) -> None:
        ingress = PassWindowIngress(self.store)
        s1 = ingress.open_pass("LEO-01", ground_station="KS-01")
        s2 = ingress.open_pass("LEO-02", ground_station="XM-03")
        self.assertEqual(s1.bound_ephemeris_version, self.store.get_active_policy().version_id)
        self.assertEqual(s2.bound_ephemeris_version, s1.bound_ephemeris_version)
        self.assertNotEqual(s1.session_id, s2.session_id)

        ingress.ingest_chunk(s1.session_id, b"alpha")
        ingress.ingest_chunk(s2.session_id, b"beta-chunk")
        c1 = ingress.drain_chunks(s1.session_id)
        c2 = ingress.drain_chunks(s2.session_id)
        self.assertEqual([c.payload for c in c1], [b"alpha"])
        self.assertEqual([c.payload for c in c2], [b"beta-chunk"])
        self.assertEqual(ingress.total_global_buffered_bytes(), 0)

    def test_session_buffer_limit_raises_backpressure_error(self) -> None:
        limits = IngressLimits(max_session_buffer_bytes=16, max_global_buffer_bytes=64)
        ingress = PassWindowIngress(self.store, limits=limits)
        sess = ingress.open_pass("LEO-03")
        ingress.ingest_chunk(sess.session_id, b"1234567890")
        with self.assertRaises(BackpressureError) as ctx:
            ingress.ingest_chunk(sess.session_id, b"abcdefg")
        self.assertEqual(ctx.exception.scope, "session")
        snap = ingress.get_session(sess.session_id)
        self.assertEqual(snap.buffered_bytes, 10)
        self.assertEqual(snap.backpressure_rejects, 1)

    def test_evict_oldest_mode_and_global_quota_protection(self) -> None:
        limits = IngressLimits(
            max_session_buffer_bytes=12,
            max_global_buffer_bytes=18,
            evict_oldest_on_overflow=True,
        )
        ingress = PassWindowIngress(self.store, limits=limits)
        s1 = ingress.open_pass("LEO-04")
        s2 = ingress.open_pass("LEO-05")
        ingress.ingest_chunk(s1.session_id, b"aaaaaa")
        ingress.ingest_chunk(s1.session_id, b"bbbbbb")
        ingress.ingest_chunk(s1.session_id, b"cccccc")
        snap1 = ingress.get_session(s1.session_id)
        self.assertEqual(snap1.evicted_chunks, 1)
        self.assertEqual(snap1.buffered_bytes, 12)

        with self.assertRaises(BackpressureError) as ctx:
            ingress.ingest_chunk(s2.session_id, b"ddddddd")
        self.assertEqual(ctx.exception.scope, "global")

    def test_ephemeris_upgrade_marks_session_stale_and_blocks_enforced_ingest(self) -> None:
        ingress = PassWindowIngress(self.store)
        active = self.store.get_active_policy()
        sess = ingress.open_pass("LEO-06")
        self.store.publish_policy("ephem-2026.12-r2", expected_catalog_revision=active.catalog_revision, activate=True)

        current, bound_ver, active_ver = ingress.check_version_binding(sess.session_id)
        self.assertFalse(current)
        self.assertEqual(bound_ver, active.version_id)
        self.assertEqual(active_ver, "ephem-2026.12-r2")
        self.assertEqual(ingress.get_session(sess.session_id).status, PassSessionStatus.STALE_VERSION)

        with self.assertRaises(SessionStaleVersionError):
            ingress.ingest_chunk(sess.session_id, b"@CMD[seq=1]", enforce_version=True)

    def test_cancel_pass_returns_unconsumed_bytes_and_blocks_future_writes(self) -> None:
        ingress = PassWindowIngress(self.store)
        sess = ingress.open_pass("LEO-07")
        ingress.ingest_chunk(sess.session_id, b"@CMD[seq=5,sat=LEO-07] {\"op\":")
        cancelled_state, dropped = ingress.cancel_pass(sess.session_id)
        self.assertEqual(cancelled_state.status, PassSessionStatus.CANCELLED)
        self.assertEqual(cancelled_state.buffered_bytes, 0)
        self.assertEqual(dropped, b"@CMD[seq=5,sat=LEO-07] {\"op\":")
        with self.assertRaises(SessionClosedError):
            ingress.ingest_chunk(sess.session_id, b"more")

    def test_fifo_chunk_offsets_and_high_water_checkpoint(self) -> None:
        ingress = PassWindowIngress(self.store)
        sess = ingress.open_pass("LEO-08")
        ingress.ingest_chunk(sess.session_id, b"abcd")
        ingress.ingest_chunk(sess.session_id, b"efghij", eof=True)
        first = ingress.drain_chunks(sess.session_id, max_chunks=1)
        second = ingress.drain_chunks(sess.session_id)
        self.assertEqual(first[0].byte_offset, 0)
        self.assertEqual(second[0].byte_offset, 4)
        self.assertTrue(second[0].eof)
        checkpoint = self.store.get_pass_session(sess.session_id)
        self.assertIsNotNone(checkpoint)
        assert checkpoint is not None
        self.assertEqual(checkpoint.buffer_high_water, 10)
        closed = ingress.close_pass(sess.session_id)
        self.assertEqual(closed.status, PassSessionStatus.CLOSED)


if __name__ == "__main__":
    unittest.main()
