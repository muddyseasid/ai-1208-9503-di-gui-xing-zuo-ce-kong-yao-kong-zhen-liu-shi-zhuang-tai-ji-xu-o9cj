from __future__ import annotations

import tempfile
import threading
import unittest

from leo_telecmd_fsm.constellation_wal_db import (
    ConstellationWalStore,
    OptimisticLockError,
    PassSessionStatus,
    VersionConflictError,
)


class TestConstellationWalDb(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.store = ConstellationWalStore(self._tmp.name)

    def tearDown(self) -> None:
        self.store.close()
        self._tmp.cleanup()

    def test_wal_mode_enabled_and_default_policy_seeded(self) -> None:
        snap = self.store.health_snapshot()
        self.assertEqual(snap["journal_mode"], "wal")
        self.assertEqual(snap["catalog_revision"], 1)
        active = self.store.get_active_policy()
        self.assertTrue(active.active)
        self.assertIn("ORBIT_BURN", active.critical_opcodes)
        self.assertIn("TELEM_PING", active.read_only_opcodes)

    def test_policy_publish_and_rollback_enforce_catalog_optimistic_lock(self) -> None:
        v1 = self.store.get_active_policy()
        v2 = self.store.publish_policy(
            "ephem-2026.12-r2",
            expected_catalog_revision=v1.catalog_revision,
            max_delta_v_mps=8.0,
            activate=True,
        )
        self.assertEqual(v2.catalog_revision, 2)
        self.assertTrue(v2.active)

        with self.assertRaises(OptimisticLockError):
            self.store.publish_policy("ephem-stale", expected_catalog_revision=1, activate=True)

        rolled = self.store.switch_active_policy(v1.version_id, expected_catalog_revision=v2.catalog_revision)
        self.assertEqual(rolled.version_id, v1.version_id)
        self.assertEqual(rolled.catalog_revision, 3)

    def test_switching_policy_marks_open_sessions_bound_to_old_version_stale(self) -> None:
        v1 = self.store.get_active_policy()
        self.store.upsert_pass_session("s-old", "LEO-41", "KS-01", v1.version_id)
        self.store.publish_policy("ephem-2026.12-r2", expected_catalog_revision=v1.catalog_revision, activate=True)
        cp = self.store.get_pass_session("s-old")
        self.assertIsNotNone(cp)
        assert cp is not None
        self.assertEqual(cp.status, PassSessionStatus.STALE_VERSION)

    def test_atomic_commit_enforces_lock_revision_monotonic_seq_and_version(self) -> None:
        v1 = self.store.get_active_policy()
        self.store.upsert_pass_session("s-atom", "LEO-42", "KS-01", v1.version_id)

        entry, wm, dup = self.store.commit_uplink_atomic(
            idempotency_key="k-1",
            session_id="s-atom",
            sat_id="LEO-42",
            seq=5,
            ephemeris_version=v1.version_id,
            opcode="TELEM_PING",
            risk_tier="READ_ONLY_TELEMETRY",
            disposition="COMMITTED_IMMEDIATE",
            payload_json='{"op":"TELEM_PING"}',
            crc32_hex="12345678",
            source_span_start=0,
            source_span_end=30,
            expected_lock_revision=0,
        )
        self.assertFalse(dup)
        self.assertEqual(entry.seq, 5)
        self.assertEqual(wm.highest_committed_seq, 5)
        self.assertEqual(wm.lock_revision, 1)

        with self.assertRaises(OptimisticLockError):
            self.store.commit_uplink_atomic(
                idempotency_key="k-2",
                session_id="s-atom",
                sat_id="LEO-42",
                seq=6,
                ephemeris_version=v1.version_id,
                opcode="TELEM_PING",
                risk_tier="READ_ONLY_TELEMETRY",
                disposition="COMMITTED_IMMEDIATE",
                payload_json='{"op":"TELEM_PING"}',
                crc32_hex="12345678",
                source_span_start=31,
                source_span_end=60,
                expected_lock_revision=0,
            )

        with self.assertRaises(VersionConflictError):
            self.store.commit_uplink_atomic(
                idempotency_key="k-3",
                session_id="s-atom",
                sat_id="LEO-42",
                seq=6,
                ephemeris_version="ephem-wrong",
                opcode="TELEM_PING",
                risk_tier="READ_ONLY_TELEMETRY",
                disposition="COMMITTED_IMMEDIATE",
                payload_json='{"op":"TELEM_PING"}',
                crc32_hex="12345678",
                source_span_start=31,
                source_span_end=60,
                expected_lock_revision=1,
            )

    def test_idempotency_key_deduplicates_retries_without_advancing_lock(self) -> None:
        v1 = self.store.get_active_policy()
        self.store.upsert_pass_session("s-dup", "LEO-43", "KS-01", v1.version_id)
        e1, wm1, dup1 = self.store.commit_uplink_atomic(
            idempotency_key="idem-43-1",
            session_id="s-dup",
            sat_id="LEO-43",
            seq=1,
            ephemeris_version=v1.version_id,
            opcode="TELEM_PING",
            risk_tier="READ_ONLY_TELEMETRY",
            disposition="COMMITTED_IMMEDIATE",
            payload_json='{"op":"TELEM_PING"}',
            crc32_hex="abcd1234",
            source_span_start=0,
            source_span_end=25,
            expected_lock_revision=0,
        )
        e2, wm2, dup2 = self.store.commit_uplink_atomic(
            idempotency_key="idem-43-1",
            session_id="s-dup",
            sat_id="LEO-43",
            seq=1,
            ephemeris_version=v1.version_id,
            opcode="TELEM_PING",
            risk_tier="READ_ONLY_TELEMETRY",
            disposition="COMMITTED_IMMEDIATE",
            payload_json='{"op":"TELEM_PING"}',
            crc32_hex="abcd1234",
            source_span_start=0,
            source_span_end=25,
            expected_lock_revision=0,
        )
        self.assertFalse(dup1)
        self.assertTrue(dup2)
        self.assertEqual(e1.queue_id, e2.queue_id)
        self.assertEqual(wm1.lock_revision, wm2.lock_revision)

    def test_concurrent_multithreaded_commits_across_satellites_consistent(self) -> None:
        v1 = self.store.get_active_policy()
        errors: list[Exception] = []

        def worker(sat_idx: int) -> None:
            sat_id = f"LEO-MT-{sat_idx}"
            sid = f"sess-mt-{sat_idx}"
            self.store.upsert_pass_session(sid, sat_id, "KS-01", v1.version_id)
            try:
                for seq in range(1, 16):
                    wm = self.store.get_satellite_watermark(sat_id)
                    self.store.commit_uplink_atomic(
                        idempotency_key=f"{sat_id}-{seq}",
                        session_id=sid,
                        sat_id=sat_id,
                        seq=seq,
                        ephemeris_version=v1.version_id,
                        opcode="TELEM_PING",
                        risk_tier="READ_ONLY_TELEMETRY",
                        disposition="COMMITTED_IMMEDIATE",
                        payload_json='{"op":"TELEM_PING"}',
                        crc32_hex="00112233",
                        source_span_start=0,
                        source_span_end=20,
                        expected_lock_revision=wm.lock_revision,
                    )
            except Exception as exc:
                errors.append(exc)

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(4)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        self.assertEqual(errors, [])
        for i in range(4):
            wm = self.store.get_satellite_watermark(f"LEO-MT-{i}")
            self.assertEqual(wm.highest_committed_seq, 15)
            self.assertEqual(wm.lock_revision, 15)


if __name__ == "__main__":
    unittest.main()
