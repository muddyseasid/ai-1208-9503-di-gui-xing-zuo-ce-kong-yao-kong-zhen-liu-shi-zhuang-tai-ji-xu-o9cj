from __future__ import annotations

import tempfile
import unittest

from leo_telecmd_fsm.bad_frame_sink import BadFrameSink
from leo_telecmd_fsm.constellation_wal_db import ConstellationWalStore
from leo_telecmd_fsm.orbit_cmd_machine import (
    EarlyTelemetryEvent,
    FrameHeader,
    SealedTelecommandFrame,
    canonical_payload_json,
    compute_payload_crc32,
)
from leo_telecmd_fsm.seq_replay_shield import SequenceReplayShield
from leo_telecmd_fsm.uplink_commit_gate import CommitDisposition, UplinkCommitGate


def _sealed(seq: int, sat_id: str, payload: dict, ver: str, idem: str | None = None) -> SealedTelecommandFrame:
    canon = canonical_payload_json(payload)
    crc = compute_payload_crc32(payload)
    hdr = FrameHeader(
        seq=seq,
        sat_id=sat_id,
        ephemeris_version=ver,
        crc32_hex=crc,
        idempotency_key=idem,
        priority=5,
        extra_attrs=(),
    )
    return SealedTelecommandFrame(
        header=hdr,
        payload=payload,
        canonical_json=canon,
        computed_crc32=crc,
        early_emitted=False,
        buffered_only=True,
        frame_span_start=0,
        frame_span_end=len(canon) + 24,
        payload_span_start=20,
        payload_span_end=20 + len(canon),
    )


class TestUplinkCommitGate(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.store = ConstellationWalStore(self._tmp.name)
        self.shield = SequenceReplayShield(self.store)
        self.sink = BadFrameSink(self.store)
        self.gate = UplinkCommitGate(self.store, self.sink)
        self.ver = self.store.get_active_policy().version_id
        self.store.upsert_pass_session("s-gate", "LEO-21", "KS-01", self.ver)

    def tearDown(self) -> None:
        self.store.close()
        self._tmp.cleanup()

    def test_early_telemetry_emit_and_immediate_commit_advance_watermark(self) -> None:
        early = EarlyTelemetryEvent("LEO-21", 1, self.ver, "TELEM_PING", 0, 35)
        e_dec = self.gate.emit_early_telemetry("s-gate", early, self.ver, allowed=True)
        self.assertEqual(e_dec.disposition, CommitDisposition.EARLY_TELEMETRY_EMITTED)

        frame = _sealed(1, "LEO-21", {"op": "TELEM_PING", "band": "Ka"}, self.ver)
        verdict = self.shield.inspect_frame(frame, self.ver)
        dec = self.gate.arbitrate_and_commit("s-gate", frame, verdict)
        self.assertEqual(dec.disposition, CommitDisposition.COMMITTED_IMMEDIATE)
        assert dec.watermark is not None
        self.assertEqual(dec.watermark.highest_committed_seq, 1)
        self.assertEqual(dec.watermark.lock_revision, 1)

    def test_critical_burn_inline_dual_confirm_vs_missing_or_duplicate_operator(self) -> None:
        no_auth = _sealed(
            1,
            "LEO-21",
            {"op": "ORBIT_BURN", "delta_v_mps": 3.0, "burn_sec": 20.0, "thruster": "MAIN-A"},
            self.ver,
        )
        d_no = self.gate.arbitrate_and_commit("s-gate", no_auth, self.shield.inspect_frame(no_auth, self.ver))
        self.assertEqual(d_no.disposition, CommitDisposition.QUARANTINED)
        self.assertEqual(d_no.reason_code, "DUAL_CONFIRM_REQUIRED")

        same_op = _sealed(
            1,
            "LEO-21",
            {
                "op": "ORBIT_BURN",
                "delta_v_mps": 3.0,
                "burn_sec": 20.0,
                "thruster": "MAIN-A",
                "auth_primary": "ops-a",
                "auth_secondary": "ops-a",
            },
            self.ver,
        )
        d_same = self.gate.arbitrate_and_commit("s-gate", same_op, self.shield.inspect_frame(same_op, self.ver))
        self.assertEqual(d_same.disposition, CommitDisposition.QUARANTINED)
        self.assertEqual(d_same.reason_code, "DUAL_CONFIRM_SAME_OPERATOR")
        self.assertEqual(self.store.get_satellite_watermark("LEO-21").highest_committed_seq, 0)

        dual_ok = _sealed(
            1,
            "LEO-21",
            {
                "op": "ORBIT_BURN",
                "delta_v_mps": 3.0,
                "burn_sec": 20.0,
                "thruster": "MAIN-A",
                "auth_primary": "ops-a",
                "auth_secondary": "ops-b",
            },
            self.ver,
        )
        d_ok = self.gate.arbitrate_and_commit("s-gate", dual_ok, self.shield.inspect_frame(dual_ok, self.ver))
        self.assertEqual(d_ok.disposition, CommitDisposition.COMMITTED_DUAL_CONFIRMED)
        self.assertEqual(self.store.get_satellite_watermark("LEO-21").highest_committed_seq, 1)

    def test_two_phase_pending_confirmation_and_commit(self) -> None:
        staged_frame = _sealed(
            2,
            "LEO-21",
            {
                "op": "ATTITUDE_SLEW",
                "slew_deg": 18.0,
                "axis": "YAW",
                "auth_primary": "ctrl-primary",
            },
            self.ver,
        )
        d1 = self.gate.arbitrate_and_commit("s-gate", staged_frame, self.shield.inspect_frame(staged_frame, self.ver))
        self.assertEqual(d1.disposition, CommitDisposition.PENDING_DUAL_CONFIRM)
        self.assertIsNotNone(d1.confirm_token)
        assert d1.confirm_token is not None
        self.assertEqual(self.store.get_satellite_watermark("LEO-21").highest_committed_seq, 0)

        d2 = self.gate.confirm_pending(d1.confirm_token, "ctrl-secondary")
        self.assertEqual(d2.disposition, CommitDisposition.COMMITTED_DUAL_CONFIRMED)
        self.assertEqual(self.store.get_satellite_watermark("LEO-21").highest_committed_seq, 2)

    def test_stale_lock_revision_triggers_lock_conflict_without_overwriting(self) -> None:
        f1 = _sealed(1, "LEO-21", {"op": "TELEM_PING"}, self.ver)
        self.gate.arbitrate_and_commit("s-gate", f1, self.shield.inspect_frame(f1, self.ver))

        f2 = _sealed(2, "LEO-21", {"op": "THERMAL_POLL"}, self.ver)
        v2 = self.shield.inspect_frame(f2, self.ver)
        conflict = self.gate.arbitrate_and_commit("s-gate", f2, v2, override_lock_revision=0)
        self.assertEqual(conflict.disposition, CommitDisposition.LOCK_CONFLICT)
        self.assertEqual(conflict.reason_code, "OPTIMISTIC_LOCK_CONFLICT")
        self.assertEqual(self.store.get_satellite_watermark("LEO-21").highest_committed_seq, 1)

    def test_policy_upgrade_invalidates_pending_confirmation_before_second_signoff(self) -> None:
        staged = _sealed(
            3,
            "LEO-21",
            {
                "op": "ORBIT_BURN",
                "delta_v_mps": 2.0,
                "burn_sec": 15.0,
                "thruster": "MAIN-B",
                "auth_primary": "ops-1",
            },
            self.ver,
        )
        d_stage = self.gate.arbitrate_and_commit("s-gate", staged, self.shield.inspect_frame(staged, self.ver))
        assert d_stage.confirm_token is not None

        active = self.store.get_active_policy()
        self.store.publish_policy("ephem-2026.12-r2", expected_catalog_revision=active.catalog_revision, activate=True)

        d_after = self.gate.confirm_pending(d_stage.confirm_token, "ops-2")
        self.assertEqual(d_after.disposition, CommitDisposition.QUARANTINED)
        self.assertEqual(d_after.reason_code, "STALE_EPHEMERIS_VERSION")
        self.assertEqual(self.store.get_satellite_watermark("LEO-21").highest_committed_seq, 0)

    def test_idempotent_duplicate_and_purge_session_pending(self) -> None:
        f1 = _sealed(4, "LEO-21", {"op": "TRANSPONDER_TUNE", "freq_ghz": 20.2}, self.ver, idem="tune-4")
        d1 = self.gate.arbitrate_and_commit("s-gate", f1, self.shield.inspect_frame(f1, self.ver))
        self.assertEqual(d1.disposition, CommitDisposition.COMMITTED_IMMEDIATE)

        d_dup = self.gate.arbitrate_and_commit("s-gate", f1, self.shield.inspect_frame(f1, self.ver))
        self.assertEqual(d_dup.disposition, CommitDisposition.DUPLICATE_IDEMPOTENT)
        self.assertEqual(len(self.store.list_uplink_queue("LEO-21")), 1)

        staged = _sealed(
            5,
            "LEO-21",
            {"op": "THRUSTER_ARM", "thruster": "MAIN-A", "arm_state": True, "auth_primary": "ops-1"},
            self.ver,
        )
        self.gate.arbitrate_and_commit("s-gate", staged, self.shield.inspect_frame(staged, self.ver))
        purged = self.gate.purge_session_pending("s-gate")
        self.assertEqual(len(purged), 1)
        self.assertEqual(purged[0].reason_code, "PASS_CANCELLED_PARTIAL")
        self.assertEqual(self.gate.list_pending("LEO-21"), [])


if __name__ == "__main__":
    unittest.main()
