from __future__ import annotations

import tempfile
import unittest

from leo_telecmd_fsm.constellation_wal_db import ConstellationWalStore
from leo_telecmd_fsm.orbit_cmd_machine import (
    FrameHeader,
    SealedTelecommandFrame,
    canonical_payload_json,
    compute_payload_crc32,
)
from leo_telecmd_fsm.seq_replay_shield import (
    RiskTier,
    SequenceReplayShield,
    ShieldVerdictStatus,
)


def _make_frame(
    seq: int,
    sat_id: str,
    payload: dict,
    ver: str | None = None,
    crc: str | None = "AUTO",
    idem: str | None = None,
) -> SealedTelecommandFrame:
    canon = canonical_payload_json(payload)
    computed = compute_payload_crc32(payload)
    hdr_crc = computed if crc == "AUTO" else crc
    header = FrameHeader(
        seq=seq,
        sat_id=sat_id,
        ephemeris_version=ver,
        crc32_hex=hdr_crc,
        idempotency_key=idem,
        priority=5,
        extra_attrs=(),
    )
    return SealedTelecommandFrame(
        header=header,
        payload=payload,
        canonical_json=canon,
        computed_crc32=computed,
        early_emitted=False,
        buffered_only=True,
        frame_span_start=0,
        frame_span_end=len(canon) + 20,
        payload_span_start=15,
        payload_span_end=15 + len(canon),
    )


class TestSequenceReplayShield(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.store = ConstellationWalStore(self._tmp.name)
        self.shield = SequenceReplayShield(self.store)
        self.ver = self.store.get_active_policy().version_id

    def tearDown(self) -> None:
        self.store.close()
        self._tmp.cleanup()

    def test_monotonic_seq_approved_while_replay_and_late_out_of_order_intercepted(self) -> None:
        f10 = _make_frame(10, "LEO-11", {"op": "TELEM_PING", "band": "Ka"}, ver=self.ver)
        v10 = self.shield.inspect_frame(f10, self.ver, session_sat_id="LEO-11")
        self.assertTrue(v10.approved)
        self.assertEqual(v10.risk_tier, RiskTier.READ_ONLY_TELEMETRY)

        self.store.commit_uplink_atomic(
            idempotency_key=v10.idempotency_key,
            session_id="s1",
            sat_id="LEO-11",
            seq=10,
            ephemeris_version=self.ver,
            opcode="TELEM_PING",
            risk_tier=RiskTier.READ_ONLY_TELEMETRY.value,
            disposition="COMMITTED_IMMEDIATE",
            payload_json=f10.canonical_json,
            crc32_hex=f10.computed_crc32,
            source_span_start=0,
            source_span_end=40,
            expected_lock_revision=0,
        )

        replay = _make_frame(10, "LEO-11", {"op": "TELEM_PING", "band": "X"}, ver=self.ver, idem="distinct-replay")
        v_rep = self.shield.inspect_frame(replay, self.ver, session_sat_id="LEO-11")
        self.assertEqual(v_rep.status, ShieldVerdictStatus.REJECTED)
        self.assertEqual(v_rep.reason_code, "SEQ_REPLAY")
        assert v_rep.out_of_order is not None
        self.assertEqual(v_rep.out_of_order.lag_delta, 0)

        late = _make_frame(7, "LEO-11", {"op": "THERMAL_POLL"}, ver=self.ver)
        v_late = self.shield.inspect_frame(late, self.ver, session_sat_id="LEO-11")
        self.assertEqual(v_late.status, ShieldVerdictStatus.REJECTED)
        self.assertEqual(v_late.reason_code, "SEQ_OUT_OF_ORDER")
        assert v_late.out_of_order is not None
        self.assertEqual(v_late.out_of_order.lag_delta, 3)
        self.assertEqual(len(self.shield.late_annotations("LEO-11")), 2)

    def test_idempotent_retry_approved_but_payload_conflict_rejected(self) -> None:
        frame = _make_frame(1, "LEO-12", {"op": "TELEM_PING", "band": "Ka"}, ver=self.ver, idem="k-1")
        v1 = self.shield.inspect_frame(frame, self.ver)
        self.assertTrue(v1.approved)
        self.store.commit_uplink_atomic(
            idempotency_key=v1.idempotency_key,
            session_id="s1",
            sat_id="LEO-12",
            seq=1,
            ephemeris_version=self.ver,
            opcode="TELEM_PING",
            risk_tier=RiskTier.READ_ONLY_TELEMETRY.value,
            disposition="COMMITTED_IMMEDIATE",
            payload_json=frame.canonical_json,
            crc32_hex=frame.computed_crc32,
            source_span_start=0,
            source_span_end=40,
            expected_lock_revision=0,
        )

        retry = self.shield.inspect_frame(frame, self.ver)
        self.assertTrue(retry.approved)
        self.assertEqual(retry.reason_code, "IDEMPOTENT_RETRY")

        tampered = _make_frame(1, "LEO-12", {"op": "TELEM_PING", "band": "S"}, ver=self.ver, idem="k-1")
        conflict = self.shield.inspect_frame(tampered, self.ver)
        self.assertFalse(conflict.approved)
        self.assertEqual(conflict.reason_code, "IDEMPOTENCY_PAYLOAD_CONFLICT")

    def test_crc_mismatch_and_missing_crc_on_critical_burn_rejected(self) -> None:
        bad_crc = _make_frame(2, "LEO-13", {"op": "TELEM_PING"}, ver=self.ver, crc="00000000")
        v_bad = self.shield.inspect_frame(bad_crc, self.ver)
        self.assertFalse(v_bad.approved)
        self.assertEqual(v_bad.reason_code, "CRC_MISMATCH")

        no_crc_burn = _make_frame(
            3,
            "LEO-13",
            {"op": "ORBIT_BURN", "delta_v_mps": 2.0, "burn_sec": 15.0, "thruster": "MAIN-A"},
            ver=self.ver,
            crc=None,
        )
        v_no = self.shield.inspect_frame(no_crc_burn, self.ver)
        self.assertFalse(v_no.approved)
        self.assertEqual(v_no.reason_code, "CRC_REQUIRED")

    def test_stale_ephemeris_version_rejected_after_policy_upgrade(self) -> None:
        active = self.store.get_active_policy()
        self.store.publish_policy("ephem-2026.12-r2", expected_catalog_revision=active.catalog_revision, activate=True)

        stale_session_frame = _make_frame(1, "LEO-14", {"op": "TELEM_PING"}, ver=None)
        v1 = self.shield.inspect_frame(stale_session_frame, session_bound_version=active.version_id)
        self.assertFalse(v1.approved)
        self.assertEqual(v1.reason_code, "STALE_EPHEMERIS_VERSION")

        stale_frame_ver = _make_frame(1, "LEO-14", {"op": "TELEM_PING"}, ver=active.version_id)
        v2 = self.shield.inspect_frame(stale_frame_ver, session_bound_version="ephem-2026.12-r2")
        self.assertFalse(v2.approved)
        self.assertEqual(v2.reason_code, "STALE_EPHEMERIS_VERSION")

    def test_whitelist_and_propulsion_attitude_safety_envelope(self) -> None:
        unknown = _make_frame(1, "LEO-15", {"op": "FIRMWARE_FLASH_RAW"}, ver=self.ver)
        self.assertEqual(self.shield.inspect_frame(unknown, self.ver).reason_code, "UNWHITELISTED_OPCODE")

        excess_dv = _make_frame(
            2,
            "LEO-15",
            {"op": "ORBIT_BURN", "delta_v_mps": 99.0, "burn_sec": 10.0, "thruster": "MAIN-A"},
            ver=self.ver,
        )
        self.assertEqual(self.shield.inspect_frame(excess_dv, self.ver).reason_code, "SAFETY_ENVELOPE_EXCEEDED")

        excess_slew = _make_frame(
            3,
            "LEO-15",
            {"op": "ATTITUDE_SLEW", "slew_deg": -72.0, "axis": "PITCH"},
            ver=self.ver,
        )
        self.assertEqual(self.shield.inspect_frame(excess_slew, self.ver).reason_code, "SAFETY_ENVELOPE_EXCEEDED")

        valid_burn = _make_frame(
            4,
            "LEO-15",
            {"op": "ORBIT_BURN", "delta_v_mps": 4.0, "burn_sec": 30.0, "thruster": "MAIN-A"},
            ver=self.ver,
        )
        v_ok = self.shield.inspect_frame(valid_burn, self.ver)
        self.assertTrue(v_ok.approved)
        self.assertTrue(v_ok.requires_dual_confirm)

    def test_early_preview_validation_checks_version_opcode_and_watermark(self) -> None:
        ok, code, _ = self.shield.validate_early_preview("LEO-16", 5, self.ver, None, "TELEM_PING")
        self.assertTrue(ok)
        self.assertEqual(code, "OK")

        bad_op, code_op, _ = self.shield.validate_early_preview("LEO-16", 5, self.ver, None, "ORBIT_BURN")
        self.assertFalse(bad_op)
        self.assertEqual(code_op, "EARLY_EMIT_NOT_ALLOWED")

        bad_ver, code_ver, _ = self.shield.validate_early_preview("LEO-16", 5, "ephem-old", None, "TELEM_PING")
        self.assertFalse(bad_ver)
        self.assertEqual(code_ver, "STALE_EPHEMERIS_VERSION")


if __name__ == "__main__":
    unittest.main()
