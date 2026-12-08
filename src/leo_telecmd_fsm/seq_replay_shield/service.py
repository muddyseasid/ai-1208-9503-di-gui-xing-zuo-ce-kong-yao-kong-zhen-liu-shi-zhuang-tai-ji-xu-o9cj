from __future__ import annotations

from collections import deque
import hashlib
import math
import threading

from leo_telecmd_fsm.constellation_wal_db.contracts import EphemerisPolicyRecord
from leo_telecmd_fsm.constellation_wal_db.service import ConstellationWalStore
from leo_telecmd_fsm.orbit_cmd_machine.contracts import SealedTelecommandFrame
from leo_telecmd_fsm.seq_replay_shield.contracts import (
    OutOfOrderAnnotation,
    RiskTier,
    ShieldCheckConfig,
    ShieldVerdict,
    ShieldVerdictStatus,
)


def _is_finite_number(val: object) -> bool:
    return isinstance(val, (int, float)) and not isinstance(val, bool) and math.isfinite(float(val))


class SequenceReplayShield:
    def __init__(self, store: ConstellationWalStore, config: ShieldCheckConfig | None = None) -> None:
        self._store = store
        self._cfg = config or ShieldCheckConfig()
        self._lock = threading.RLock()
        self._late_ring: deque[OutOfOrderAnnotation] = deque(maxlen=self._cfg.max_late_history)

    def late_annotations(self, sat_id: str | None = None) -> list[OutOfOrderAnnotation]:
        with self._lock:
            return list(self._late_ring) if sat_id is None else [a for a in self._late_ring if a.sat_id == sat_id]

    def derive_idempotency_key(self, frame: SealedTelecommandFrame, effective_version: str) -> str:
        if frame.header.idempotency_key:
            return f"{frame.header.sat_id}:{frame.header.idempotency_key}"
        material = f"{frame.header.sat_id}|{frame.header.seq}|{effective_version}|{frame.canonical_json}"
        digest = hashlib.sha256(material.encode("utf-8")).hexdigest()[:16]
        return f"auto:{frame.header.sat_id}:{frame.header.seq}:{digest}"

    def validate_early_preview(
        self,
        sat_id: str,
        seq: int,
        session_bound_version: str,
        frame_version: str | None,
        opcode: str,
    ) -> tuple[bool, str, str]:
        policy = self._store.get_active_policy()
        effective = frame_version or session_bound_version
        if session_bound_version != policy.version_id or effective != policy.version_id:
            return False, "STALE_EPHEMERIS_VERSION", f"early telemetry blocked: {effective} != {policy.version_id}"
        if opcode not in policy.read_only_opcodes:
            return False, "EARLY_EMIT_NOT_ALLOWED", f"opcode {opcode} not read-only"
        wm = self._store.get_satellite_watermark(sat_id)
        if seq <= wm.highest_committed_seq:
            code = "SEQ_REPLAY" if seq == wm.highest_committed_seq else "SEQ_OUT_OF_ORDER"
            return False, code, f"preview seq {seq} <= watermark {wm.highest_committed_seq}"
        return True, "OK", f"early telemetry allowed for {sat_id} seq={seq}"

    def inspect_frame(
        self,
        frame: SealedTelecommandFrame,
        session_bound_version: str,
        session_sat_id: str | None = None,
    ) -> ShieldVerdict:
        policy = self._store.get_active_policy()
        sat_id = frame.header.sat_id
        ver = frame.header.ephemeris_version or session_bound_version
        wm = self._store.get_satellite_watermark(sat_id)
        idem = self.derive_idempotency_key(frame, ver)

        if session_sat_id is not None and sat_id != session_sat_id:
            return self._reject("SATELLITE_ROUTING_MISMATCH", f"frame sat {sat_id} != session sat {session_sat_id}", None, ver, wm.lock_revision, wm.highest_committed_seq, idem)

        if session_bound_version != policy.version_id or ver != policy.version_id:
            return self._reject("STALE_EPHEMERIS_VERSION", f"bound={session_bound_version}, frame={ver}, active={policy.version_id}", None, ver, wm.lock_revision, wm.highest_committed_seq, idem)

        opcode = frame.opcode
        if not opcode or opcode not in policy.allowed_opcodes:
            return self._reject("UNWHITELISTED_OPCODE", f"opcode {opcode!r} disallowed in {policy.version_id}", None, ver, wm.lock_revision, wm.highest_committed_seq, idem)

        risk = RiskTier.READ_ONLY_TELEMETRY if opcode in policy.read_only_opcodes else (RiskTier.CRITICAL_MANEUVER if opcode in policy.critical_opcodes else RiskTier.ROUTINE_CONFIG)

        if frame.header.crc32_hex is not None:
            if frame.header.crc32_hex.lower() != frame.computed_crc32:
                return self._reject("CRC_MISMATCH", f"header crc={frame.header.crc32_hex} != {frame.computed_crc32}", risk, ver, wm.lock_revision, wm.highest_committed_seq, idem)
        elif risk == RiskTier.CRITICAL_MANEUVER and self._cfg.require_crc_for_critical:
            return self._reject("CRC_REQUIRED", f"critical {opcode} requires header crc", risk, ver, wm.lock_revision, wm.highest_committed_seq, idem)

        existing = self._store.get_uplink_by_idempotency_key(idem)
        if existing is not None:
            if existing.sat_id == sat_id and existing.seq == frame.header.seq and existing.crc32_hex == frame.computed_crc32 and existing.ephemeris_version == ver:
                return ShieldVerdict(ShieldVerdictStatus.APPROVED, "IDEMPOTENT_RETRY", f"matches queue_id={existing.queue_id}", risk, ver, wm.lock_revision, wm.highest_committed_seq, idem, risk == RiskTier.CRITICAL_MANEUVER)
            return self._reject("IDEMPOTENCY_PAYLOAD_CONFLICT", f"idempotency key {idem} payload conflict", risk, ver, wm.lock_revision, wm.highest_committed_seq, idem)

        if frame.header.seq <= wm.highest_committed_seq:
            lag = wm.highest_committed_seq - frame.header.seq
            ann = OutOfOrderAnnotation(sat_id, frame.header.seq, wm.highest_committed_seq, lag, "REPLAY_EXACT" if lag == 0 else "LATE_OUT_OF_ORDER")
            with self._lock:
                self._late_ring.append(ann)
            code = "SEQ_REPLAY" if lag == 0 else "SEQ_OUT_OF_ORDER"
            return self._reject(code, f"seq {frame.header.seq} <= watermark {wm.highest_committed_seq} (lag={lag})", risk, ver, wm.lock_revision, wm.highest_committed_seq, idem, ann)

        if frame.header.seq - wm.highest_committed_seq > self._cfg.max_seq_jump:
            return self._reject("SEQ_JUMP_EXCESSIVE", f"seq jump exceeds {self._cfg.max_seq_jump}", risk, ver, wm.lock_revision, wm.highest_committed_seq, idem)

        env_ok, env_code, env_detail = self._check_safety_envelope(opcode, frame.payload, policy)
        if not env_ok:
            return self._reject(env_code, env_detail, risk, ver, wm.lock_revision, wm.highest_committed_seq, idem)

        return ShieldVerdict(ShieldVerdictStatus.APPROVED, "APPROVED", f"cleared seq={frame.header.seq} ({risk.value})", risk, ver, wm.lock_revision, wm.highest_committed_seq, idem, risk == RiskTier.CRITICAL_MANEUVER)

    def _check_safety_envelope(self, opcode: str, payload: dict[str, object], policy: EphemerisPolicyRecord) -> tuple[bool, str, str]:
        if opcode == "ORBIT_BURN":
            dv, burn_sec, thruster = payload.get("delta_v_mps"), payload.get("burn_sec"), payload.get("thruster")
            if not _is_finite_number(dv) or not _is_finite_number(burn_sec):
                return False, "INVALID_PAYLOAD_SCHEMA", "ORBIT_BURN requires finite delta_v_mps and burn_sec"
            if not (0.0 < float(dv) <= policy.max_delta_v_mps):  # type: ignore[arg-type]
                return False, "SAFETY_ENVELOPE_EXCEEDED", f"delta_v_mps {dv} exceeds {policy.max_delta_v_mps}"
            if not (0.0 < float(burn_sec) <= policy.max_burn_sec):  # type: ignore[arg-type]
                return False, "SAFETY_ENVELOPE_EXCEEDED", f"burn_sec {burn_sec} exceeds {policy.max_burn_sec}"
            if not isinstance(thruster, str) or thruster not in self._cfg.allowed_thrusters:
                return False, "SAFETY_ENVELOPE_EXCEEDED", f"unknown thruster {thruster!r}"
        elif opcode == "ATTITUDE_SLEW":
            deg, axis = payload.get("slew_deg"), payload.get("axis")
            if not _is_finite_number(deg):
                return False, "INVALID_PAYLOAD_SCHEMA", "ATTITUDE_SLEW requires finite slew_deg"
            if not (0.0 < abs(float(deg)) <= policy.max_slew_deg):  # type: ignore[arg-type]
                return False, "SAFETY_ENVELOPE_EXCEEDED", f"|slew_deg| {deg} exceeds {policy.max_slew_deg}"
            if not isinstance(axis, str) or axis not in self._cfg.allowed_slew_axes:
                return False, "INVALID_PAYLOAD_SCHEMA", f"invalid axis {axis!r}"
        elif opcode == "THRUSTER_ARM":
            if not isinstance(payload.get("thruster"), str) or payload.get("thruster") not in self._cfg.allowed_thrusters:
                return False, "SAFETY_ENVELOPE_EXCEEDED", "unknown thruster"
            if not isinstance(payload.get("arm_state"), bool):
                return False, "INVALID_PAYLOAD_SCHEMA", "THRUSTER_ARM requires boolean arm_state"
        elif opcode == "SAFE_MODE_RESET":
            reason, hold_sec = payload.get("reason"), payload.get("hold_sec")
            if not isinstance(reason, str) or not reason.strip():
                return False, "INVALID_PAYLOAD_SCHEMA", "SAFE_MODE_RESET requires reason"
            if not _is_finite_number(hold_sec) or not (1.0 <= float(hold_sec) <= 3600.0):  # type: ignore[arg-type]
                return False, "SAFETY_ENVELOPE_EXCEEDED", "hold_sec must be in [1, 3600]"
        return True, "OK", "envelope checks passed"

    def _reject(
        self,
        code: str,
        detail: str,
        risk: RiskTier | None,
        ver: str,
        lock_rev: int,
        wm_seq: int,
        idem: str,
        ooo: OutOfOrderAnnotation | None = None,
    ) -> ShieldVerdict:
        return ShieldVerdict(ShieldVerdictStatus.REJECTED, code, detail, risk, ver, lock_rev, wm_seq, idem, False, ooo)
