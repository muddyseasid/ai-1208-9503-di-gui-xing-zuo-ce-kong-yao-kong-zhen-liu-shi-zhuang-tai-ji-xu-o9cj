from __future__ import annotations

import hashlib
import threading
import time

from leo_telecmd_fsm.bad_frame_sink.service import BadFrameSink
from leo_telecmd_fsm.constellation_wal_db.contracts import (
    OptimisticLockError,
    QuarantineRecord,
    VersionConflictError,
)
from leo_telecmd_fsm.constellation_wal_db.service import ConstellationWalStore
from leo_telecmd_fsm.orbit_cmd_machine.contracts import (
    EarlyTelemetryEvent,
    SealedTelecommandFrame,
)
from leo_telecmd_fsm.seq_replay_shield.contracts import RiskTier, ShieldVerdict
from leo_telecmd_fsm.uplink_commit_gate.contracts import (
    CommitDisposition,
    GateDecision,
    PendingConfirmation,
)


class UplinkCommitGate:
    def __init__(self, store: ConstellationWalStore, bad_sink: BadFrameSink) -> None:
        self._store = store
        self._bad_sink = bad_sink
        self._lock = threading.RLock()
        self._pending: dict[str, tuple[PendingConfirmation, SealedTelecommandFrame, ShieldVerdict]] = {}

    def list_pending(self, sat_id: str | None = None) -> list[PendingConfirmation]:
        with self._lock:
            items = [e[0] for e in self._pending.values() if sat_id is None or e[0].sat_id == sat_id]
            return sorted(items, key=lambda item: (item.sat_id, item.seq))

    def emit_early_telemetry(
        self,
        session_id: str,
        event: EarlyTelemetryEvent,
        ephemeris_version: str,
        allowed: bool,
        reason_code: str = "OK",
        detail: str = "",
    ) -> GateDecision:
        if allowed:
            return GateDecision(
                CommitDisposition.EARLY_TELEMETRY_EMITTED, event.sat_id, event.seq, event.opcode,
                "EARLY_TELEMETRY_READY", detail or f"early telemetry {event.opcode} emitted before @END", ephemeris_version,
            )
        return GateDecision(
            CommitDisposition.QUARANTINED, event.sat_id, event.seq, event.opcode,
            reason_code, detail or f"early telemetry withheld ({reason_code})", ephemeris_version,
        )

    def _quarantine_decision(
        self,
        session_id: str,
        frame: SealedTelecommandFrame,
        ver: str,
        code: str,
        detail: str,
        byte_offset: int,
        disp: CommitDisposition = CommitDisposition.QUARANTINED,
    ) -> GateDecision:
        qrec = self._bad_sink.quarantine_frame(session_id, frame.header.sat_id, ver, frame, code, detail, byte_offset=byte_offset)
        return GateDecision(disp, frame.header.sat_id, frame.header.seq, frame.opcode, code, detail, ver, quarantine=qrec)

    def arbitrate_and_commit(
        self,
        session_id: str,
        frame: SealedTelecommandFrame,
        verdict: ShieldVerdict,
        override_lock_revision: int | None = None,
        byte_offset: int = 0,
    ) -> GateDecision:
        ver = verdict.effective_ephemeris_version
        if not verdict.approved:
            return self._quarantine_decision(session_id, frame, ver, verdict.reason_code, verdict.detail, byte_offset)

        if verdict.requires_dual_confirm and verdict.reason_code != "IDEMPOTENT_RETRY":
            primary = frame.payload.get("auth_primary")
            secondary = frame.payload.get("auth_secondary")
            p_str = primary.strip() if isinstance(primary, str) else ""
            s_str = secondary.strip() if isinstance(secondary, str) else ""
            if not p_str:
                return self._quarantine_decision(session_id, frame, ver, "DUAL_CONFIRM_REQUIRED", f"critical {frame.opcode} requires auth_primary", byte_offset)
            if not s_str:
                token = self._stage_pending(session_id, frame, verdict, p_str)
                return GateDecision(
                    CommitDisposition.PENDING_DUAL_CONFIRM, frame.header.sat_id, frame.header.seq, frame.opcode,
                    "AWAITING_SECONDARY_SIGNOFF", f"staged {frame.opcode} seq={frame.header.seq} pending secondary signoff",
                    ver, confirm_token=token,
                )
            if p_str == s_str:
                return self._quarantine_decision(session_id, frame, ver, "DUAL_CONFIRM_SAME_OPERATOR", f"operators must differ ({p_str})", byte_offset)

        exp_rev = verdict.expected_lock_revision if override_lock_revision is None else override_lock_revision
        return self._commit_verified(session_id, frame, verdict, exp_rev, byte_offset)

    def _stage_pending(self, session_id: str, frame: SealedTelecommandFrame, verdict: ShieldVerdict, primary_op: str) -> str:
        seed = f"{session_id}|{frame.header.sat_id}|{frame.header.seq}|{frame.computed_crc32}|{primary_op}"
        token = f"cfm-{hashlib.sha256(seed.encode('utf-8')).hexdigest()[:14]}"
        pending = PendingConfirmation(
            token, session_id, frame.header.sat_id, frame.header.seq, verdict.effective_ephemeris_version,
            frame.opcode, frame.computed_crc32, verdict.idempotency_key, verdict.expected_lock_revision, primary_op, time.time(),
        )
        with self._lock:
            self._pending[token] = (pending, frame, verdict)
        return token

    def confirm_pending(self, confirm_token: str, secondary_operator: str) -> GateDecision:
        sec_clean = secondary_operator.strip()
        if not sec_clean:
            raise ValueError("secondary_operator must be non-empty")
        with self._lock:
            staged = self._pending.pop(confirm_token, None)
        if staged is None:
            raise KeyError(f"unknown confirmation token: {confirm_token}")
        pending, frame, verdict = staged
        if sec_clean == pending.primary_operator:
            return self._quarantine_decision(
                pending.session_id, frame, pending.ephemeris_version,
                "DUAL_CONFIRM_SAME_OPERATOR", f"secondary operator {sec_clean} matches primary", 0,
            )
        return self._commit_verified(pending.session_id, frame, verdict, pending.expected_lock_revision, 0)

    def purge_session_pending(self, session_id: str, reason_code: str = "PASS_CANCELLED_PARTIAL") -> list[QuarantineRecord]:
        with self._lock:
            keys = [k for k, v in self._pending.items() if v[0].session_id == session_id]
            removed = [self._pending.pop(k) for k in keys]
        return [
            self._bad_sink.quarantine_frame(
                session_id, pending.sat_id, pending.ephemeris_version, frame, reason_code,
                f"purged unconfirmed critical frame {pending.opcode} seq={pending.seq}",
            )
            for pending, frame, _ in removed
        ]

    @staticmethod
    def _frame_byte_start(frame: SealedTelecommandFrame) -> int:
        return frame.frame_byte_start if frame.frame_byte_start >= 0 else frame.frame_span_start

    @staticmethod
    def _frame_byte_end(frame: SealedTelecommandFrame) -> int:
        return frame.frame_byte_end if frame.frame_byte_end >= 0 else frame.frame_span_end

    def _commit_verified(
        self,
        session_id: str,
        frame: SealedTelecommandFrame,
        verdict: ShieldVerdict,
        expected_rev: int,
        byte_offset: int,
    ) -> GateDecision:
        risk_tier = verdict.risk_tier or RiskTier.ROUTINE_CONFIG
        target_disp = CommitDisposition.COMMITTED_DUAL_CONFIRMED if risk_tier == RiskTier.CRITICAL_MANEUVER else CommitDisposition.COMMITTED_IMMEDIATE
        ver = verdict.effective_ephemeris_version
        try:
            entry, wm, was_dup = self._store.commit_uplink_atomic(
                verdict.idempotency_key, session_id, frame.header.sat_id, frame.header.seq, ver,
                frame.opcode, risk_tier.value, target_disp.value, frame.canonical_json, frame.computed_crc32,
                self._frame_byte_start(frame), self._frame_byte_end(frame), expected_lock_revision=expected_rev,
            )
        except VersionConflictError as exc:
            return self._quarantine_decision(session_id, frame, ver, "STALE_EPHEMERIS_VERSION", str(exc), byte_offset)
        except OptimisticLockError as exc:
            return self._quarantine_decision(session_id, frame, ver, "OPTIMISTIC_LOCK_CONFLICT", str(exc), byte_offset, CommitDisposition.LOCK_CONFLICT)

        final_disp = CommitDisposition.DUPLICATE_IDEMPOTENT if was_dup else target_disp
        return GateDecision(
            final_disp, frame.header.sat_id, frame.header.seq, frame.opcode,
            "DUPLICATE_IDEMPOTENT" if was_dup else "COMMITTED",
            f"queue_id={entry.queue_id} watermark={wm.highest_committed_seq} rev={wm.lock_revision}",
            entry.ephemeris_version, queue_entry=entry, watermark=wm,
        )
