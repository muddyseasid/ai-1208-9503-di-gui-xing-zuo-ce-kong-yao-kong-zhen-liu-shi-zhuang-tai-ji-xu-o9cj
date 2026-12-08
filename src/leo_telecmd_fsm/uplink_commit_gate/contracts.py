from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Any

from leo_telecmd_fsm.constellation_wal_db.contracts import (
    QuarantineRecord,
    SatelliteWatermark,
    UplinkQueueEntry,
)


class CommitDisposition(str, Enum):
    EARLY_TELEMETRY_EMITTED = "EARLY_TELEMETRY_EMITTED"
    COMMITTED_IMMEDIATE = "COMMITTED_IMMEDIATE"
    COMMITTED_DUAL_CONFIRMED = "COMMITTED_DUAL_CONFIRMED"
    DUPLICATE_IDEMPOTENT = "DUPLICATE_IDEMPOTENT"
    PENDING_DUAL_CONFIRM = "PENDING_DUAL_CONFIRM"
    QUARANTINED = "QUARANTINED"
    LOCK_CONFLICT = "LOCK_CONFLICT"


@dataclass(frozen=True)
class PendingConfirmation:
    confirm_token: str
    session_id: str
    sat_id: str
    seq: int
    ephemeris_version: str
    opcode: str
    frame_crc32: str
    idempotency_key: str
    expected_lock_revision: int
    primary_operator: str
    created_at: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "confirm_token": self.confirm_token,
            "session_id": self.session_id,
            "sat_id": self.sat_id,
            "seq": self.seq,
            "ephemeris_version": self.ephemeris_version,
            "opcode": self.opcode,
            "frame_crc32": self.frame_crc32,
            "idempotency_key": self.idempotency_key,
            "expected_lock_revision": self.expected_lock_revision,
            "primary_operator": self.primary_operator,
            "created_at": self.created_at,
        }


@dataclass(frozen=True)
class GateDecision:
    disposition: CommitDisposition
    sat_id: str
    seq: int | None
    opcode: str
    reason_code: str
    detail: str
    ephemeris_version: str
    queue_entry: UplinkQueueEntry | None = None
    watermark: SatelliteWatermark | None = None
    quarantine: QuarantineRecord | None = None
    confirm_token: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "disposition": self.disposition.value,
            "sat_id": self.sat_id,
            "seq": self.seq,
            "opcode": self.opcode,
            "reason_code": self.reason_code,
            "detail": self.detail,
            "ephemeris_version": self.ephemeris_version,
            "queue_entry": self.queue_entry.to_dict() if self.queue_entry is not None else None,
            "watermark": self.watermark.to_dict() if self.watermark is not None else None,
            "quarantine": self.quarantine.to_dict() if self.quarantine is not None else None,
            "confirm_token": self.confirm_token,
        }
