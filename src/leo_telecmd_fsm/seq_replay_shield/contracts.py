from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Any


class RiskTier(str, Enum):
    READ_ONLY_TELEMETRY = "READ_ONLY_TELEMETRY"
    ROUTINE_CONFIG = "ROUTINE_CONFIG"
    CRITICAL_MANEUVER = "CRITICAL_MANEUVER"


class ShieldVerdictStatus(str, Enum):
    APPROVED = "APPROVED"
    REJECTED = "REJECTED"


@dataclass(frozen=True)
class ShieldCheckConfig:
    require_crc_for_critical: bool = True
    max_seq_jump: int = 100000
    max_late_history: int = 256
    allowed_thrusters: tuple[str, ...] = (
        "MAIN-A",
        "MAIN-B",
        "RCS-1",
        "RCS-2",
        "RCS-3",
        "RCS-4",
    )
    allowed_slew_axes: tuple[str, ...] = ("ROLL", "PITCH", "YAW", "QUAT")


@dataclass(frozen=True)
class OutOfOrderAnnotation:
    sat_id: str
    received_seq: int
    watermark_seq: int
    lag_delta: int
    classification: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "sat_id": self.sat_id,
            "received_seq": self.received_seq,
            "watermark_seq": self.watermark_seq,
            "lag_delta": self.lag_delta,
            "classification": self.classification,
        }


@dataclass(frozen=True)
class ShieldVerdict:
    status: ShieldVerdictStatus
    reason_code: str
    detail: str
    risk_tier: RiskTier | None
    effective_ephemeris_version: str
    expected_lock_revision: int
    watermark_seq: int
    idempotency_key: str
    requires_dual_confirm: bool = False
    out_of_order: OutOfOrderAnnotation | None = None

    @property
    def approved(self) -> bool:
        return self.status == ShieldVerdictStatus.APPROVED

    def to_dict(self) -> dict[str, Any]:
        return {
            "status": self.status.value,
            "reason_code": self.reason_code,
            "detail": self.detail,
            "risk_tier": self.risk_tier.value if self.risk_tier is not None else None,
            "effective_ephemeris_version": self.effective_ephemeris_version,
            "expected_lock_revision": self.expected_lock_revision,
            "watermark_seq": self.watermark_seq,
            "idempotency_key": self.idempotency_key,
            "requires_dual_confirm": self.requires_dual_confirm,
            "out_of_order": self.out_of_order.to_dict() if self.out_of_order is not None else None,
        }
