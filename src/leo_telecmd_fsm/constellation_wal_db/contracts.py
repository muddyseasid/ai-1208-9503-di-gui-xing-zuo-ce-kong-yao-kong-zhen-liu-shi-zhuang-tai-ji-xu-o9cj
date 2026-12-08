from __future__ import annotations

from dataclasses import asdict, dataclass
from enum import Enum
import hashlib
import json
from typing import Any


class PassSessionStatus(str, Enum):
    OPEN = "OPEN"
    CLOSED = "CLOSED"
    CANCELLED = "CANCELLED"
    STALE_VERSION = "STALE_VERSION"


class OptimisticLockError(RuntimeError):
    def __init__(self, entity: str, expected_revision: int, actual_revision: int) -> None:
        self.entity = entity
        self.expected_revision = expected_revision
        self.actual_revision = actual_revision
        super().__init__(f"optimistic lock mismatch on {entity}: expected {expected_revision}, actual {actual_revision}")


class VersionConflictError(RuntimeError):
    def __init__(self, expected_version: str, active_version: str) -> None:
        self.expected_version = expected_version
        self.active_version = active_version
        super().__init__(f"ephemeris version mismatch: bound={expected_version}, active={active_version}")


def compute_policy_digest(
    version_id: str,
    allowed_opcodes: tuple[str, ...],
    read_only_opcodes: tuple[str, ...],
    critical_opcodes: tuple[str, ...],
    max_delta_v_mps: float,
    max_slew_deg: float,
    max_burn_sec: float,
) -> str:
    payload = {
        "version_id": version_id,
        "allowed_opcodes": sorted(allowed_opcodes),
        "read_only_opcodes": sorted(read_only_opcodes),
        "critical_opcodes": sorted(critical_opcodes),
        "max_delta_v_mps": round(float(max_delta_v_mps), 6),
        "max_slew_deg": round(float(max_slew_deg), 6),
        "max_burn_sec": round(float(max_burn_sec), 6),
    }
    return hashlib.sha256(json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()[:16]


@dataclass(frozen=True)
class EphemerisPolicyRecord:
    version_id: str
    catalog_revision: int
    policy_hash: str
    allowed_opcodes: tuple[str, ...]
    read_only_opcodes: tuple[str, ...]
    critical_opcodes: tuple[str, ...]
    max_delta_v_mps: float
    max_slew_deg: float
    max_burn_sec: float
    active: bool
    created_at: float

    def to_dict(self) -> dict[str, Any]:
        d = asdict(self)
        d["allowed_opcodes"] = list(self.allowed_opcodes)
        d["read_only_opcodes"] = list(self.read_only_opcodes)
        d["critical_opcodes"] = list(self.critical_opcodes)
        return d


@dataclass(frozen=True)
class SatelliteWatermark:
    sat_id: str
    highest_committed_seq: int
    ephemeris_version: str
    lock_revision: int
    updated_at: float

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class PassSessionCheckpoint:
    session_id: str
    sat_id: str
    ground_station: str
    bound_ephemeris_version: str
    status: PassSessionStatus
    buffer_high_water: int
    committed_count: int
    quarantined_count: int
    updated_at: float

    def to_dict(self) -> dict[str, Any]:
        d = asdict(self)
        d["status"] = self.status.value
        return d


@dataclass(frozen=True)
class UplinkQueueEntry:
    queue_id: int
    idempotency_key: str
    session_id: str
    sat_id: str
    seq: int
    ephemeris_version: str
    opcode: str
    risk_tier: str
    disposition: str
    payload_json: str
    crc32_hex: str
    source_span_start: int
    source_span_end: int
    committed_at: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "queue_id": self.queue_id,
            "idempotency_key": self.idempotency_key,
            "session_id": self.session_id,
            "sat_id": self.sat_id,
            "seq": self.seq,
            "ephemeris_version": self.ephemeris_version,
            "opcode": self.opcode,
            "risk_tier": self.risk_tier,
            "disposition": self.disposition,
            "payload": json.loads(self.payload_json),
            "crc32_hex": self.crc32_hex,
            "source_span": [self.source_span_start, self.source_span_end],
            "committed_at": self.committed_at,
        }


@dataclass(frozen=True)
class QuarantineRecord:
    quarantine_id: int
    session_id: str
    sat_id: str
    seq_opt: int | None
    ephemeris_version: str
    reason_code: str
    detail: str
    raw_excerpt: str
    byte_offset: int
    char_offset: int
    created_at: float

    def to_dict(self) -> dict[str, Any]:
        d = asdict(self)
        d["seq"] = d.pop("seq_opt")
        return d
