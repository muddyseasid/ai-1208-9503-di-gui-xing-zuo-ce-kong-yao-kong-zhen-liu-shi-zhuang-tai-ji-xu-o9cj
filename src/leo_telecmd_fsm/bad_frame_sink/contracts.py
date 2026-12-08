from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Any


class QuarantineCategory(str, Enum):
    SEQUENCE_VIOLATION = "SEQUENCE_VIOLATION"
    INTEGRITY_FAILURE = "INTEGRITY_FAILURE"
    PROTOCOL_SYNTAX = "PROTOCOL_SYNTAX"
    VERSION_STALE = "VERSION_STALE"
    PASS_ABORTED = "PASS_ABORTED"
    SAFETY_POLICY = "SAFETY_POLICY"
    BACKPRESSURE = "BACKPRESSURE"


@dataclass(frozen=True)
class ResyncResult:
    discarded_bytes: int
    marker_found: bool
    aligned_remainder: bytes
    skipped_excerpt: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "discarded_bytes": self.discarded_bytes,
            "marker_found": self.marker_found,
            "aligned_remainder_len": len(self.aligned_remainder),
            "skipped_excerpt": self.skipped_excerpt,
        }


@dataclass(frozen=True)
class QuarantineSummary:
    total_quarantined: int
    by_reason: dict[str, int]
    by_category: dict[str, int]
    resync_events: int
    resync_discarded_bytes: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "total_quarantined": self.total_quarantined,
            "by_reason": dict(self.by_reason),
            "by_category": dict(self.by_category),
            "resync_events": self.resync_events,
            "resync_discarded_bytes": self.resync_discarded_bytes,
        }
