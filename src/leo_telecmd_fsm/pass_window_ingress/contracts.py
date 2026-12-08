from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from leo_telecmd_fsm.constellation_wal_db.contracts import PassSessionStatus


class BackpressureError(RuntimeError):
    def __init__(
        self,
        session_id: str,
        scope: str,
        attempted_bytes: int,
        buffered_bytes: int,
        limit_bytes: int,
    ) -> None:
        self.session_id = session_id
        self.scope = scope
        self.attempted_bytes = attempted_bytes
        self.buffered_bytes = buffered_bytes
        self.limit_bytes = limit_bytes
        super().__init__(
            f"ingress {scope} backpressure for {session_id}: "
            f"buffered={buffered_bytes} + attempted={attempted_bytes} > limit={limit_bytes}"
        )


class SessionClosedError(RuntimeError):
    def __init__(self, session_id: str, status: PassSessionStatus) -> None:
        self.session_id = session_id
        self.status = status
        super().__init__(f"pass session {session_id} cannot accept chunks in status {status.value}")


class SessionStaleVersionError(RuntimeError):
    def __init__(self, session_id: str, bound_version: str, active_version: str) -> None:
        self.session_id = session_id
        self.bound_version = bound_version
        self.active_version = active_version
        super().__init__(
            f"pass session {session_id} bound to stale version {bound_version} (active={active_version})"
        )


@dataclass(frozen=True)
class IngressLimits:
    max_session_buffer_bytes: int = 65536
    max_global_buffer_bytes: int = 524288
    evict_oldest_on_overflow: bool = False


@dataclass(frozen=True)
class BufferedChunk:
    chunk_index: int
    byte_offset: int
    payload: bytes
    eof: bool = False


@dataclass(frozen=True)
class PassSessionState:
    session_id: str
    sat_id: str
    ground_station: str
    bound_ephemeris_version: str
    status: PassSessionStatus
    buffered_bytes: int
    high_water_bytes: int
    total_bytes_in: int
    chunks_received: int
    evicted_chunks: int
    backpressure_rejects: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "session_id": self.session_id,
            "sat_id": self.sat_id,
            "ground_station": self.ground_station,
            "bound_ephemeris_version": self.bound_ephemeris_version,
            "status": self.status.value,
            "buffered_bytes": self.buffered_bytes,
            "high_water_bytes": self.high_water_bytes,
            "total_bytes_in": self.total_bytes_in,
            "chunks_received": self.chunks_received,
            "evicted_chunks": self.evicted_chunks,
            "backpressure_rejects": self.backpressure_rejects,
        }
