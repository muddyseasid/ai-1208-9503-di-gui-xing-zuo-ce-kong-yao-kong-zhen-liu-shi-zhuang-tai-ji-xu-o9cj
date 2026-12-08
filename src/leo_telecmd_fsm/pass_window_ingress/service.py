from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
import threading
import uuid

from leo_telecmd_fsm.constellation_wal_db.contracts import PassSessionStatus
from leo_telecmd_fsm.constellation_wal_db.service import ConstellationWalStore
from leo_telecmd_fsm.pass_window_ingress.contracts import (
    BackpressureError,
    BufferedChunk,
    IngressLimits,
    PassSessionState,
    SessionClosedError,
    SessionStaleVersionError,
)


@dataclass
class _SessionSlot:
    session_id: str
    sat_id: str
    ground_station: str
    bound_ephemeris_version: str
    status: PassSessionStatus = PassSessionStatus.OPEN
    queue: deque[BufferedChunk] = field(default_factory=deque)
    buffered_bytes: int = 0
    high_water_bytes: int = 0
    total_bytes_in: int = 0
    chunks_received: int = 0
    evicted_chunks: int = 0
    backpressure_rejects: int = 0

    def snapshot(self) -> PassSessionState:
        return PassSessionState(
            session_id=self.session_id,
            sat_id=self.sat_id,
            ground_station=self.ground_station,
            bound_ephemeris_version=self.bound_ephemeris_version,
            status=self.status,
            buffered_bytes=self.buffered_bytes,
            high_water_bytes=self.high_water_bytes,
            total_bytes_in=self.total_bytes_in,
            chunks_received=self.chunks_received,
            evicted_chunks=self.evicted_chunks,
            backpressure_rejects=self.backpressure_rejects,
        )


class PassWindowIngress:
    def __init__(self, store: ConstellationWalStore, limits: IngressLimits | None = None) -> None:
        self._store = store
        self._limits = limits or IngressLimits()
        self._lock = threading.RLock()
        self._slots: dict[str, _SessionSlot] = {}
        self._global_buffered_bytes = 0

    @property
    def limits(self) -> IngressLimits:
        return self._limits

    def total_global_buffered_bytes(self) -> int:
        with self._lock:
            return self._global_buffered_bytes

    def open_pass(
        self,
        sat_id: str,
        ground_station: str = "KS-01",
        session_id: str | None = None,
    ) -> PassSessionState:
        clean_sat = sat_id.strip()
        if not clean_sat:
            raise ValueError("sat_id must be non-empty")
        sid = session_id or f"pass-{clean_sat}-{uuid.uuid4().hex[:8]}"
        with self._lock:
            if sid in self._slots:
                raise ValueError(f"session {sid} already exists")
            active_policy = self._store.get_active_policy()
            slot = _SessionSlot(
                session_id=sid,
                sat_id=clean_sat,
                ground_station=ground_station.strip() or "KS-01",
                bound_ephemeris_version=active_policy.version_id,
            )
            self._slots[sid] = slot
            self._store.upsert_pass_session(
                session_id=sid,
                sat_id=slot.sat_id,
                ground_station=slot.ground_station,
                bound_ephemeris_version=slot.bound_ephemeris_version,
            )
            return slot.snapshot()

    def _require_slot(self, session_id: str) -> _SessionSlot:
        slot = self._slots.get(session_id)
        if slot is None:
            raise KeyError(f"unknown pass session: {session_id}")
        return slot

    def check_version_binding(self, session_id: str) -> tuple[bool, str, str]:
        with self._lock:
            slot = self._require_slot(session_id)
            active_ver = self._store.get_active_policy().version_id
            if slot.bound_ephemeris_version != active_ver:
                if slot.status == PassSessionStatus.OPEN:
                    slot.status = PassSessionStatus.STALE_VERSION
                    self._store.update_pass_session(session_id, status=PassSessionStatus.STALE_VERSION)
                return False, slot.bound_ephemeris_version, active_ver
            return True, slot.bound_ephemeris_version, active_ver

    def ingest_chunk(
        self,
        session_id: str,
        data: bytes,
        eof: bool = False,
        enforce_version: bool = False,
    ) -> PassSessionState:
        if not isinstance(data, (bytes, bytearray, memoryview)):
            raise TypeError("chunk data must be bytes-like")
        raw = bytes(data)
        size = len(raw)
        with self._lock:
            slot = self._require_slot(session_id)
            if slot.status in (PassSessionStatus.CLOSED, PassSessionStatus.CANCELLED):
                raise SessionClosedError(session_id, slot.status)
            if enforce_version:
                is_current, bound_ver, active_ver = self.check_version_binding(session_id)
                if not is_current:
                    raise SessionStaleVersionError(session_id, bound_ver, active_ver)

            self._reserve_capacity(slot, size)
            chunk = BufferedChunk(
                chunk_index=slot.chunks_received,
                byte_offset=slot.total_bytes_in,
                payload=raw,
                eof=eof,
            )
            slot.queue.append(chunk)
            slot.buffered_bytes += size
            self._global_buffered_bytes += size
            slot.total_bytes_in += size
            slot.chunks_received += 1
            if slot.buffered_bytes > slot.high_water_bytes:
                slot.high_water_bytes = slot.buffered_bytes
                self._store.update_pass_session(session_id, buffer_high_water=slot.high_water_bytes)
            return slot.snapshot()

    def _reserve_capacity(self, slot: _SessionSlot, incoming_size: int) -> None:
        if incoming_size > self._limits.max_session_buffer_bytes:
            slot.backpressure_rejects += 1
            raise BackpressureError(
                slot.session_id,
                "session",
                incoming_size,
                slot.buffered_bytes,
                self._limits.max_session_buffer_bytes,
            )
        while slot.buffered_bytes + incoming_size > self._limits.max_session_buffer_bytes:
            if not self._limits.evict_oldest_on_overflow or not slot.queue:
                slot.backpressure_rejects += 1
                raise BackpressureError(
                    slot.session_id,
                    "session",
                    incoming_size,
                    slot.buffered_bytes,
                    self._limits.max_session_buffer_bytes,
                )
            evicted = slot.queue.popleft()
            evicted_len = len(evicted.payload)
            slot.buffered_bytes -= evicted_len
            self._global_buffered_bytes -= evicted_len
            slot.evicted_chunks += 1

        if self._global_buffered_bytes + incoming_size > self._limits.max_global_buffer_bytes:
            slot.backpressure_rejects += 1
            raise BackpressureError(
                slot.session_id,
                "global",
                incoming_size,
                self._global_buffered_bytes,
                self._limits.max_global_buffer_bytes,
            )

    def drain_chunks(self, session_id: str, max_chunks: int | None = None) -> list[BufferedChunk]:
        with self._lock:
            slot = self._require_slot(session_id)
            drained: list[BufferedChunk] = []
            while slot.queue and (max_chunks is None or len(drained) < max_chunks):
                chunk = slot.queue.popleft()
                drained.append(chunk)
                size = len(chunk.payload)
                slot.buffered_bytes -= size
                self._global_buffered_bytes -= size
            return drained

    def cancel_pass(self, session_id: str) -> tuple[PassSessionState, bytes]:
        with self._lock:
            slot = self._require_slot(session_id)
            dropped_parts: list[bytes] = []
            while slot.queue:
                chunk = slot.queue.popleft()
                dropped_parts.append(chunk.payload)
                size = len(chunk.payload)
                slot.buffered_bytes -= size
                self._global_buffered_bytes -= size
            slot.status = PassSessionStatus.CANCELLED
            self._store.update_pass_session(session_id, status=PassSessionStatus.CANCELLED)
            return slot.snapshot(), b"".join(dropped_parts)

    def close_pass(self, session_id: str) -> PassSessionState:
        with self._lock:
            slot = self._require_slot(session_id)
            while slot.queue:
                chunk = slot.queue.popleft()
                size = len(chunk.payload)
                slot.buffered_bytes -= size
                self._global_buffered_bytes -= size
            if slot.status == PassSessionStatus.OPEN:
                slot.status = PassSessionStatus.CLOSED
                self._store.update_pass_session(session_id, status=PassSessionStatus.CLOSED)
            return slot.snapshot()

    def get_session(self, session_id: str) -> PassSessionState:
        with self._lock:
            return self._require_slot(session_id).snapshot()

    def list_sessions(self, sat_id: str | None = None) -> list[PassSessionState]:
        with self._lock:
            results = [
                slot.snapshot()
                for slot in self._slots.values()
                if sat_id is None or slot.sat_id == sat_id
            ]
            return sorted(results, key=lambda item: item.session_id)
