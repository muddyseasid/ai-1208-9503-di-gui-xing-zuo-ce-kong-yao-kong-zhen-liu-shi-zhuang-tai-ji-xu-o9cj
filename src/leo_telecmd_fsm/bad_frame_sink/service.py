from __future__ import annotations

import threading

from leo_telecmd_fsm.bad_frame_sink.contracts import (
    QuarantineCategory,
    QuarantineSummary,
    ResyncResult,
)
from leo_telecmd_fsm.constellation_wal_db.contracts import QuarantineRecord
from leo_telecmd_fsm.constellation_wal_db.service import ConstellationWalStore
from leo_telecmd_fsm.orbit_cmd_machine.contracts import (
    ProtocolFaultEvent,
    SealedTelecommandFrame,
)

_SYNC_MARKER = b"@CMD["

_REASON_TO_CATEGORY: dict[str, QuarantineCategory] = {
    "SEQ_REPLAY": QuarantineCategory.SEQUENCE_VIOLATION,
    "SEQ_OUT_OF_ORDER": QuarantineCategory.SEQUENCE_VIOLATION,
    "SEQ_JUMP_EXCESSIVE": QuarantineCategory.SEQUENCE_VIOLATION,
    "CRC_MISMATCH": QuarantineCategory.INTEGRITY_FAILURE,
    "CRC_REQUIRED": QuarantineCategory.INTEGRITY_FAILURE,
    "TRUNCATED_EOF": QuarantineCategory.INTEGRITY_FAILURE,
    "IDEMPOTENCY_PAYLOAD_CONFLICT": QuarantineCategory.INTEGRITY_FAILURE,
    "ILLEGAL_TRANSITION": QuarantineCategory.PROTOCOL_SYNTAX,
    "NESTING_LIMIT": QuarantineCategory.PROTOCOL_SYNTAX,
    "MALFORMED_TOKEN": QuarantineCategory.PROTOCOL_SYNTAX,
    "MALFORMED_UTF8_BYTE": QuarantineCategory.PROTOCOL_SYNTAX,
    "TRUNCATED_UTF8_EOF": QuarantineCategory.INTEGRITY_FAILURE,
    "MISSING_HEADER_FIELD": QuarantineCategory.PROTOCOL_SYNTAX,
    "INVALID_SEQ_HEADER": QuarantineCategory.PROTOCOL_SYNTAX,
    "INVALID_HEADER_FIELD": QuarantineCategory.PROTOCOL_SYNTAX,
    "HEADER_ATTR_LIMIT": QuarantineCategory.PROTOCOL_SYNTAX,
    "DUPLICATE_HEADER_KEY": QuarantineCategory.PROTOCOL_SYNTAX,
    "STALE_EPHEMERIS_VERSION": QuarantineCategory.VERSION_STALE,
    "OPTIMISTIC_LOCK_CONFLICT": QuarantineCategory.VERSION_STALE,
    "PASS_CANCELLED_PARTIAL": QuarantineCategory.PASS_ABORTED,
    "SESSION_CANCELLED": QuarantineCategory.PASS_ABORTED,
    "UNWHITELISTED_OPCODE": QuarantineCategory.SAFETY_POLICY,
    "SAFETY_ENVELOPE_EXCEEDED": QuarantineCategory.SAFETY_POLICY,
    "INVALID_PAYLOAD_SCHEMA": QuarantineCategory.SAFETY_POLICY,
    "DUAL_CONFIRM_REQUIRED": QuarantineCategory.SAFETY_POLICY,
    "DUAL_CONFIRM_SAME_OPERATOR": QuarantineCategory.SAFETY_POLICY,
    "SATELLITE_ROUTING_MISMATCH": QuarantineCategory.SAFETY_POLICY,
    "BUFFER_OVERFLOW": QuarantineCategory.BACKPRESSURE,
}


def classify_reason(reason_code: str) -> QuarantineCategory:
    return _REASON_TO_CATEGORY.get(reason_code, QuarantineCategory.PROTOCOL_SYNTAX)


class StreamMarkerResyncer:
    def __init__(self, marker: bytes = _SYNC_MARKER, max_excerpt_bytes: int = 120) -> None:
        if not marker:
            raise ValueError("sync marker must be non-empty")
        self._marker = marker
        self._max_excerpt_bytes = max_excerpt_bytes
        self._tail = bytearray()
        self._discarded = 0
        self._excerpt = bytearray()

    def reset(self) -> None:
        self._tail.clear()
        self._discarded = 0
        self._excerpt.clear()

    def scan_chunk(self, chunk: bytes) -> ResyncResult:
        combined = bytes(self._tail) + chunk
        idx = combined.find(self._marker)
        if idx != -1:
            skipped = combined[:idx]
            self._append_excerpt(skipped)
            self._discarded += len(skipped)
            remainder = combined[idx:]
            excerpt_text = bytes(self._excerpt).decode("utf-8", errors="replace")
            total_discarded = self._discarded
            self.reset()
            return ResyncResult(
                discarded_bytes=total_discarded,
                marker_found=True,
                aligned_remainder=remainder,
                skipped_excerpt=excerpt_text,
            )

        keep = self._longest_marker_prefix_suffix(combined)
        drop_len = len(combined) - keep
        if drop_len > 0:
            dropped = combined[:drop_len]
            self._append_excerpt(dropped)
            self._discarded += drop_len
        self._tail = bytearray(combined[drop_len:])
        return ResyncResult(
            discarded_bytes=0,
            marker_found=False,
            aligned_remainder=b"",
            skipped_excerpt=bytes(self._excerpt).decode("utf-8", errors="replace"),
        )

    def flush_unfound(self) -> ResyncResult:
        if self._tail:
            self._append_excerpt(bytes(self._tail))
            self._discarded += len(self._tail)
        excerpt_text = bytes(self._excerpt).decode("utf-8", errors="replace")
        total_discarded = self._discarded
        self.reset()
        return ResyncResult(
            discarded_bytes=total_discarded,
            marker_found=False,
            aligned_remainder=b"",
            skipped_excerpt=excerpt_text,
        )

    def _longest_marker_prefix_suffix(self, buf: bytes) -> int:
        max_k = min(len(buf), len(self._marker) - 1)
        for k in range(max_k, 0, -1):
            if buf.endswith(self._marker[:k]):
                return k
        return 0

    def _append_excerpt(self, raw: bytes) -> None:
        room = self._max_excerpt_bytes - len(self._excerpt)
        if room > 0:
            self._excerpt.extend(raw[:room])


class BadFrameSink:
    def __init__(self, store: ConstellationWalStore, max_excerpt_chars: int = 240) -> None:
        self._store = store
        self._max_excerpt_chars = max_excerpt_chars
        self._lock = threading.RLock()
        self._resync_events = 0
        self._resync_discarded_bytes = 0

    def _clip_excerpt(self, text: str) -> str:
        clean = text.replace("\r", " ").replace("\n", " ").strip()
        if len(clean) <= self._max_excerpt_chars:
            return clean
        return clean[: self._max_excerpt_chars - 3] + "..."

    def quarantine_fault(
        self,
        session_id: str,
        sat_id: str,
        ephemeris_version: str,
        fault: ProtocolFaultEvent,
        byte_offset: int = 0,
    ) -> QuarantineRecord:
        target_sat = fault.sat_id or sat_id
        # Prefer the split-independent absolute byte span carried by the fault;
        # fall back to the caller-provided chunk offset for legacy callers.
        absolute_byte = fault.byte_start if getattr(fault, "byte_start", -1) >= 0 else byte_offset
        return self._store.record_quarantine(
            session_id=session_id,
            sat_id=target_sat,
            seq_opt=fault.seq_opt,
            ephemeris_version=ephemeris_version,
            reason_code=fault.reason_code,
            detail=fault.detail,
            raw_excerpt=self._clip_excerpt(fault.raw_excerpt),
            byte_offset=absolute_byte,
            char_offset=fault.char_start,
        )

    def quarantine_byte_anomaly(
        self,
        session_id: str,
        sat_id: str,
        ephemeris_version: str,
        kind: str,
        byte_offset: int,
        char_offset: int,
        raw_hex: str,
        detail: str,
    ) -> QuarantineRecord:
        reason = "TRUNCATED_UTF8_EOF" if kind == "TRUNCATED_UTF8_EOF" else "MALFORMED_UTF8_BYTE"
        excerpt = f"0x{raw_hex}" if raw_hex else ""
        return self._store.record_quarantine(
            session_id=session_id,
            sat_id=sat_id,
            seq_opt=None,
            ephemeris_version=ephemeris_version,
            reason_code=reason,
            detail=detail,
            raw_excerpt=self._clip_excerpt(excerpt),
            byte_offset=byte_offset,
            char_offset=char_offset,
        )

    def quarantine_frame(
        self,
        session_id: str,
        sat_id: str,
        ephemeris_version: str,
        frame: SealedTelecommandFrame,
        reason_code: str,
        detail: str,
        byte_offset: int = 0,
    ) -> QuarantineRecord:
        excerpt = f"@CMD[seq={frame.header.seq},sat={frame.header.sat_id}] {frame.canonical_json}"
        absolute_byte = frame.frame_byte_start if getattr(frame, "frame_byte_start", -1) >= 0 else byte_offset
        return self._store.record_quarantine(
            session_id=session_id,
            sat_id=sat_id or frame.header.sat_id,
            seq_opt=frame.header.seq,
            ephemeris_version=ephemeris_version,
            reason_code=reason_code,
            detail=detail,
            raw_excerpt=self._clip_excerpt(excerpt),
            byte_offset=absolute_byte,
            char_offset=frame.frame_span_start,
        )

    def quarantine_raw_partial(
        self,
        session_id: str,
        sat_id: str,
        ephemeris_version: str,
        reason_code: str,
        detail: str,
        raw_bytes: bytes,
        byte_offset: int = 0,
        char_offset: int = 0,
        seq_opt: int | None = None,
    ) -> QuarantineRecord:
        decoded = raw_bytes[: self._max_excerpt_chars * 2].decode("utf-8", errors="replace")
        return self._store.record_quarantine(
            session_id=session_id,
            sat_id=sat_id,
            seq_opt=seq_opt,
            ephemeris_version=ephemeris_version,
            reason_code=reason_code,
            detail=detail,
            raw_excerpt=self._clip_excerpt(decoded),
            byte_offset=byte_offset,
            char_offset=char_offset,
        )

    def record_resync_skip(
        self,
        session_id: str,
        sat_id: str,
        ephemeris_version: str,
        result: ResyncResult,
        byte_offset: int = 0,
    ) -> QuarantineRecord | None:
        if result.discarded_bytes <= 0:
            return None
        with self._lock:
            self._resync_events += 1
            self._resync_discarded_bytes += result.discarded_bytes
        return self._store.record_quarantine(
            session_id=session_id,
            sat_id=sat_id,
            seq_opt=None,
            ephemeris_version=ephemeris_version,
            reason_code="RESYNC_DISCARDED_BYTES",
            detail=f"discarded {result.discarded_bytes} bytes seeking @CMD[ (found={result.marker_found})",
            raw_excerpt=self._clip_excerpt(result.skipped_excerpt),
            byte_offset=byte_offset,
            char_offset=0,
        )

    def summary(
        self,
        sat_id: str | None = None,
        session_id: str | None = None,
        limit: int = 1000,
    ) -> QuarantineSummary:
        records = self._store.list_quarantined(sat_id=sat_id, session_id=session_id, limit=limit)
        by_reason: dict[str, int] = {}
        by_category: dict[str, int] = {}
        for rec in records:
            by_reason[rec.reason_code] = by_reason.get(rec.reason_code, 0) + 1
            cat = classify_reason(rec.reason_code).value
            by_category[cat] = by_category.get(cat, 0) + 1
        with self._lock:
            return QuarantineSummary(
                total_quarantined=len(records),
                by_reason=by_reason,
                by_category=by_category,
                resync_events=self._resync_events,
                resync_discarded_bytes=self._resync_discarded_bytes,
            )
